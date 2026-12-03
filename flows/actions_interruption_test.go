package flows

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/workers"
)

// holdingSpeaker holds each TTSSpeakFrame, as a TTS service does while
// synthesizing it.
type holdingSpeaker struct {
	*processor.Base
	speaking chan struct{}
}

func newHoldingSpeaker() *holdingSpeaker {
	p := &holdingSpeaker{speaking: make(chan struct{}, 1)}
	p.Base = processor.New("HoldingSpeaker", p)
	return p
}

func (p *holdingSpeaker) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := p.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	if _, ok := f.(*frames.TTSSpeakFrame); ok {
		select {
		case p.speaking <- struct{}{}:
		default:
		}
		if err := tasks.Sleep(ctx, 10*time.Second); err != nil {
			return err
		}
	}
	return p.PushFrame(ctx, f, dir)
}

// interruptionHarness runs an action manager on a real pipeline worker, where
// an interruption flushes the frames queued in its processors.
type interruptionHarness struct {
	speaker *holdingSpeaker
	worker  *pipeline.Worker
	actions *actionManager
	done    chan error
}

func newInterruptionHarness(t *testing.T) *interruptionHarness {
	t.Helper()
	no := false
	h := &interruptionHarness{speaker: newHoldingSpeaker()}
	h.worker = pipeline.NewWorker(pipeline.New(h.speaker), pipeline.WorkerConfig{CancelOnIdleTimeout: &no})
	h.actions = newActionManager(h.worker, h.worker, nil)
	h.done = make(chan error, 1)
	go func() { h.done <- h.worker.Run(context.Background(), workers.Params{}) }()
	t.Cleanup(func() {
		h.worker.Cancel(context.Background(), "test over")
		<-h.done
	})
	return h
}

// interruptWhileSpeaking waits for the speaker to hold a TTSSpeakFrame and
// interrupts it.
func (h *interruptionHarness) interruptWhileSpeaking(t *testing.T) {
	t.Helper()
	select {
	case <-h.speaker.speaking:
	case <-time.After(time.Second):
		t.Fatal("the speaker never got the speech")
	}
	h.worker.QueueFrame(frames.NewInterruptionFrame())
}

// execute runs actions in the background and returns their outcome.
func (h *interruptionHarness) execute(actions []ActionConfig) chan error {
	result := make(chan error, 1)
	go func() { result <- h.actions.executeActions(context.Background(), actions) }()
	return result
}

func (h *interruptionHarness) ongoing() int {
	h.actions.mu.Lock()
	defer h.actions.mu.Unlock()
	return h.actions.ongoing
}

func awaitActions(t *testing.T, result chan error) {
	t.Helper()
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("executeActions = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("executeActions did not return")
	}
}

// TestTTSActionFinishesWhenInterrupted checks an interrupted tts_say still
// ends, so executeActions returns.
func TestTTSActionFinishesWhenInterrupted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newInterruptionHarness(t)
		result := h.execute([]ActionConfig{{Type: actionTTSSay, Text: "Hello"}})
		h.interruptWhileSpeaking(t)

		awaitActions(t, result)
		if got := h.ongoing(); got != 0 {
			t.Fatalf("ongoing actions = %d, want 0", got)
		}
	})
}

// TestFunctionActionRunsWhenInterrupted checks a function action queued
// behind interrupted speech still runs and ends.
func TestFunctionActionRunsWhenInterrupted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newInterruptionHarness(t)
		ran := make(chan struct{})
		handler := func(context.Context, ActionConfig, *FlowManager) error {
			close(ran)
			return nil
		}
		result := h.execute([]ActionConfig{
			{Type: actionTTSSay, Text: "Hello"},
			{Type: actionFunction, Handler: handler},
		})
		h.interruptWhileSpeaking(t)

		awaitActions(t, result)
		select {
		case <-ran:
		default:
			t.Fatal("the function action never ran")
		}
		if got := h.ongoing(); got != 0 {
			t.Fatalf("ongoing actions = %d, want 0", got)
		}
	})
}

// TestFunctionActionFinishesWhenHandlerFails checks a function action whose
// handler fails still ends, whether it returns an error or panics.
func TestFunctionActionFinishesWhenHandlerFails(t *testing.T) {
	for _, tc := range []struct {
		name    string
		handler ActionHandler
	}{
		{"error", func(context.Context, ActionConfig, *FlowManager) error { return errTestHandler }},
		{"panic", func(context.Context, ActionConfig, *FlowManager) error {
			panic("handler failed") //nolint:forbidigo // the failure under test
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newInterruptionHarness(t)
				awaitActions(t, h.execute([]ActionConfig{{Type: actionFunction, Handler: tc.handler}}))
				if got := h.ongoing(); got != 0 {
					t.Fatalf("ongoing actions = %d, want 0", got)
				}
			})
		})
	}
}
