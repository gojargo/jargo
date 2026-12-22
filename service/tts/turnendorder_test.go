package tts_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/workers"
)

// closingTime is how long slowTurnSynth takes to close a turn out.
const closingTime = 2 * time.Second

// slowTurnSynth takes a while to close out each turn.
type slowTurnSynth struct{}

func (slowTurnSynth) SampleRate() int { return 24000 }

func (slowTurnSynth) RunTTS(context.Context, string, string, func(frames.Frame) error) error {
	return nil
}

func (slowTurnSynth) OnTurnContextCompleted(_ context.Context, _ string, complete func()) {
	time.Sleep(closingTime)
	complete()
}

// TestTheFrameEndingATurnGoesOnBeforeTheTurnIsClosedOut checks the end of a
// response and the end of the pipeline do not wait for the provider to close
// the turn out.
func TestTheFrameEndingATurnGoesOnBeforeTheTurnIsClosedOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		var responseEnd, end time.Duration
		task := pipeline.NewWorker(pipeline.New(newTestTTS("SlowTurnTTS", slowTurnSynth{})), pipeline.WorkerConfig{
			ReachedDownstreamFilter: pipeline.AnyFrame,
		})
		event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
			switch f.(type) {
			case *frames.LLMFullResponseEndFrame:
				responseEnd = time.Since(start)
			case *frames.EndFrame:
				end = time.Since(start)
			}
		})
		done := make(chan error, 1)
		go func() { done <- task.Run(context.Background(), workers.Params{}) }()
		task.QueueFrames([]frames.Frame{
			frames.NewLLMFullResponseStartFrame(), frames.NewLLMFullResponseEndFrame(), frames.NewEndFrame(),
		})
		<-done

		if responseEnd >= closingTime {
			t.Errorf("the response ended after %v, want it ahead of the turn being closed out", responseEnd)
		}
		// The response's turn is closed out before the next frame is processed.
		if end < closingTime || end >= 2*closingTime {
			t.Errorf("the pipeline ended after %v, want it ahead of the last turn being closed out", end)
		}
	})
}
