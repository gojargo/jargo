package llm_test

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/aggregators"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/transport"
	"github.com/gojargo/jargo/workers"
)

// Function call cancellation across an LLM, an output transport and the
// assistant aggregator.

const speechSampleRate = 16000

// realTimeOutput is an output transport that plays audio in real time, as
// network transports do.
type realTimeOutput struct{ *transport.BaseOutput }

func newRealTimeOutput() *realTimeOutput {
	p := transport.DefaultParams()
	p.AudioOutEnabled = true
	p.AudioOutSampleRate = speechSampleRate
	o := &realTimeOutput{}
	o.BaseOutput = transport.NewBaseOutput("RealTimeOutput", p, o)
	return o
}

func (*realTimeOutput) WriteAudio(ctx context.Context, f frames.OutputAudioFrame) (bool, error) {
	audio := f.AudioData()
	d := time.Duration(len(audio.Audio)) * time.Second / time.Duration(audio.SampleRate*2)
	if err := tasks.Sleep(ctx, d); err != nil {
		return false, err
	}
	return true, nil
}

// speech is a second of bot speech, in 100 ms chunks, for the output transport
// to play.
func speech() []frames.Frame {
	chunk := make([]byte, speechSampleRate*2/10)
	out := make([]frames.Frame, 10)
	for i := range out {
		out[i] = frames.NewOutputAudioRawFrame(chunk, speechSampleRate, 1)
	}
	return out
}

// callArrivals records the order in which a call's cancel and in-progress
// frames reach the aggregator.
type callArrivals struct {
	mu   sync.Mutex
	seen []string
}

func (a *callArrivals) record(f frames.Frame) {
	var kind string
	switch f.(type) {
	case *frames.FunctionCallCancelFrame:
		kind = "cancel"
	case *frames.FunctionCallInProgressFrame:
		kind = "in_progress"
	default:
		return
	}
	a.mu.Lock()
	a.seen = append(a.seen, kind)
	a.mu.Unlock()
}

func (a *callArrivals) get() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]string(nil), a.seen...)
}

// cancelRun is an LLM whose response is one call to get_weather, an output
// transport playing in real time, and the assistant aggregator, in a pipeline.
type cancelRun struct {
	convo     *frames.LLMContext
	assistant *aggregators.AssistantAggregator
	arrivals  *callArrivals
	task      *pipeline.Worker
	done      chan error
}

func startCancelRun(t *testing.T, handler llm.FunctionCallHandler, opts ...llm.Option) *cancelRun {
	t.Helper()
	svc := llm.New("FakeToolLLM", &onceToolGen{}, opts...)
	if err := svc.RegisterFunction("get_weather", handler); err != nil {
		t.Fatal(err)
	}
	r := &cancelRun{convo: toolConvo("get_weather"), arrivals: &callArrivals{}, done: make(chan error, 1)}
	r.assistant = aggregators.New(r.convo).Assistant()
	r.task = pipeline.NewWorker(
		pipeline.New(svc, newRealTimeOutput(), newProbe(r.arrivals.record), r.assistant),
		pipeline.WorkerConfig{},
	)
	go func() { r.done <- r.task.Run(context.Background(), workers.Params{}) }()
	return r
}

// callAfterSpeech has the LLM call its tool behind a second of speech.
func (r *cancelRun) callAfterSpeech() {
	r.task.QueueFrames(append(speech(), frames.NewLLMContextFrame(r.convo)))
}

func (r *cancelRun) stop(t *testing.T) {
	t.Helper()
	r.task.Cancel(context.Background(), "test over")
	<-r.done
}

// toolResultsByCall maps each tool result in the conversation to its call.
func toolResultsByCall(convo *frames.LLMContext) map[string]string {
	out := map[string]string{}
	for _, m := range convo.Messages() {
		for _, r := range m.ToolResults {
			out[r.ID] = r.Content
		}
	}
	return out
}

// sleepFor stands in for a handler that takes ten seconds.
func sleepFor(ctx context.Context, _ llm.FunctionCallParams) error {
	return tasks.Sleep(ctx, 10*time.Second)
}

// TestCancelOvertakingInProgressFrameDoesNotLeaveCallInProgress covers the user
// interrupting while the speech before a tool call still plays. The call's
// in-progress frame waits behind that speech in the output transport, while
// its cancel, a system frame, goes straight through. The in-progress frame is
// uninterruptible, so it reaches the aggregator after the cancel, and must not
// leave the call in progress.
func TestCancelOvertakingInProgressFrameDoesNotLeaveCallInProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := startCancelRun(t, sleepFor)
		r.callAfterSpeech()
		time.Sleep(300 * time.Millisecond)
		r.task.QueueFrame(frames.NewInterruptionFrame())
		time.Sleep(500 * time.Millisecond)
		r.stop(t)

		if got := r.arrivals.get(); len(got) != 2 || got[0] != "cancel" || got[1] != "in_progress" {
			t.Errorf("arrivals = %q, want the cancel, then the in-progress frame", got)
		}
		if r.assistant.HasFunctionCallsInProgress() {
			t.Error("the call is still in progress")
		}
		if got := toolResultsByCall(r.convo); len(got) != 1 || got["call_1"] != frames.ToolResultCanceled {
			t.Errorf("tool results = %v, want call_1 canceled", got)
		}
	})
}

// TestTimeoutDuringTheSpeechBeforeACallIsRecorded covers a call that times out
// while the speech before it plays. Its cancel overtakes its in-progress frame,
// so the call is settled once that frame lands, and the model sees that it
// timed out.
func TestTimeoutDuringTheSpeechBeforeACallIsRecorded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := startCancelRun(t, sleepFor, llm.WithFunctionCallTimeout(200*time.Millisecond))
		r.callAfterSpeech()
		time.Sleep(1500 * time.Millisecond)
		r.stop(t)

		if got := r.arrivals.get(); len(got) != 2 || got[0] != "cancel" || got[1] != "in_progress" {
			t.Errorf("arrivals = %q, want the cancel, then the in-progress frame", got)
		}
		if r.assistant.HasFunctionCallsInProgress() {
			t.Error("the call is still in progress")
		}
		if got := toolResultsByCall(r.convo); len(got) != 1 || got["call_1"] != frames.ToolResultCanceled {
			t.Errorf("tool results = %v, want call_1 canceled", got)
		}
	})
}

// TestInterruptionKeepsTheResultOfACallStillCleaningUp covers a call that has
// already replied when the user interrupts. The handler is still running after
// its result, and the result waits behind the speech before the call when the
// user interrupts that speech. The call keeps its result.
func TestInterruptionKeepsTheResultOfACallStillCleaningUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := startCancelRun(t, func(ctx context.Context, p llm.FunctionCallParams) error {
			if err := p.Result(ctx, `{"answer":42}`, nil); err != nil {
				return err
			}
			return tasks.Sleep(ctx, 10*time.Second)
		})
		r.callAfterSpeech()
		time.Sleep(300 * time.Millisecond)
		r.task.QueueFrame(frames.NewInterruptionFrame())
		time.Sleep(time.Second)
		r.stop(t)

		if got := r.arrivals.get(); len(got) != 1 || got[0] != "in_progress" {
			t.Errorf("arrivals = %q, want only the in-progress frame", got)
		}
		if r.assistant.HasFunctionCallsInProgress() {
			t.Error("the call is still in progress")
		}
		if got := toolResultsByCall(r.convo); len(got) != 1 || got["call_1"] != `{"answer":42}` {
			t.Errorf("tool results = %v, want call_1's own result", got)
		}
	})
}

// TestInterruptionKeepsTheResultQueuedBehindTheCallsSpeech covers a call that
// spoke, then replied: its result is kept when that speech is interrupted.
func TestInterruptionKeepsTheResultQueuedBehindTheCallsSpeech(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := startCancelRun(t, func(ctx context.Context, p llm.FunctionCallParams) error {
			for _, f := range speech() {
				if err := p.LLM.PushFrame(ctx, f, processor.Downstream); err != nil {
					return err
				}
			}
			if err := p.Result(ctx, `{"answer":42}`, nil); err != nil {
				return err
			}
			return tasks.Sleep(ctx, 10*time.Second)
		})
		r.task.QueueFrame(frames.NewLLMContextFrame(r.convo))
		time.Sleep(300 * time.Millisecond)
		r.task.QueueFrame(frames.NewInterruptionFrame())
		time.Sleep(time.Second)
		r.stop(t)

		if got := r.arrivals.get(); len(got) != 1 || got[0] != "in_progress" {
			t.Errorf("arrivals = %q, want only the in-progress frame", got)
		}
		if r.assistant.HasFunctionCallsInProgress() {
			t.Error("the call is still in progress")
		}
		if got := toolResultsByCall(r.convo); len(got) != 1 || got["call_1"] != `{"answer":42}` {
			t.Errorf("tool results = %v, want call_1's own result", got)
		}
	})
}
