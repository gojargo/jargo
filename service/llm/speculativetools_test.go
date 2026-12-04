package llm_test

import (
	"context"
	"encoding/json"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/workers"
)

// streamingToolGen streams a preamble, keeps generating for a while, then asks
// for a tool call. The turn an inference answers can be confirmed anywhere in
// that window, before the call the response ends up making.
type streamingToolGen struct {
	streamFor time.Duration
	preamble  bool
}

func (g *streamingToolGen) Generate(context.Context, *frames.LLMContext, llm.Emit) error {
	return nil
}

func (g *streamingToolGen) GenerateWithTools(ctx context.Context, _ *frames.LLMContext, sink llm.Sink) error {
	if g.preamble {
		if err := sink.Text("Let me check that."); err != nil {
			return err
		}
	}
	if g.streamFor > 0 {
		if err := tasks.Sleep(ctx, g.streamFor); err != nil {
			return err
		}
	}
	return sink.Tool(frames.ToolCall{ID: "call-1", Name: "book_flight", Args: json.RawMessage(`{}`)})
}

// toolCallRun is what one run of a service answering with a tool call left
// behind.
type toolCallRun struct {
	calls []string
	down  []frames.Frame
	up    []frames.Frame
}

// withdrawals counts the speculation withdrawals that reached either end.
func (r toolCallRun) withdrawals() int {
	n := 0
	for _, f := range slices.Concat(r.down, r.up) {
		if _, ok := f.(*frames.UserTurnResponseCancelFrame); ok {
			n++
		}
	}
	return n
}

// spoken returns the model text that reached the end of the pipeline.
func (r toolCallRun) spoken() []string {
	var out []string
	for _, f := range r.down {
		if t, ok := f.(*frames.LLMTextFrame); ok {
			out = append(out, t.Text)
		}
	}
	return out
}

// toolCallStep is one frame to queue, or a pause when the frame is nil.
type toolCallStep struct {
	frame frames.Frame
	pause time.Duration
}

func send(f frames.Frame) toolCallStep   { return toolCallStep{frame: f} }
func pause(d time.Duration) toolCallStep { return toolCallStep{pause: d} }

// contextFrame asks for an inference on a turn wanting a flight booked,
// speculatively when speculation is set.
func contextFrame(speculation bool) *frames.LLMContextFrame {
	convo := frames.NewLLMContext("")
	convo.SetTools([]frames.Tool{{
		Name:       "book_flight",
		Parameters: json.RawMessage(`{"type":"object","properties":{}}`),
	}})
	convo.AddUserMessage("book a flight")
	cf := frames.NewLLMContextFrame(convo)
	cf.Speculation = speculation
	return cf
}

// runToolCalls drives gen through a service with book_flight registered,
// following steps, and returns the calls that ran and every frame that
// reached either end of the pipeline.
func runToolCalls(t *testing.T, gen *streamingToolGen, steps ...toolCallStep) toolCallRun {
	t.Helper()
	svc := llm.New("FakeLLM", gen)

	var mu sync.Mutex
	var run toolCallRun
	if err := svc.RegisterFunction("book_flight", func(ctx context.Context, p llm.FunctionCallParams) error {
		mu.Lock()
		run.calls = append(run.calls, p.ToolCallID)
		mu.Unlock()
		return p.Result(ctx, "booked", nil)
	}); err != nil {
		t.Fatal(err)
	}
	task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{
		ReachedDownstreamFilter: pipeline.AnyFrame,
		ReachedUpstreamFilter:   pipeline.AnyFrame,
	})
	event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
		mu.Lock()
		run.down = append(run.down, f)
		mu.Unlock()
	})
	event.On(&task.Registry, pipeline.EventFrameReachedUpstream, func(_ context.Context, f frames.Frame) {
		mu.Lock()
		run.up = append(run.up, f)
		mu.Unlock()
	})
	runDone := make(chan error, 1)
	go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()

	for _, s := range steps {
		if s.frame != nil {
			task.QueueFrame(s.frame)
			continue
		}
		time.Sleep(s.pause)
	}
	task.StopWhenDone()
	<-runDone

	mu.Lock()
	defer mu.Unlock()
	return toolCallRun{
		calls: slices.Clone(run.calls),
		down:  slices.Clone(run.down),
		up:    slices.Clone(run.up),
	}
}

// TestASpeculativeInferenceDoesNotRunItsTools covers a tool call reached while
// the turn is unconfirmed. Tools run inside the service, so a discarded
// speculation could not undo them: the call does not run, and the speculation
// is withdrawn both ways instead.
func TestASpeculativeInferenceDoesNotRunItsTools(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := runToolCalls(t, &streamingToolGen{},
			send(contextFrame(true)), pause(100*time.Millisecond))

		if len(run.calls) != 0 {
			t.Errorf("calls = %v, want none", run.calls)
		}
		if n := run.withdrawals(); n != 2 {
			t.Errorf("withdrawals = %d, want 2", n)
		}
	})
}

// TestACommittedInferenceRunsItsTools covers the ordinary inference, which
// answers a turn that has ended and runs its call.
func TestACommittedInferenceRunsItsTools(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := runToolCalls(t, &streamingToolGen{},
			send(contextFrame(false)), pause(500*time.Millisecond))

		if len(run.calls) != 1 {
			t.Errorf("calls = %v, want one", run.calls)
		}
		if n := run.withdrawals(); n != 0 {
			t.Errorf("withdrawals = %d, want none", n)
		}
	})
}

// TestATurnConfirmedMidStreamLetsTheCallRun covers the committed end of turn
// arriving while the reply is still generating: by the time the reply reaches
// its tool call it is confirmed, and the call is an ordinary one. The released
// reply survives, since nothing withdraws it.
func TestATurnConfirmedMidStreamLetsTheCallRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := runToolCalls(t, &streamingToolGen{streamFor: 400 * time.Millisecond, preamble: true},
			send(contextFrame(true)),
			pause(150*time.Millisecond),
			send(frames.NewUserStoppedSpeakingFrame()),
			pause(time.Second))

		if !slices.Equal(run.calls, []string{"call-1"}) {
			t.Errorf("calls = %v, want [call-1]", run.calls)
		}
		if got := run.spoken(); !slices.Equal(got, []string{"Let me check that."}) {
			t.Errorf("spoken = %q, want the preamble once", got)
		}
		if n := run.withdrawals(); n != 0 {
			t.Errorf("withdrawals = %d, want none", n)
		}
	})
}

// TestAConfirmationThatOvertakesTheInferenceLetsTheCallRun covers the turn's
// confirmation, a system frame, passing the context frame that starts the
// inference it confirms.
func TestAConfirmationThatOvertakesTheInferenceLetsTheCallRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := runToolCalls(t, &streamingToolGen{streamFor: 100 * time.Millisecond, preamble: true},
			send(frames.NewUserStoppedSpeakingFrame()),
			pause(10*time.Millisecond),
			send(contextFrame(true)),
			pause(500*time.Millisecond))

		if !slices.Equal(run.calls, []string{"call-1"}) {
			t.Errorf("calls = %v, want [call-1]", run.calls)
		}
		if n := run.withdrawals(); n != 0 {
			t.Errorf("withdrawals = %d, want none", n)
		}
	})
}

// TestACallReachedBeforeTheTurnEndsIsWithdrawn covers a reply still
// speculative when it reaches its call: the tool does not run, and the
// withdrawal lets the strategy answer the committed transcript afresh.
func TestACallReachedBeforeTheTurnEndsIsWithdrawn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := runToolCalls(t, &streamingToolGen{streamFor: 50 * time.Millisecond, preamble: true},
			send(contextFrame(true)), pause(800*time.Millisecond))

		if len(run.calls) != 0 {
			t.Errorf("calls = %v, want none", run.calls)
		}
		if n := run.withdrawals(); n != 2 {
			t.Errorf("withdrawals = %d, want 2", n)
		}
	})
}

// TestAnOrdinaryInferenceCallsItsTool covers the same streaming reply
// answering a turn that has ended.
func TestAnOrdinaryInferenceCallsItsTool(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := runToolCalls(t, &streamingToolGen{streamFor: 50 * time.Millisecond, preamble: true},
			send(contextFrame(false)), pause(800*time.Millisecond))

		if !slices.Equal(run.calls, []string{"call-1"}) {
			t.Errorf("calls = %v, want [call-1]", run.calls)
		}
		if n := run.withdrawals(); n != 0 {
			t.Errorf("withdrawals = %d, want none", n)
		}
	})
}
