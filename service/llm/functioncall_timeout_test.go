package llm_test

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/workers"
)

// A call that runs past its deadline is canceled, not abandoned. The deadlines
// and handler durations are kept small; the gap between them is what each test
// depends on.
const (
	callDeadline    = 100 * time.Millisecond
	handlerDuration = 400 * time.Millisecond
)

// advertisedToolGen calls the tool its context advertises, numbering the calls
// call_1, call_2 and so on, once per context it is handed.
type advertisedToolGen struct{ calls atomic.Int64 }

func (*advertisedToolGen) Generate(context.Context, *frames.LLMContext, llm.Emit) error { return nil }

func (g *advertisedToolGen) GenerateWithTools(_ context.Context, convo *frames.LLMContext, sink llm.Sink) error {
	tools := convo.Tools()
	if len(tools) == 0 {
		return nil
	}
	id := fmt.Sprintf("call_%d", g.calls.Add(1))
	return sink.Tool(frames.ToolCall{ID: id, Name: tools[0].Name, Args: json.RawMessage(`{}`)})
}

// callRun is a service running in a pipeline, with the record of the call
// frames it sends.
type callRun struct {
	watch *callFrames
	task  *pipeline.Worker
	done  chan error
}

// startCalls runs svc in a pipeline and has it call each named tool in turn,
// once the previous call has been dispatched.
func startCalls(t *testing.T, svc *llm.Base) *callRun {
	t.Helper()
	r := &callRun{watch: watchCallFrames(svc), done: make(chan error, 1)}
	r.task = pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{})
	go func() { r.done <- r.task.Run(context.Background(), workers.Params{}) }()
	return r
}

func (r *callRun) call(name string) {
	r.task.QueueFrame(frames.NewLLMContextFrame(toolConvo(name)))
}

func (r *callRun) stop(t *testing.T) {
	t.Helper()
	r.task.StopWhenDone()
	select {
	case <-r.done:
	case <-time.After(5 * time.Second):
		t.Error("the pipeline did not stop")
	}
}

// ids is a list of the tool call ids a handler recorded, shared with the test.
type ids struct {
	mu   sync.Mutex
	list []string
}

func (l *ids) add(id string) {
	l.mu.Lock()
	l.list = append(l.list, id)
	l.mu.Unlock()
}

func (l *ids) get() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.list)
}

// slowHandler sleeps past the deadline before it reports. It records the call
// as rolled back when it is canceled first, and as a side effect when it is not.
func slowHandler(sideEffects, rolledBack *ids) llm.FunctionCallHandler {
	return func(ctx context.Context, p llm.FunctionCallParams) error {
		if err := tasks.Sleep(ctx, handlerDuration); err != nil {
			rolledBack.add(p.ToolCallID)
			return err
		}
		sideEffects.add(p.ToolCallID)
		return p.Result(ctx, `{"ok":true}`, nil)
	}
}

// A timeout cancels the handler before it gets to its side effect, whether the
// calls run in parallel or one at a time.
func TestATimeoutCancelsTheHandlerBeforeItsSideEffect(t *testing.T) {
	for name, opts := range map[string][]llm.Option{
		"parallel":   {llm.WithFunctionCallTimeout(callDeadline)},
		"sequential": {llm.WithFunctionCallTimeout(callDeadline), llm.WithSequentialFunctionCalls()},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				svc := llm.New("FakeToolLLM", &advertisedToolGen{}, opts...)
				var sideEffects, rolledBack ids
				if err := svc.RegisterFunction("slow", slowHandler(&sideEffects, &rolledBack)); err != nil {
					t.Fatal(err)
				}

				run := startCalls(t, svc)
				defer run.stop(t)
				run.call("slow")

				waitForKinds(t, run.watch, []string{"started", "in_progress", "cancel"})
				time.Sleep(handlerDuration)
				if got := sideEffects.get(); len(got) != 0 {
					t.Errorf("side effects = %v, want none", got)
				}
				if got := rolledBack.get(); !slices.Equal(got, []string{"call_1"}) {
					t.Errorf("rolled back = %v, want [call_1]", got)
				}
			})
		})
	}
}

// The application hears about a call its deadline canceled.
func TestATimeoutNotifiesTheApplication(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := llm.New("FakeToolLLM", &advertisedToolGen{}, llm.WithFunctionCallTimeout(callDeadline))
		var canceled ids
		svc.OnFunctionCallsCanceled(func(_ context.Context, calls []frames.FunctionCallFromLLM) {
			for _, c := range calls {
				canceled.add(c.ToolCallID)
			}
		})
		var sideEffects, rolledBack ids
		if err := svc.RegisterFunction("slow", slowHandler(&sideEffects, &rolledBack)); err != nil {
			t.Fatal(err)
		}

		run := startCalls(t, svc)
		defer run.stop(t)
		run.call("slow")

		waitFor(3*time.Second, func() bool { return len(canceled.get()) > 0 })
		if got := canceled.get(); !slices.Equal(got, []string{"call_1"}) {
			t.Errorf("canceled calls = %v, want [call_1]", got)
		}
	})
}

// The user is talking, so a call an interruption canceled does not answer over
// them: the cancellation does not ask for inference.
func TestAnInterruptionDoesNotAskForInference(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := llm.New("FakeToolLLM", &advertisedToolGen{})
		var sideEffects, rolledBack ids
		if err := svc.RegisterFunction("slow", slowHandler(&sideEffects, &rolledBack)); err != nil {
			t.Fatal(err)
		}

		run := startCalls(t, svc)
		defer run.stop(t)
		run.call("slow")
		waitFor(3*time.Second, func() bool { return len(run.watch.snapshot()) >= 2 })
		run.task.QueueFrame(frames.NewInterruptionFrame())

		got := waitForKinds(t, run.watch, []string{"started", "in_progress", "cancel"})
		if cancel, _ := got[2].(*frames.FunctionCallCancelFrame); cancel.RunLLM {
			t.Error("the cancellation of an interruption asked for inference")
		}
	})
}

// Each listed call is canceled, sync or async, and ids not running are ignored.
func TestACancelFrameCancelsTheListedCalls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := llm.New("FakeToolLLM", &advertisedToolGen{})
		var canceled, sideEffects, rolledBack ids
		svc.OnFunctionCallsCanceled(func(_ context.Context, calls []frames.FunctionCallFromLLM) {
			for _, c := range calls {
				canceled.add(c.ToolCallID)
			}
		})
		if err := svc.RegisterFunction("slow", slowHandler(&sideEffects, &rolledBack),
			llm.WithCancelOnInterruption(false)); err != nil {
			t.Fatal(err)
		}

		run := startCalls(t, svc)
		defer run.stop(t)
		run.call("slow")
		time.Sleep(callDeadline)
		run.task.QueueFrame(frames.NewLLMCancelFunctionCallsFrame([]string{"call_1", "unknown"}))
		time.Sleep(callDeadline)

		if got := rolledBack.get(); !slices.Equal(got, []string{"call_1"}) {
			t.Errorf("rolled back = %v, want [call_1]", got)
		}
		if got := canceled.get(); !slices.Equal(got, []string{"call_1"}) {
			t.Errorf("canceled calls = %v, want [call_1]", got)
		}
		var cancels []*frames.FunctionCallCancelFrame
		for _, f := range run.watch.snapshot() {
			if c, ok := f.(*frames.FunctionCallCancelFrame); ok {
				cancels = append(cancels, c)
			}
		}
		if len(cancels) != 1 || cancels[0].ToolCallID != "call_1" || cancels[0].RunLLM {
			t.Errorf("cancel frames = %+v, want one for call_1 that runs no inference", cancels)
		}
	})
}

// A call canceled by its deadline does not take the runner of sequential calls
// down with it: the next call still runs.
func TestTheSequentialRunnerSurvivesATimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := llm.New("FakeToolLLM", &advertisedToolGen{},
			llm.WithFunctionCallTimeout(callDeadline), llm.WithSequentialFunctionCalls())
		var sideEffects, rolledBack, completed ids
		if err := svc.RegisterFunction("slow", slowHandler(&sideEffects, &rolledBack)); err != nil {
			t.Fatal(err)
		}
		if err := svc.RegisterFunction("quick", func(ctx context.Context, p llm.FunctionCallParams) error {
			completed.add(p.ToolCallID)
			return p.Result(ctx, `{"ok":true}`, nil)
		}); err != nil {
			t.Fatal(err)
		}

		run := startCalls(t, svc)
		defer run.stop(t)
		run.call("slow")
		waitForKinds(t, run.watch, []string{"started", "in_progress", "cancel"})
		run.call("quick")

		waitFor(3*time.Second, func() bool { return len(completed.get()) > 0 })
		if got := completed.get(); !slices.Equal(got, []string{"call_2"}) {
			t.Errorf("completed = %v, want [call_2]", got)
		}
	})
}

// A handler that outlives its deadline cannot settle the call late: what it
// reports while unwinding never reaches the pipeline.
func TestAResultDeliveredAfterATimeoutIsRejected(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := llm.New("FakeToolLLM", &advertisedToolGen{}, llm.WithFunctionCallTimeout(callDeadline))
		unwound := make(chan struct{})
		if err := svc.RegisterFunction("stubborn", func(ctx context.Context, p llm.FunctionCallParams) error {
			if err := tasks.Sleep(ctx, handlerDuration); err != nil {
				// The call is already settled, so this must go nowhere.
				_ = p.Result(context.WithoutCancel(ctx), `{"too":"late"}`, nil)
				close(unwound)
				return err
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}

		run := startCalls(t, svc)
		defer run.stop(t)
		run.call("stubborn")
		select {
		case <-unwound:
		case <-time.After(3 * time.Second):
			t.Fatal("the handler was never canceled")
		}

		waitForKinds(t, run.watch, []string{"started", "in_progress", "cancel"})
	})
}

// A handler that reports within its deadline is left alone.
func TestAHandlerFinishingWithinTheDeadlineIsUntouched(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := llm.New("FakeToolLLM", &advertisedToolGen{}, llm.WithFunctionCallTimeout(handlerDuration))
		if err := svc.RegisterFunction("quick", func(ctx context.Context, p llm.FunctionCallParams) error {
			if err := tasks.Sleep(ctx, callDeadline); err != nil {
				return err
			}
			return p.Result(ctx, `{"ok":true}`, nil)
		}); err != nil {
			t.Fatal(err)
		}

		run := startCalls(t, svc)
		defer run.stop(t)
		run.call("quick")

		got := waitForKinds(t, run.watch, []string{"started", "in_progress", "result"})
		time.Sleep(handlerDuration)
		if after := kinds(run.watch.snapshot()); !slices.Equal(after, []string{"started", "in_progress", "result"}) {
			t.Errorf("frames = %v, want nothing after the result", after)
		}
		if result, _ := got[2].(*frames.FunctionCallResultFrame); result.Result != `{"ok":true}` {
			t.Errorf("result = %q", result.Result)
		}
	})
}

// The runner of sequential calls going away takes the call it was running
// with it: the handler is canceled and never reports.
func TestCancelingTheSequentialRunnerCancelsItsCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := llm.New("FakeToolLLM", &advertisedToolGen{}, llm.WithSequentialFunctionCalls())
		var sideEffects, rolledBack ids
		if err := svc.RegisterFunction("slow", slowHandler(&sideEffects, &rolledBack)); err != nil {
			t.Fatal(err)
		}

		run := startCalls(t, svc)
		run.call("slow")
		waitFor(3*time.Second, func() bool { return len(run.watch.snapshot()) >= 2 })
		run.task.Cancel(t.Context(), "")
		select {
		case <-run.done:
		case <-time.After(5 * time.Second):
			t.Fatal("the pipeline did not stop")
		}

		if got := rolledBack.get(); !slices.Equal(got, []string{"call_1"}) {
			t.Errorf("rolled back = %v, want [call_1]", got)
		}
		if got := kinds(run.watch.snapshot()); slices.Contains(got, "result") {
			t.Errorf("frames = %v, want no result", got)
		}
	})
}

// With no deadline configured, a slow call runs to its end.
func TestNoTimeoutConfiguredLeavesTheCallRunning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := llm.New("FakeToolLLM", &advertisedToolGen{})
		var sideEffects, rolledBack ids
		if err := svc.RegisterFunction("slow", slowHandler(&sideEffects, &rolledBack)); err != nil {
			t.Fatal(err)
		}

		run := startCalls(t, svc)
		defer run.stop(t)
		run.call("slow")

		got := waitForKindsWithin(t, run.watch, []string{"started", "in_progress", "result"}, 2*handlerDuration)
		if result, _ := got[2].(*frames.FunctionCallResultFrame); result.Result != `{"ok":true}` {
			t.Errorf("result = %q", result.Result)
		}
	})
}

// waitForKindsWithin is waitForKinds for a sequence that takes a while to
// arrive: it first waits out d.
func waitForKindsWithin(t *testing.T, watch *callFrames, want []string, d time.Duration) []frames.Frame {
	t.Helper()
	time.Sleep(d)
	return waitForKinds(t, watch, want)
}

// A handler still running after its final result keeps that result: the call is
// over for the pipeline, so canceling the calls in flight leaves it alone.
func TestACallThatReportedItsResultIsNotCanceled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := llm.New("FakeToolLLM", &advertisedToolGen{})
		var cleanedUp, canceled ids
		svc.OnFunctionCallsCanceled(func(_ context.Context, calls []frames.FunctionCallFromLLM) {
			for _, c := range calls {
				canceled.add(c.ToolCallID)
			}
		})
		if err := svc.RegisterFunction("tool", func(ctx context.Context, p llm.FunctionCallParams) error {
			if err := p.Result(ctx, `{"answer":42}`, nil); err != nil {
				return err
			}
			if err := tasks.Sleep(ctx, handlerDuration); err != nil {
				return err
			}
			cleanedUp.add(p.ToolCallID)
			return nil
		}); err != nil {
			t.Fatal(err)
		}

		run := startCalls(t, svc)
		defer run.stop(t)
		run.call("tool")
		waitForKinds(t, run.watch, []string{"started", "in_progress", "result"})

		if got := svc.CancelFunctionCalls(t.Context(), "test"); len(got) != 0 {
			t.Errorf("canceled = %+v, want none", got)
		}
		time.Sleep(2 * handlerDuration)

		if got := cleanedUp.get(); !slices.Equal(got, []string{"call_1"}) {
			t.Errorf("cleaned up = %v, want the handler to run to completion", got)
		}
		if got := canceled.get(); len(got) != 0 {
			t.Errorf("canceled calls = %v, want none", got)
		}
		for _, f := range run.watch.snapshot() {
			if _, ok := f.(*frames.FunctionCallCancelFrame); ok {
				t.Error("a cancel frame was sent for a call that had reported its result")
			}
		}
	})
}
