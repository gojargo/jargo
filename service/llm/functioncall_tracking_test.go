package llm_test

import (
	"context"
	"encoding/json"
	"runtime"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/tasks"
)

// TestInterruptionCancelsACallDispatchedJustBefore checks a call is tracked from
// the moment it is dispatched, not from the moment its goroutine runs. An
// interruption handled right after the calls were started must cancel it, or
// its result would ask for inference on a turn the user abandoned.
func TestInterruptionCancelsACallDispatchedJustBefore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// One processor keeps the call's goroutine from running before the
		// interruption is handled, which is the window being checked.
		defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))

		svc := llm.New("FakeToolLLM", cancelOnInterruptionGen{})
		ran := make(chan struct{}, 1)
		if err := svc.RegisterFunction("get_weather", func(ctx context.Context, p llm.FunctionCallParams) error {
			ran <- struct{}{}
			tasks.Await(func() { <-ctx.Done() })
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		canceled := make(chan []frames.FunctionCallFromLLM, 1)
		svc.OnFunctionCallsCanceled(func(_ context.Context, calls []frames.FunctionCallFromLLM) { canceled <- calls })

		ctx := context.Background()
		if err := svc.Setup(ctx, processor.Setup{}); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = svc.Cleanup(ctx) }()

		convo := frames.NewLLMContext("")
		if err := svc.RunFunctionCalls(ctx, []frames.FunctionCallFromLLM{
			{FunctionName: "get_weather", ToolCallID: "call_1", Arguments: json.RawMessage(`{}`), Context: convo},
		}); err != nil {
			t.Fatal(err)
		}
		if err := svc.ProcessFrame(ctx, frames.NewInterruptionFrame(), processor.Downstream); err != nil {
			t.Fatal(err)
		}

		select {
		case calls := <-canceled:
			if len(calls) != 1 || calls[0].ToolCallID != "call_1" {
				t.Fatalf("canceled calls = %+v, want call_1", calls)
			}
		case <-time.After(time.Second):
			t.Fatal("the interruption did not cancel the call dispatched just before it")
		}
		select {
		case <-ran:
			t.Fatal("a call canceled before it started still ran its handler")
		case <-time.After(100 * time.Millisecond):
		}
	})
}

// TestFunctionUnregisteredBetweenQueueAndExecute checks the handler of a call is
// looked up again when the call starts. A function unregistered after the call
// was queued does not run; the call is answered as a missing function instead,
// so it still ends with an ordinary result.
func TestFunctionUnregisteredBetweenQueueAndExecute(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := llm.New("FakeToolLLM", cancelOnInterruptionGen{}, llm.WithSequentialFunctionCalls())
		ran := make(chan string, 2)
		if err := svc.RegisterFunction("swap", func(ctx context.Context, p llm.FunctionCallParams) error {
			// A tool set swapped by an earlier call of the same response.
			svc.UnregisterFunction("doomed_tool")
			ran <- "swap"
			return p.Result(ctx, "ok", nil)
		}); err != nil {
			t.Fatal(err)
		}
		if err := svc.RegisterFunction("doomed_tool", func(ctx context.Context, p llm.FunctionCallParams) error {
			ran <- "doomed_tool"
			return p.Result(ctx, "should not be called", nil)
		}); err != nil {
			t.Fatal(err)
		}

		watch := watchCallFrames(svc)
		ctx := context.Background()
		if err := svc.Setup(ctx, processor.Setup{}); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = svc.Cleanup(ctx) }()
		// The runner of sequential calls starts with the pipeline.
		if err := svc.ProcessFrame(ctx, frames.NewStartFrame(), processor.Downstream); err != nil {
			t.Fatal(err)
		}

		convo := frames.NewLLMContext("")
		if err := svc.RunFunctionCalls(ctx, []frames.FunctionCallFromLLM{
			{FunctionName: "swap", ToolCallID: "call_1", Arguments: json.RawMessage(`{}`), Context: convo},
			{FunctionName: "doomed_tool", ToolCallID: "call_2", Arguments: json.RawMessage(`{}`), Context: convo},
		}); err != nil {
			t.Fatal(err)
		}
		if got := <-ran; got != "swap" {
			t.Fatalf("first handler = %s, want swap", got)
		}
		select {
		case got := <-ran:
			t.Fatalf("handler unregistered before its call started still ran: %s", got)
		case <-time.After(200 * time.Millisecond):
		}

		// The doomed call still ends: announced, shown in progress, and answered
		// as missing.
		var doomed []string
		var result string
		for _, f := range watch.snapshot() {
			switch fr := f.(type) {
			case *frames.FunctionCallsStartedFrame:
				if slices.ContainsFunc(fr.FunctionCalls, func(c frames.FunctionCallFromLLM) bool {
					return c.ToolCallID == "call_2"
				}) {
					doomed = append(doomed, "started")
				}
			case *frames.FunctionCallInProgressFrame:
				if fr.ToolCallID == "call_2" {
					doomed = append(doomed, "in_progress")
				}
			case *frames.FunctionCallResultFrame:
				if fr.ToolCallID == "call_2" {
					doomed = append(doomed, "result")
					result = fr.Result
				}
			}
		}
		if want := []string{"started", "in_progress", "result"}; !slices.Equal(doomed, want) {
			t.Errorf("frames for the doomed call = %v, want %v", doomed, want)
		}
		if want := missingFunctionResult("doomed_tool"); result != want {
			t.Errorf("result = %q, want %q", result, want)
		}
	})
}

// TestACallCanceledByTeardownIsSettled checks a call canceled outside the
// timeout and interruption paths, here by the service being cleaned up, is
// settled once its handler stops: a result reported afterwards through a kept
// callback is rejected rather than broadcast.
func TestACallCanceledByTeardownIsSettled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := captureServiceLogs(t)
		svc := llm.New("FakeToolLLM", cancelOnInterruptionGen{})
		kept := make(chan llm.FunctionCallParams, 1)
		stopped := make(chan struct{})
		if err := svc.RegisterFunction("get_weather", func(ctx context.Context, p llm.FunctionCallParams) error {
			kept <- p
			tasks.Await(func() { <-ctx.Done() })
			close(stopped)
			return ctx.Err()
		}); err != nil {
			t.Fatal(err)
		}

		ctx := context.Background()
		if err := svc.Setup(ctx, processor.Setup{}); err != nil {
			t.Fatal(err)
		}
		if err := svc.RunFunctionCalls(ctx, []frames.FunctionCallFromLLM{
			{
				FunctionName: "get_weather", ToolCallID: "call_1", Arguments: json.RawMessage(`{}`),
				Context: frames.NewLLMContext(""),
			},
		}); err != nil {
			t.Fatal(err)
		}
		p := <-kept
		if err := svc.Cleanup(ctx); err != nil {
			t.Fatal(err)
		}
		<-stopped
		synctest.Wait()

		_ = p.Result(ctx, "too late", nil)
		if got := logs.lines("WARN", "already finished", "call_1"); len(got) != 1 {
			t.Errorf("warnings about the late result = %q, want one: the call was not settled", got)
		}
	})
}

// TestCallsInFlightAreKeptInTheOrderTheyStarted checks the calls in flight are
// listed and canceled in the order they started, and that two calls sharing a
// tool_call_id are both tracked.
func TestCallsInFlightAreKeptInTheOrderTheyStarted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := llm.New("FakeToolLLM", cancelOnInterruptionGen{})
		if err := svc.RegisterFunction("wait", func(ctx context.Context, _ llm.FunctionCallParams) error {
			tasks.Await(func() { <-ctx.Done() })
			return ctx.Err()
		}); err != nil {
			t.Fatal(err)
		}
		canceled := make(chan []frames.FunctionCallFromLLM, 1)
		svc.OnFunctionCallsCanceled(func(_ context.Context, calls []frames.FunctionCallFromLLM) { canceled <- calls })

		ctx := context.Background()
		if err := svc.Setup(ctx, processor.Setup{}); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = svc.Cleanup(ctx) }()
		convo := frames.NewLLMContext("")
		for _, id := range []string{"call_b", "call_a", "call_a"} {
			if err := svc.RunFunctionCalls(ctx, []frames.FunctionCallFromLLM{
				{FunctionName: "wait", ToolCallID: id, Arguments: json.RawMessage(`{}`), Context: convo},
			}); err != nil {
				t.Fatal(err)
			}
		}
		synctest.Wait()

		var running []string
		for _, c := range svc.RunningFunctionCalls() {
			running = append(running, c.ToolCallID)
		}
		if want := []string{"call_b", "call_a", "call_a"}; !slices.Equal(running, want) {
			t.Errorf("running = %v, want %v", running, want)
		}
		if err := svc.ProcessFrame(ctx, frames.NewInterruptionFrame(), processor.Downstream); err != nil {
			t.Fatal(err)
		}
		var ids []string
		for _, c := range <-canceled {
			ids = append(ids, c.ToolCallID)
		}
		if want := []string{"call_b", "call_a", "call_a"}; !slices.Equal(ids, want) {
			t.Errorf("canceled = %v, want %v", ids, want)
		}
	})
}

// TestACallAnsweredWhileAnotherIsCanceledKeepsItsResult checks the calls an
// interruption cancels are settled one at a time. Canceling the first waits for
// its handler to clean up; the second reports its result meanwhile, so it is
// over by the time its turn comes and is not canceled.
func TestACallAnsweredWhileAnotherIsCanceledKeepsItsResult(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := llm.New("FakeToolLLM", cancelOnInterruptionGen{})
		// Two calls of one function, which an interruption cancels together.
		if err := svc.RegisterFunction("get_weather", func(ctx context.Context, p llm.FunctionCallParams) error {
			if p.ToolCallID == "call_1" {
				err := tasks.Sleep(ctx, 10*time.Second)
				_ = tasks.Sleep(context.WithoutCancel(ctx), 500*time.Millisecond)
				return err
			}
			if err := tasks.Sleep(ctx, 300*time.Millisecond); err != nil {
				return err
			}
			return p.Result(ctx, `{"answer":42}`, nil)
		}); err != nil {
			t.Fatal(err)
		}
		var canceled []string
		svc.OnFunctionCallsCanceled(func(_ context.Context, calls []frames.FunctionCallFromLLM) {
			for _, c := range calls {
				canceled = append(canceled, c.ToolCallID)
			}
		})

		ctx := context.Background()
		if err := svc.Setup(ctx, processor.Setup{}); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = svc.Cleanup(ctx) }()

		convo := frames.NewLLMContext("")
		if err := svc.RunFunctionCalls(ctx, []frames.FunctionCallFromLLM{
			{FunctionName: "get_weather", ToolCallID: "call_1", Arguments: json.RawMessage(`{}`), Context: convo},
			{FunctionName: "get_weather", ToolCallID: "call_2", Arguments: json.RawMessage(`{}`), Context: convo},
		}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(100 * time.Millisecond)
		if err := svc.ProcessFrame(ctx, frames.NewInterruptionFrame(), processor.Downstream); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()

		if !slices.Equal(canceled, []string{"call_1"}) {
			t.Errorf("canceled %q, want call_1 alone: call_2 reported its result meanwhile", canceled)
		}
		if running := svc.RunningFunctionCalls(); len(running) != 0 {
			t.Errorf("%d calls still in flight, want none", len(running))
		}
	})
}
