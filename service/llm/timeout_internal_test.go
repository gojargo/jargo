package llm

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
)

// The handler can finish while its deadline is being processed. Its task is gone
// by the time the cancellation lands, but the deadline has settled the call and
// rejected its result, so the pipeline is still told the call is over, inference
// is asked for, and the application hears of it.
func TestATimeoutSettlesACallWithNoTaskLeftToCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := New("FakeLLM", generatorFunc(func(context.Context, *frames.LLMContext, Emit) error { return nil }))
		if err := svc.RegisterFunction("quick", func(context.Context, FunctionCallParams) error { return nil }); err != nil {
			t.Fatal(err)
		}

		var (
			mu     sync.Mutex
			pushed []frames.Frame
		)
		event.On(svc.Events(), processor.EventBeforePushFrame, func(_ context.Context, f frames.Frame) {
			if _, ok := f.(*frames.FunctionCallCancelFrame); !ok {
				return
			}
			mu.Lock()
			defer mu.Unlock()
			if sibling, ok := f.Base().BroadcastSiblingID(); ok {
				for _, p := range pushed {
					if p.ID() == sibling {
						return
					}
				}
			}
			pushed = append(pushed, f)
		})
		canceled := make(chan []frames.FunctionCallFromLLM, 1)
		svc.OnFunctionCallsCanceled(func(_ context.Context, calls []frames.FunctionCallFromLLM) { canceled <- calls })

		item, ok := svc.lookupFunction("quick")
		if !ok {
			t.Fatal("quick is not registered")
		}
		call := &functionCall{
			item: item, name: "quick", toolCallID: "call_1", convo: frames.NewLLMContext(""),
			inProgressSent: true,
		}

		// No task is tracked for the call, exactly as when the handler beat the
		// deadline to the finish.
		svc.callsMu.Lock()
		tracked := len(svc.calls)
		svc.callsMu.Unlock()
		if tracked != 0 {
			t.Fatalf("%d calls tracked, want none", tracked)
		}
		svc.timeoutFunctionCall(t.Context(), call)
		// Fired from outside any session, the event runs on the registry's own
		// loop, which cleaning the registry up closes.
		defer svc.Events().Cleanup(context.Background())

		select {
		case calls := <-canceled:
			if len(calls) != 1 || calls[0].ToolCallID != "call_1" {
				t.Errorf("canceled calls = %+v, want call_1", calls)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("the application was never told the call was canceled")
		}
		mu.Lock()
		defer mu.Unlock()
		if len(pushed) != 1 {
			t.Fatalf("cancel frames = %d, want 1", len(pushed))
		}
		if cancel, _ := pushed[0].(*frames.FunctionCallCancelFrame); !cancel.RunLLM {
			t.Error("the deadline did not ask for inference")
		}
	})
}

// TestACallCanceledBeforeItStartsStillSendsItsInProgressFrame checks a call
// canceled before its handler runs is announced as in progress ahead of its
// cancel: the aggregator settles a cancel against the call's in-progress frame.
func TestACallCanceledBeforeItStartsStillSendsItsInProgressFrame(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := New("FakeLLM", generatorFunc(func(context.Context, *frames.LLMContext, Emit) error { return nil }))
		ran := make(chan struct{}, 1)
		if err := svc.RegisterFunction("tool", func(context.Context, FunctionCallParams) error {
			ran <- struct{}{}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		var (
			mu     sync.Mutex
			pushed []frames.Frame
		)
		event.On(svc.Events(), processor.EventBeforePushFrame, func(_ context.Context, f frames.Frame) {
			mu.Lock()
			defer mu.Unlock()
			if sibling, ok := f.Base().BroadcastSiblingID(); ok {
				for _, p := range pushed {
					if p.ID() == sibling {
						return
					}
				}
			}
			pushed = append(pushed, f)
		})
		defer svc.Events().Cleanup(context.Background())
		// The lifetime calls run under, which setting the service up opens.
		svc.callsCtx, svc.callsCancel = context.WithCancel(t.Context())
		defer svc.callsCancel()

		launch, err := svc.announceFunctionCalls(t.Context(), []frames.FunctionCallFromLLM{
			{FunctionName: "tool", ToolCallID: "call_1", Context: frames.NewLLMContext("")},
		})
		if err != nil {
			t.Fatal(err)
		}
		// Canceled before the call's task gets its first step.
		svc.CancelFunctionCalls(t.Context(), "test")
		launch()
		time.Sleep(time.Second)

		select {
		case <-ran:
			t.Error("the handler ran, want a canceled call never to start")
		default:
		}
		mu.Lock()
		defer mu.Unlock()
		kinds := make([]string, 0, len(pushed))
		for _, f := range pushed {
			kinds = append(kinds, frameKind(f))
		}
		want := []string{"FunctionCallsStartedFrame", "FunctionCallInProgressFrame", "FunctionCallCancelFrame"}
		if len(pushed) != len(want) {
			t.Fatalf("frames = %v, want %v", kinds, want)
		}
		for i, f := range pushed {
			if got := frameKind(f); got != want[i] {
				t.Errorf("frame %d = %s, want %s", i, got, want[i])
			}
		}
	})
}

// frameKind names a frame's type.
func frameKind(f frames.Frame) string {
	switch f.(type) {
	case *frames.FunctionCallsStartedFrame:
		return "FunctionCallsStartedFrame"
	case *frames.FunctionCallInProgressFrame:
		return "FunctionCallInProgressFrame"
	case *frames.FunctionCallCancelFrame:
		return "FunctionCallCancelFrame"
	}
	return f.Name()
}
