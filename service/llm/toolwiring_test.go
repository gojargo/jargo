package llm_test

import (
	"context"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/service/llm"
)

// The async-tool guidance follows the registry, however a tool got there. A
// tool registered by hand never goes through the advertised tools, and a
// context may advertise none at all; syncing still settles the registry.
func TestAManuallyRegisteredAsyncToolBringsTheGuidance(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := llm.New("FakeLLM", plainGenerator{})
		svc.SetSystemInstruction("BASE")
		if err := svc.RegisterFunction("weather", noop, llm.WithCancelOnInterruption(false)); err != nil {
			t.Fatal(err)
		}
		syncTools(svc)

		if !strings.Contains(svc.SystemInstruction(), frames.AsyncToolInstructions) {
			t.Errorf("SystemInstruction = %q, want the async-tool guidance", svc.SystemInstruction())
		}
	})
}

func TestNoAsyncToolGuidanceWithoutAnAsyncTool(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := llm.New("FakeLLM", plainGenerator{})
		svc.SetSystemInstruction("BASE")
		if err := svc.RegisterFunction("weather", noop); err != nil {
			t.Fatal(err)
		}
		syncTools(svc)

		if got := svc.SystemInstruction(); got != "BASE" {
			t.Errorf("SystemInstruction = %q, want the prompt alone", got)
		}
	})
}

// A cancel tool registers as synchronous, so it never brings the async-tool
// guidance in on its own.
func TestACancelToolAloneBringsNoAsyncToolGuidance(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := llm.New("FakeLLM", plainGenerator{})
		svc.SetSystemInstruction("BASE")
		if err := svc.RegisterFunction("write_report", noop,
			llm.WithCancelOnInterruption(false), llm.WithCancellableByLLM(true)); err != nil {
			t.Fatal(err)
		}
		syncTools(svc)
		svc.UnregisterFunction("write_report")
		syncTools(svc)

		if strings.Contains(svc.SystemInstruction(), frames.AsyncToolInstructions) {
			t.Errorf("SystemInstruction = %q, want no async-tool guidance", svc.SystemInstruction())
		}
	})
}

// The base service registers handlers from the tools a context advertises, and
// not from a frame setting the tools: that frame is the aggregator's concern.
func TestTheBaseDoesNotRegisterHandlersFromASetToolsFrame(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := llm.New("FakeLLM", plainGenerator{})
		task, stop := runLLM(t, svc)
		defer stop()

		task.QueueFrame(frames.NewLLMSetToolsFrame(frames.ToolsSchema{
			Standard: []frames.Tool{sampleTool("from_set_tools", sampleHandler)},
		}))
		convo := frames.NewLLMContext("")
		convo.SetTools([]frames.Tool{sampleTool("from_context", sampleHandler)})
		task.QueueFrame(frames.NewLLMContextFrame(convo))

		if !waitFor(3*time.Second, func() bool { return svc.HasFunction("from_context") }) {
			t.Fatal("the handler a context advertised was never registered")
		}
		if svc.HasFunction("from_set_tools") {
			t.Error("the base registered a handler from a frame setting the tools")
		}
	})
}

// httpStatusError is what a tool's own HTTP client raises when the API it calls
// refuses it.
type httpStatusError struct{ status int }

func (e *httpStatusError) Error() string       { return "the API refused the request" }
func (e *httpStatusError) HTTPStatusCode() int { return e.status }

// A tool handler's own failures say nothing about the LLM service: an API the
// tool called answering 404 or rejecting its credentials leaves the service
// usable, and the failure is reported as the application's.
func TestAToolsHTTPFailureDoesNotWriteOffTheService(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, status := range []int{404, 401} {
			watch, _ := runFailingCall(t, func(context.Context, llm.FunctionCallParams) error {
				return &httpStatusError{status: status}
			})

			watch.mu.Lock()
			if len(watch.errors) != 1 {
				watch.mu.Unlock()
				t.Fatalf("status %d: %d errors reported, want 1", status, len(watch.errors))
			}
			ef := watch.errors[0]
			watch.mu.Unlock()
			if ef.Category != errclass.Application {
				t.Errorf("status %d: category %q, want %q", status, ef.Category, errclass.Application)
			}
			if !strings.Contains(ef.Error, "get_weather") {
				t.Errorf("status %d: error %q does not name the tool", status, ef.Error)
			}
			if src, ok := ef.Source.(interface{ Usable() bool }); !ok || !src.Usable() {
				t.Errorf("status %d: the tool's failure cost the service its usability", status)
			}
		}
	})
}

// A raising handler does not take the runner of sequential calls down with it:
// its call is settled, and the next call runs.
func TestTheSequentialRunnerSurvivesARaisingHandler(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := llm.New("FakeToolLLM", &advertisedToolGen{}, llm.WithSequentialFunctionCalls())
		if err := svc.RegisterFunction("boom", func(context.Context, llm.FunctionCallParams) error {
			return errKaboom
		}); err != nil {
			t.Fatal(err)
		}
		if err := svc.RegisterFunction("fine", func(ctx context.Context, p llm.FunctionCallParams) error {
			return p.Result(ctx, `{"ok":true}`, nil)
		}); err != nil {
			t.Fatal(err)
		}

		run := startCalls(t, svc)
		defer run.stop(t)
		run.call("boom")
		waitForKinds(t, run.watch, []string{"started", "in_progress", "result"})
		run.call("fine")
		got := waitForKinds(t, run.watch, []string{"started", "in_progress", "result", "started", "in_progress", "result"})

		var ids []string
		for _, f := range got {
			if r, ok := f.(*frames.FunctionCallResultFrame); ok {
				ids = append(ids, r.ToolCallID)
			}
		}
		if !slices.Equal(ids, []string{"call_1", "call_2"}) {
			t.Errorf("results for %v, want [call_1 call_2]", ids)
		}
		if last, _ := got[len(got)-1].(*frames.FunctionCallResultFrame); last.Result != `{"ok":true}` {
			t.Errorf("last result = %q", last.Result)
		}
	})
}
