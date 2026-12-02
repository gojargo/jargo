package llmworker_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/workers/llmworker"
)

// silentGen is a model that says nothing. These tests only need the service's
// tool registry, not anything it generates.
type silentGen struct{}

func (silentGen) Generate(context.Context, *frames.LLMContext, llm.Emit) error { return nil }

// registrySpy is an extension that keeps the registry it is shown, which is how
// the service lets anything outside it see the options a handler was
// registered with.
type registrySpy struct {
	llm.BaseExtension
	seen map[string]llm.FunctionCallRegistryItem
}

func (s *registrySpy) BuiltinTools(registered map[string]llm.FunctionCallRegistryItem) []llm.ExtensionTool {
	s.seen = registered
	return nil
}

// closer is a resource a tool works through, released when the service is.
type closer struct{}

func (*closer) CloseTools(context.Context) error { return nil }

// registryOf syncs the service's tools and returns what its registry holds.
func registryOf(t *testing.T, svc *llm.Base) map[string]llm.FunctionCallRegistryItem {
	t.Helper()
	spy := &registrySpy{}
	if err := svc.AddExtension(spy); err != nil {
		t.Fatal(err)
	}
	svc.SyncToolHandlers(t.Context(), frames.ToolsSchema{})
	return spy.seen
}

// TestAToolsCallOptionsReachTheRegistration checks the worker registers each of
// its tools with every call option the tool carries, so a tool given to a worker
// runs the way it would anywhere else: canceled or not on interruption, bounded
// by its own timeout, cancellable by the model, and with the resource it works
// through released at teardown.
func TestAToolsCallOptionsReachTheRegistration(t *testing.T) {
	svc := llm.New("FakeLLM", silentGen{})
	off, on, timeout := false, true, 30.0
	llmworker.New(llmworker.Config{
		LLM: svc,
		Tools: []frames.Tool{{
			Name:                 "long_task",
			Parameters:           json.RawMessage(`{"type":"object"}`),
			Handler:              llm.FunctionCallHandler(func(context.Context, llm.FunctionCallParams) error { return nil }),
			CancelOnInterruption: &off,
			TimeoutSecs:          &timeout,
			CancellableByLLM:     &on,
			Cleanup:              &closer{},
		}},
	})

	item, ok := registryOf(t, svc)["long_task"]
	if !ok {
		t.Fatal("the tool was not registered")
	}
	if item.CancelOnInterruption {
		t.Error("CancelOnInterruption = true, want the tool's false")
	}
	if item.Timeout != 30*time.Second {
		t.Errorf("Timeout = %v, want the tool's 30s", item.Timeout)
	}
	if !item.CancellableByLLM {
		t.Error("CancellableByLLM = false, want the tool's true")
	}
	if n := svc.ToolCleanupCount(); n != 1 {
		t.Errorf("%d resources to release at teardown, want the tool's one", n)
	}
}
