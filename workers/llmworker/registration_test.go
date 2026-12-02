package llmworker_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gojargo/jargo/bus"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/registry"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/workers"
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

// captureWarnings collects what is logged at warning level or above while the
// test runs.
func captureWarnings(t *testing.T) *syncBuffer {
	t.Helper()
	buf := &syncBuffer{}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return buf
}

// syncBuffer is a buffer the log can be written to from any goroutine.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// runOnService stands up a running worker whose tools are registered on svc,
// with a sink at the end of its pipeline that records what reaches it.
func runOnService(t *testing.T, svc *llm.Base, tools []frames.Tool) (*llmworker.Worker, *sink) {
	t.Helper()
	ctx := t.Context()
	sk := newSink()
	off, on := false, true
	w := llmworker.New(llmworker.Config{
		Name:     "llm-worker",
		LLM:      svc,
		Pipeline: pipeline.New(sk),
		Tools:    tools,
		Active:   &on,
		WorkerConfig: pipeline.WorkerConfig{
			EnableRTVI:         &off,
			EnableTurnTracking: &off,
			IdleTimeout:        -1,
		},
	})
	msgBus := bus.NewAsyncQueueBus()
	if err := msgBus.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(msgBus.Stop)
	w.Attach(ctx, registry.New("test-runner"), msgBus.Bus, nil)

	runDone := make(chan error, 1)
	go func() { runDone <- w.Run(ctx, workers.Params{}) }()
	t.Cleanup(func() {
		w.StopWhenDone()
		select {
		case <-runDone:
		case <-time.After(5 * time.Second):
			t.Error("the worker did not finish")
		}
	})
	return w, sk
}

// TestAWorkersOwnToolsSyncWithoutARedundancyWarning checks the tools a worker
// registers and then advertises are taken by the service as the registrations
// they are: syncing the toolset the worker advertised warns about nothing, and
// leaves the worker's own handler in place.
func TestAWorkersOwnToolsSyncWithoutARedundancyWarning(t *testing.T) {
	logs := captureWarnings(t)
	svc := llm.New("FakeLLM", silentGen{})
	w, sk := runOnService(t, svc, []frames.Tool{{
		Name:       "lookup_order",
		Parameters: json.RawMessage(`{"type":"object"}`),
		Handler:    llm.FunctionCallHandler(func(context.Context, llm.FunctionCallParams) error { return nil }),
	}})

	w.OnActivated(t.Context(), nil)
	if !waitFor(3*time.Second, sk.sawTools) {
		t.Fatal("the worker never advertised its tools")
	}
	advertised := sk.toolset()
	if len(advertised.Standard) != 1 || advertised.Standard[0].Name != "lookup_order" {
		t.Fatalf("advertised %+v, want the worker's tool", advertised.Standard)
	}

	spy := &registrySpy{}
	if err := svc.AddExtension(spy); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		svc.SyncToolHandlers(t.Context(), advertised)
	}
	if strings.Contains(logs.String(), "lookup_order") {
		t.Errorf("syncing the worker's own tools warned:\n%s", logs)
	}
	if item, ok := spy.seen["lookup_order"]; !ok || item.AutoRegistered {
		t.Errorf("registry entry = %+v (present %v), want the worker's own registration", item, ok)
	}
}
