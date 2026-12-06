package llm

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/frames"
)

// The call options a handler registered from an advertised tool ends up with,
// read off the registry as the extensions see it.

func newRegistryService() *Base {
	return New("FakeLLM", generatorFunc(func(context.Context, *frames.LLMContext, Emit) error { return nil }))
}

func answerNothing(ctx context.Context, p FunctionCallParams) error { return p.Result(ctx, "{}", nil) }

// carryingTool advertises a tool named name that carries a handler of its own.
func carryingTool(name string) frames.Tool {
	return frames.Tool{
		Name: name, Description: "A tool.", Parameters: json.RawMessage(`{"type":"object"}`),
		Handler: FunctionCallHandler(answerNothing),
	}
}

func syncAdvertised(svc *Base, tools ...frames.Tool) {
	svc.SyncToolHandlers(context.Background(), frames.ToolsSchema{Standard: tools})
}

// registered reads the entry for name, failing the test when there is none.
func registered(t *testing.T, svc *Base, name string) FunctionCallRegistryItem {
	t.Helper()
	item, ok := svc.registeredTools().Get(name)
	if !ok {
		t.Fatalf("%q is not registered", name)
	}
	return item
}

// A tool that says nothing about how it runs registers with the defaults any
// registration gets, and is marked as the toolset's.
func TestAnAdvertisedToolRegistersWithTheDefaults(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := newRegistryService()

		syncAdvertised(svc, carryingTool("get_current_weather"), carryingTool("get_restaurant_recommendation"))

		if !svc.HasFunction("get_current_weather") || !svc.HasFunction("get_restaurant_recommendation") {
			t.Fatal("both advertised tools should have had their handlers registered")
		}
		item := registered(t, svc, "get_current_weather")
		if !item.CancelOnInterruption {
			t.Error("CancelOnInterruption = false, want the default true")
		}
		if item.Timeout != 0 {
			t.Errorf("Timeout = %v, want none of its own", item.Timeout)
		}
		if !item.AutoRegistered {
			t.Error("AutoRegistered = false, want the handler marked as the toolset's so it can be pruned")
		}
	})
}

// The call options a tool carries are the ones its handler registers with.
func TestAnAdvertisedToolRegistersWithTheOptionsItCarries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := newRegistryService()
		keep, timeout := false, 60.0
		endCall := carryingTool("end_call")
		endCall.CancelOnInterruption = &keep
		endCall.TimeoutSecs = &timeout

		syncAdvertised(svc, endCall)

		item := registered(t, svc, "end_call")
		if item.CancelOnInterruption {
			t.Error("CancelOnInterruption = true, want the false the tool carries")
		}
		if item.Timeout != 60*time.Second {
			t.Errorf("Timeout = %v, want the 60s the tool carries", item.Timeout)
		}
		if !item.AutoRegistered {
			t.Error("AutoRegistered = false, want the handler marked as the toolset's")
		}
	})
}

// The catch-all was registered by hand, so no toolset prunes it, while the
// handler a toolset stopped advertising goes.
func TestTheCatchAllIsNotPruned(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := newRegistryService()
		if err := svc.RegisterFunction(catchAllFunction, answerNothing); err != nil {
			t.Fatal(err)
		}

		syncAdvertised(svc, carryingTool("end_call"))
		syncAdvertised(svc, carryingTool("get_current_weather"))

		tools := svc.registeredTools()
		if _, ok := tools.Get(catchAllFunction); !ok {
			t.Error("the catch-all was pruned along with the toolset's handlers")
		}
		if _, ok := tools.Get("end_call"); ok {
			t.Error("end_call is no longer advertised, so its handler should have been pruned")
		}
	})
}

// The cancel tools come in the order the tools they cancel were registered.
func TestCancelToolsComeInRegistrationOrder(t *testing.T) {
	svc := New("FakeLLM", generatorFunc(func(context.Context, *frames.LLMContext, Emit) error { return nil }))
	for _, name := range []string{"zeta", "alpha", "mid"} {
		if err := svc.RegisterFunction(name, func(context.Context, FunctionCallParams) error { return nil },
			WithCancelOnInterruption(false), WithCancellableByLLM(true)); err != nil {
			t.Fatal(err)
		}
	}
	var names []string
	for _, tool := range NewAsyncToolExtension().BuiltinTools(svc.registeredTools()) {
		names = append(names, tool.Schema.Name)
	}
	want := []string{CancelToolName("zeta"), CancelToolName("alpha"), CancelToolName("mid")}
	if !slices.Equal(names, want) {
		t.Errorf("cancel tools = %v, want %v", names, want)
	}
}

// getCurrentWeather is a direct function: its tool is described by it.
func getCurrentWeather(ctx context.Context, params FunctionCallParams, _ struct {
	Location string `json:"location"`
},
) error {
	return params.Result(ctx, "sunny", nil)
}

func weatherDirectTool(t *testing.T) frames.Tool {
	t.Helper()
	w, err := NewDirectFunctionWrapper(getCurrentWeather, "Get the weather.")
	if err != nil {
		t.Fatal(err)
	}
	return w.Tool()
}

// An explicit registration is not clobbered by the same function advertised
// as a direct function, and the registration is not reported as redundant.
func TestExplicitRegistrationNotClobbered(t *testing.T) {
	logs := &bytes.Buffer{}
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(previous) })

	svc := New("FakeLLM", generatorFunc(func(context.Context, *frames.LLMContext, Emit) error { return nil }))
	tool := weatherDirectTool(t)
	if err := svc.RegisterFunction(tool.Name, FunctionCallHandler(answerNothing),
		WithCancelOnInterruption(false), WithTimeout(99*time.Second)); err != nil {
		t.Fatal(err)
	}
	syncAdvertised(svc, tool)

	item := registered(t, svc, tool.Name)
	if item.CancelOnInterruption || item.Timeout != 99*time.Second {
		t.Errorf("item = %+v, want the explicit registration's options", item)
	}
	if strings.Contains(logs.String(), "registration is unnecessary") {
		t.Errorf("an advertised direct function reported the registration as redundant: %s", logs)
	}
}

// The same direct function advertised again, wrapped afresh as each context
// does, leaves its registration alone.
func TestDirectFunctionIdempotentAcrossRepeatedContexts(t *testing.T) {
	svc := New("FakeLLM", generatorFunc(func(context.Context, *frames.LLMContext, Emit) error { return nil }))
	tool := weatherDirectTool(t)
	syncAdvertised(svc, tool)
	first := registered(t, svc, tool.Name).Handler

	syncAdvertised(svc, weatherDirectTool(t))
	second := registered(t, svc, tool.Name).Handler
	if !sameHandler(first, second) {
		t.Error("the same direct function advertised again was rebound")
	}
}

// endCall is a direct function the tests give call options to.
func endCall(ctx context.Context, params FunctionCallParams, _ struct {
	Reason string `json:"reason"`
},
) error {
	return params.Result(ctx, `{"status":"ending"}`, nil)
}

// A direct function wrapped with call options registers with them.
func TestAutoRegisterReadsADirectFunctionsOptions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := newRegistryService()
		keep, timeout, cancellable := false, 60.0, true
		w, err := NewDirectFunctionWrapper(endCall, "End the call.", ToolOptions{
			CancelOnInterruption: &keep, TimeoutSecs: &timeout, CancellableByLLM: &cancellable,
		})
		if err != nil {
			t.Fatal(err)
		}

		syncAdvertised(svc, w.Tool())

		item := registered(t, svc, "endCall")
		if item.CancelOnInterruption {
			t.Error("CancelOnInterruption = true, want the false it was wrapped with")
		}
		if item.Timeout != 60*time.Second {
			t.Errorf("Timeout = %v, want the 60s it was wrapped with", item.Timeout)
		}
		if !item.CancellableByLLM {
			t.Error("CancellableByLLM = false, want the true it was wrapped with")
		}
	})
}

// A direct function wrapped without call options registers with the defaults.
func TestADirectFunctionWithoutOptionsRegistersWithTheDefaults(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := newRegistryService()
		syncAdvertised(svc, weatherDirectTool(t))

		item := registered(t, svc, "getCurrentWeather")
		if !item.CancelOnInterruption || item.Timeout != 0 || item.CancellableByLLM {
			t.Errorf("item = %+v, want the defaults", item)
		}
	})
}
