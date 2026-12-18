package flows

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func wrapDirect(t *testing.T, function any, description string, options ...ToolOptions) *DirectFunctionWrapper {
	t.Helper()
	w, err := NewDirectFunctionWrapper(function, description, options...)
	if err != nil {
		t.Fatalf("NewDirectFunctionWrapper: %v", err)
	}
	return w
}

func myDirectFunction(context.Context, *FlowManager) (string, *NodeConfig, error) {
	return `{"status": "success"}`, nil, nil
}

type directSimpleArgs struct {
	Name   string   `json:"name"`
	Age    int      `json:"age"`
	Height *float64 `json:"height"`
}

func myDirectFunctionSimpleParams(context.Context, *FlowManager, directSimpleArgs) (string, *NodeConfig, error) {
	return "", nil, nil
}

type directComplexArgs struct {
	AddressLines []string          `json:"address_lines"`
	Extra        map[string]string `json:"extra"`
}

func myDirectFunctionComplexParams(context.Context, *FlowManager, directComplexArgs) (string, *NodeConfig, error) {
	return "", nil, nil
}

type directInfo1 struct {
	Name string `json:"name"`
	Age  int    `json:"age"`
}

type directInfo2 struct {
	Name string `json:"name,omitempty"`
	Age  int    `json:"age,omitempty"`
}

type directComplexTypeArgs struct {
	Info1 directInfo1 `json:"info1"`
	Info2 directInfo2 `json:"info2"`
}

func myDirectFunctionComplexTypeParams(
	context.Context, *FlowManager, directComplexTypeArgs,
) (string, *NodeConfig, error) {
	return "", nil, nil
}

type directDefaultedArgs struct {
	Name   string   `json:"name"`
	Age    int      `json:"age"`
	Height *float64 `json:"height,omitempty"`
}

func myDirectFunctionDefaultedParams(context.Context, *FlowManager, directDefaultedArgs) (string, *NodeConfig, error) {
	return "", nil, nil
}

type directDescribedArgs struct {
	Name   string   `json:"name" description:"The name of the person."`
	Age    int      `json:"age" description:"The age of the person."`
	Height *float64 `json:"height" description:"The height of the person in meters. Defaults to None."`
}

func myDirectFunctionDescribed(context.Context, *FlowManager, directDescribedArgs) (string, *NodeConfig, error) {
	return "", nil, nil
}

type directNameArgs struct {
	Name string `json:"name" description:"The name to use."`
}

func myDecoratedFunction(context.Context, *FlowManager, directNameArgs) (string, *NodeConfig, error) {
	return "", nil, nil
}

func TestDirectFunctionNameIsSetFromFunction(t *testing.T) {
	if got := wrapDirect(t, myDirectFunction, "").Name; got != "myDirectFunction" {
		t.Errorf("name = %q, want myDirectFunction", got)
	}
}

func TestDirectFunctionDescriptionIsSetFromFunction(t *testing.T) {
	if got := wrapDirect(t, myDirectFunction, "This is a test function.").Description; got != "This is a test function." {
		t.Errorf("description = %q", got)
	}
	long := "\n\tThis is a test function.\n\nIt does some really cool stuff.\n\nTrust me, you'll want to use it.\n"
	want := "This is a test function.\n\nIt does some really cool stuff.\n\nTrust me, you'll want to use it."
	if got := wrapDirect(t, myDirectFunction, long).Description; got != want {
		t.Errorf("description = %q, want %q", got, want)
	}
}

func TestDirectFunctionPropertiesAreSetFromFunction(t *testing.T) {
	assertJSON(t, wrapDirect(t, myDirectFunction, "").Properties, dict{})
	assertJSON(t, wrapDirect(t, myDirectFunctionSimpleParams, "").Properties, dict{
		"name":   dict{"type": "string"},
		"age":    dict{"type": "integer"},
		"height": dict{"anyOf": []any{dict{"type": "number"}, dict{"type": "null"}}},
	})
	assertJSON(t, wrapDirect(t, myDirectFunctionComplexParams, "").Properties, dict{
		"address_lines": dict{"type": "array", "items": dict{"type": "string"}},
		"extra":         dict{"type": "object", "additionalProperties": dict{"type": "string"}},
	})
	assertJSON(t, wrapDirect(t, myDirectFunctionComplexTypeParams, "").Properties, dict{
		"info1": dict{
			"type":       "object",
			"properties": dict{"name": dict{"type": "string"}, "age": dict{"type": "integer"}},
			"required":   []string{"name", "age"},
		},
		"info2": dict{
			"type":       "object",
			"properties": dict{"name": dict{"type": "string"}, "age": dict{"type": "integer"}},
		},
	})
}

func TestDirectFunctionRequiredIsSetFromFunction(t *testing.T) {
	assertJSON(t, wrapDirect(t, myDirectFunction, "").Required, []string{})
	assertJSON(t, wrapDirect(t, myDirectFunctionDefaultedParams, "").Required, []string{"name", "age"})
}

func TestDirectFunctionPropertyDescriptionsAreSetFromFunction(t *testing.T) {
	w := wrapDirect(t, myDirectFunctionDescribed, "This is a test function.")
	assertEqual(t, w.Description, "This is a test function.")
	assertJSON(t, w.Properties, dict{
		"name": dict{"type": "string", "description": "The name of the person."},
		"age":  dict{"type": "integer", "description": "The age of the person."},
		"height": dict{
			"anyOf":       []any{dict{"type": "number"}, dict{"type": "null"}},
			"description": "The height of the person in meters. Defaults to None.",
		},
	})
}

func myDirectFunctionMissingFlowManager(context.Context) (string, *NodeConfig, error) {
	return "", nil, nil
}

func myDirectFunctionMisplacedFlowManager(context.Context, string, *FlowManager) (string, *NodeConfig, error) {
	return "", nil, nil
}

func myDirectFunctionWrongResults(context.Context, *FlowManager) error { return nil }

func TestDirectFunctionInvalidFunctionsFailValidation(t *testing.T) {
	for _, function := range []any{
		"not a function",
		myDirectFunctionMissingFlowManager,
		myDirectFunctionMisplacedFlowManager,
		myDirectFunctionWrongResults,
	} {
		if _, err := NewDirectFunctionWrapper(function, ""); !errors.Is(err, ErrInvalidFunction) {
			t.Errorf("wrapping %T = %v, want an ErrInvalidFunction", function, err)
		}
	}
}

type directInvokeArgs struct {
	Name string `json:"name"`
	Age  int    `json:"age"`
}

func TestDirectFunctionInvokeCallsFunctionWithArgsAndFlowManager(t *testing.T) {
	var (
		gotFM   *FlowManager
		gotArgs directInvokeArgs
	)
	w := wrapDirect(t, func(_ context.Context, fm *FlowManager, args directInvokeArgs) (string, *NodeConfig, error) {
		gotFM, gotArgs = fm, args
		return `{"status": "success"}`, nil, nil
	}, "")
	fm, _ := newManager(t)
	result, next, err := w.Invoke(context.Background(), json.RawMessage(`{"name": "Alice", "age": 30}`), fm)
	if err != nil || result != `{"status": "success"}` || next != nil {
		t.Errorf("Invoke = %q, %v, %v, want the function's result", result, next, err)
	}
	if gotFM != fm {
		t.Error("the function was not given the manager")
	}
	assertEqual(t, gotArgs, directInvokeArgs{Name: "Alice", Age: 30})
}

type directMode string

const (
	directModeHeat directMode = "heat"
	directModeCool directMode = "cool"
)

func (directMode) Members() []any { return []any{directModeHeat, directModeCool} }

type directModeArgs struct {
	Mode directMode `json:"mode"`
}

func TestDirectFunctionInvokeTurnsEnumValuesIntoMembers(t *testing.T) {
	var got directMode
	w := wrapDirect(t, func(_ context.Context, _ *FlowManager, args directModeArgs) (string, *NodeConfig, error) {
		got = args.Mode
		return "", nil, nil
	}, "")
	fm, _ := newManager(t)
	if _, _, err := w.Invoke(context.Background(), json.RawMessage(`{"mode": "cool"}`), fm); err != nil {
		t.Fatal(err)
	}
	if got != directModeCool {
		t.Errorf("mode = %q, want %q", got, directModeCool)
	}
	if _, _, err := w.Invoke(context.Background(), json.RawMessage(`{"mode": "warm"}`), fm); err == nil {
		t.Error("Invoke took a value outside the enum")
	}
}

func TestDirectFunctionCancelOnInterruptionDefaultsToFalse(t *testing.T) {
	if wrapDirect(t, myDirectFunction, "").CancelOnInterruption {
		t.Error("cancel on interruption should default to false")
	}
}

func TestDirectFunctionCancelOnInterruptionCanBeSetToFalse(t *testing.T) {
	if wrapDirect(t, myDirectFunction, "", ToolOptions{CancelOnInterruption: false}).CancelOnInterruption {
		t.Error("cancel on interruption should be false")
	}
}

func TestDirectFunctionCancelOnInterruptionCanBeExplicitlySetToTrue(t *testing.T) {
	if !wrapDirect(t, myDirectFunction, "", ToolOptions{CancelOnInterruption: true}).CancelOnInterruption {
		t.Error("cancel on interruption should be true")
	}
}

func TestDirectFunctionOptionsPreserveFunctionMetadata(t *testing.T) {
	w := wrapDirect(t, myDecoratedFunction, "This is a decorated function.", ToolOptions{})
	assertEqual(t, w.Name, "myDecoratedFunction")
	assertEqual(t, w.Description, "This is a decorated function.")
	assertJSON(t, w.Properties, dict{"name": dict{"type": "string", "description": "The name to use."}})
	if w.CancelOnInterruption {
		t.Error("cancel on interruption should be false")
	}
}

func TestDirectFunctionTimeoutSecsDefaultsToNil(t *testing.T) {
	if wrapDirect(t, myDirectFunction, "").TimeoutSecs != nil {
		t.Error("timeout should default to nil")
	}
}

func TestDirectFunctionTimeoutSecsCanBeSet(t *testing.T) {
	timeout := 30.0
	w := wrapDirect(t, myDirectFunction, "", ToolOptions{TimeoutSecs: &timeout})
	if w.TimeoutSecs == nil || *w.TimeoutSecs != 30 {
		t.Errorf("timeout = %v, want 30", w.TimeoutSecs)
	}
}

func TestDirectFunctionOptionsPreserveFunctionMetadataWithTimeout(t *testing.T) {
	timeout := 15.5
	w := wrapDirect(t, myDecoratedFunction, "This is a decorated function.", ToolOptions{TimeoutSecs: &timeout})
	assertEqual(t, w.Name, "myDecoratedFunction")
	assertEqual(t, w.Description, "This is a decorated function.")
	assertJSON(t, w.Properties, dict{"name": dict{"type": "string", "description": "The name to use."}})
	if w.CancelOnInterruption || w.TimeoutSecs == nil || *w.TimeoutSecs != 15.5 {
		t.Errorf("options = %v, %v, want false and 15.5", w.CancelOnInterruption, w.TimeoutSecs)
	}
}

func TestDirectFunctionOptionsAliasWarnsButStillAttachesOptions(t *testing.T) {
	warnings := captureWarnings(t)
	timeout := 42.0
	options := DirectFunctionOptions(ToolOptions{CancelOnInterruption: true, TimeoutSecs: &timeout})
	if !strings.Contains(warnings.String(), "DirectFunctionOptions is deprecated") {
		t.Errorf("logged %q, want the deprecation warning", warnings)
	}
	w := wrapDirect(t, myDirectFunction, "", options)
	if !w.CancelOnInterruption || w.TimeoutSecs == nil || *w.TimeoutSecs != 42 {
		t.Errorf("options = %v, %v, want true and 42", w.CancelOnInterruption, w.TimeoutSecs)
	}
}

func TestToolOptionsDoesNotWarn(t *testing.T) {
	warnings := captureWarnings(t)
	timeout := 10.0
	w := wrapDirect(t, myDirectFunction, "", ToolOptions{TimeoutSecs: &timeout})
	if warnings.Len() != 0 {
		t.Errorf("logged %q, want nothing", warnings)
	}
	if w.TimeoutSecs == nil || *w.TimeoutSecs != 10 {
		t.Errorf("timeout = %v, want 10", w.TimeoutSecs)
	}
}

func TestDirectFunctionWrapperAcceptsConsolidatedReturnType(t *testing.T) {
	if _, err := NewDirectFunctionWrapper(myDirectFunction, "Do something and optionally transition."); err != nil {
		t.Errorf("a function returning a result and a next node = %v, want it accepted", err)
	}
}

func assertJSON(t *testing.T, got, want any) {
	t.Helper()
	gotJSON, _ := json.Marshal(got)
	wantJSON, _ := json.Marshal(want)
	if string(gotJSON) != string(wantJSON) {
		t.Errorf("got %s, want %s", gotJSON, wantJSON)
	}
}
