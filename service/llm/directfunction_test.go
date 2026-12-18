package llm_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/gojargo/jargo/service/llm"
)

func wrap(t *testing.T, function any, description string) *llm.DirectFunctionWrapper {
	t.Helper()
	w, err := llm.NewDirectFunctionWrapper(function, description)
	if err != nil {
		t.Fatalf("NewDirectFunctionWrapper: %v", err)
	}
	return w
}

func myFunction(context.Context, llm.FunctionCallParams) error { return nil }

func TestDirectFunctionNameIsSetFromFunction(t *testing.T) {
	if got := wrap(t, myFunction, "").Name; got != "myFunction" {
		t.Errorf("name = %q, want myFunction", got)
	}
}

func TestDirectFunctionDescriptionIsSetFromFunction(t *testing.T) {
	if got := wrap(t, myFunction, "This is a test function.").Description; got != "This is a test function." {
		t.Errorf("description = %q", got)
	}
	long := "\n\tThis is a test function.\n\nIt does some really cool stuff.\n\nTrust me, you'll want to use it.\n"
	want := "This is a test function.\n\nIt does some really cool stuff.\n\nTrust me, you'll want to use it."
	if got := wrap(t, myFunction, long).Description; got != want {
		t.Errorf("description = %q, want %q", got, want)
	}
}

type simpleArgs struct {
	Name   string   `json:"name"`
	Age    int      `json:"age"`
	Height *float64 `json:"height"`
}

func myFunctionSimpleParams(context.Context, llm.FunctionCallParams, simpleArgs) error { return nil }

type complexArgs struct {
	AddressLines []string          `json:"address_lines"`
	Extra        map[string]string `json:"extra"`
}

func myFunctionComplexParams(context.Context, llm.FunctionCallParams, complexArgs) error { return nil }

type myInfo1 struct {
	Name string `json:"name"`
	Age  int    `json:"age"`
}

type myInfo2 struct {
	Name string `json:"name,omitempty"`
	Age  int    `json:"age,omitempty"`
}

type complexTypeArgs struct {
	Info1 myInfo1 `json:"info1"`
	Info2 myInfo2 `json:"info2"`
}

func myFunctionComplexTypeParams(context.Context, llm.FunctionCallParams, complexTypeArgs) error {
	return nil
}

type dict = map[string]any

func TestDirectFunctionPropertiesAreSetFromFunction(t *testing.T) {
	if got := wrap(t, myFunction, "").Properties; !reflect.DeepEqual(got, dict{}) {
		t.Errorf("no params: properties = %v", got)
	}

	assertProperties(t, wrap(t, myFunctionSimpleParams, "").Properties, dict{
		"name":   dict{"type": "string"},
		"age":    dict{"type": "integer"},
		"height": dict{"anyOf": []any{dict{"type": "number"}, dict{"type": "null"}}},
	})

	assertProperties(t, wrap(t, myFunctionComplexParams, "").Properties, dict{
		"address_lines": dict{"type": "array", "items": dict{"type": "string"}},
		"extra":         dict{"type": "object", "additionalProperties": dict{"type": "string"}},
	})

	assertProperties(t, wrap(t, myFunctionComplexTypeParams, "").Properties, dict{
		"info1": dict{
			"type": "object",
			"properties": dict{
				"name": dict{"type": "string"},
				"age":  dict{"type": "integer"},
			},
			"required": []string{"name", "age"},
		},
		"info2": dict{
			"type": "object",
			"properties": dict{
				"name": dict{"type": "string"},
				"age":  dict{"type": "integer"},
			},
		},
	})
}

type anyArgs struct {
	Value    any            `json:"value"`
	Tags     []any          `json:"tags"`
	Metadata map[string]any `json:"metadata"`
}

func myFunctionAnyParams(context.Context, llm.FunctionCallParams, anyArgs) error { return nil }

func TestDirectFunctionAnyParamsAcceptAnyValue(t *testing.T) {
	assertProperties(t, wrap(t, myFunctionAnyParams, "").Properties, dict{
		"value":    dict{},
		"tags":     dict{"type": "array", "items": dict{}},
		"metadata": dict{"type": "object", "additionalProperties": dict{}},
	})
}

type defaultedArgs struct {
	Name   string   `json:"name"`
	Age    int      `json:"age"`
	Height *float64 `json:"height,omitempty"`
}

func myFunctionDefaultedParams(context.Context, llm.FunctionCallParams, defaultedArgs) error {
	return nil
}

type defaultedComplexArgs struct {
	AddressLines []string          `json:"address_lines"`
	Nickname     string            `json:"nickname,omitempty"`
	Extra        map[string]string `json:"extra,omitzero"`
}

func myFunctionDefaultedComplexParams(context.Context, llm.FunctionCallParams, defaultedComplexArgs) error {
	return nil
}

type color string

const (
	colorRed   color = "red"
	colorGreen color = "green"
)

func (color) Members() []any { return []any{colorRed, colorGreen} }

type size int

func (size) Members() []any { return []any{size(1), size(2)} }

type mode string

const (
	modeHeat mode = "heat"
	modeCool mode = "cool"
)

func (mode) Members() []any { return []any{modeHeat, modeCool} }

type fixedValuesArgs struct {
	Answer    string  `json:"answer" enum:"yes,no"`
	Stars     int     `json:"stars" enum:"1,2,3"`
	Mixed     any     `json:"mixed" enum:"any,0"`
	TimeOfDay *string `json:"time_of_day" enum:"morning,evening"`
	Color     color   `json:"color"`
}

func myFunctionFixedValues(context.Context, llm.FunctionCallParams, fixedValuesArgs) error {
	return nil
}

// schemaJSON writes properties the way the tool's schema does.
func schemaJSON(t *testing.T, properties map[string]any) string {
	t.Helper()
	raw, err := json.Marshal(properties)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func TestDirectFunctionLiteralAndEnumParamsListTheirValues(t *testing.T) {
	got := schemaJSON(t, wrap(t, myFunctionFixedValues, "").Properties)
	want := `{"answer":{"enum":["yes","no"],"type":"string"},` +
		`"color":{"enum":["red","green"],"type":"string"},` +
		`"mixed":{"enum":["any",0]},` +
		`"stars":{"enum":[1,2,3],"type":"integer"},` +
		`"time_of_day":{"anyOf":[{"enum":["morning","evening"],"type":"string"},{"type":"null"}]}}`
	if got != want {
		t.Errorf("properties = %s\nwant         %s", got, want)
	}
}

type enumsArgs struct {
	Size  size   `json:"size"`
	Modes []mode `json:"modes"`
	Color color  `json:"color"`
}

func myFunctionEnums(context.Context, llm.FunctionCallParams, enumsArgs) error { return nil }

func TestDirectFunctionEnumsWhoseMembersEqualTheirValuesListTheirValues(t *testing.T) {
	got := schemaJSON(t, wrap(t, myFunctionEnums, "").Properties)
	want := `{"color":{"enum":["red","green"],"type":"string"},` +
		`"modes":{"items":{"enum":["heat","cool"],"type":"string"},"type":"array"},` +
		`"size":{"enum":[1,2],"type":"integer"}}`
	if got != want {
		t.Errorf("properties = %s\nwant         %s", got, want)
	}
}

type modeArgs struct {
	Mode mode `json:"mode"`
}

func myFunctionEnum(context.Context, llm.FunctionCallParams, modeArgs) error { return nil }

func TestDirectFunctionPlainEnumsListTheirValues(t *testing.T) {
	got := schemaJSON(t, wrap(t, myFunctionEnum, "").Properties)
	if want := `{"mode":{"enum":["heat","cool"],"type":"string"}}`; got != want {
		t.Errorf("properties = %s, want %s", got, want)
	}
}

type setting struct {
	Mode    mode `json:"mode"`
	Degrees int  `json:"degrees"`
}

type invokeEnumsArgs struct {
	Mode     mode            `json:"mode"`
	Fallback *mode           `json:"fallback"`
	Modes    []mode          `json:"modes"`
	ByRoom   map[string]mode `json:"by_room"`
	Setting  setting         `json:"setting"`
	Name     string          `json:"name"`
	Absent   mode            `json:"absent,omitempty"`
}

func TestDirectFunctionInvokeTurnsEnumValuesIntoMembers(t *testing.T) {
	var received invokeEnumsArgs
	fn := func(_ context.Context, _ llm.FunctionCallParams, args invokeEnumsArgs) error {
		received = args
		return nil
	}
	err := wrap(t, fn, "").Invoke(t.Context(), json.RawMessage(`{"mode":"heat","fallback":null,`+
		`"modes":["heat","cool"],"by_room":{"kitchen":"cool"},"setting":{"mode":"heat","degrees":20},"name":"heat"}`),
		llm.FunctionCallParams{})
	if err != nil {
		t.Fatal(err)
	}
	want := invokeEnumsArgs{
		Mode: modeHeat, Modes: []mode{modeHeat, modeCool}, ByRoom: map[string]mode{"kitchen": modeCool},
		Setting: setting{Mode: modeHeat, Degrees: 20}, Name: "heat",
	}
	if !reflect.DeepEqual(received, want) {
		t.Errorf("received %+v, want %+v", received, want)
	}
}

func TestDirectFunctionInvokeRefusesAValueOutsideTheEnum(t *testing.T) {
	for _, args := range []string{`{"mode":"warm"}`, `{"mode":"heat","modes":["warm"]}`, `{"setting":{"mode":"warm"}}`} {
		called := false
		fn := func(context.Context, llm.FunctionCallParams, invokeEnumsArgs) error {
			called = true
			return nil
		}
		if err := wrap(t, fn, "").Invoke(t.Context(), json.RawMessage(args), llm.FunctionCallParams{}); err == nil {
			t.Errorf("%s: Invoke took a value outside the enum", args)
		}
		if called {
			t.Errorf("%s: the function ran with a value outside the enum", args)
		}
	}
}

type point struct{ X, Y int }

type shape struct{ point }

func (shape) Members() []any { return []any{point{X: 1}} }

type badLiteralArgs struct {
	Count int `json:"count" enum:"one,two"`
}

type badEnumArgs struct {
	Shape shape `json:"shape"`
}

func TestDirectFunctionLiteralValuesThatJSONCannotHoldAreRefused(t *testing.T) {
	for name, fn := range map[string]any{
		"tag":  func(context.Context, llm.FunctionCallParams, badLiteralArgs) error { return nil },
		"enum": func(context.Context, llm.FunctionCallParams, badEnumArgs) error { return nil },
	} {
		_, err := llm.NewDirectFunctionWrapper(fn, "")
		if !errors.Is(err, llm.ErrInvalidDirectFunction) {
			t.Errorf("%s: err = %v, want an ErrInvalidDirectFunction", name, err)
		}
	}
}

func TestDirectFunctionRequiredIsSetFromFunction(t *testing.T) {
	cases := []struct {
		function any
		want     []string
	}{
		{myFunction, []string{}},
		{myFunctionDefaultedParams, []string{"name", "age"}},
		{myFunctionDefaultedComplexParams, []string{"address_lines"}},
	}
	for _, c := range cases {
		if got := wrap(t, c.function, "").Required; !reflect.DeepEqual(got, c.want) {
			t.Errorf("required = %q, want %q", got, c.want)
		}
	}
}

// Fields the model cannot pass by name are not parameters.
type hiddenArgs struct {
	City    string         `json:"city"`
	Units   string         `json:"units,omitempty"`
	Skipped string         `json:"-"`
	hidden  string         //nolint:unused // the field under test
	Rest    map[string]any `json:"-"`
}

func myFunctionHiddenParams(context.Context, llm.FunctionCallParams, hiddenArgs) error { return nil }

func TestDirectFunctionUnnamableFieldsAreNotToolParameters(t *testing.T) {
	w := wrap(t, myFunctionHiddenParams, "")
	assertProperties(t, w.Properties, dict{"city": dict{"type": "string"}, "units": dict{"type": "string"}})
	if !reflect.DeepEqual(w.Required, []string{"city"}) {
		t.Errorf("required = %q, want [city]", w.Required)
	}
}

type describedArgs struct {
	Name   string   `json:"name" description:"The name of the person."`
	Age    int      `json:"age" description:"The age of the person."`
	Height *float64 `json:"height" description:"The height of the person in meters. Defaults to None."`
}

func myFunctionDescribed(context.Context, llm.FunctionCallParams, describedArgs) error { return nil }

func TestDirectFunctionPropertyDescriptionsAreSetFromFunction(t *testing.T) {
	w := wrap(t, myFunctionDescribed, "This is a test function.")
	if w.Description != "This is a test function." {
		t.Errorf("description = %q", w.Description)
	}
	assertProperties(t, w.Properties, dict{
		"name": dict{"type": "string", "description": "The name of the person."},
		"age":  dict{"type": "integer", "description": "The age of the person."},
		"height": dict{
			"anyOf":       []any{dict{"type": "number"}, dict{"type": "null"}},
			"description": "The height of the person in meters. Defaults to None.",
		},
	})
}

func myFunctionNotAFunction() {}

func myFunctionMissingParams(context.Context) error { return nil }

func myFunctionMisplacedParams(context.Context, string, llm.FunctionCallParams) error { return nil }

func myFunctionLooseArgs(context.Context, llm.FunctionCallParams, string, int) error { return nil }

func myFunctionNoError(context.Context, llm.FunctionCallParams) {}

func TestDirectFunctionInvalidFunctionsFailValidation(t *testing.T) {
	cases := []struct {
		function any
		want     string
	}{
		{"not a function", "must be a function"},
		{myFunctionMissingParams, "must have at least one parameter (params)"},
		{myFunctionMisplacedParams, "first parameter must be the params"},
		{myFunctionLooseArgs, "must take its arguments as one struct"},
		{myFunctionNoError, "must return an error"},
		{myFunctionNotAFunction, "must have at least one parameter"},
	}
	for _, c := range cases {
		_, err := llm.NewDirectFunctionWrapper(c.function, "")
		if !errors.Is(err, llm.ErrInvalidDirectFunction) || !strings.Contains(err.Error(), c.want) {
			t.Errorf("wrapping %T = %v, want an ErrInvalidDirectFunction saying %q", c.function, err, c.want)
		}
	}
}

type invokeArgs struct {
	Name string `json:"name"`
	Age  int    `json:"age"`
}

func TestDirectFunctionInvokeCallsFunctionWithArgsAndParamsObject(t *testing.T) {
	var (
		gotParams llm.FunctionCallParams
		gotArgs   invokeArgs
	)
	w := wrap(t, func(_ context.Context, params llm.FunctionCallParams, args invokeArgs) error {
		gotParams, gotArgs = params, args
		return nil
	}, "")
	params := llm.FunctionCallParams{FunctionName: "my_function", ToolCallID: "call-1"}
	if err := w.Invoke(context.Background(), json.RawMessage(`{"name": "Alice", "age": 30}`), params); err != nil {
		t.Fatalf("Invoke: %v", err)
	}
	if gotParams.ToolCallID != "call-1" || gotParams.FunctionName != "my_function" {
		t.Errorf("params = %+v, want the call's", gotParams)
	}
	if gotArgs != (invokeArgs{Name: "Alice", Age: 30}) {
		t.Errorf("args = %+v, want Alice, 30", gotArgs)
	}
}

func assertProperties(t *testing.T, got, want dict) {
	t.Helper()
	gotJSON, _ := json.Marshal(got)
	wantJSON, _ := json.Marshal(want)
	if string(gotJSON) != string(wantJSON) {
		t.Errorf("properties = %s, want %s", gotJSON, wantJSON)
	}
}
