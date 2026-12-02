package frames_test

import (
	"encoding/json"
	"testing"

	"github.com/gojargo/jargo/frames"
)

// TestToolChoiceEncodesAsChatCompletionsDoes checks each shape encodes as the
// tool_choice a chat-completions request carries, and decodes back to itself.
func TestToolChoiceEncodesAsChatCompletionsDoes(t *testing.T) {
	allowed, err := frames.ToolChoiceObject(map[string]any{
		"type":          "allowed_tools",
		"allowed_tools": map[string]any{"mode": "required", "tools": []any{}},
	})
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name   string
		choice frames.ToolChoice
		want   string
	}{
		{"not given", frames.ToolChoice{}, `null`},
		{"auto", frames.ToolChoiceAuto, `"auto"`},
		{"none", frames.ToolChoiceNone, `"none"`},
		{"required", frames.ToolChoiceRequired, `"required"`},
		{
			"function", frames.ToolChoiceFunction("get_weather"),
			`{"function":{"name":"get_weather"},"type":"function"}`,
		},
		{"object", allowed, `{"allowed_tools":{"mode":"required","tools":[]},"type":"allowed_tools"}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := json.Marshal(tc.choice)
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != tc.want {
				t.Errorf("encoded = %s, want %s", got, tc.want)
			}
			var back frames.ToolChoice
			if err := json.Unmarshal(got, &back); err != nil {
				t.Fatal(err)
			}
			if back != tc.choice {
				t.Errorf("decoded = %v, want %v", back, tc.choice)
			}
		})
	}
}

// TestToolChoiceObjectIsComparedByContent checks two objects equal in content
// are equal choices however they were built, so a service can compare a choice
// with ==.
func TestToolChoiceObjectIsComparedByContent(t *testing.T) {
	var decoded frames.ToolChoice
	if err := json.Unmarshal(
		[]byte(`{ "type": "function", "function": { "name": "get_weather" } }`), &decoded); err != nil {
		t.Fatal(err)
	}
	built, err := frames.ToolChoiceObject(map[string]any{
		"function": map[string]any{"name": "get_weather"}, "type": "function",
	})
	if err != nil {
		t.Fatal(err)
	}
	want := frames.ToolChoiceFunction("get_weather")
	if decoded != want || built != want {
		t.Errorf("decoded = %v, built = %v, want both %v", decoded, built, want)
	}
}

// TestToolChoiceFunctionName checks the named function is read from the object
// form only.
func TestToolChoiceFunctionName(t *testing.T) {
	if name, ok := frames.ToolChoiceFunction("get_weather").FunctionName(); !ok || name != "get_weather" {
		t.Errorf("FunctionName() = %q, %v, want get_weather", name, ok)
	}
	custom, err := frames.ToolChoiceObject(map[string]any{
		"type": "custom", "custom": map[string]any{"name": "grammar"},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []frames.ToolChoice{{}, frames.ToolChoiceRequired, custom} {
		if name, ok := c.FunctionName(); ok {
			t.Errorf("%v: FunctionName() = %q, want none", c, name)
		}
	}
}

// TestToolChoiceObjectIsACopy checks a caller cannot change a choice through
// the map it was built from or the one it reads back.
func TestToolChoiceObjectIsACopy(t *testing.T) {
	src := map[string]any{"type": "function", "function": map[string]any{"name": "a"}}
	c, err := frames.ToolChoiceObject(src)
	if err != nil {
		t.Fatal(err)
	}
	src["type"] = "custom"
	c.Object()["type"] = "custom"
	if c != frames.ToolChoiceFunction("a") {
		t.Errorf("choice = %v, want it unchanged", c)
	}
}

// TestToolChoiceRefusesAnotherJSONShape checks only a string or an object is
// read as a tool choice.
func TestToolChoiceRefusesAnotherJSONShape(t *testing.T) {
	var c frames.ToolChoice
	for _, raw := range []string{`1`, `true`, `["auto"]`} {
		if err := json.Unmarshal([]byte(raw), &c); err == nil {
			t.Errorf("%s: decoded as %v, want an error", raw, c)
		}
	}
}

// TestSetToolChoiceFrameNamesATool checks the frame carries a named tool, not
// only a mode.
func TestSetToolChoiceFrameNamesATool(t *testing.T) {
	f := frames.NewLLMSetToolChoiceFrame(frames.ToolChoiceFunction("get_weather"))
	if name, ok := f.ToolChoice.FunctionName(); !ok || name != "get_weather" {
		t.Errorf("ToolChoice = %v, want the named function", f.ToolChoice)
	}
}
