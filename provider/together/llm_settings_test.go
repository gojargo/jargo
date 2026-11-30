package together

import (
	"reflect"
	"testing"

	"github.com/gojargo/jargo/service/settings"
)

// TestReasoningControlsAreSettings checks the reasoning controls can be changed
// while the pipeline runs, from plain data as well, and that the request
// follows them.
func TestReasoningControlsAreSettings(t *testing.T) {
	live := newLLMSettings(LLMConfig{ReasoningEffort: "low"})
	delta := &LLMSettings{}
	values := map[string]any{"reasoning": map[string]any{"enabled": false}, "reasoning_effort": "max"}
	if err := settings.FromMap(delta, values); err != nil {
		t.Fatalf("FromMap: %v", err)
	}
	if _, err := settings.Apply(live, delta); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	body := map[string]any{}
	live.editRequest(body)
	if !reflect.DeepEqual(body["reasoning"], map[string]any{"enabled": false}) || body["reasoning_effort"] != "max" {
		t.Errorf("body = %v, want the updated reasoning controls", body)
	}
}
