package deepseek

import (
	"testing"

	"github.com/gojargo/jargo/service/settings"
)

// TestThinkingIsASetting checks the thinking mode can be changed while the
// pipeline runs, from plain data as well, and that the request follows it.
func TestThinkingIsASetting(t *testing.T) {
	live := newLLMSettings(LLMConfig{})
	body := map[string]any{}
	live.editRequest(body)
	if body["thinking"] != (ThinkingConfig{Type: "disabled"}) {
		t.Errorf("thinking = %v, want disabled by default", body["thinking"])
	}

	delta := &LLMSettings{}
	if err := settings.FromMap(delta, map[string]any{"thinking": map[string]any{"type": "enabled"}}); err != nil {
		t.Fatalf("FromMap: %v", err)
	}
	if _, err := settings.Apply(live, delta); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	body = map[string]any{}
	live.editRequest(body)
	if body["thinking"] != (ThinkingConfig{Type: "enabled"}) {
		t.Errorf("thinking = %v, want the update", body["thinking"])
	}

	if _, err := settings.Apply(live, &LLMSettings{Thinking: settings.Cleared[ThinkingConfig]()}); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	body = map[string]any{}
	live.editRequest(body)
	if v, ok := body["thinking"]; ok {
		t.Errorf("thinking = %v, want it left out once cleared", v)
	}
}
