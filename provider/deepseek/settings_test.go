package deepseek

import (
	"testing"

	"github.com/gojargo/jargo/service/settings"
)

// TestSafetyCheckIsASetting checks no safety check is sent by default, and one
// can be asked for while the pipeline runs, from plain data as well.
func TestSafetyCheckIsASetting(t *testing.T) {
	live := newLLMSettings(LLMConfig{})
	body := map[string]any{}
	live.editRequest(body)
	if v, ok := body["safety_check"]; ok {
		t.Errorf("safety_check = %v, want none by default", v)
	}

	delta := &LLMSettings{}
	if err := settings.FromMap(delta, map[string]any{"safety_check": map[string]any{"level": "high"}}); err != nil {
		t.Fatalf("FromMap: %v", err)
	}
	if _, err := settings.Apply(live, delta); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	body = map[string]any{}
	live.editRequest(body)
	if body["safety_check"] != (SafetyCheckConfig{Level: "high"}) {
		t.Errorf("safety_check = %v, want the update", body["safety_check"])
	}

	configured := newLLMSettings(LLMConfig{SafetyCheck: &SafetyCheckConfig{Level: "low"}})
	body = map[string]any{}
	configured.editRequest(body)
	if body["safety_check"] != (SafetyCheckConfig{Level: "low"}) {
		t.Errorf("safety_check = %v, want the configured one", body["safety_check"])
	}
}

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
