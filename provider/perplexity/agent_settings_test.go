package perplexity

import (
	"context"
	"errors"
	"testing"

	"github.com/gojargo/jargo/service/settings"
)

// update applies delta to svc as a settings frame would, and returns what the
// service reports of it.
func update(t *testing.T, svc *AgentLLMService, delta *AgentSettings) error {
	t.Helper()
	changed, err := settings.Apply(svc.Settings(), delta)
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	return svc.UpdateSettings(context.Background(), changed)
}

func TestUpdateLeavingNeitherModelNorPresetReportsAnError(t *testing.T) {
	svc := NewAgentLLM(AgentConfig{APIKey: "k"})
	delta := &AgentSettings{}
	delta.Model = settings.Cleared[string]()
	if err := update(t, svc, delta); !errors.Is(err, errModelOrPresetRequired) {
		t.Errorf("err = %v, want errModelOrPresetRequired", err)
	}
}

// TestAPresetUpdateLeavesTheModelAlone checks a preset given while the
// pipeline runs keeps the model, and both reach the next request.
func TestAPresetUpdateLeavesTheModelAlone(t *testing.T) {
	srv := newAgentServer(t, []string{completedEvent})
	svc := NewAgentLLM(AgentConfig{APIKey: "k", BaseURL: srv.URL})
	if err := update(t, svc, &AgentSettings{Preset: settings.Set("high"), MaxSteps: settings.Set(3)}); err != nil {
		t.Fatalf("UpdateSettings: %v", err)
	}
	if err := svc.GenerateWithTools(t.Context(), hello(), &calls{}); err != nil {
		t.Fatalf("GenerateWithTools: %v", err)
	}
	body := srv.bodies[0]
	if body["model"] != defaultAgentModel || body["preset"] != "high" || body["max_steps"] != 3.0 {
		t.Errorf("body = %v, want the default model with the high preset and 3 steps", body)
	}
}

// TestClearingTheModelAtRuntimeLeavesItToThePreset checks clearing the model leaves it
// to the preset.
func TestClearingTheModelAtRuntimeLeavesItToThePreset(t *testing.T) {
	srv := newAgentServer(t, []string{completedEvent})
	svc := NewAgentLLM(AgentConfig{APIKey: "k", BaseURL: srv.URL, Preset: "low"})
	delta := &AgentSettings{WebSearch: settings.Set(false)}
	delta.Model = settings.Cleared[string]()
	if err := update(t, svc, delta); err != nil {
		t.Fatalf("UpdateSettings: %v", err)
	}
	if err := svc.GenerateWithTools(t.Context(), hello(), &calls{}); err != nil {
		t.Fatalf("GenerateWithTools: %v", err)
	}
	body := srv.bodies[0]
	if _, ok := body["model"]; ok || body["preset"] != "low" {
		t.Errorf("body = %v, want the preset alone to choose the model", body)
	}
	if types := toolTypes(body); len(types) != 0 {
		t.Errorf("tools = %v, want web search turned off", types)
	}
}
