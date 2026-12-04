package anthropic

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/service/settings"
)

// TestSettingsUpdateReachesTheNextRequest checks a settings update changes what
// the next request asks for: the model, the token bound, the sampling
// controls, thinking, the effort and a field the service does not model, and
// that a cleared control is omitted again.
func TestSettingsUpdateReachesTheNextRequest(t *testing.T) {
	var body map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body = nil
		_ = json.NewDecoder(r.Body).Decode(&body)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"))
	}))
	defer srv.Close()

	temp := 0.3
	svc := NewLLM(Config{APIKey: "k", BaseURL: srv.URL, Model: "claude-sonnet-4-5", Temperature: &temp})
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("hi")
	generate := func() {
		t.Helper()
		if err := svc.Generate(t.Context(), convo, func(string) error { return nil }); err != nil {
			t.Fatalf("Generate: %v", err)
		}
	}
	update := func(f *frames.LLMUpdateSettingsFrame) {
		t.Helper()
		if err := svc.Base.ProcessFrame(context.Background(), f, processor.Downstream); err != nil {
			t.Fatalf("update: %v", err)
		}
	}

	generate()
	if body["model"] != "claude-sonnet-4-5" || body["temperature"] != 0.3 {
		t.Fatalf("first request = %v, want the configured model and temperature", body)
	}

	delta := &LLMSettings{}
	delta.Model = settings.Set("claude-opus-4-1")
	delta.MaxTokens = settings.Set(300)
	delta.Temperature = settings.Cleared[float64]()
	delta.TopK = settings.Set(20)
	delta.Thinking = settings.Set(ThinkingConfig{Type: "enabled", BudgetTokens: 2048})
	delta.Effort = settings.Set("low")
	update(frames.NewLLMUpdateSettingsFrame(delta))
	plain := frames.NewLLMUpdateSettingsFrame(nil)
	plain.Settings = map[string]any{"metadata": map[string]any{"user_id": "u1"}}
	update(plain)

	generate()
	if body["model"] != "claude-opus-4-1" || body["max_tokens"] != float64(300) || body["top_k"] != float64(20) {
		t.Errorf("request = %v, want the updated model, max_tokens and top_k", body)
	}
	if _, ok := body["temperature"]; ok {
		t.Errorf("temperature = %v, want it omitted once cleared", body["temperature"])
	}
	if th, _ := body["thinking"].(map[string]any); th["type"] != "enabled" || th["budget_tokens"] != float64(2048) {
		t.Errorf("thinking = %v, want the updated configuration", body["thinking"])
	}
	if oc, _ := body["output_config"].(map[string]any); oc["effort"] != "low" {
		t.Errorf("output_config = %v, want the updated effort", body["output_config"])
	}
	if md, _ := body["metadata"].(map[string]any); md["user_id"] != "u1" {
		t.Errorf("metadata = %v, want the unmodeled field set on the request", body["metadata"])
	}
	if got := svc.Model(); got != "claude-opus-4-1" {
		t.Errorf("Model() = %q, want the updated model", got)
	}
}

// TestExtraWinsOverASamplingSettingKeyByKey checks a sampling control set in
// Extra overrides the configured one, as Extra overrides every other request
// field, while the controls it leaves out are still sent.
func TestExtraWinsOverASamplingSettingKeyByKey(t *testing.T) {
	temp, topK := 0.6, int64(50)
	body := requestBody(t, Config{
		Temperature: &temp, TopK: &topK, Extra: map[string]any{"temperature": 0.1},
	}, llm.InferenceOptions{})
	if body["temperature"] != 0.1 || body["top_k"] != float64(50) {
		t.Errorf("temperature, top_k = %v, %v, want Extra's temperature and the configured top_k",
			body["temperature"], body["top_k"])
	}
	if _, ok := body["top_p"]; ok {
		t.Errorf("top_p = %v, want it omitted when neither sets it", body["top_p"])
	}
}

// TestSettingsStartFromTheConfig checks the settings start as the service was
// built, defaults filled in.
func TestSettingsStartFromTheConfig(t *testing.T) {
	s := newLLMSettings(Config{})
	if s.Model.Or("") == "" || s.MaxTokens.Or(0) != defaultMaxTokens || s.EnablePromptCaching.Or(true) {
		t.Errorf("settings = %+v, want the default model, token bound and no prompt caching", s)
	}
	on, topK := true, int64(5)
	s = newLLMSettings(Config{
		Model: "m", MaxTokens: 9, TopK: &topK, EnablePromptCaching: &on,
		SystemPromptCacheTTL: "1h", Effort: "high", Extra: map[string]any{"x": 1},
	})
	if s.Model.Or("") != "m" || s.MaxTokens.Or(0) != 9 || s.TopK.Or(0) != 5 || !s.EnablePromptCaching.Or(false) ||
		s.SystemPromptCacheTTL.Or("") != "1h" || s.Effort.Or("") != "high" || s.Extra["x"] != 1 {
		t.Errorf("settings = %+v, want them seeded from the config", s)
	}
}

// TestEnablePromptCachingFrameTogglesCaching checks an
// LLMEnablePromptCachingFrame turns caching off and on again for the next
// request.
func TestEnablePromptCachingFrameTogglesCaching(t *testing.T) {
	var body map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body = nil
		_ = json.NewDecoder(r.Body).Decode(&body)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"))
	}))
	defer srv.Close()

	on := true
	svc := NewLLM(Config{APIKey: "k", BaseURL: srv.URL, EnablePromptCaching: &on})
	svc.SetSystemInstruction("Be brief.")
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("hi")
	cached := func() bool {
		t.Helper()
		if err := svc.Generate(t.Context(), convo, func(string) error { return nil }); err != nil {
			t.Fatalf("Generate: %v", err)
		}
		sys, _ := body["system"].([]any)
		if len(sys) == 0 {
			t.Fatalf("system = %v, want the instruction", body["system"])
		}
		block, _ := sys[0].(map[string]any)
		_, ok := block["cache_control"]
		return ok
	}
	toggle := func(enable bool) {
		t.Helper()
		f := frames.NewLLMEnablePromptCachingFrame(enable)
		if err := svc.ProcessFrame(context.Background(), f, processor.Downstream); err != nil {
			t.Fatalf("ProcessFrame: %v", err)
		}
	}

	if !cached() {
		t.Fatal("first request carries no cache marker although caching is on")
	}
	toggle(false)
	if cached() {
		t.Error("request carries a cache marker after caching was turned off")
	}
	toggle(true)
	if !cached() {
		t.Error("request carries no cache marker after caching was turned back on")
	}
}
