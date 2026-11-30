package grok_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/provider/openai/chat"
	"github.com/gojargo/jargo/provider/xai/grok"
	"github.com/gojargo/jargo/service/settings"
)

// generate runs one generation against a fake endpoint, after update is applied
// to the service's settings, and reports the request body it received.
func generate(t *testing.T, cfg chat.LLMConfig, update *grok.LLMSettings) map[string]any {
	t.Helper()
	var body map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decoding request body: %v", err)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\ndata: [DONE]\n\n"))
	}))
	t.Cleanup(srv.Close)

	cfg.APIKey = "k"
	cfg.BaseURL = srv.URL
	svc := grok.NewLLM(cfg)
	if update != nil {
		if _, err := settings.Apply(svc.Settings(), update); err != nil {
			t.Fatal(err)
		}
	}
	convo := frames.NewLLMContext("be brief")
	convo.AddUserMessage("hello")
	if err := svc.Generate(t.Context(), convo, func(string) error { return nil }); err != nil {
		t.Fatalf("Generate: %v", err)
	}
	return body
}

func TestReasoningEffortAndGuidelinesAreUnsetByDefault(t *testing.T) {
	body := generate(t, chat.LLMConfig{}, nil)
	for _, field := range []string{"reasoning_effort", "guidelines"} {
		if v, present := body[field]; present {
			t.Errorf("%s = %v, want it left out", field, v)
		}
	}
}

func TestReasoningEffortIsTopLevel(t *testing.T) {
	body := generate(t, chat.LLMConfig{}, &grok.LLMSettings{ReasoningEffort: settings.Set("low")})
	if body["reasoning_effort"] != "low" {
		t.Errorf("reasoning_effort = %v, want low", body["reasoning_effort"])
	}
}

func TestReasoningEffortFromTheExtraWins(t *testing.T) {
	body := generate(t, chat.LLMConfig{Extra: map[string]any{"reasoning_effort": "high"}},
		&grok.LLMSettings{ReasoningEffort: settings.Set("low")})
	if body["reasoning_effort"] != "high" {
		t.Errorf("reasoning_effort = %v, want the Extra's high", body["reasoning_effort"])
	}
}

func TestGuidelinesAreSent(t *testing.T) {
	guidelines := []map[string]any{{"type": "policy", "category": "profanity", "behavior": "decline"}}
	body := generate(t, chat.LLMConfig{}, &grok.LLMSettings{Guidelines: settings.Set(guidelines)})

	want := []any{map[string]any{"type": "policy", "category": "profanity", "behavior": "decline"}}
	if !reflect.DeepEqual(body["guidelines"], want) {
		t.Errorf("guidelines = %v, want %v", body["guidelines"], want)
	}
}
