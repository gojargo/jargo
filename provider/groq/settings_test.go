package groq

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/service/settings"
)

// TestReasoningEffortIsASetting checks the reasoning effort can be changed
// while the pipeline runs, and reaches the request that follows.
func TestReasoningEffortIsASetting(t *testing.T) {
	var body map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&body)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\ndata: [DONE]\n\n"))
	}))
	t.Cleanup(srv.Close)

	cfg := LLMConfig{ReasoningEffort: "low"}
	cfg.APIKey, cfg.BaseURL = "k", srv.URL
	svc := NewLLM(cfg)
	store, ok := svc.Settings().(*LLMSettings)
	if !ok {
		t.Fatalf("Settings() = %T, want *LLMSettings", svc.Settings())
	}
	if _, err := settings.Apply(store, &LLMSettings{ReasoningEffort: settings.Set("none")}); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	convo := frames.NewLLMContext("be brief")
	convo.AddUserMessage("hello")
	if err := svc.Generate(context.Background(), convo, func(string) error { return nil }); err != nil {
		t.Fatalf("Generate: %v", err)
	}
	if body["reasoning_effort"] != "none" {
		t.Errorf("reasoning_effort = %v, want the updated none", body["reasoning_effort"])
	}
}

// TestTTSSettingsReachTheRequest checks the speed defaults to 1.0, and a change
// made while the pipeline runs reaches the request that follows.
func TestTTSSettingsReachTheRequest(t *testing.T) {
	var body map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&body)
		_, _ = w.Write(wavOf([]byte{1, 0}))
	}))
	t.Cleanup(srv.Close)
	s := newTTSSynthesizer(TTSConfig{
		APIKey: "k", BaseURL: srv.URL, Model: defaultTTSModel, Voice: defaultTTSVoice,
	}, &http.Client{})
	speak := func() {
		t.Helper()
		if err := s.RunTTS(context.Background(), "hi", "", func(frames.Frame) error { return nil }); err != nil {
			t.Fatalf("RunTTS: %v", err)
		}
	}

	speak()
	if body["speed"] != 1.0 || body["voice"] != defaultTTSVoice {
		t.Errorf("body = %v, want the default speed and voice", body)
	}
	delta := &TTSSettings{Speed: settings.Set(1.5)}
	delta.Voice = settings.Set("troy")
	if _, err := settings.Apply(s.Settings(), delta); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	speak()
	if body["speed"] != 1.5 || body["voice"] != "troy" {
		t.Errorf("body = %v, want the updated speed and voice", body)
	}
}
