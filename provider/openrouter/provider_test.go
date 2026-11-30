package openrouter

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/provider/openai/chat"
	"github.com/gojargo/jargo/service/settings"
)

// generate runs one generation through svc against a fake endpoint and reports
// the request body it received.
func generate(
	t *testing.T, build func(chat.LLMConfig) *LLMService, extra map[string]any,
) (*LLMService, func() map[string]any) {
	t.Helper()
	var body map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&body)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\ndata: [DONE]\n\n"))
	}))
	t.Cleanup(srv.Close)
	svc := build(chat.LLMConfig{APIKey: "k", BaseURL: srv.URL, Extra: extra})
	return svc, func() map[string]any {
		t.Helper()
		convo := frames.NewLLMContext("be brief")
		convo.AddUserMessage("hello")
		if err := svc.Generate(context.Background(), convo, func(string) error { return nil }); err != nil {
			t.Fatalf("Generate: %v", err)
		}
		return body
	}
}

func TestProviderIsOmittedWhenUnset(t *testing.T) {
	_, run := generate(t, NewLLM, nil)
	if v, ok := run()["provider"]; ok {
		t.Errorf("provider = %v, want it left out", v)
	}
}

func TestProviderPreferencesReachTheRequest(t *testing.T) {
	prefs := &ProviderPreferences{
		Order:          []string{"anthropic", "openai"},
		AllowFallbacks: new(false),
		Sort:           "latency",
		Extra:          map[string]any{"new_option": true},
	}
	_, run := generate(t, func(cfg chat.LLMConfig) *LLMService { return NewLLMWithProvider(cfg, prefs) }, nil)
	want := map[string]any{
		"order": []any{"anthropic", "openai"}, "allow_fallbacks": false, "sort": "latency", "new_option": true,
	}
	if got := run()["provider"]; !reflect.DeepEqual(got, want) {
		t.Errorf("provider = %v, want %v", got, want)
	}
}

// TestProviderFromExtraWins checks a provider the caller set in Extra wins over
// the setting, as Extra does over every other parameter.
func TestProviderFromExtraWins(t *testing.T) {
	prefs := &ProviderPreferences{Only: []string{"openai"}}
	build := func(cfg chat.LLMConfig) *LLMService { return NewLLMWithProvider(cfg, prefs) }
	_, run := generate(t, build, map[string]any{"provider": map[string]any{"only": []any{"azure"}}})
	got, _ := run()["provider"].(map[string]any)
	if !reflect.DeepEqual(got["only"], []any{"azure"}) {
		t.Errorf("provider = %v, want the caller's", got)
	}
}

// TestProviderIsASetting checks the preferences can be changed while the
// pipeline runs, from plain data with an option not modeled, and reach the
// request that follows.
func TestProviderIsASetting(t *testing.T) {
	svc, run := generate(t, NewLLM, nil)
	store, ok := svc.Settings().(*LLMSettings)
	if !ok {
		t.Fatalf("Settings() = %T, want *LLMSettings", svc.Settings())
	}
	delta := &LLMSettings{}
	values := map[string]any{"provider": map[string]any{"data_collection": "deny", "brand_new": 1.0}}
	if err := settings.FromMap(delta, values); err != nil {
		t.Fatalf("FromMap: %v", err)
	}
	if _, err := settings.Apply(store, delta); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	want := map[string]any{"data_collection": "deny", "brand_new": 1.0}
	if got := run()["provider"]; !reflect.DeepEqual(got, want) {
		t.Errorf("provider = %v, want %v", got, want)
	}
}
