package grok

import (
	"context"
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gojargo/jargo/service/settings"
)

// The replacements, the voice and the voice controls may change while the
// pipeline runs, and reach the next request.
func TestHTTPTTSSettingsReachTheNextRequest(t *testing.T) {
	var got map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(body, &got)
		_, _ = w.Write([]byte{1, 2})
	}))
	defer srv.Close()
	s := newHTTPTTSSynthesizer(applyTTSDefaults(TTSConfig{
		APIKey: "k", URL: srv.URL, Replace: map[string]string{"Acme Mobile": "Acme Mobull"},
	}, defaultTTSHTTPURL), srv.Client())

	run := func() {
		t.Helper()
		if err := runPCM(s, context.Background(), "hello", func([]byte) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	run()
	replace, _ := got["replace"].(map[string]any)
	if !maps.Equal(replace, map[string]any{"Acme Mobile": "Acme Mobull"}) {
		t.Errorf("replace = %v, want the configured replacement", got["replace"])
	}
	if got["language"] != ttsLanguageAuto {
		t.Errorf("language = %v, want auto", got["language"])
	}

	update := &HTTPTTSSettings{
		OptimizeStreamingLatency: settings.Set(1),
		TextNormalization:        settings.Set(true),
		Replace:                  settings.Set(map[string]string{"jargo": "jar go"}),
	}
	update.Voice = settings.Set("rex")
	if _, err := settings.Apply(s.live, update); err != nil {
		t.Fatal(err)
	}
	run()

	if got["voice_id"] != "rex" || got["optimize_streaming_latency"] != float64(1) || got["text_normalization"] != true {
		t.Errorf("request = %v, want the new voice and options", got)
	}
	replace, _ = got["replace"].(map[string]any)
	if !maps.Equal(replace, map[string]any{"jargo": "jar go"}) {
		t.Errorf("replace = %v, want the new replacement", got["replace"])
	}
}

// The pronunciation map starts the stores given with no value when none was
// configured, as every field of a store carries the current state.
func TestReplaceStartsClearedWhenNoneIsConfigured(t *testing.T) {
	for name, replace := range map[string]settings.Opt[map[string]string]{
		"http":      newHTTPTTSSettings(TTSConfig{}).Replace,
		"websocket": newWebsocketTTSSettings(TTSConfig{}).Replace,
	} {
		if _, ok := replace.Value(); !replace.IsGiven() || ok {
			t.Errorf("%s: Replace = %v, want given with no value", name, replace)
		}
	}
}
