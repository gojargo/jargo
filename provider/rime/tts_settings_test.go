package rime

import (
	"net/http"
	"testing"

	"github.com/gojargo/jargo/service/settings"
)

func TestCodaSamplingParamsAreIncludedInHTTPPayload(t *testing.T) {
	t.Parallel()
	client, seen := rimeServer(t, http.StatusOK, nil)
	overrides := &TTSSettings{
		RepetitionPenalty: settings.Set(1.1),
		Temperature:       settings.Set(0.5),
		TopP:              settings.Set(0.9),
		TimeScaleFactor:   settings.Set(1.2),
	}
	overrides.Model = settings.Set("coda")
	overrides.Voice = settings.Set("luna")
	if _, err := run(t, synth(client, func(c *Config) { c.Settings = overrides }), "Hello"); err != nil {
		t.Fatalf("RunTTS: %v", err)
	}
	c := seen()
	want := map[string]any{
		"modelId": "coda", fieldSpeaker: "luna", "repetition_penalty": 1.1,
		"temperature": 0.5, "top_p": 0.9, "timeScaleFactor": 1.2,
	}
	for k, v := range want {
		if c.body[k] != v {
			t.Errorf("%s = %v, want %v", k, c.body[k], v)
		}
	}
	if c.header.Get("Accept") != "audio/pcm" {
		t.Errorf("Accept = %q, want audio/pcm", c.header.Get("Accept"))
	}
}

// TestMistTextSettingsAreUpdatedAtRuntime checks the mist controls given while
// the pipeline runs, under Rime's own names, reach the request that follows.
func TestMistTextSettingsAreUpdatedAtRuntime(t *testing.T) {
	t.Parallel()
	client, seen := rimeServer(t, http.StatusOK, nil)
	s := synth(client)
	delta := &TTSSettings{}
	values := map[string]any{
		"model": "mistv2", "speaker": "luna", "pauseBetweenBrackets": true,
		"phonemizeBetweenBrackets": true, "noTextNormalization": true, "inlineSpeedAlpha": "0.5,1.5",
	}
	if err := settings.FromMap(delta, values); err != nil {
		t.Fatalf("FromMap: %v", err)
	}
	if _, err := settings.Apply(s.Settings(), delta); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if _, err := run(t, s, "Hello"); err != nil {
		t.Fatalf("RunTTS: %v", err)
	}
	c := seen()
	for k, v := range map[string]any{
		"modelId": "mistv2", fieldSpeaker: "luna", "pauseBetweenBrackets": true,
		"phonemizeBetweenBrackets": true, "noTextNormalization": true, "inlineSpeedAlpha": "0.5,1.5",
	} {
		if c.body[k] != v {
			t.Errorf("%s = %v, want %v", k, c.body[k], v)
		}
	}
}
