package inworld

import (
	"encoding/json"
	"testing"

	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/settings"
)

// body is the request the HTTP synthesizer would send for text, decoded.
func body(t *testing.T, s *synthesizer) map[string]any {
	t.Helper()
	raw, err := s.requestBody("hi")
	if err != nil {
		t.Fatalf("requestBody: %v", err)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("decoding the request: %v", err)
	}
	return m
}

// TestHTTPRequestFollowsTheSettings checks the HTTP request is built from the
// settings, including the steering and enhancement the HTTP API alone takes,
// and that a change made while the pipeline runs reaches the next request.
func TestHTTPRequestFollowsTheSettings(t *testing.T) {
	t.Parallel()
	cfg := Config{
		VoiceID: defaultVoiceID, Model: defaultModel, SampleRate: defaultSampleRate,
		Encoding: defaultEncoding, Language: language.Spanish,
	}
	s := newSynthesizer(cfg, nil)
	m := body(t, s)
	for _, key := range []string{"instruction", "enhanceGeneration", "temperature", "deliveryMode"} {
		if v, ok := m[key]; ok {
			t.Errorf("%s = %v, want it left out when unset", key, v)
		}
	}
	if m["language"] != inworldLanguage(language.Spanish) {
		t.Errorf("language = %v, want %q", m["language"], inworldLanguage(language.Spanish))
	}

	delta := &TTSSettings{
		Instruction:       settings.Set("speak loudly"),
		EnhanceGeneration: settings.Set(true),
		SpeakingRate:      settings.Set(1.2),
	}
	delta.Model = settings.Set("inworld-tts-2")
	if _, err := settings.Apply(s.Settings(), delta); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	m = body(t, s)
	audio, _ := m[fieldAudioConfig].(map[string]any)
	if m["instruction"] != "speak loudly" || m["enhanceGeneration"] != true || audio["speakingRate"] != 1.2 ||
		m[fieldModelID] != "inworld-tts-2" {
		t.Errorf("body = %v, want the updated settings", m)
	}
	if _, ok := s.ExpressionAdapter().(ExpressionAdapter); !ok {
		t.Errorf("adapter = %T, want the TTS-2 one once the model changed", s.ExpressionAdapter())
	}
}
