package nvidia

import (
	"context"
	"maps"
	"testing"

	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/settings"
)

// The voice, the language, the zero-shot quality and the custom configuration
// may change while the pipeline runs, and reach the next synthesis.
func TestTTSSettingsReachTheNextSynthesis(t *testing.T) {
	fake, addr := startFakeTTS(t)
	no := false
	cfg := TTSConfig{
		Server: addr, UseSSL: &no,
		ZeroShot: &ZeroShot{AudioPrompt: []byte{1}, Transcript: "hi"},
	}.withTTSDefaults()
	s := &ttsSynthesizer{cfg: cfg, live: newTTSSettings(cfg)}
	t.Cleanup(func() { _ = s.Close() })

	update := &TTSSettings{
		Quality:             settings.Set(30),
		CustomConfiguration: settings.Set(map[string]string{"exaggeration_factor": "0.7"}),
	}
	update.Voice = settings.Set("Magpie-Multilingual.FR-FR.Louise")
	update.Language = settings.Set(s.ServiceLanguage(language.French))
	if _, err := settings.Apply(s.live, update); err != nil {
		t.Fatal(err)
	}
	if err := runPCM(s, context.Background(), "bonjour", func([]byte) error { return nil }); err != nil {
		t.Fatalf("synthesize: %v", err)
	}

	req := <-fake.requests
	if req.GetVoiceName() != "Magpie-Multilingual.FR-FR.Louise" || req.GetLanguageCode() != "fr-FR" {
		t.Errorf("voice/language = %q/%q, want the new ones", req.GetVoiceName(), req.GetLanguageCode())
	}
	if req.GetZeroShotData().GetQuality() != 30 {
		t.Errorf("quality = %d, want 30", req.GetZeroShotData().GetQuality())
	}
	if !maps.Equal(req.GetCustomConfiguration(), map[string]string{"exaggeration_factor": "0.7"}) {
		t.Errorf("custom configuration = %v", req.GetCustomConfiguration())
	}
}

func TestTTSSettingsAreSeededFromTheConfig(t *testing.T) {
	cfg := TTSConfig{ZeroShot: &ZeroShot{Quality: 12}, CustomConfiguration: map[string]string{"flush": "true"}}
	s := newTTSSettings(cfg.withTTSDefaults())

	if s.Quality.Or(0) != 12 || s.Voice.Or("") != defaultTTSVoice || s.Language.Or("") != "en-US" {
		t.Errorf("settings = %+v, want the configuration's", s)
	}
	if got := s.CustomConfiguration.Or(nil); !maps.Equal(got, map[string]string{"flush": "true"}) {
		t.Errorf("custom configuration = %v", got)
	}
}
