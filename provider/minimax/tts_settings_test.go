package minimax

import (
	"reflect"
	"testing"

	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/settings"
)

// requestWith builds the request a service configured with overrides makes.
func requestWith(t *testing.T, overrides *TTSSettings) map[string]any {
	t.Helper()
	cfg := Config{Model: defaultModel, VoiceID: defaultVoice, SampleRate: 24000, Settings: overrides}
	s := &synthesizer{cfg: cfg, live: newTTSSettings(cfg)}
	return s.request("Hello.")
}

func TestBaseLanguageUsesName(t *testing.T) {
	if got := minimaxLanguage(language.Portuguese); got != "Portuguese" {
		t.Errorf("pt = %q, want Portuguese", got)
	}
}

// TestRegionalVariantUsesBaseLanguageName checks a regional variant is named
// like its base language, since MiniMax names languages without regions.
func TestRegionalVariantUsesBaseLanguageName(t *testing.T) {
	if got := minimaxLanguage(language.PortugueseBR); got != "Portuguese" {
		t.Errorf("pt-BR = %q, want Portuguese", got)
	}
	if got := minimaxLanguage(language.EnglishUS); got != "English" {
		t.Errorf("en-US = %q, want English", got)
	}
}

func TestRequestSendsTheTextNormalizationMode(t *testing.T) {
	for _, tt := range []struct {
		name  string
		set   func(*TTSSettings)
		want  any
		isSet bool
	}{
		{"nothing", func(*TTSSettings) {}, nil, false},
		{"quality", func(s *TTSSettings) { s.TextNormalizationMode = settings.Set("quality") }, "quality", true},
		{"deprecated on", func(s *TTSSettings) { s.TextNormalization = settings.Set(true) }, "basic", true},
		{"deprecated off", func(s *TTSSettings) { s.TextNormalization = settings.Set(false) }, nil, false},
		{"mode wins", func(s *TTSSettings) {
			s.TextNormalization = settings.Set(true)
			s.TextNormalizationMode = settings.Set("quality")
		}, "quality", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			overrides := &TTSSettings{}
			tt.set(overrides)
			request := requestWith(t, overrides)
			got, ok := request["text_normalization_mode"]
			if ok != tt.isSet || got != tt.want {
				t.Errorf("text_normalization_mode = %v (sent %v), want %v", got, ok, tt.want)
			}
			voice, _ := request["voice_setting"].(map[string]any)
			if _, ok := voice["text_normalization"]; ok {
				t.Error("text_normalization was sent in voice_setting")
			}
		})
	}
}

// TestTextNormalizationUpdateIsReadAsBasic checks the deprecated setting given
// while the pipeline runs still reaches the next request.
func TestTextNormalizationUpdateIsReadAsBasic(t *testing.T) {
	cfg := Config{Model: defaultModel, VoiceID: defaultVoice}
	s := &synthesizer{cfg: cfg, live: newTTSSettings(cfg)}
	delta := &TTSSettings{}
	delta.TextNormalization = settings.Set(true)
	if _, err := settings.Apply(s.Settings(), delta); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if got := s.request("Hello.")["text_normalization_mode"]; got != "basic" {
		t.Errorf("text_normalization_mode = %v, want basic", got)
	}
}

func TestRequestSendsThePronunciationDictOnlyWhenSet(t *testing.T) {
	if _, ok := requestWith(t, nil)["pronunciation_dict"]; ok {
		t.Error("pronunciation_dict was sent unset")
	}
	tone := []string{"omg/oh my god", "jargo/(ˈdʒɑːɡoʊ)"}
	overrides := &TTSSettings{}
	overrides.PronunciationDict = settings.Set(tone)
	got := requestWith(t, overrides)["pronunciation_dict"]
	if !reflect.DeepEqual(got, map[string]any{"tone": tone}) {
		t.Errorf("pronunciation_dict = %v, want the entries under tone", got)
	}
}

// TestRequestCarriesTheVoiceSettings checks the defaults and the optional
// settings reach the request under the names MiniMax reads.
func TestRequestCarriesTheVoiceSettings(t *testing.T) {
	request := requestWith(t, nil)
	voice, _ := request["voice_setting"].(map[string]any)
	want := map[string]any{"voice_id": defaultVoice, "speed": 1.0, "vol": 1.0, "pitch": 0}
	if !reflect.DeepEqual(voice, want) {
		t.Errorf("voice_setting = %v, want %v", voice, want)
	}
	if _, ok := request["language_boost"]; ok {
		t.Error("language_boost was sent unset")
	}

	overrides := &TTSSettings{}
	overrides.Emotion = settings.Set("calm")
	overrides.LatexRead = settings.Set(true)
	overrides.LanguageBoost = settings.Set("English")
	request = requestWith(t, overrides)
	voice, _ = request["voice_setting"].(map[string]any)
	if voice["emotion"] != "calm" || voice["latex_read"] != true {
		t.Errorf("voice_setting = %v, want the emotion and latex_read", voice)
	}
	if request["language_boost"] != "English" {
		t.Errorf("language_boost = %v, want English", request["language_boost"])
	}
}

// TestNestedVoiceSettingMapping checks the shape MiniMax's own requests carry
// the voice settings in is read into the flat settings, the volume from vol.
func TestNestedVoiceSettingMapping(t *testing.T) {
	delta := &TTSSettings{}
	values := map[string]any{"voice_setting": map[string]any{"speed": 1.2, "vol": 2.0}, "pitch": 3}
	if err := settings.FromMap(delta, values); err != nil {
		t.Fatalf("FromMap: %v", err)
	}
	if v, _ := delta.Speed.Value(); v != 1.2 {
		t.Errorf("speed = %v, want 1.2", delta.Speed)
	}
	if v, _ := delta.Volume.Value(); v != 2.0 {
		t.Errorf("volume = %v, want 2.0", delta.Volume)
	}
	if v, _ := delta.Pitch.Value(); v != 3 {
		t.Errorf("pitch = %v, want the flat value", delta.Pitch)
	}
}

// TestTheRateFollowsThePipelineByDefault checks a service configured with no
// rate asks MiniMax for the rate the service resolved from the pipeline.
func TestTheRateFollowsThePipelineByDefault(t *testing.T) {
	s, _ := buildTTS(Config{APIKey: "k", GroupID: "g"}).Synthesizer().(*synthesizer)
	if got := s.SampleRate(); got != 0 {
		t.Fatalf("SampleRate() = %d, want 0 for the pipeline's rate", got)
	}
	s.SetSampleRate(16000)
	audio, _ := s.request("hi")["audio_setting"].(map[string]any)
	if audio["sample_rate"] != 16000 {
		t.Errorf("audio_setting = %v, want the resolved sample_rate 16000", audio)
	}
}
