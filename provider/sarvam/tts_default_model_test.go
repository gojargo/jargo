package sarvam

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	"github.com/gojargo/jargo/service/settings"
)

// ttsWarnings routes the default logger to a buffer until the test ends, and
// returns the warnings logged. A test that calls it must not run in parallel.
func ttsWarnings(t *testing.T) func() []string {
	t.Helper()
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return func() []string {
		var out []string
		for line := range strings.Lines(buf.String()) {
			if strings.Contains(line, "level=WARN") {
				out = append(out, line)
			}
		}
		return out
	}
}

func warnedOfAV3Voice(warnings []string) bool {
	for _, w := range warnings {
		if strings.Contains(w, "bulbul:v3 voice") {
			return true
		}
	}
	return false
}

func TestWebsocketServiceDefaultsToV4Flash(t *testing.T) {
	t.Parallel()
	server := newTTSFakeServer(t, nil)
	s, _, _ := connectedSynth(t, server, TTSConfig{})

	if model, _ := s.live.Model.Value(); model != v4Flash {
		t.Errorf("model = %q, want %q", model, v4Flash)
	}
	if got := server.query(0).Get("model"); got != v4Flash {
		t.Errorf("URL model = %q, want %q", got, v4Flash)
	}
	if voice, _ := s.live.Voice.Value(); voice != "shubh_en_narration_gentle" {
		t.Errorf("voice = %q, want shubh_en_narration_gentle", voice)
	}
}

func TestHTTPServiceDefaultsToV4Flash(t *testing.T) {
	t.Parallel()
	_, s := newHTTPTTS(HTTPTTSConfig{APIKey: "test-key"})

	if model, _ := s.live.Model.Value(); model != v4Flash {
		t.Errorf("model = %q, want %q", model, v4Flash)
	}
	if voice, _ := s.live.Voice.Value(); voice != "shubh_en_narration_gentle" {
		t.Errorf("voice = %q, want shubh_en_narration_gentle", voice)
	}
}

func TestBulbulV3KeepsItsOwnDefaultVoice(t *testing.T) {
	t.Parallel()
	s := newSynthesizer(TTSConfig{APIKey: "test-key", Model: "bulbul:v3"})

	if voice, _ := s.live.Voice.Value(); voice != "shubh" {
		t.Errorf("voice = %q, want shubh", voice)
	}
}

// bulbul:v4-flash refuses every bulbul:v3 voice, so the old default model is
// kept, with a warning that names the voice and the setting that silences it.
//
//nolint:paralleltest // swaps the default logger
func TestAV3VoiceWithoutAModelStaysOnV3(t *testing.T) {
	t.Run("websocket", func(t *testing.T) {
		warnings := ttsWarnings(t)
		server := newTTSFakeServer(t, nil)
		s, _, _ := connectedSynth(t, server, TTSConfig{Voice: "priya"})

		if model, _ := s.live.Model.Value(); model != "bulbul:v3" {
			t.Errorf("model = %q, want bulbul:v3", model)
		}
		if voice, _ := s.live.Voice.Value(); voice != "priya" {
			t.Errorf("voice = %q, want priya", voice)
		}
		if !s.mc.supportsTemperature {
			t.Error("the bulbul:v3 capabilities were not taken")
		}
		if s.SampleRate() != 24000 {
			t.Errorf("sample rate = %d, want 24000", s.SampleRate())
		}
		if got := server.query(0).Get("model"); got != "bulbul:v3" {
			t.Errorf("URL model = %q, want bulbul:v3", got)
		}
		checkV3VoiceWarning(t, warnings())
	})
	t.Run("http", func(t *testing.T) {
		warnings := ttsWarnings(t)
		_, s := newHTTPTTS(HTTPTTSConfig{APIKey: "test-key", Voice: "priya"})

		if model, _ := s.live.Model.Value(); model != "bulbul:v3" {
			t.Errorf("model = %q, want bulbul:v3", model)
		}
		if voice, _ := s.live.Voice.Value(); voice != "priya" {
			t.Errorf("voice = %q, want priya", voice)
		}
		if !s.mc.supportsTemperature {
			t.Error("the bulbul:v3 capabilities were not taken")
		}
		if s.sampleRate != 24000 {
			t.Errorf("sample rate = %d, want 24000", s.sampleRate)
		}
		checkV3VoiceWarning(t, warnings())
	})
}

func checkV3VoiceWarning(t *testing.T, warnings []string) {
	t.Helper()
	for _, w := range warnings {
		if strings.Contains(w, "'priya'") && strings.Contains(w, `Model: \"bulbul:v3\"`) {
			return
		}
	}
	t.Errorf("warnings = %q, want one naming the voice and the model to set", warnings)
}

//nolint:paralleltest // swaps the default logger
func TestAnExplicitModelWithAV3VoiceIsLeftAlone(t *testing.T) {
	t.Run("websocket", func(t *testing.T) {
		warnings := ttsWarnings(t)
		s := newSynthesizer(TTSConfig{APIKey: "test-key", Model: v4Flash, Voice: "priya"})

		if model, _ := s.live.Model.Value(); model != v4Flash {
			t.Errorf("model = %q, want %q", model, v4Flash)
		}
		if voice, _ := s.live.Voice.Value(); voice != "priya" {
			t.Errorf("voice = %q, want priya", voice)
		}
		if warnedOfAV3Voice(warnings()) {
			t.Errorf("warnings = %q, want none about the voice", warnings())
		}
	})
	t.Run("http", func(t *testing.T) {
		warnings := ttsWarnings(t)
		_, s := newHTTPTTS(HTTPTTSConfig{APIKey: "test-key", Model: v4Flash, Voice: "priya"})

		if model, _ := s.live.Model.Value(); model != v4Flash {
			t.Errorf("model = %q, want %q", model, v4Flash)
		}
		if warnedOfAV3Voice(warnings()) {
			t.Errorf("warnings = %q, want none about the voice", warnings())
		}
	})
}

//nolint:paralleltest // swaps the default logger
func TestAV4FlashVoiceWithoutAModelUsesV4Flash(t *testing.T) {
	warnings := ttsWarnings(t)
	server := newTTSFakeServer(t, nil)
	s, _, _ := connectedSynth(t, server, TTSConfig{Voice: "ritu_hi_edtech"})

	if model, _ := s.live.Model.Value(); model != v4Flash {
		t.Errorf("model = %q, want %q", model, v4Flash)
	}
	if got := server.query(0).Get("model"); got != v4Flash {
		t.Errorf("URL model = %q, want %q", got, v4Flash)
	}
	if warnedOfAV3Voice(warnings()) {
		t.Errorf("warnings = %q, want none about the voice", warnings())
	}
}

// Sarvam rejects the voice with a 400 that names it, so the service neither
// switches the model nor warns.
//
//nolint:paralleltest // swaps the default logger
func TestARuntimeV3VoiceOnV4FlashIsLeftToTheAPI(t *testing.T) {
	warnings := ttsWarnings(t)
	server := newTTSFakeServer(t, nil)
	s, _, _ := connectedSynth(t, server, TTSConfig{Model: v4Flash})

	updateSettings(t, s, &TTSSettings{Voice: settings.Set("priya")})

	if model, _ := s.live.Model.Value(); model != v4Flash {
		t.Errorf("model = %q, want %q", model, v4Flash)
	}
	if got := server.nextConfig(t)["speaker"]; got != "priya" {
		t.Errorf("speaker = %v, want priya", got)
	}
	if warnedOfAV3Voice(warnings()) {
		t.Errorf("warnings = %q, want none about the voice", warnings())
	}
}
