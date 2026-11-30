package realtime

import (
	"context"
	"encoding/json"
	"log/slog"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/stt"
)

// STTSettings is the part of the Realtime transcription configuration that can
// change while the pipeline runs. A change is sent to the open session as a
// session update, so it takes effect without reconnecting.
type STTSettings struct {
	settings.STT

	// Prompt guides the transcription style or supplies keyword hints. The
	// default model, gpt-realtime-whisper, does not take one, so with that
	// model it is dropped with a warning.
	Prompt settings.Opt[string] `settings:"prompt"`
	// NoiseReduction filters the input audio: "near_field" for a close
	// microphone, "far_field" for a distant one. No value disables it.
	NoiseReduction settings.Opt[string] `settings:"noise_reduction"`
	// Delay is how long the model waits before emitting transcription text,
	// trading latency for accuracy: "minimal", "low", "medium", "high" or
	// "xhigh". Only gpt-realtime-whisper takes it.
	Delay settings.Opt[string] `settings:"delay"`
}

// newSTTSettings is the starting state: what the service was built with, and
// the configured settings over it, with a prompt the model does not take
// dropped.
func newSTTSettings(cfg STTConfig) *STTSettings {
	s := &STTSettings{}
	s.Model = settings.Set(cfg.Model)
	// The language is stored as the caller gave it; the service names it the
	// way the API does.
	s.Language = settings.Cleared[string]()
	if cfg.Language != "" {
		s.Language = settings.Set(string(cfg.Language))
	}
	s.Prompt = optString(cfg.Prompt)
	s.NoiseReduction = optString(cfg.NoiseReduction)
	s.Delay = optString(cfg.Delay)
	if cfg.Settings != nil {
		if _, err := settings.Apply(s, cfg.Settings); err != nil {
			slog.Warn("openai realtime stt: the configured settings could not be applied", "err", err)
		}
	}
	s.omitUnsupportedPrompt()
	return s
}

// optString is a string as a setting, holding no value when empty.
func optString(v string) settings.Opt[string] {
	if v == "" {
		return settings.Cleared[string]()
	}
	return settings.Set(v)
}

// omitUnsupportedPrompt drops a prompt the model does not accept, and reports
// the prompt it held when it did.
func (s *STTSettings) omitUnsupportedPrompt() (previous string, dropped bool) {
	prompt := s.Prompt.Or("")
	if s.Model.Or("") != defaultSTTModel || prompt == "" {
		return "", false
	}
	slog.Warn("openai realtime stt: the model does not support a prompt; omitting it from the session",
		"model", defaultSTTModel)
	s.Prompt = settings.Cleared[string]()
	return prompt, true
}

// Settings is the configuration a caller may change while the pipeline runs,
// implementing stt.SettingsHolder.
func (c *sttConnector) Settings() any { return c.live }

// ServiceLanguage names a language the way the Realtime API does, its ISO
// 639-1 base code, implementing stt.LanguageNamer.
func (c *sttConnector) ServiceLanguage(l language.Language) string { return l.BaseCode() }

// UpdateSettings sends the session the settings as they now stand, implementing
// stt.SettingsUpdater. The session takes them as an update, so it is never
// reopened for them. A session not yet configured is configured with them when
// it opens.
func (c *sttConnector) UpdateSettings(ctx context.Context, changed settings.Changed) (bool, error) {
	if previous, dropped := c.live.omitUnsupportedPrompt(); dropped {
		if _, ok := changed["prompt"]; !ok {
			changed["prompt"] = previous
		}
	}
	if len(changed) == 0 || c.stream == nil {
		return false, nil
	}
	payload, err := json.Marshal(c.sessionUpdate())
	if err != nil {
		return false, err
	}
	return false, c.stream.conn.Write(ctx, websocket.MessageText, payload)
}

var (
	_ stt.SettingsUpdater = (*sttConnector)(nil)
	_ stt.LanguageNamer   = (*sttConnector)(nil)
)
