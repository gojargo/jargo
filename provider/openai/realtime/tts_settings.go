package realtime

import (
	"log/slog"

	"github.com/gojargo/jargo/service/settings"
)

// TTSSettings is the part of the Realtime TTS configuration that can change
// while the pipeline runs. The model is part of the connection URL, so changing
// it reconnects. The speed is a session setting, sent with a session update.
// The rest apply to the next response.
type TTSSettings struct {
	settings.TTS

	// Instructions say how to deliver the speech (tone, pace, accent,
	// emotion). They are added to the service's own instructions, which keep
	// the model reading the text word for word.
	Instructions settings.Opt[string] `settings:"instructions"`
	// Speed is the speech speed as a multiple of the voice's normal speed
	// (0.25 to 1.5). No value is the voice's normal speed.
	Speed settings.Opt[float64] `settings:"speed"`
	// ReasoningEffort is the reasoning effort for reasoning-capable models
	// (gpt-realtime-2 and later), which reading text aloud needs little of. It
	// is not sent for other models. No value leaves the server's default in
	// place.
	ReasoningEffort settings.Opt[string] `settings:"reasoning_effort"`
}

// newTTSSettings is the starting state: the service's defaults, and the
// configured settings over them.
func newTTSSettings(cfg TTSConfig) *TTSSettings {
	s := &TTSSettings{}
	s.Model = settings.Set(defaultTTSModel)
	s.Voice = settings.Set(defaultTTSVoice)
	s.Language = settings.Cleared[string]()
	s.Instructions = settings.Cleared[string]()
	s.Speed = settings.Cleared[float64]()
	s.ReasoningEffort = settings.Set(defaultTTSReasoningEffort)
	if cfg.Settings != nil {
		if _, err := settings.Apply(s, cfg.Settings); err != nil {
			slog.Warn("openai realtime tts: the configured settings could not be applied", "err", err)
		}
	}
	return s
}

// Settings is the configuration a caller may change while the pipeline runs,
// implementing tts.SettingsHolder.
func (s *ttsSynthesizer) Settings() any { return s.live }
