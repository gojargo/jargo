package chat

import (
	"log/slog"

	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/tts"
)

// TTSSettings is the part of the speech synthesis configuration that can change
// while the pipeline runs. Every request is built from it, so a change applies
// from the next sentence.
type TTSSettings struct {
	settings.TTS

	// Instructions guide the voice synthesis behavior.
	Instructions settings.Opt[string] `settings:"instructions"`
	// Speed controls the speaking rate (0.25 to 4.0).
	Speed settings.Opt[float64] `settings:"speed"`
}

// newTTSSettings is the starting state: what the service was built with, and
// the configured settings over it.
func newTTSSettings(cfg TTSConfig) *TTSSettings {
	s := &TTSSettings{}
	s.Model = settings.Set(cfg.Model)
	s.Voice = settings.Set(cfg.Voice)
	s.Language = settings.Cleared[string]()
	s.Instructions = settings.Cleared[string]()
	if cfg.Instructions != "" {
		s.Instructions = settings.Set(cfg.Instructions)
	}
	s.Speed = settings.Cleared[float64]()
	if cfg.Speed != nil {
		s.Speed = settings.Set(*cfg.Speed)
	}
	if cfg.Settings != nil {
		if _, err := settings.Apply(s, cfg.Settings); err != nil {
			slog.Warn("openai tts: the configured settings could not be applied", "err", err)
		}
	}
	return s
}

// Settings is the configuration a caller may change while the pipeline runs,
// implementing tts.SettingsHolder.
func (s *synthesizer) Settings() any { return s.live }

var _ tts.SettingsHolder = (*synthesizer)(nil)
