package inworld

import (
	"log/slog"

	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/tts"
)

// newHTTPTTSSettings is the starting state of the HTTP service, taken from what
// it was built with once its defaults are applied, and the configured settings
// over it. Every request is built from it, so a change applies from the next
// sentence.
func newHTTPTTSSettings(cfg Config) *TTSSettings {
	s := &TTSSettings{}
	s.Model = settings.Set(cfg.Model)
	s.Voice = settings.Set(cfg.VoiceID)
	s.Language = settings.Cleared[string]()
	if lang := inworldLanguage(cfg.Language); lang != "" {
		s.Language = settings.Set(lang)
	}
	s.SpeakingRate = settings.Cleared[float64]()
	if cfg.SpeakingRate != nil {
		s.SpeakingRate = settings.Set(*cfg.SpeakingRate)
	}
	s.Temperature = settings.Cleared[float64]()
	if cfg.Temperature != nil {
		s.Temperature = settings.Set(*cfg.Temperature)
	}
	s.DeliveryMode = settings.Cleared[string]()
	if cfg.DeliveryMode != "" {
		s.DeliveryMode = settings.Set(cfg.DeliveryMode)
	}
	s.Instruction = settings.Cleared[string]()
	s.EnhanceGeneration = settings.Cleared[bool]()
	if cfg.Settings != nil {
		if _, err := settings.Apply(s, cfg.Settings); err != nil {
			slog.Warn("inworld: the configured settings could not be applied", "err", err)
		}
	}
	return s
}

// putOpt sets key to the setting's value, when it holds one.
func putOpt[T any](m map[string]any, key string, o settings.Opt[T]) {
	if v, ok := o.Value(); ok {
		m[key] = v
	}
}

// Settings is the configuration a caller may change while the pipeline runs,
// implementing tts.SettingsHolder.
func (s *synthesizer) Settings() any { return s.live }

// ServiceLanguage names a language the way Inworld does, implementing
// tts.LanguageNamer.
func (s *synthesizer) ServiceLanguage(l language.Language) string { return inworldLanguage(l) }

var (
	_ tts.SettingsHolder = (*synthesizer)(nil)
	_ tts.LanguageNamer  = (*synthesizer)(nil)
)
