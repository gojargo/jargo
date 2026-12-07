package grok

import (
	"cmp"

	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/tts"
)

// HTTPTTSSettings is the part of the batch synthesis configuration that can
// change while the pipeline runs. Every sentence is its own request, so a
// change applies from the next one.
type HTTPTTSSettings struct {
	settings.TTS

	// Speed multiplies the speaking rate, from 0.7 to 1.5.
	Speed settings.Opt[float64] `settings:"speed"`
	// OptimizeStreamingLatency is the latency optimization level: 0, 1 or 2.
	OptimizeStreamingLatency settings.Opt[int] `settings:"optimize_streaming_latency"`
	// TextNormalization expands numbers, dates and abbreviations before
	// synthesis.
	TextNormalization settings.Opt[bool] `settings:"text_normalization"`
	// Replace maps phrases to the spoken substitutions applied before
	// synthesis (see TTSConfig.Replace).
	Replace settings.Opt[map[string]string] `settings:"replace"`
}

// newHTTPTTSSettings is the starting state, taken from what the service was
// built with, once its defaults are applied.
func newHTTPTTSSettings(cfg TTSConfig) *HTTPTTSSettings {
	s := &HTTPTTSSettings{}
	s.Model = settings.Cleared[string]()
	s.Voice = settings.Set(cfg.Voice)
	// The language is stored as the caller gave it, auto-detected when none
	// was; the service names it the way xAI does.
	s.Language = settings.Set(cmp.Or(string(cfg.Language), ttsLanguageAuto))
	s.Speed = optional(cfg.Speed)
	s.OptimizeStreamingLatency = optional(cfg.OptimizeStreamingLatency)
	s.TextNormalization = optional(cfg.TextNormalization)
	s.Replace = settings.Cleared[map[string]string]()
	if len(cfg.Replace) > 0 {
		s.Replace = settings.Set(cfg.Replace)
	}
	return s
}

// Settings is the configuration a caller may change while the pipeline runs,
// implementing tts.SettingsHolder.
func (s *httpTTSSynthesizer) Settings() any { return s.live }

// ServiceLanguage names a language the way xAI does, implementing
// tts.LanguageNamer.
func (s *httpTTSSynthesizer) ServiceLanguage(l language.Language) string { return xaiLanguage(l) }

var (
	_ tts.SettingsHolder = (*httpTTSSynthesizer)(nil)
	_ tts.LanguageNamer  = (*httpTTSSynthesizer)(nil)
)
