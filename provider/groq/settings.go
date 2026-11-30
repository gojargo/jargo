package groq

import (
	"log/slog"

	"github.com/gojargo/jargo/provider/openai/chat"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/tts"
)

// defaultTTSSpeed is the speaking rate Groq is asked for when none is set.
const defaultTTSSpeed = 1.0

// LLMSettings is the Groq LLM configuration that can change while the pipeline
// runs, through an LLMUpdateSettingsFrame: the OpenAI-compatible settings, plus
// the reasoning effort. Every request is built from it.
type LLMSettings struct {
	chat.LLMSettings
	// ReasoningEffort is how much the model thinks before it answers. See
	// LLMConfig.ReasoningEffort. No value leaves Groq's own per-model default.
	ReasoningEffort settings.Opt[string] `settings:"reasoning_effort"`
}

// newLLMSettings is the starting state of Groq's own settings, taken from what
// the service was built with.
func newLLMSettings(cfg LLMConfig) *LLMSettings {
	s := &LLMSettings{ReasoningEffort: settings.Cleared[string]()}
	if cfg.ReasoningEffort != "" {
		s.ReasoningEffort = settings.Set(cfg.ReasoningEffort)
	}
	return s
}

// editRequest adds the reasoning effort to a request when one is set. The
// caller's Extra fields are merged over it, and win.
func (s *LLMSettings) editRequest(body map[string]any) {
	if effort, ok := s.ReasoningEffort.Value(); ok {
		body["reasoning_effort"] = effort
	}
}

// TTSSettings is the Groq synthesis configuration that can change while the
// pipeline runs. Every request is built from it, so a change applies from the
// next sentence.
type TTSSettings struct {
	settings.TTS
	// Speed multiplies the speaking rate.
	Speed settings.Opt[float64] `settings:"speed"`
}

// newTTSSettings is the starting state: what the service was built with once
// its defaults are applied, and the configured settings over it.
func newTTSSettings(cfg TTSConfig) *TTSSettings {
	s := &TTSSettings{}
	s.Model = settings.Set(cfg.Model)
	s.Voice = settings.Set(cfg.Voice)
	s.Language = settings.Set("en")
	s.Speed = settings.Set(defaultTTSSpeed)
	if cfg.Speed != nil {
		s.Speed = settings.Set(*cfg.Speed)
	}
	if cfg.Settings != nil {
		if _, err := settings.Apply(s, cfg.Settings); err != nil {
			slog.Warn("groq tts: the configured settings could not be applied", "err", err)
		}
	}
	return s
}

// Settings is the configuration a caller may change while the pipeline runs,
// implementing tts.SettingsHolder.
func (s *ttsSynthesizer) Settings() any { return s.live }

var _ tts.SettingsHolder = (*ttsSynthesizer)(nil)
