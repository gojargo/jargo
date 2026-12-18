package deepseek

import (
	"github.com/gojargo/jargo/provider/openai/chat"
	"github.com/gojargo/jargo/service/settings"
)

// LLMSettings is the DeepSeek LLM configuration that can change while the
// pipeline runs, through an LLMUpdateSettingsFrame: the OpenAI-compatible
// settings, plus the thinking mode and the safety check. Every request is built
// from it.
type LLMSettings struct {
	chat.LLMSettings
	// Thinking is the thinking mode configuration. See LLMConfig.Thinking. A
	// value with no type, or no value, sends no thinking field.
	Thinking settings.Opt[ThinkingConfig] `settings:"thinking"`
	// SafetyCheck is the safety check configuration. See
	// LLMConfig.SafetyCheck. A value with no level, or no value, sends no
	// safety check.
	SafetyCheck settings.Opt[SafetyCheckConfig] `settings:"safety_check"`
}

// newLLMSettings is the starting state of DeepSeek's own settings, taken from
// what the service was built with: thinking disabled and no safety check
// unless configured.
func newLLMSettings(cfg LLMConfig) *LLMSettings {
	thinking := ThinkingConfig{Type: "disabled"}
	if cfg.Thinking != nil {
		thinking = *cfg.Thinking
	}
	s := &LLMSettings{Thinking: settings.Set(thinking)}
	if cfg.SafetyCheck != nil {
		s.SafetyCheck = settings.Set(*cfg.SafetyCheck)
	}
	return s
}

// editRequest adds the thinking mode and the safety check to a request. The
// caller's Extra fields are merged over them, and win.
func (s *LLMSettings) editRequest(body map[string]any) {
	if thinking, ok := s.Thinking.Value(); ok && thinking.Type != "" {
		body["thinking"] = thinking
	}
	if check, ok := s.SafetyCheck.Value(); ok && check.Level != "" {
		body["safety_check"] = check
	}
}
