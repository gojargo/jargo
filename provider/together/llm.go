package together

import (
	"maps"

	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/provider/openai/chat"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/service/settings"
)

// LLMConfig configures a Together AI LLM service: everything the
// OpenAI-compatible endpoint takes, plus the reasoning controls Together adds to
// it.
type LLMConfig struct {
	chat.LLMConfig
	// Reasoning is Together's reasoning toggle, for the models that support one,
	// such as {"enabled": false}. A reasoning model such as GLM runs a reasoning
	// pass before every answer, which delays the first spoken token. Nil leaves
	// the choice to the model's own default.
	Reasoning map[string]any
	// ReasoningEffort is how much the model reasons before answering. Values
	// vary by model: "low", "medium" and "high" are common, zai-org/GLM-5.3 also
	// takes "max", and some models map a value they do not support onto one they
	// do. Other strings are passed through as given. GLM-5.3 ignores Reasoning,
	// but "low" still shortens its reasoning pass. Empty leaves Together's
	// per-model default.
	ReasoningEffort string
}

// Validate reports whether the configuration is usable.
func (c LLMConfig) Validate() error { return validate.Struct(c) }

// LLMService is the Together AI LLM service NewLLM builds.
type LLMService struct {
	*chat.LLMService
}

// NewLLM builds a Together AI LLM service.
func NewLLM(cfg LLMConfig) *LLMService {
	s := &LLMService{}
	s.LLMService = buildLLM(cfg, llm.WithSelf(s))
	return s
}

// buildLLM builds the service NewLLM returns, registering the
// service opts names as the processor the pipeline runs.
func buildLLM(cfg LLMConfig, opts ...llm.Option) *chat.LLMService {
	// The reasoning controls are Together's own, so they are settings of the
	// service's own that each request is given. The caller's own Extra wins key
	// by key, as it does over every other request parameter.
	live := newLLMSettings(cfg)
	return chat.NewCompatLLM(chat.Compat{
		Name:            "TogetherLLM",
		BaseURL:         baseURL,
		DefaultModel:    defaultModel,
		NoDeveloperRole: true,
		Settings:        live,
		Request:         live.editRequest,
	}, cfg.LLMConfig, opts...)
}

// LLMSettings is the Together AI LLM configuration that can change while the
// pipeline runs, through an LLMUpdateSettingsFrame: the OpenAI-compatible
// settings, plus the reasoning controls. Every request is built from it.
type LLMSettings struct {
	chat.LLMSettings
	// Reasoning is Together's reasoning toggle. See LLMConfig.Reasoning.
	Reasoning settings.Opt[map[string]any] `settings:"reasoning"`
	// ReasoningEffort is how much the model reasons before answering. See
	// LLMConfig.ReasoningEffort.
	ReasoningEffort settings.Opt[string] `settings:"reasoning_effort"`
}

// newLLMSettings is the starting state of Together's own settings, taken from
// what the service was built with.
func newLLMSettings(cfg LLMConfig) *LLMSettings {
	s := &LLMSettings{
		Reasoning:       settings.Cleared[map[string]any](),
		ReasoningEffort: settings.Cleared[string](),
	}
	if cfg.Reasoning != nil {
		s.Reasoning = settings.Set(maps.Clone(cfg.Reasoning))
	}
	if cfg.ReasoningEffort != "" {
		s.ReasoningEffort = settings.Set(cfg.ReasoningEffort)
	}
	return s
}

// editRequest adds the reasoning controls to a request when they are set.
func (s *LLMSettings) editRequest(body map[string]any) {
	if reasoning, ok := s.Reasoning.Value(); ok {
		body["reasoning"] = reasoning
	}
	if effort, ok := s.ReasoningEffort.Value(); ok {
		body["reasoning_effort"] = effort
	}
}
