package groq

import (
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/provider/openai/chat"
	"github.com/gojargo/jargo/service/llm"
)

// LLMConfig configures a Groq LLM service: everything the OpenAI-compatible
// endpoint takes, plus the reasoning control Groq adds to it.
type LLMConfig struct {
	chat.LLMConfig
	// ReasoningEffort is how much the model thinks before it answers. Which
	// values a model accepts varies: "low", "medium" and "high" on the GPT-OSS
	// models and qwen/qwen3.8-27b, "none" and "default" on the Qwen models, and
	// the models that do not reason reject the parameter outright. Empty leaves
	// Groq's own per-model default.
	//
	// "none" is what keeps a Qwen model's reasoning out of the spoken reply:
	// Groq's reasoning format is raw by default, so the model streams its chain
	// of thought inline in <think> tags and the whole of it reaches the TTS.
	ReasoningEffort string `validate:"omitempty,oneof=none default low medium high"`
}

// Validate reports whether the configuration is usable.
func (c LLMConfig) Validate() error { return validate.Struct(c) }

// LLMService is the Groq LLM service NewLLM builds.
type LLMService struct {
	*chat.LLMService
}

// NewLLM builds a Groq LLM service.
func NewLLM(cfg LLMConfig) *LLMService {
	s := &LLMService{}
	s.LLMService = buildLLM(cfg, llm.WithSelf(s))
	return s
}

// buildLLM builds the service NewLLM returns, registering the
// service opts names as the processor the pipeline runs.
func buildLLM(cfg LLMConfig, opts ...llm.Option) *chat.LLMService {
	// The reasoning control is Groq's own, so it is a setting of the service's
	// own that each request is given, under the caller's Extra fields.
	live := newLLMSettings(cfg)
	return chat.NewCompatLLM(chat.Compat{
		Name:         "GroqLLM",
		BaseURL:      baseURL,
		DefaultModel: defaultLLMModel,
		Settings:     live,
		Request:      live.editRequest,
	}, cfg.LLMConfig, opts...)
}
