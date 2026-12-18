package deepseek

import (
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/provider/openai/chat"
	"github.com/gojargo/jargo/service/llm"
)

// ThinkingConfig is DeepSeek's thinking mode configuration.
type ThinkingConfig struct {
	// Type is the thinking mode: "enabled" or "disabled". DeepSeek's V4 models
	// think before answering unless "disabled" turns it off, which for real-time
	// voice cuts the time to the first answer token. It is not restricted to
	// those two so a mode DeepSeek adds later stays usable. Empty sends no
	// thinking field at all, leaving the choice to DeepSeek's own default.
	Type string `json:"type,omitempty"`
}

// SafetyCheckConfig is DeepSeek's safety check configuration.
type SafetyCheckConfig struct {
	// Level is the risk review level. "high" reviews the request's input and
	// the model's output and returns a refusal marker, as ordinary assistant
	// text, in place of an answer it considers risky. "low" is what DeepSeek
	// applies when no safety check is sent. It is not restricted to those two
	// so a level DeepSeek adds later stays usable.
	Level string `json:"level,omitempty"`
}

// LLMConfig configures a DeepSeek LLM service: everything the OpenAI-compatible
// endpoint takes, plus the thinking mode and safety check DeepSeek adds to it.
//
// DeepSeek does not support some OpenAI parameters, so Seed,
// MaxCompletionTokens and ServiceTier are not sent. Bound the reply with
// MaxTokens instead.
type LLMConfig struct {
	chat.LLMConfig
	// Thinking is the thinking mode configuration. Nil uses the service
	// default, disabled: DeepSeek's V4 models otherwise run a reasoning pass
	// before every answer, which delays the first spoken token. Set
	// &ThinkingConfig{Type: "enabled"} to turn it on, or &ThinkingConfig{} to
	// leave the choice to DeepSeek's own default.
	Thinking *ThinkingConfig
	// SafetyCheck is the safety check configuration. Nil sends no safety
	// check, and so asks for no risk review; set
	// &SafetyCheckConfig{Level: "high"} to have DeepSeek review the request's
	// input and the model's output.
	SafetyCheck *SafetyCheckConfig
}

// Validate reports whether the configuration is usable.
func (c LLMConfig) Validate() error { return validate.Struct(c) }

// LLMService is the DeepSeek LLM service NewLLM builds.
type LLMService struct {
	*chat.LLMService
}

// NewLLM builds a DeepSeek LLM service.
func NewLLM(cfg LLMConfig) *LLMService {
	s := &LLMService{}
	s.LLMService = buildLLM(cfg, llm.WithSelf(s))
	return s
}

// buildLLM builds the service NewLLM returns, registering the
// service opts names as the processor the pipeline runs.
func buildLLM(cfg LLMConfig, opts ...llm.Option) *chat.LLMService {
	compat := cfg.LLMConfig
	// DeepSeek doesn't support these OpenAI parameters.
	compat.Seed = nil
	compat.ServiceTier = ""

	live := newLLMSettings(cfg)
	return chat.NewCompatLLM(chat.Compat{
		Settings:              live,
		Request:               live.editRequest,
		Name:                  "DeepSeekLLM",
		BaseURL:               baseURL,
		DefaultModel:          defaultModel,
		NoDeveloperRole:       true,
		NoMaxCompletionTokens: true,
		// DeepSeek's chat API has no JSON schema response format.
		NoResponseSchema: true,
		// Supplies the reasoning_content DeepSeek requires on assistant
		// messages in thinking mode.
		Adapter: &Adapter{},
	}, compat, opts...)
}
