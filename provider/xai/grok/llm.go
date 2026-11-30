package grok

import (
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/provider/openai/chat"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/service/settings"
)

// LLMService is the Grok LLM service NewLLM builds.
type LLMService struct {
	*chat.LLMService
}

// LLMSettings is the Grok LLM configuration that can change while the pipeline
// runs, through an LLMUpdateSettingsFrame: the OpenAI-compatible settings, plus
// xAI's own. A field the config's Extra also sets is sent as Extra sets it.
type LLMSettings struct {
	chat.LLMSettings
	// ReasoningEffort is how much the model thinks before answering: "none",
	// "low", "medium", "high" or "xhigh". Which values a model accepts varies
	// (grok-4.6 rejects "none", "xhigh" needs grok-4.6 or later, and the
	// non-reasoning models reject the parameter altogether). No value leaves
	// xAI's per-model default.
	ReasoningEffort settings.Opt[string] `settings:"reasoning_effort"`
	// Guidelines are per-category content guidelines, e.g.
	// [{"type": "policy", "category": "profanity", "behavior": "decline"}]. xAI
	// documents the categories "nsfw", "violence" and "profanity" and the
	// behavior "decline"; a category left out keeps the model's default
	// handling. Multi-agent models reject guidelines. No value leaves xAI's
	// default moderation.
	Guidelines settings.Opt[[]map[string]any] `settings:"guidelines"`
}

// NewLLM builds an xAI (Grok) LLM service. Its reasoning effort and content
// guidelines are set through an LLMUpdateSettingsFrame (see LLMSettings), or
// sent as given in the config's Extra.
func NewLLM(cfg chat.LLMConfig) *LLMService {
	s := &LLMService{}
	s.LLMService = buildLLM(cfg, llm.WithSelf(s))
	return s
}

// buildLLM builds the service NewLLM returns, registering the
// service opts names as the processor the pipeline runs.
func buildLLM(cfg chat.LLMConfig, opts ...llm.Option) *chat.LLMService {
	live := &LLMSettings{}
	return chat.NewCompatLLM(chat.Compat{
		Name:         "XAILLM",
		BaseURL:      baseURL,
		DefaultModel: defaultModel,
		TokenUsage:   tokenUsage,
		Settings:     live,
		Request:      live.editRequest,
	}, cfg, opts...)
}

// editRequest adds xAI's own controls to a request, when they are set.
func (s *LLMSettings) editRequest(body map[string]any) {
	if effort, ok := s.ReasoningEffort.Value(); ok && effort != "" {
		body["reasoning_effort"] = effort
	}
	if guidelines, ok := s.Guidelines.Value(); ok && guidelines != nil {
		body["guidelines"] = guidelines
	}
}

// tokenUsage converts a Grok completion's usage. xAI reports reasoning tokens
// apart from the completion tokens, with the total covering both, so they are
// added to the completion count. A total that already matches the prompt and
// completion counts means reasoning was included, and the counts are kept as
// reported.
func tokenUsage(u frames.LLMTokenUsage) frames.LLMTokenUsage {
	reasoning, _ := frames.TokenCount(u.ReasoningTokens)
	if reasoning != 0 && u.TotalTokens == u.PromptTokens+u.CompletionTokens+reasoning {
		u.CompletionTokens += reasoning
	}
	return u
}
