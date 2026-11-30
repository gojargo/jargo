package openrouter

import (
	"github.com/gojargo/jargo/provider/openai/chat"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/service/settings"
)

// LLMService is the OpenRouter LLM service NewLLM builds.
type LLMService struct {
	*chat.LLMService
}

// NewLLM builds an OpenRouter LLM service. Set cfg.Model to any "vendor/model"
// slug OpenRouter exposes.
func NewLLM(cfg chat.LLMConfig) *LLMService {
	return NewLLMWithProvider(cfg, nil)
}

// NewLLMWithProvider builds an OpenRouter LLM service whose requests are routed
// by provider, the preferences for which upstream providers may serve them.
// Nil leaves the routing to OpenRouter's own default order. The preferences
// are also the provider setting, which an LLMUpdateSettingsFrame can change.
func NewLLMWithProvider(cfg chat.LLMConfig, provider *ProviderPreferences) *LLMService {
	s := &LLMService{}
	s.LLMService = buildLLM(cfg, provider, llm.WithSelf(s))
	return s
}

// buildLLM builds the service NewLLM returns, registering the
// service opts names as the processor the pipeline runs.
func buildLLM(cfg chat.LLMConfig, provider *ProviderPreferences, opts ...llm.Option) *chat.LLMService {
	live := &LLMSettings{Provider: settings.Cleared[ProviderPreferences]()}
	if provider != nil {
		live.Provider = settings.Set(*provider)
	}
	return chat.NewCompatLLM(chat.Compat{
		Name:            "OpenRouterLLM",
		BaseURL:         baseURL,
		DefaultModel:    defaultModel,
		NoDeveloperRole: true,
		Settings:        live,
		Request:         live.editRequest,
	}, cfg, opts...)
}

// LLMSettings is the OpenRouter LLM configuration that can change while the
// pipeline runs, through an LLMUpdateSettingsFrame: the OpenAI-compatible
// settings, plus the provider routing preferences. Every request is built from
// it.
type LLMSettings struct {
	chat.LLMSettings
	// Provider is which upstream providers may serve the request. No value
	// leaves it out of the request, and OpenRouter routes by its own default
	// order.
	Provider settings.Opt[ProviderPreferences] `settings:"provider"`
}

// editRequest adds the provider preferences to a request when they are set.
// The caller's Extra fields are merged over it, and a provider given there
// wins.
func (s *LLMSettings) editRequest(body map[string]any) {
	if provider, ok := s.Provider.Value(); ok {
		body["provider"] = provider
	}
}
