package bedrock

import (
	"maps"
	"slices"

	"github.com/gojargo/jargo/service/settings"
)

// LLMSettings is the part of the Bedrock configuration that can change while
// the pipeline runs, through an LLMUpdateSettingsFrame: the general LLM
// settings (the model, the token bound, the sampling controls, a system
// instruction) and the Converse request's own. Every request is built from
// them, so an update reaches the next request. Converse has no top-k, penalty
// or seed control, so those general settings are not sent.
type LLMSettings struct {
	settings.LLM
	// StopSequences are strings that stop generation.
	StopSequences settings.Opt[[]string] `settings:"stop_sequences"`
	// Latency is the performance mode: "standard" or "optimized".
	Latency settings.Opt[string] `settings:"latency"`
	// Effort is how much reasoning the model spends before answering, sent as
	// outputConfig.effort.
	Effort settings.Opt[string] `settings:"effort"`
	// ServiceTier is the service tier that serves the request, sent as
	// serviceTier.type.
	ServiceTier settings.Opt[string] `settings:"service_tier"`
	// EnablePromptCaching puts cache points after the system prompt and the
	// tools.
	EnablePromptCaching settings.Opt[bool] `settings:"enable_prompt_caching"`
	// AdditionalModelRequestFields are model-specific request fields.
	AdditionalModelRequestFields settings.Opt[map[string]any] `settings:"additional_model_request_fields"`
}

// newLLMSettings is the starting state, taken from what the service was built
// with, the service's defaults filled in.
func newLLMSettings(cfg Config) *LLMSettings {
	s := &LLMSettings{}
	s.Model = settings.Set(defaultModel)
	if cfg.Model != "" {
		s.Model = settings.Set(cfg.Model)
	}
	if cfg.MaxTokens > 0 {
		s.MaxTokens = settings.Set(cfg.MaxTokens)
	}
	if cfg.Temperature != nil {
		s.Temperature = settings.Set(*cfg.Temperature)
	}
	if cfg.TopP != nil {
		s.TopP = settings.Set(*cfg.TopP)
	}
	if len(cfg.StopSequences) > 0 {
		s.StopSequences = settings.Set(slices.Clone(cfg.StopSequences))
	}
	if cfg.Latency != "" {
		s.Latency = settings.Set(cfg.Latency)
	}
	if cfg.Effort != "" {
		s.Effort = settings.Set(cfg.Effort)
	}
	if cfg.ServiceTier != "" {
		s.ServiceTier = settings.Set(cfg.ServiceTier)
	}
	s.EnablePromptCaching = settings.Set(cfg.EnablePromptCaching)
	s.AdditionalModelRequestFields = settings.Set(maps.Clone(cfg.AdditionalModelRequestFields))
	return s
}

// Settings returns the service's runtime-updatable settings, implementing
// llm.SettingsHolder.
func (s *LLMService) Settings() any { return s.live }

// requestSettings is what one request is built from: the settings as they
// stand, read whole.
type requestSettings struct {
	model         string
	maxTokens     *int
	temperature   *float64
	topP          *float64
	stopSequences []string
	latency       string
	effort        string
	serviceTier   string
	cachePrompt   bool
	additional    map[string]any
}

// requestSettings reads the settings as they stand.
func (s *LLMService) requestSettings() requestSettings {
	var rs requestSettings
	s.ReadSettings(func() {
		l := s.live
		rs.model = l.Model.Or("")
		rs.maxTokens = l.MaxTokens.Ptr()
		rs.temperature = l.Temperature.Ptr()
		rs.topP = l.TopP.Ptr()
		rs.stopSequences = slices.Clone(l.StopSequences.Or(nil))
		rs.latency = l.Latency.Or("")
		rs.effort = l.Effort.Or("")
		rs.serviceTier = l.ServiceTier.Or("")
		rs.cachePrompt = l.EnablePromptCaching.Or(false)
		rs.additional = maps.Clone(l.AdditionalModelRequestFields.Or(nil))
	})
	if rs.additional == nil {
		rs.additional = map[string]any{}
	}
	return rs
}
