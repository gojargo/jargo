package sarvam

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/provider/openai/chat"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/service/settings"
)

const (
	// llmAPIBase is Sarvam's API host. The version the LLM is served under
	// depends on the model, so it is added per model.
	llmAPIBase      = "https://api.sarvam.ai"
	defaultLLMModel = modelSarvam105b
	// partTypeImageURL is the content part an image travels in.
	partTypeImageURL = "image_url"
)

// The reasoning efforts the thinking defaults are made of.
const (
	effortNone = "none"
	effortLow  = "low"
)

// The LLM models Sarvam serves.
const (
	modelDeepSeekV41Flash                = "deepseekv4.1-flash"
	modelDeepSeekV41Flash1017            = "deepseekv4.1-flash-1017"
	modelDeepSeekV41Flash1017Interactive = "deepseekv4.1-flash-1017-interactive"
	modelGemma4                          = "gemma4"
	modelGLM53                           = "glm5.3"
	modelGLM53Flash                      = "glm5.3-flash"
	modelQwen3827b                       = "qwen38-27b"
	modelSarvam105b                      = "sarvam-105b"
	modelSarvam105bConversations         = "sarvam-105b-conversations"
)

// The models Sarvam serves, and what each can do.
//
//nolint:gochecknoglobals // fixed lookup tables
var (
	supportedLLMModels = []string{
		modelDeepSeekV41Flash, modelDeepSeekV41Flash1017, modelDeepSeekV41Flash1017Interactive,
		modelGemma4, modelGLM53, modelGLM53Flash, modelQwen3827b, modelSarvam105b, modelSarvam105bConversations,
	}
	visionModels    = []string{modelGemma4, modelQwen3827b}
	reasoningModels = []string{
		modelDeepSeekV41Flash, modelDeepSeekV41Flash1017, modelDeepSeekV41Flash1017Interactive,
		modelGemma4, modelGLM53, modelGLM53Flash, modelQwen3827b, modelSarvam105b,
	}
	wikiGroundingModels = []string{modelGemma4, modelSarvam105b}
	// v1Models are served under /v1; every other model is served under /v2.
	v1Models = []string{modelSarvam105bConversations}
	// thinkingDefaults is the lowest reasoning setting each model takes on
	// Sarvam's /v2 API, sent when the caller configures no reasoning, keyed by
	// model name. "none" turns thinking off; the glm5.3 models always reason,
	// and reject anything below "low". sarvam-105b is left out: without
	// reasoning it skips some tool calls on Hindi and Hinglish requests, so it
	// keeps Sarvam's default unless configured.
	thinkingDefaults = map[string]string{
		modelDeepSeekV41Flash:                effortNone,
		modelDeepSeekV41Flash1017:            effortNone,
		modelDeepSeekV41Flash1017Interactive: effortNone,
		modelGemma4:                          effortNone,
		modelGLM53:                           effortLow,
		modelGLM53Flash:                      effortLow,
		modelQwen3827b:                       effortNone,
	}
)

var (
	errMissingAPIKey          = errors.New("sarvam: the LLM needs an APIKey")
	errUnsupportedLLMModel    = errors.New("sarvam: unsupported LLM model")
	errToolChoiceWithoutTools = errors.New("sarvam requires non-empty `tools` when `tool_choice` is provided")
	errNoImageInput           = errors.New("does not support image input; use a vision-capable model instead")
	errNoReasoningEffort      = errors.New("does not support reasoning_effort; use a reasoning-capable model instead")
	errNoWikiGrounding        = errors.New("does not support wiki_grounding; use a model that supports it instead")
)

// LLMConfig configures a Sarvam LLM service: everything the OpenAI-compatible
// endpoint takes, plus the controls Sarvam adds to it.
//
// Sarvam does not take some OpenAI parameters, so the usage request and
// ServiceTier are not sent. Sarvam documents only max_tokens, so
// MaxCompletionTokens is sent under that name; MaxTokens, when set, wins.
type LLMConfig struct {
	chat.LLMConfig
	// WikiGrounding grounds the answer in Wikipedia. Only gemma4 and
	// sarvam-105b take it; on another model a turn is refused with an error.
	// Nil sends nothing, leaving Sarvam's default.
	WikiGrounding *bool
	// ReasoningEffort is how much the model reasons before it answers. Every
	// model but sarvam-105b-conversations takes it; on that one a turn is
	// refused with an error. "none" turns reasoning off on the models that
	// allow it (sarvam-105b, gemma4, the deepseekv4.1-flash models and
	// qwen38-27b); glm5.3 and glm5.3-flash always reason, and accept "low",
	// "high" and "max". Left empty, every /v2 model other than sarvam-105b is
	// sent its lowest setting (see use_provider_thinking_default), while
	// sarvam-105b keeps Sarvam's default and reasons. "none" makes
	// sarvam-105b reply sooner, but it then calls tools less reliably on some
	// Hindi and Hinglish requests, answering in text instead.
	ReasoningEffort string `validate:"omitempty,oneof=none low medium high max"`
}

// Validate reports whether the configuration is usable: it needs an API key,
// and a model Sarvam serves.
func (c LLMConfig) Validate() error {
	if err := validate.Struct(c); err != nil {
		return err
	}
	if c.APIKey == "" {
		return errMissingAPIKey
	}
	if c.Model != "" && !slices.Contains(supportedLLMModels, c.Model) {
		allowed := slices.Sorted(slices.Values(supportedLLMModels))
		return fmt.Errorf("%w %q. Allowed values: %s", errUnsupportedLLMModel, c.Model, strings.Join(allowed, ", "))
	}
	return nil
}

// LLMSettings is the Sarvam LLM configuration that can change while the
// pipeline runs, through an LLMUpdateSettingsFrame: the OpenAI-compatible
// settings, plus Sarvam's own.
type LLMSettings struct {
	chat.LLMSettings
	// WikiGrounding grounds the answer in Wikipedia, on the models that take it.
	WikiGrounding settings.Opt[bool] `settings:"wiki_grounding"`
	// ReasoningEffort is how much the model reasons: "none", "low", "medium",
	// "high" or "max", as LLMConfig.ReasoningEffort describes.
	ReasoningEffort settings.Opt[string] `settings:"reasoning_effort"`
}

// LLMService is the Sarvam LLM service NewLLM builds.
type LLMService struct {
	*chat.LLMService
}

// NewLLM builds a Sarvam LLM service over its OpenAI-compatible endpoint.
//
// The endpoint is chosen by model when BaseURL is empty: /v1 for
// sarvam-105b-conversations and /v2 for every other model. The API key is sent
// as Sarvam's api-subscription-key header as well as a Bearer token.
//
// Before each request the service checks the turn against what the model can
// do: tool_choice without tools, an image on a model that cannot see, or a
// setting the model does not take. A turn that fails a check is not sent, and
// is reported as a non-fatal error, so a switcher can fall back to another
// service.
func NewLLM(cfg LLMConfig) *LLMService {
	s := &LLMService{}
	s.LLMService = buildLLM(cfg, llm.WithSelf(s))
	return s
}

// buildLLM builds the service NewLLM returns, registering the
// service opts names as the processor the pipeline runs.
func buildLLM(cfg LLMConfig, opts ...llm.Option) *chat.LLMService {
	compat := cfg.LLMConfig
	if compat.Model == "" {
		compat.Model = defaultLLMModel
	}
	if compat.BaseURL == "" {
		compat.BaseURL = llmBaseURL(compat.Model)
	}
	if compat.APIKey != "" {
		// Applied over the caller's own headers: Sarvam authorizes by it.
		headers := maps.Clone(compat.DefaultHeaders)
		if headers == nil {
			headers = map[string]string{}
		}
		headers["api-subscription-key"] = compat.APIKey
		compat.DefaultHeaders = headers
	}

	live := &LLMSettings{}
	if cfg.WikiGrounding != nil {
		live.WikiGrounding = settings.Set(*cfg.WikiGrounding)
	}
	if cfg.ReasoningEffort != "" {
		live.ReasoningEffort = settings.Set(cfg.ReasoningEffort)
	}
	// The /v2 defaults do not apply on /v1, which accepts only low, medium and
	// high.
	usesV1API := strings.HasSuffix(strings.TrimRight(compat.BaseURL, "/"), "/v1")
	return chat.NewCompatLLM(chat.Compat{
		Name:            "SarvamLLM",
		DefaultModel:    defaultLLMModel,
		NoDeveloperRole: true,
		// The endpoint has no max_completion_tokens field: the configured one
		// is sent as max_tokens below, and an inference's own bound goes in
		// max_tokens.
		NoMaxCompletionTokens: true,
		Settings:              live,
		CheckRequest:          live.checkRequest,
		Request:               live.editRequest,
		// Seen last, once the Extra fields are merged over the body.
		ThinkingDefault: func(b *llm.Base, body map[string]any) {
			var configured *int
			b.ReadSettings(func() { configured = live.MaxCompletionTokens.Ptr() })
			finishRequest(body, configured)
			applyThinkingDefault(b, body, usesV1API)
		},
	}, compat, opts...)
}

// applyThinkingDefault sends the model its lowest reasoning setting when no
// reasoning is configured.
//
// It applies the model's entry in thinkingDefaults, if it has one. A request
// that already sets reasoning_effort, from the settings or from Extra, is left
// as it is, and so is every request when use_provider_thinking_default is set.
// No default is sent to Sarvam's /v1 API, which accepts only low, medium and
// high. The first request for each model logs the setting sent, or that the
// model runs at Sarvam's default.
func applyThinkingDefault(b *llm.Base, body map[string]any, usesV1API bool) {
	if _, ok := body["reasoning_effort"]; ok {
		return
	}
	if extra, ok := body["extra_body"].(map[string]any); ok {
		if _, ok := extra["reasoning_effort"]; ok {
			return
		}
	}
	model, _ := body["model"].(string)
	var def map[string]map[string]any
	if effort, ok := thinkingDefaults[model]; ok && !usesV1API {
		def = map[string]map[string]any{"extra_body": {"reasoning_effort": effort}}
	}
	// The default names the field as part of the extra body, which is sent at
	// the top level of the request.
	fields := map[string]any{}
	b.ApplyThinkingDefault(fields, model, def, slices.Contains(reasoningModels, model),
		"Sarvam", "ReasoningEffort in sarvam.LLMConfig")
	if extra, ok := fields["extra_body"].(map[string]any); ok {
		maps.Copy(body, extra)
	}
}

// llmBaseURL is the API base model is served under: /v1 for the models still
// served there, /v2 for every other.
func llmBaseURL(model string) string {
	if slices.Contains(v1Models, model) {
		return llmAPIBase + "/v1"
	}
	return llmAPIBase + "/v2"
}

// finishRequest leaves off the fields Sarvam does not take, whether the
// request or the Extra fields carried them. Sarvam documents only max_tokens,
// so max_completion_tokens, from the Extra fields or else the configured one,
// is sent under that name; a max_tokens the request already carries wins.
func finishRequest(body map[string]any, configured *int) {
	delete(body, "stream_options")
	delete(body, "service_tier")
	maxCompletion, given := body["max_completion_tokens"]
	delete(body, "max_completion_tokens")
	if !given && configured != nil {
		maxCompletion, given = *configured, true
	}
	if _, ok := body["max_tokens"]; ok || !given {
		return
	}
	if n, ok := wholeNumber(maxCompletion); ok {
		body["max_tokens"] = n
	}
}

// wholeNumber reads v as a whole number, as a decoded or a Go value carries it.
func wholeNumber(v any) (int, bool) {
	switch n := v.(type) {
	case int:
		return n, true
	case int64:
		return int(n), true
	case float64:
		if n == float64(int(n)) {
			return int(n), true
		}
	}
	return 0, false
}

// editRequest gives a request Sarvam's own controls, on the models that take
// them.
func (s *LLMSettings) editRequest(body map[string]any) {
	model := s.Model.Or("")
	if slices.Contains(wikiGroundingModels, model) {
		if grounding, ok := s.WikiGrounding.Value(); ok {
			body["wiki_grounding"] = grounding
		}
	}
	if slices.Contains(reasoningModels, model) {
		if effort, ok := s.ReasoningEffort.Value(); ok {
			body["reasoning_effort"] = effort
		}
	}
}

// checkRequest refuses a turn the model cannot serve, naming why, so the error
// says what to change rather than the request failing on Sarvam's side or the
// setting being dropped without a word.
func (s *LLMSettings) checkRequest(p chat.Params) error {
	if err := checkToolParameters(p); err != nil {
		return err
	}
	if err := s.checkVisionSupport(p); err != nil {
		return err
	}
	return s.checkCapabilitySupport()
}

// checkToolParameters refuses a tool_choice sent without tools to choose from.
func checkToolParameters(p chat.Params) error {
	if !p.ToolChoice.IsZero() && len(p.Tools) == 0 {
		return errToolChoiceWithoutTools
	}
	return nil
}

// checkVisionSupport refuses an image sent to a model that cannot see.
func (s *LLMSettings) checkVisionSupport(p chat.Params) error {
	model := s.Model.Or("")
	if slices.Contains(visionModels, model) {
		return nil
	}
	for _, m := range p.Messages {
		for _, part := range m.ContentParts {
			if part.Type == partTypeImageURL {
				return fmt.Errorf("sarvam: model %q %w", model, errNoImageInput)
			}
		}
	}
	return nil
}

// checkCapabilitySupport refuses a reasoning effort or wiki grounding set on a
// model that does not take it.
func (s *LLMSettings) checkCapabilitySupport() error {
	model := s.Model.Or("")
	if _, ok := s.ReasoningEffort.Value(); ok && !slices.Contains(reasoningModels, model) {
		return fmt.Errorf("sarvam: model %q %w", model, errNoReasoningEffort)
	}
	if _, ok := s.WikiGrounding.Value(); ok && !slices.Contains(wikiGroundingModels, model) {
		return fmt.Errorf("sarvam: model %q %w", model, errNoWikiGrounding)
	}
	return nil
}
