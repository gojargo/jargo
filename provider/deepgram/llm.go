package deepgram

import (
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"

	"github.com/gojargo/jargo"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/provider/openai/chat"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/service/settings"
)

const (
	// llmName labels the LLM service.
	llmName = "DeepgramLLM"
	// defaultLLMBaseURL is Deepgram's API, which serves its hosted LLMs on the
	// OpenAI-compatible /v1/think endpoint.
	defaultLLMBaseURL = "https://api.deepgram.com/v1"
	// defaultLLMModel is the model the LLM service runs by default.
	defaultLLMModel = "think-fast"
)

// errMissingLLMAPIKey is returned for an LLM configuration with no API key.
var errMissingLLMAPIKey = errors.New("deepgram: the LLM requires an api_key")

// unsupportedLLMSettings are the settings with no /v1/think request field. The
// endpoint rejects any field it does not accept, so these are left out of the
// request.
//
//nolint:gochecknoglobals // a fixed table
var unsupportedLLMSettings = []string{
	"frequency_penalty",
	"presence_penalty",
	"seed",
	"top_p",
	"max_tokens",
	"max_completion_tokens",
}

// LLMConfig configures a Deepgram LLM service: what the OpenAI-compatible
// endpoint takes, the reasoning effort and the Model Improvement Program
// opt-out. The model defaults to think-fast.
type LLMConfig struct {
	chat.LLMConfig
	// ReasoningEffort is how much the model reasons before answering: "none",
	// "minimal", "low", "medium" or "high". Values other than "none" add
	// reasoning tokens and latency, so leave it empty or "none" for
	// think-fast. Empty leaves Deepgram's default in place.
	ReasoningEffort string `validate:"omitempty,oneof=none minimal low medium high"`
	// MipOptOut opts out of the Deepgram Model Improvement Program; nil sends
	// nothing. See https://dpgr.am/deepgram-mip for pricing impacts before
	// setting it to true. think-fast is always in the program and rejects
	// true.
	MipOptOut *bool
}

// Validate reports whether the configuration is usable: it needs an API key.
func (c LLMConfig) Validate() error {
	if err := validate.Struct(c); err != nil {
		return err
	}
	if c.APIKey == "" {
		return errMissingLLMAPIKey
	}
	return nil
}

// LLMSettings is the Deepgram LLM configuration that can change while the
// pipeline runs, through an LLMUpdateSettingsFrame: the OpenAI-compatible
// settings, plus the reasoning effort.
type LLMSettings struct {
	chat.LLMSettings
	// ReasoningEffort is how much the model reasons before answering. No value
	// leaves Deepgram's default in place.
	ReasoningEffort settings.Opt[string] `settings:"reasoning_effort"`
}

// LLMService is the Deepgram LLM service NewLLM builds.
type LLMService struct {
	*chat.LLMService
}

// NewLLM builds an LLM service for Deepgram-hosted models, through the
// OpenAI-compatible /v1/think endpoint.
//
// /v1/think takes an OpenAI chat-completions request authorized with
// "Token <key>", and rejects any field it does not accept. Of the settings,
// the model, the temperature and the reasoning effort reach it. The token
// bounds, top_p, the seed and the penalties are left out with a warning, as
// are a context's tool choice, a service tier and a response schema. Message
// content must be plain text (no images or content-part arrays), and every
// tool needs a description. think-fast rejects the developer role, so a
// developer message is sent as a user message.
func NewLLM(cfg LLMConfig) *LLMService {
	s := &LLMService{}
	s.LLMService = buildLLM(cfg, llm.WithSelf(s))
	return s
}

// buildLLM builds the service NewLLM returns, registering the service opts
// names as the processor the pipeline runs.
func buildLLM(cfg LLMConfig, opts ...llm.Option) *chat.LLMService {
	compat := cfg.LLMConfig
	// The OpenAI request has no mip_opt_out field, so it travels with the
	// extra fields.
	if cfg.MipOptOut != nil {
		compat.MergeExtra(map[string]any{"mip_opt_out": *cfg.MipOptOut})
	}
	live := &LLMSettings{ReasoningEffort: settings.Cleared[string]()}
	if cfg.ReasoningEffort != "" {
		live.ReasoningEffort = settings.Set(cfg.ReasoningEffort)
	}
	think := &thinkRequest{live: live, warned: map[string]bool{}}
	return chat.NewCompatLLM(chat.Compat{
		Name:             llmName,
		BaseURL:          defaultLLMBaseURL,
		DefaultModel:     defaultLLMModel,
		Shaper:           thinkShaper{},
		NoDeveloperRole:  true,
		NoResponseSchema: true,
		Settings:         live,
		Request:          think.edit,
	}, compat, opts...)
}

// thinkShaper addresses Deepgram's /think endpoint, which takes the
// chat-completions body, with Deepgram's Token authorization.
type thinkShaper struct{}

func (thinkShaper) Endpoint(baseURL string) string { return baseURL + "/think" }

func (thinkShaper) Authorize(req *http.Request, apiKey string) {
	req.Header.Set("Authorization", "Token "+apiKey)
	// Before DefaultHeaders, which may name another client.
	req.Header.Set("User-Agent", jargo.UserAgent())
}

// thinkRequest shapes each request into what /v1/think accepts.
type thinkRequest struct {
	live *LLMSettings
	// mu guards warned: a request may be built while another is.
	mu sync.Mutex
	// warned holds what has been warned about, so each is warned about once.
	warned map[string]bool
}

// edit leaves out what /v1/think does not accept, warning about what was set,
// and adds the reasoning effort when one is set. It runs with the settings
// read-locked.
func (t *thinkRequest) edit(body map[string]any) {
	live := t.live
	for name, set := range map[string]bool{
		"frequency_penalty":     isSet(live.FrequencyPenalty),
		"presence_penalty":      isSet(live.PresencePenalty),
		"seed":                  isSet(live.Seed),
		"top_p":                 isSet(live.TopP),
		"max_tokens":            isSet(live.MaxTokens),
		"max_completion_tokens": isSet(live.MaxCompletionTokens),
	} {
		if set {
			t.warnUnsupported(name)
		}
	}
	// A bound an inference is given travels as max_completion_tokens; with no
	// such setting, it is the inference's.
	if _, ok := body["max_completion_tokens"]; ok && !isSet(live.MaxCompletionTokens) {
		t.warnUnsupported("max_tokens")
	}
	for _, name := range unsupportedLLMSettings {
		delete(body, name)
	}
	if _, ok := body["service_tier"]; ok {
		t.warnUnsupported("service_tier")
		delete(body, "service_tier")
	}
	if _, ok := body["tool_choice"]; ok {
		t.warnUnsupported("tool_choice")
		delete(body, "tool_choice")
	}
	if effort, ok := live.ReasoningEffort.Value(); ok {
		body["reasoning_effort"] = effort
	}
}

// warnUnsupported warns, once, that /v1/think does not take name.
func (t *thinkRequest) warnUnsupported(name string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.warned[name] {
		return
	}
	t.warned[name] = true
	slog.Warn(fmt.Sprintf("%s: Deepgram /v1/think does not support %s; ignoring", llmName, name))
}

// isSet reports whether a setting holds a value.
func isSet[T any](o settings.Opt[T]) bool {
	_, ok := o.Value()
	return ok
}
