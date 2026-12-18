package mistral

import (
	"log/slog"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/provider/openai/chat"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/service/settings"
)

// LLMConfig configures a Mistral LLM service: everything the OpenAI-compatible
// endpoint takes, plus the prompt cache key Mistral adds to it.
type LLMConfig struct {
	chat.LLMConfig
	// PromptCacheKey groups the requests of one conversation, so each turn
	// reuses the prompt cache the earlier turns filled. Mistral bills cached
	// prompt tokens at a reduced rate. Use a fresh value per conversation and
	// never share one between conversations. Empty sends none.
	PromptCacheKey string
}

// Validate reports whether the configuration is usable.
func (c LLMConfig) Validate() error { return validate.Struct(c) }

// LLMSettings is what can change while the pipeline runs: the settings every
// OpenAI-compatible service has, plus Mistral's own.
type LLMSettings struct {
	chat.LLMSettings
	// PromptCacheKey is the prompt cache key. See LLMConfig.PromptCacheKey. An
	// empty one, or no value, sends none.
	PromptCacheKey settings.Opt[string] `settings:"prompt_cache_key"`
}

// LLMService is the Mistral LLM service NewLLM builds.
type LLMService struct {
	*chat.LLMService
}

// NewLLM builds a Mistral AI LLM service. Mistral speaks the OpenAI
// chat-completions API, with three departures from it: it has no developer
// role, it constrains the shape of a conversation (which its adapter settles),
// and it reports the calls to make from the whole message history rather than
// from what it just streamed (see dropAnsweredCalls). It also names the
// sampling seed differently, takes fewer of OpenAI's request fields, and adds a
// prompt cache key (see editRequest).
func NewLLM(cfg LLMConfig) *LLMService {
	s := &LLMService{}
	s.LLMService = buildLLM(cfg, llm.WithSelf(s))
	return s
}

// buildLLM builds the service NewLLM returns, registering the
// service opts names as the processor the pipeline runs.
func buildLLM(cfg LLMConfig, opts ...llm.Option) *chat.LLMService {
	live := &LLMSettings{PromptCacheKey: settings.Cleared[string]()}
	if cfg.PromptCacheKey != "" {
		live.PromptCacheKey = settings.Set(cfg.PromptCacheKey)
	}
	return chat.NewCompatLLM(chat.Compat{
		Name:            "MistralLLM",
		BaseURL:         baseURL,
		DefaultModel:    defaultModel,
		NoDeveloperRole: true,
		// The endpoint has no max_completion_tokens field.
		NoMaxCompletionTokens: true,
		Adapter:               &Adapter{},
		Base:                  []llm.Option{llm.WithFunctionCallFilter(dropAnsweredCalls)},
		Settings:              live,
		Request:               live.editRequest,
	}, cfg.LLMConfig, opts...)
}

// editRequest shapes a request the way Mistral takes it. The seed is read
// under a name of its own, so it is sent as random_seed, and as that alone: the
// request is built from the settings as they stand, so a seed an update sets
// is renamed too. Mistral has no use for the usage request, the service tier or
// the completion bound OpenAI's reasoning models read, so they are left off.
// The prompt cache key is added when one is set. The caller's Extra fields are
// merged over all of it.
func (s *LLMSettings) editRequest(body map[string]any) {
	if key := s.PromptCacheKey.Or(""); key != "" {
		body["prompt_cache_key"] = key
	}
	if seed, ok := body["seed"]; ok {
		body["random_seed"] = seed
		delete(body, "seed")
	}
	delete(body, "stream_options")
	delete(body, "service_tier")
	delete(body, "max_completion_tokens")
}

// dropAnsweredCalls keeps only the calls the conversation has no result for.
//
// Most providers report a call once, from the chunks streamed as the model
// makes it, and the completion that answers the call's result does not report
// it again. Mistral reports the calls it finds across the whole message
// history, so that second completion asks for the same call a second time.
// Running it again would repeat whatever the tool did: send the message twice,
// start the playback twice, dispatch twice.
//
// A call whose result is already in the conversation has therefore been made
// already, and is dropped. That covers a call still running as well as one that
// has reported, because the result message is written when the call starts.
func dropAnsweredCalls(calls []frames.FunctionCallFromLLM) []frames.FunctionCallFromLLM {
	answered := make(map[string]struct{})
	if convo := calls[0].Context; convo != nil {
		for _, m := range convo.Messages() {
			for _, r := range m.ToolResults {
				answered[r.ID] = struct{}{}
			}
		}
	}
	kept := make([]frames.FunctionCallFromLLM, 0, len(calls))
	for _, c := range calls {
		// An id is what pairs a call to its result, so a call without one cannot
		// be matched to anything and is left to run.
		if _, done := answered[c.ToolCallID]; done && c.ToolCallID != "" {
			slog.Debug("dropping a function call the conversation has already answered",
				"function", c.FunctionName, "tool_call_id", c.ToolCallID)
			continue
		}
		kept = append(kept, c)
	}
	return kept
}
