package responses

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/sse"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/provider/openai/chat"
	"github.com/gojargo/jargo/provider/openai/internal/apierror"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/service/llm/adapter"
	"github.com/gojargo/jargo/service/settings"
)

// HTTPLLMService streams a Responses turn over one request.
type HTTPLLMService struct {
	*llm.Base
	cfg Config
	// live is what an LLMUpdateSettingsFrame may change while the pipeline runs.
	// It is seeded from cfg, and is what every request is built from.
	live *LLMSettings
	// store is what an update is merged into: live itself, or the variant's
	// own settings, which embed it.
	store   any
	http    *http.Client
	variant HTTPVariant
	// adapter converts each conversation into a request. It is held rather than
	// built per request, since it carries the tools the service implements
	// itself.
	adapter Adapter
}

// HTTPVariant adapts the HTTP service to a server that speaks the Responses
// protocol with departures from OpenAI's. Every hook is optional, and one left
// nil keeps the OpenAI behavior.
type HTTPVariant struct {
	// Name labels the service in logs, metrics and traces.
	Name string
	// ThinkingDefault replaces the lowest-effort default OpenAI models get. It
	// is called on each request body, as JSON fields, after Extra, and decides
	// for itself whether the body already configures reasoning. report is the
	// service, for reporting what it sent.
	ThinkingDefault func(body map[string]any, model string, report ThinkingReporter)
	// Request edits each request body last, as JSON fields.
	Request func(body map[string]any)
	// Events returns a filter for one response's event stream. It is given each
	// event as sent and returns the events to handle in its place, which may be
	// none, or ones it held back earlier.
	Events func() func(data []byte) [][]byte
	// Usage adjusts the token usage of a response, given the usage object as
	// sent, for a server that reports fields OpenAI does not.
	Usage func(raw json.RawMessage, tokens *frames.LLMTokenUsage)
	// Settings, when set, is the runtime settings of a server that has some of
	// its own: a pointer to a struct embedding LLMSettings. The service seeds
	// the embedded LLMSettings from the config and merges every update into the
	// whole struct, so the hooks above can read the server's own fields; they
	// read them through the service's ReadSettings. Nil keeps the shared
	// LLMSettings alone.
	Settings SettingsStore
	// SettingsChanged, when set, is told of every settings change once it is
	// applied, with what changed. An error it returns is reported as a
	// non-fatal error.
	SettingsChanged func(changed settings.Changed) error
}

// UpdateSettings tells the variant of a settings change, implementing
// llm.SettingsUpdater.
func (s *HTTPLLMService) UpdateSettings(_ context.Context, changed settings.Changed) error {
	if s.variant.SettingsChanged == nil {
		return nil
	}
	return s.variant.SettingsChanged(changed)
}

// SettingsStore is the runtime settings of a server with settings of its own,
// given to HTTPVariant.Settings. It is satisfied by a pointer to LLMSettings or
// to a struct embedding it, and by nothing else.
type SettingsStore interface {
	responsesSettings() *LLMSettings
}

// responsesSettings returns the shared settings, for a struct that embeds them
// to satisfy SettingsStore.
func (s *LLMSettings) responsesSettings() *LLMSettings { return s }

// NewHTTPLLM builds a Responses LLM service that streams over a request per
// turn. Prefer NewLLM: the WebSocket service holds one connection open and
// sends only what is new each turn.
func NewHTTPLLM(cfg Config) *HTTPLLMService {
	if cfg.BaseURL == "" {
		cfg.BaseURL = defaultBaseURL
	}
	if cfg.Model == "" {
		cfg.Model = defaultModel
	}
	return NewHTTPVariantLLM(cfg, HTTPVariant{Name: "OpenAIResponsesHTTPLLM"})
}

// NewHTTPVariantLLM builds a Responses HTTP service for a server that departs
// from OpenAI's in the ways v describes. Unlike NewHTTPLLM it leaves an empty
// Model empty, so a server that can choose the model itself is not sent
// OpenAI's default.
func NewHTTPVariantLLM(cfg Config, v HTTPVariant, opts ...llm.Option) *HTTPLLMService {
	if cfg.BaseURL == "" {
		cfg.BaseURL = defaultBaseURL
	}
	live := newLLMSettings(cfg)
	var store any = live
	if v.Settings != nil {
		embedded := v.Settings.responsesSettings()
		*embedded = *live
		live, store = embedded, v.Settings
	}
	s := &HTTPLLMService{cfg: cfg, live: live, store: store, http: &http.Client{}, variant: v}
	s.Base = llm.New(v.Name, s, opts...)
	s.Base.SetModel(cfg.Model)
	s.SetSystemInstruction(cfg.Instructions)
	warnIfReasoningUnsupported(v.Name, cfg)
	return s
}

// Generate streams a completion, emitting each text delta.
func (s *HTTPLLMService) Generate(ctx context.Context, convo *frames.LLMContext, emit llm.Emit) error {
	return s.run(ctx, convo, textSink{emit: emit}, false)
}

// GenerateWithTools streams a completion, reporting text and any tool calls the
// model requests. It implements llm.ToolGenerator.
func (s *HTTPLLMService) GenerateWithTools(ctx context.Context, convo *frames.LLMContext, sink llm.Sink) error {
	return s.run(ctx, convo, sink, true)
}

// RunInference answers the conversation once, off to the side of the pipeline:
// no streaming, no frames, just the text. It implements llm.Inferencer.
func (s *HTTPLLMService) RunInference(
	ctx context.Context, convo *frames.LLMContext, opts llm.InferenceOptions,
) (string, error) {
	opts.ResponseSchema = s.CheckResponseSchema(ctx, opts.ResponseSchema)
	if opts.SystemInstruction == "" {
		opts.SystemInstruction = s.SystemInstruction()
	}
	cfg := requestConfig(s.Base, s.cfg, s.live)
	return runInference(ctx, cfg, &s.adapter, s.http, convo, opts, func(req request) ([]byte, error) {
		return s.encode(cfg, req)
	})
}

// LLMAdapter implements llm.AdapterHolder.
func (s *HTTPLLMService) LLMAdapter() llm.BuiltinToolHolder { return &s.adapter }

// encode renders a request for the wire: the thinking default, Extra over the
// modeled fields, then the variant's edits.
func (s *HTTPLLMService) encode(cfg Config, req request) ([]byte, error) {
	if s.variant.ThinkingDefault == nil && s.variant.Request == nil {
		return cfg.encode(req, s)
	}
	if s.variant.ThinkingDefault == nil {
		cfg.applyThinkingDefault(&req, s)
	}
	raw, err := encodeBody(req, cfg.Extra)
	if err != nil {
		return nil, err
	}
	var body map[string]any
	if err := json.Unmarshal(raw, &body); err != nil {
		return nil, err
	}
	if s.variant.ThinkingDefault != nil {
		s.variant.ThinkingDefault(body, cfg.Model, s)
	}
	if s.variant.Request != nil {
		s.variant.Request(body)
	}
	return json.Marshal(body)
}

// SupportsResponseSchema implements llm.ResponseSchemaSupporter.
func (s *HTTPLLMService) SupportsResponseSchema() bool { return true }

// ModelSupportsResponseSchema implements llm.ResponseSchemaSupporter. OpenAI
// models before gpt-4o-mini and gpt-4o-2024-08-06 cannot enforce a schema.
func (s *HTTPLLMService) ModelSupportsResponseSchema(model string) bool {
	return chat.ModelSupportsResponseSchema(model)
}

// run issues one turn and feeds its event stream to the state machine.
func (s *HTTPLLMService) run(ctx context.Context, convo *frames.LLMContext, sink llm.Sink, withTools bool) error {
	cfg := requestConfig(s.Base, s.cfg, s.live)
	reqBody, err := cfg.newRequest(
		&s.adapter, convo, adapter.Options{SystemInstruction: s.SystemInstruction()}, withTools,
	)
	if err != nil {
		return err
	}
	body, err := s.encode(cfg, reqBody)
	if err != nil {
		return err
	}
	s.StartTTFBMetrics()
	resp, err := s.cfg.post(ctx, s.http, body)
	if err != nil {
		return llm.AsCompletionTimeout(ctx, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return statusError(resp)
	}

	state := newStreamState(sink, "Responses API error")
	state.push = func(f frames.Frame) error { return s.PushFrame(ctx, f, processor.Downstream) }
	scanErr := s.consume(ctx, resp.Body, state)
	// A response cut short or failed is still billed for its tokens.
	s.reportUsage(ctx, state)
	if scanErr != nil && !errors.Is(scanErr, errStreamDone) {
		return scanErr
	}
	if state.model != "" {
		s.SetFullModelName(state.model)
	}
	if state.emptyResponse() {
		reportEmptyResponse(ctx, s.Base, state, nil)
	}
	return nil
}

// consume feeds a response's event stream to the state machine, through the
// variant's filter when it has one. Each event is handled on the session's
// loop, which is let go only while the next one is waited for (see sse.Scan).
func (s *HTTPLLMService) consume(ctx context.Context, r io.Reader, state *streamState) error {
	handle := func(data []byte) error {
		ev, ok := decodeEvent(data)
		if !ok {
			return nil // skip a malformed event rather than ending the turn
		}
		if carriesModelOutput(ev) {
			s.StopTTFBMetrics(ctx)
		}
		if startsFunctionCall(ev) {
			// A turn that only calls tools produces no answer text, so the call
			// itself is what the caller gets and TTFAT ends here rather than
			// going unmeasured.
			s.StopTTFATMetrics(ctx)
		}
		done, err := state.handle(ev)
		if err != nil {
			return err
		}
		if done {
			return errStreamDone
		}
		return nil
	}
	if s.variant.Events == nil {
		return sse.Scan(r, func(data string) error { return handle([]byte(data)) })
	}
	filter := s.variant.Events()
	return sse.Scan(r, func(data string) error {
		for _, ev := range filter([]byte(data)) {
			if err := handle(ev); err != nil {
				return err
			}
		}
		return nil
	})
}

// reportUsage forwards the turn's token accounting, when usage metrics are on.
func (s *HTTPLLMService) reportUsage(ctx context.Context, state *streamState) {
	if state.usage == nil || !s.UsageMetricsEnabled() {
		return
	}
	tokens := state.usage.tokenUsage()
	if s.variant.Usage != nil {
		s.variant.Usage(state.usage.raw, &tokens)
	}
	_ = s.PushTokenUsage(ctx, tokens)
}

// ClassifyError implements processor.ErrorClassifier: a content filter's
// refusal is content the provider refused, not the permanent invalid request
// its status says.
func (s *HTTPLLMService) ClassifyError(err error) errclass.Category { return apierror.Classify(err) }
