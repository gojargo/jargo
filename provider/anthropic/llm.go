package anthropic

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"regexp"
	"strconv"
	"strings"

	sdk "github.com/anthropics/anthropic-sdk-go"
	"github.com/anthropics/anthropic-sdk-go/option"
	"github.com/anthropics/anthropic-sdk-go/packages/ssestream"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/service/llm/adapter"
	"github.com/gojargo/jargo/tasks"
)

// LLMService is a streaming Anthropic LLM processor.
type LLMService struct {
	*llm.Base
	client sdk.Client
	// live is what an LLMUpdateSettingsFrame may change while the pipeline runs.
	// It is seeded from the config, and is what every request is built from.
	live *LLMSettings
	// adapter converts the conversation into the request Anthropic takes.
	adapter Adapter
}

// NewLLM builds an Anthropic LLM service.
func NewLLM(cfg Config) *LLMService {
	return NewLLMWithOptions("AnthropicLLM", cfg, nil)
}

// clientOptions builds the SDK client options for cfg, with extra appended.
func clientOptions(cfg Config, extra ...option.RequestOption) []option.RequestOption {
	var opts []option.RequestOption
	if cfg.APIKey != "" {
		opts = append(opts, option.WithAPIKey(cfg.APIKey))
	}
	if cfg.BaseURL != "" {
		opts = append(opts, option.WithBaseURL(cfg.BaseURL))
	}
	if cfg.RequestTimeout > 0 {
		opts = append(opts, option.WithRequestTimeout(cfg.RequestTimeout))
	}
	if cfg.MaxRetries > 0 {
		opts = append(opts, option.WithMaxRetries(cfg.MaxRetries))
	}
	return append(opts, extra...)
}

// NewLLMWithOptions builds an Anthropic LLM service named name with
// requestOptions, extra SDK request options, appended. It backs alternative
// Anthropic backends (such as Google Vertex) that authorize
// and address requests through an SDK option rather than an API key; opts
// configure the service base, and a backend with a type of its own passes
// llm.WithSelf.
func NewLLMWithOptions(
	name string, cfg Config, requestOptions []option.RequestOption, opts ...llm.Option,
) *LLMService {
	s := &LLMService{
		client: sdk.NewClient(clientOptions(cfg, requestOptions...)...),
		live:   newLLMSettings(cfg),
	}
	s.Base = llm.New(name, s, opts...)
	s.Base.SetModel(s.live.Model.Or(""))
	return s
}

// newParams builds the request params shared by both generation paths from the
// settings as they stand.
func (s *LLMService) newParams(
	ctx context.Context, convo *frames.LLMContext, opts adapter.Options,
) (sdk.MessageNewParams, error) {
	return s.newParamsFrom(ctx, s.requestSettings(), convo, opts)
}

// newParamsFrom builds the request params from rs: model, token cap, the
// converted conversation, sampling controls and the system prompt.
func (s *LLMService) newParamsFrom(
	ctx context.Context, rs requestSettings, convo *frames.LLMContext, opts adapter.Options,
) (sdk.MessageNewParams, error) {
	opts.EnablePromptCaching = rs.cachePrompt
	opts.SystemPromptCacheTTL = rs.systemPromptCacheTTL
	// A model without assistant-prefill support rejects a request whose message
	// list ends with an assistant message; give it a trailing user turn.
	opts.EnsureLastMessageIsUser = !supportsPrefill(rs.model)
	p, err := s.adapter.LLMInvocationParams(ctx, convo, opts)
	if err != nil {
		return sdk.MessageNewParams{}, err
	}
	params := sdk.MessageNewParams{
		Model:       rs.model,
		MaxTokens:   rs.maxTokens,
		Messages:    p.Messages,
		System:      p.System,
		Tools:       p.Tools,
		Temperature: rs.temperature,
		TopP:        rs.topP,
		TopK:        rs.topK,
	}
	if rs.thinkingSet {
		params.Thinking = rs.thinking
	}
	if rs.effort != "" {
		params.OutputConfig.Effort = sdk.OutputConfigEffort(rs.effort)
	}
	// Applied last, so an explicit thinking or effort setting, from the
	// settings or from Extra, wins over the low-latency default.
	s.applyThinkingDefault(&params, rs)
	return params, nil
}

// extraConfiguresThinking reports whether the extra request fields set thinking
// or an effort, either of which decides how much the model thinks.
func extraConfiguresThinking(extra map[string]any) bool {
	if _, ok := extra["thinking"]; ok {
		return true
	}
	if _, ok := extra["output_config.effort"]; ok {
		return true
	}
	outputConfig, ok := extra["output_config"].(map[string]any)
	if !ok {
		return false
	}
	_, ok = outputConfig["effort"]
	return ok
}

// applyThinkingDefault sends the model its thinking default when no reasoning
// is configured.
//
// It applies the model's entry in thinkingDefaults, if it has one. A request
// that already sets thinking or an effort, from the config or from Extra, is
// left as it is, since the two together decide how much the model thinks. So is
// every request when UseProviderThinkingDefault is set. The first request for
// each model logs the setting sent, or that the model runs at Anthropic's
// default, warning for an unlisted Claude model.
func (s *LLMService) applyThinkingDefault(params *sdk.MessageNewParams, rs requestSettings) {
	if rs.thinkingSet || rs.effort != "" || extraConfiguresThinking(rs.extra) {
		return
	}
	name := modelName(rs.model)
	var def map[string]map[string]any
	if d, ok := thinkingDefaults[name]; ok {
		def = d.fields()
	}
	fields := map[string]any{}
	s.ApplyThinkingDefault(fields, rs.model, def, strings.HasPrefix(name, "claude-"),
		"Anthropic", "Thinking or Effort in anthropic.Config")
	if oc, ok := fields[fieldOutputConfig].(map[string]any); ok {
		if effort, ok := oc["effort"].(string); ok {
			params.OutputConfig.Effort = sdk.OutputConfigEffort(effort)
		}
	}
	if th, ok := fields[fieldThinking].(map[string]any); ok {
		switch th["type"] {
		case thinkingBetweenTools:
			params.Thinking = sdk.ThinkingConfigParamUnion{OfBetweenTools: &sdk.ThinkingConfigBetweenToolsParam{}}
		case thinkingDisabled:
			params.Thinking = sdk.ThinkingConfigParamUnion{OfDisabled: &sdk.ThinkingConfigDisabledParam{}}
		}
	}
}

// reportUsage reports a response's usage, unless it counted no tokens at all:
// an all-zero report says nothing about what the response cost. A service calls
// it however the response ended. One that failed reports the counts the stream
// had reached, and one that was interrupted reports completionEstimate as its
// completion count, since the stream was cut off before its final usage report.
func (s *LLMService) reportUsage(ctx context.Context, u sdk.Usage, completionEstimate int64) error {
	usage, ok := turnUsage(u, completionEstimate, ctx.Err() != nil)
	if !ok {
		return nil
	}
	return s.PushTokenUsage(ctx, usage)
}

// turnUsage is the usage a response reports, and whether it counted any tokens
// at all. An interrupted response counts completionEstimate as its completion
// tokens and reports no reasoning count, which only a complete report carries.
func turnUsage(u sdk.Usage, completionEstimate int64, interrupted bool) (frames.LLMTokenUsage, bool) {
	if interrupted {
		u.OutputTokens = completionEstimate
	}
	if u.InputTokens == 0 && u.OutputTokens == 0 && u.CacheCreationInputTokens == 0 && u.CacheReadInputTokens == 0 {
		return frames.LLMTokenUsage{}, false
	}
	out := toUsage(u)
	if interrupted {
		out.ReasoningTokens = nil
	}
	return out, true
}

// wordSeparators splits text into the words its token count is estimated from.
//
//nolint:gochecknoglobals // compiled once, read-only
var wordSeparators = regexp.MustCompile(`[^\p{L}\p{N}_]+`)

// estimateTokens estimates how many tokens text is, from its word count. It is
// what an interrupted response reports as its completion count.
func estimateTokens(text string) int64 {
	return int64(float64(len(wordSeparators.Split(text, -1))) * 1.3)
}

// estimateEvent is the completion tokens a stream event's output is estimated
// at: its answer text or its tool-call arguments.
func estimateEvent(event sdk.MessageStreamEventUnion) int64 {
	delta, ok := event.AsAny().(sdk.ContentBlockDeltaEvent)
	if !ok {
		return 0
	}
	switch d := delta.Delta.AsAny().(type) {
	case sdk.TextDelta:
		return estimateTokens(d.Text)
	case sdk.InputJSONDelta:
		return estimateTokens(d.PartialJSON)
	}
	return 0
}

// toUsage converts the SDK's per-request usage into the pipeline's token usage.
func toUsage(u sdk.Usage) frames.LLMTokenUsage {
	out := frames.LLMTokenUsage{
		PromptTokens:        u.InputTokens,
		CompletionTokens:    u.OutputTokens,
		CacheReadTokens:     new(u.CacheReadInputTokens),
		CacheCreationTokens: new(u.CacheCreationInputTokens),
		// The input count is reported net of the cache, so the cached tokens are
		// added back: the total stays the gross figure, comparable with a
		// service whose provider supplies it that way already.
		TotalTokens: u.InputTokens + u.CacheCreationInputTokens + u.CacheReadInputTokens + u.OutputTokens,
	}
	// Thinking tokens are part of the output count, reported apart when the
	// response says how many there were.
	if u.OutputTokensDetails.JSON.ThinkingTokens.Valid() {
		out.ReasoningTokens = new(u.OutputTokensDetails.ThinkingTokens)
	}
	return out
}

// Generate streams a response for the conversation, emitting each text delta.
// It accumulates the stream so it can report the turn's token usage once the
// response completes.
func (s *LLMService) Generate(ctx context.Context, convo *frames.LLMContext, emit llm.Emit) (err error) {
	// Usage is reported however the response ends. An interruption cuts the
	// stream off before its final usage report, so the completion count is
	// estimated from the output streamed until then.
	var acc sdk.Message
	var completionEstimate int64
	defer func() {
		if uerr := s.reportUsage(ctx, acc.Usage, completionEstimate); uerr != nil {
			err = errors.Join(err, uerr)
		}
	}()
	rs := s.requestSettings()
	params, err := s.newParamsFrom(ctx, rs, convo, adapter.Options{SystemInstruction: s.SystemInstruction()})
	if err != nil {
		return err
	}
	// A text-only generation advertises no tools, so the model has nothing to
	// call and a reported call would be the provider inventing one.
	params.Tools = nil
	s.StartTTFBMetrics()
	stream := s.newStream(ctx, params, rs)
	for nextEvent(stream) {
		event := stream.Current()
		if carriesModelOutput(event) {
			s.StopTTFBMetrics(ctx)
		}
		if err := acc.Accumulate(event); err != nil {
			return err
		}
		completionEstimate += estimateEvent(event)
		if err := s.pushThought(ctx, event); err != nil {
			return err
		}
		s.handleStreamStopReason(ctx, event)
		delta, ok := event.AsAny().(sdk.ContentBlockDeltaEvent)
		if !ok {
			continue
		}
		text, ok := delta.Delta.AsAny().(sdk.TextDelta)
		if !ok || text.Text == "" {
			continue
		}
		if err := emit(text.Text); err != nil {
			return err
		}
	}
	if err := stream.Err(); err != nil {
		return llm.AsCompletionTimeout(ctx, err)
	}
	return nil
}

// newStream sends a streamed request. The request is waited for off the
// session's loop; the events are read with nextEvent.
func (s *LLMService) newStream(
	ctx context.Context, params sdk.MessageNewParams, rs requestSettings,
) *ssestream.Stream[sdk.MessageStreamEventUnion] {
	var stream *ssestream.Stream[sdk.MessageStreamEventUnion]
	tasks.Await(func() { stream = s.client.Messages.NewStreaming(ctx, params, s.requestOpts(rs)...) })
	return stream
}

// nextEvent waits for the stream's next event off the session's loop, so the
// session runs on while the model is producing, and reports whether there is
// one. The caller handles the event on the loop.
func nextEvent(stream *ssestream.Stream[sdk.MessageStreamEventUnion]) bool {
	var ok bool
	tasks.Await(func() { ok = stream.Next() })
	return ok
}

// pushThought pushes the thought frames a stream event carries, if any.
//
// A thinking block opens a thought, each thinking delta is a chunk of its text,
// and the signature delta Anthropic sends just before the block closes ends it,
// carrying the signature with it. The thought is asked back into the
// conversation as this provider's own message: a thinking block has to be
// handed back on the next turn, signature intact, for the model to carry its
// reasoning across a tool call.
func (s *LLMService) pushThought(ctx context.Context, event sdk.MessageStreamEventUnion) error {
	var f frames.Frame
	switch ev := event.AsAny().(type) {
	case sdk.ContentBlockStartEvent:
		if ev.ContentBlock.Type != "thinking" {
			return nil
		}
		start, err := frames.NewLLMThoughtStartFrame(true, s.adapter.IDForLLMSpecificMessages())
		if err != nil {
			return err
		}
		f = start
	case sdk.ContentBlockDeltaEvent:
		switch d := ev.Delta.AsAny().(type) {
		case sdk.ThinkingDelta:
			f = frames.NewLLMThoughtTextFrame(d.Thinking)
		case sdk.SignatureDelta:
			end := frames.NewLLMThoughtEndFrame()
			end.Signature = d.Signature
			f = end
		default:
			return nil
		}
	default:
		return nil
	}
	return s.PushFrame(ctx, f, processor.Downstream)
}

// handleStreamStopReason passes a streamed message_delta's stop reason to
// handleStopReason. Every other event is left alone.
func (s *LLMService) handleStreamStopReason(ctx context.Context, event sdk.MessageStreamEventUnion) {
	if ev, ok := event.AsAny().(sdk.MessageDeltaEvent); ok {
		s.handleStopReason(ctx, ev.Delta.StopReason, ev.Delta.StopDetails)
	}
}

// handleStopReason logs why Claude stopped generating, when it stopped for a
// notable reason.
//
// Anything other than a normal stop leaves the turn short of what the model
// would otherwise have said: the request was refused, or the output hit the
// token limit or the context window. Whatever text did arrive is still passed
// on. reason and details come from a streamed message_delta or from a complete
// message, which both carry them.
func (s *LLMService) handleStopReason(ctx context.Context, reason sdk.StopReason, details sdk.RefusalStopDetails) {
	switch reason {
	case "", sdk.StopReasonEndTurn, sdk.StopReasonToolUse, sdk.StopReasonStopSequence:
		return
	default:
	}
	var detail string
	if details.Category != "" {
		detail = fmt.Sprintf(" (%s)", details.Category)
	}
	slog.WarnContext(ctx, fmt.Sprintf("response incomplete, the model stopped for %s%s", reason, detail),
		"processor", s.Name())
}

// interleavedThinkingBeta is the Anthropic beta that lets a model think between
// the tool calls of one turn, rather than only before the first of them.
const interleavedThinkingBeta = "interleaved-thinking-2025-05-14"

// interleavedThinking opts a request into interleaved thinking. Every request
// carries it, whether or not thinking is configured: it changes nothing for a
// model that does not think, and a model that thinks by default needs it to
// keep reasoning across a sequence of tool calls. It is added to any beta the
// caller already asked for rather than replacing it.
func interleavedThinking() option.RequestOption {
	return option.WithHeaderAdd("anthropic-beta", interleavedThinkingBeta)
}

// requestOpts is what every request this service makes is sent with: the
// interleaved-thinking beta and the settings' extra request fields.
func (s *LLMService) requestOpts(rs requestSettings) []option.RequestOption {
	opts := []option.RequestOption{interleavedThinking()}
	for k, v := range rs.extra {
		opts = append(opts, option.WithJSONSet(k, v))
	}
	return opts
}

// carriesModelOutput reports whether a stream event holds output the model
// produced. The events that open the stream (message_start, ping) carry none,
// so TTFB ends at the first content block. A thinking block counts: reasoning
// is output, so it ends TTFB just as answer text would.
func carriesModelOutput(event sdk.MessageStreamEventUnion) bool {
	switch event.AsAny().(type) {
	case sdk.ContentBlockStartEvent, sdk.ContentBlockDeltaEvent:
		return true
	default:
		return false
	}
}

// timeEvent ends the TTFB at the first event carrying model output, and the
// TTFAT at a tool call's start: a turn that only calls tools produces no answer
// text, so the call itself is what the caller gets and TTFAT ends there rather
// than going unmeasured.
func (s *LLMService) timeEvent(ctx context.Context, event sdk.MessageStreamEventUnion) {
	if carriesModelOutput(event) {
		s.StopTTFBMetrics(ctx)
	}
	if start, ok := event.AsAny().(sdk.ContentBlockStartEvent); ok && start.ContentBlock.Type == "tool_use" {
		s.StopTTFATMetrics(ctx)
	}
}

// GenerateWithTools streams a response that may request tool calls. It emits
// text deltas to the sink as they arrive and, once the turn completes, reports
// each tool-use block the model produced. The conversation's tools are sent on
// the request, and any tool-use / tool-result turns already in the context are
// replayed as the matching Anthropic blocks.
func (s *LLMService) GenerateWithTools(ctx context.Context, convo *frames.LLMContext, sink llm.Sink) (err error) {
	// Usage is reported however the response ends; see Generate.
	var acc sdk.Message
	var completionEstimate int64
	defer func() {
		if uerr := s.reportUsage(ctx, acc.Usage, completionEstimate); uerr != nil {
			err = errors.Join(err, uerr)
		}
	}()
	rs := s.requestSettings()
	params, err := s.newParamsFrom(ctx, rs, convo, adapter.Options{SystemInstruction: s.SystemInstruction()})
	if err != nil {
		return err
	}

	s.StartTTFBMetrics()
	stream := s.newStream(ctx, params, rs)
	for nextEvent(stream) {
		event := stream.Current()
		s.timeEvent(ctx, event)
		if err := acc.Accumulate(event); err != nil {
			return err
		}
		completionEstimate += estimateEvent(event)
		if err := s.pushThought(ctx, event); err != nil {
			return err
		}
		s.handleStreamStopReason(ctx, event)
		// Emit text deltas live so first-token latency is unaffected by the
		// tool-use blocks accumulated for the post-stream harvest below.
		if delta, ok := event.AsAny().(sdk.ContentBlockDeltaEvent); ok {
			if text, ok := delta.Delta.AsAny().(sdk.TextDelta); ok && text.Text != "" {
				if err := sink.Text(text.Text); err != nil {
					return err
				}
			}
		}
	}
	if err := stream.Err(); err != nil {
		return llm.AsCompletionTimeout(ctx, err)
	}
	for _, blk := range acc.Content {
		if blk.Type == "tool_use" {
			if err := sink.Tool(frames.ToolCall{ID: blk.ID, Name: blk.Name, Args: blk.Input}); err != nil {
				return err
			}
		}
	}
	return nil
}

// RunInference answers the conversation once, off to the side of the pipeline:
// no streaming, no frames, just the text. It implements llm.Inferencer.
func (s *LLMService) RunInference(
	ctx context.Context, convo *frames.LLMContext, opts llm.InferenceOptions,
) (string, error) {
	// The call's own instruction, or else the service's: an inference is still
	// this service answering.
	instruction := opts.SystemInstruction
	if instruction == "" {
		instruction = s.SystemInstruction()
	}
	// Built the way a streamed turn is, tools included: the API refuses a
	// conversation holding tool_use or tool_result blocks without the tools.
	rs := s.requestSettings()
	params, err := s.newParamsFrom(ctx, rs, convo, adapter.Options{SystemInstruction: instruction})
	if err != nil {
		return "", err
	}
	if opts.MaxTokens > 0 {
		params.MaxTokens = int64(opts.MaxTokens)
	}
	if schema := s.CheckResponseSchema(ctx, opts.ResponseSchema); schema != nil {
		var m map[string]any
		if err = json.Unmarshal(schema, &m); err != nil {
			return "", fmt.Errorf("anthropic: response schema: %w", err)
		}
		params.OutputConfig.Format = sdk.JSONOutputFormatParam{Schema: m}
	}
	// The request and its answer are waited for off the session's loop.
	var msg *sdk.Message
	tasks.Await(func() { msg, err = s.client.Messages.New(ctx, params, s.requestOpts(rs)...) })
	if err != nil {
		return "", llm.AsCompletionTimeout(ctx, err)
	}
	s.handleStopReason(ctx, msg.StopReason, msg.StopDetails)
	for _, blk := range msg.Content {
		if text := blk.Text; text != "" {
			return text, nil
		}
	}
	return "", nil
}

// SupportsResponseSchema implements llm.ResponseSchemaSupporter.
func (s *LLMService) SupportsResponseSchema() bool { return true }

// modelVersion reads the generation out of a Claude model id: "claude-3-5-sonnet"
// is 3.5 and "claude-sonnet-4-5" 4.5. A minor version is at most two digits, so
// a date suffix is not taken for one.
//
//nolint:gochecknoglobals // a compiled pattern
var modelVersion = regexp.MustCompile(`claude(?:-[a-z]+)?-(\d+)(?:-(\d{1,2})(?:[^\d]|$))?`)

// ModelSupportsResponseSchema implements llm.ResponseSchemaSupporter.
// Structured outputs arrived with the 4.5 models. A model id without a
// version, such as a preview, is assumed to support them.
func (s *LLMService) ModelSupportsResponseSchema(model string) bool {
	m := modelVersion.FindStringSubmatch(model)
	if m == nil {
		return true
	}
	major, _ := strconv.Atoi(m[1])
	minor, _ := strconv.Atoi(m[2])
	return major > 4 || (major == 4 && minor >= 5)
}

// prefillSupportedPatterns lists the Claude models that still accept a request
// whose message list ends with an assistant message (assistant prefill).
// Anthropic dropped prefill support in the 4.6-generation models, so this is a
// frozen legacy set; any Claude model not matching it is assumed to reject
// prefill. Patterns are matched as substrings so Bedrock ids like
// "us.anthropic.claude-sonnet-4-6-v1:0" are handled alongside direct ids.
//
//nolint:gochecknoglobals // fixed lookup table
var prefillSupportedPatterns = []string{
	"claude-2",
	"claude-instant",
	"claude-3",
	"claude-opus-4-0",
	"claude-opus-4-1",
	"claude-sonnet-4-0",
	"claude-sonnet-4-5",
	"claude-haiku-4-5",
}

// supportsPrefill reports whether model accepts an assistant-prefilled request.
// Non-Claude models are unaffected and reported as supporting it (so nothing is
// injected); a Claude model is supported only when it matches the frozen legacy
// set above.
func supportsPrefill(model string) bool {
	if !strings.Contains(model, "claude") {
		return true
	}
	for _, p := range prefillSupportedPatterns {
		if strings.Contains(model, p) {
			return true
		}
	}
	return false
}

// LLMAdapter returns the adapter this service converts through, so the base can
// add the tools it implements itself to what every request advertises. It
// implements llm.AdapterHolder.
func (s *LLMService) LLMAdapter() llm.BuiltinToolHolder { return &s.adapter }

// MessagesForLogging renders the conversation as this provider will see it, for
// the generation span. It implements llm.TraceRenderer.
func (s *LLMService) MessagesForLogging(convo *frames.LLMContext) []map[string]any {
	return s.adapter.MessagesForLogging(convo)
}

// ToolsForLogging renders the toolset as this provider will see it, for the
// generation span. It implements llm.TraceRenderer.
func (s *LLMService) ToolsForLogging(schema frames.ToolsSchema) []any {
	return adapter.ToolsForLogging(&s.adapter, schema)
}

// IsPayloadError implements llm.PayloadErrorClassifier: a bad request, one too
// large and an unprocessable one are refusals of what the request carried. The
// rest of the 4xx range (authentication, permissions, a missing model, rate
// limiting) says nothing about the request's content.
func (s *LLMService) IsPayloadError(err error) bool {
	e, ok := errors.AsType[*sdk.Error](err)
	if !ok {
		return false
	}
	switch e.StatusCode {
	case http.StatusBadRequest, http.StatusRequestEntityTooLarge, http.StatusUnprocessableEntity:
		return true
	}
	return false
}
