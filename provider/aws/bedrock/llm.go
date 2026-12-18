package bedrock

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/bedrockruntime"
	"github.com/aws/aws-sdk-go-v2/service/bedrockruntime/document"
	"github.com/aws/aws-sdk-go-v2/service/bedrockruntime/types"
	"github.com/aws/smithy-go"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/service/llm/adapter"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/text"
)

// LLMService is a streaming Amazon Bedrock LLM processor, speaking the Converse
// API.
type LLMService struct {
	*llm.Base
	cfg    Config
	client *bedrockruntime.Client
	// live is what an LLMUpdateSettingsFrame may change while the pipeline runs.
	// It is seeded from the config, and is what every request is built from.
	live *LLMSettings
	// adapter converts the conversation into the request Converse takes.
	adapter Adapter
}

// NewLLM builds an Amazon Bedrock LLM service. It loads AWS configuration
// (which may read the environment, shared config files or instance metadata),
// so it takes a context and can fail.
func NewLLM(ctx context.Context, cfg Config) (*LLMService, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, cfg.loadOptions()...)
	if err != nil {
		return nil, err
	}
	if awsCfg.Region == "" {
		awsCfg.Region = defaultRegion
	}
	return newLLM(cfg, awsCfg), nil
}

// loadOptions builds the AWS config load options from the static fields. An
// empty Region or empty credentials fall back to the default AWS chain, which
// renews the temporary credentials it hands out.
func (c Config) loadOptions() []func(*awsconfig.LoadOptions) error {
	var opts []func(*awsconfig.LoadOptions) error
	if c.Region != "" {
		opts = append(opts, awsconfig.WithRegion(c.Region))
	}
	if c.AccessKeyID != "" && c.SecretAccessKey != "" {
		opts = append(opts, awsconfig.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(c.AccessKeyID, c.SecretAccessKey, c.SessionToken),
		))
	}
	return opts
}

// newLLM builds the service from a loaded AWS config.
func newLLM(cfg Config, awsCfg aws.Config) *LLMService {
	s := &LLMService{
		cfg:    cfg,
		client: bedrockruntime.NewFromConfig(awsCfg, cfg.ClientOptions...),
		live:   newLLMSettings(cfg),
	}
	s.Base = llm.New("BedrockLLM", s)
	s.Base.SetModel(s.live.Model.Or(""))
	slog.Info("using AWS Bedrock model", "model", s.live.Model.Or(""))
	return s
}

// prefillSupportedPatterns lists the Claude models known to accept a request
// whose message list ends with an assistant message (assistant prefill).
// Anthropic dropped prefill support with the 4.6 generation, so this is a
// frozen legacy set: any Claude model not matching it is assumed to refuse
// prefill. Bedrock model ids read like "us.anthropic.claude-sonnet-4-6-v1:0",
// so the patterns are matched as substrings.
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

// shouldInjectTrailingUserMessage reports whether a request for model whose
// message list ends with an assistant message gets a user message appended:
// for any Claude model not known to support prefill. Other Bedrock models are
// left alone.
func shouldInjectTrailingUserMessage(model string) bool {
	if !strings.Contains(model, "claude") {
		return false
	}
	return !slices.ContainsFunc(prefillSupportedPatterns, func(p string) bool {
		return strings.Contains(model, p)
	})
}

// invocationParams converts the conversation for a request under instruction.
func (s *LLMService) invocationParams(
	ctx context.Context, convo *frames.LLMContext, rs requestSettings, instruction string,
) (Params, error) {
	return s.adapter.LLMInvocationParams(ctx, convo, adapter.Options{
		SystemInstruction:       instruction,
		EnsureLastMessageIsUser: shouldInjectTrailingUserMessage(rs.model),
	})
}

// inferenceConfig holds only the inference parameters that are set: some
// models (Claude Sonnet 4.5, say) refuse certain combinations, such as a
// temperature and a top-p together.
func inferenceConfig(rs requestSettings) *types.InferenceConfiguration {
	var ic types.InferenceConfiguration
	set := false
	if rs.maxTokens != nil {
		ic.MaxTokens = aws.Int32(int32(*rs.maxTokens)) //nolint:gosec // a token bound fits in 32 bits
		set = true
	}
	if rs.temperature != nil {
		ic.Temperature = aws.Float32(float32(*rs.temperature))
		set = true
	}
	if rs.topP != nil {
		ic.TopP = aws.Float32(float32(*rs.topP))
		set = true
	}
	if len(rs.stopSequences) > 0 {
		ic.StopSequences = rs.stopSequences
		set = true
	}
	if !set {
		return nil
	}
	return &ic
}

// outputConfig carries the effort, when one is set.
func outputConfig(rs requestSettings) *types.OutputConfig {
	if rs.effort == "" {
		return nil
	}
	return &types.OutputConfig{Effort: aws.String(rs.effort)}
}

// serviceTier carries the service tier, when one is set.
func serviceTier(rs requestSettings) *types.ServiceTier {
	if rs.serviceTier == "" {
		return nil
	}
	return &types.ServiceTier{Type: types.ServiceTierType(rs.serviceTier)}
}

// noOpTool is the tool advertised when the conversation holds tool use or tool
// results but no tools are defined: Bedrock refuses such a conversation without
// a tool configuration, and a configuration needs at least one tool.
func noOpTool() map[string]any {
	return map[string]any{
		"toolSpec": map[string]any{
			keyName:       noOpToolName,
			"description": "Internal placeholder function. Do not call this function.",
			"inputSchema": map[string]any{keyJSON: map[string]any{
				keyType: "object", "properties": map[string]any{}, "required": []string{},
			}},
		},
	}
}

// noOpToolName is the name of the no-op tool, whose calls are ignored.
const noOpToolName = "no_operation"

// hasToolContent reports whether the messages hold a tool call or a tool result.
func hasToolContent(messages []map[string]any) bool {
	for _, m := range messages {
		for _, item := range contentList(m[keyContent]) {
			b, _ := item.(map[string]any)
			if has(b, keyToolUse) || has(b, keyToolResult) {
				return true
			}
		}
	}
	return false
}

// withCachePoint appends a cache point to blocks unless they carry one already.
func withCachePoint(blocks []map[string]any) []map[string]any {
	if slices.ContainsFunc(blocks, func(b map[string]any) bool { return has(b, keyCachePoint) }) {
		return blocks
	}
	return append(blocks, map[string]any{keyCachePoint: map[string]any{keyType: "default"}})
}

// requestTools is the tools to advertise, and whether they are the no-op tool
// alone.
func requestTools(params Params) ([]map[string]any, bool) {
	if len(params.Tools) == 0 && hasToolContent(params.Messages) {
		return []map[string]any{noOpTool()}, true
	}
	return params.Tools, false
}

// toolChoice puts the conversation's tool choice in Converse's terms. Converse
// has no "none" choice, and one that is not set leaves the model's default.
func toolChoice(choice frames.ToolChoice) types.ToolChoice {
	if choice.Mode() == "auto" {
		return &types.ToolChoiceMemberAuto{Value: types.AutoToolChoice{}}
	}
	if name, ok := choice.FunctionName(); ok {
		return &types.ToolChoiceMemberTool{Value: types.SpecificToolChoice{Name: aws.String(name)}}
	}
	return nil
}

// streamInput builds a ConverseStream request.
func (s *LLMService) streamInput(rs requestSettings, params Params) (*bedrockruntime.ConverseStreamInput, bool, error) {
	tools, usingNoOp := requestTools(params)
	system := params.System
	// Cache points after the system prompt and the tools let a model that caches
	// reuse them on every turn they stay the same.
	if rs.cachePrompt {
		if len(system) > 0 {
			system = withCachePoint(system)
		}
		if len(tools) > 0 {
			tools = withCachePoint(tools)
		}
	}

	messages, err := toMessages(params.Messages)
	if err != nil {
		return nil, false, err
	}
	in := &bedrockruntime.ConverseStreamInput{
		ModelId:                      aws.String(rs.model),
		Messages:                     messages,
		AdditionalModelRequestFields: document.NewLazyDocument(rs.additional),
		InferenceConfig:              inferenceConfig(rs),
		OutputConfig:                 outputConfig(rs),
		ServiceTier:                  serviceTier(rs),
	}
	if in.System, err = toSystem(system); err != nil {
		return nil, false, err
	}
	if len(tools) > 0 {
		sdkTools, err := toTools(tools)
		if err != nil {
			return nil, false, err
		}
		in.ToolConfig = &types.ToolConfiguration{Tools: sdkTools}
		// The no-op tool is there to satisfy the shape; nothing is to be chosen.
		if !usingNoOp {
			in.ToolConfig.ToolChoice = toolChoice(params.ToolChoice)
		}
	}
	if rs.latency == "standard" || rs.latency == "optimized" {
		in.PerformanceConfig = &types.PerformanceConfiguration{Latency: types.PerformanceConfigLatency(rs.latency)}
	}
	return in, usingNoOp, nil
}

// Generate streams a response for a conversation without tools.
func (s *LLMService) Generate(ctx context.Context, convo *frames.LLMContext, emit llm.Emit) error {
	return s.processContext(ctx, convo, textOnly{emit: emit})
}

// GenerateWithTools streams a response that may request tool calls. It
// implements llm.ToolGenerator.
func (s *LLMService) GenerateWithTools(ctx context.Context, convo *frames.LLMContext, sink llm.Sink) error {
	return s.processContext(ctx, convo, sink)
}

// textOnly is the sink of a generation advertising no tools: the model has
// nothing to call, so a reported call would be the provider inventing one.
type textOnly struct{ emit llm.Emit }

func (t textOnly) Text(s string) error      { return t.emit(s) }
func (textOnly) Tool(frames.ToolCall) error { return nil }

// toolUse is a tool call whose input is still streaming.
type toolUse struct {
	id    string
	name  string
	input strings.Builder
}

// turn is what one streamed response has produced so far.
type turn struct {
	// thinking separates the reasoning Amazon Nova (v1) models write into a text
	// block, wrapped in <thinking> tags, ahead of a tool call. A response can
	// hold several such blocks, so each text block is parsed on its own.
	thinking  *text.TaggedLLMTextParser
	textIndex *int32
	// reasoningIndex is the content block of the reasoning in progress, and
	// reasoningSignature its signature.
	reasoningIndex     *int32
	reasoningSignature string
	toolUses           map[int32]*toolUse
	calls              []frames.ToolCall

	promptTokens, completionTokens, completionTokensEstimate int64
	cacheReadInputTokens, cacheCreationInputTokens           int64
}

// processContext streams one response through ConverseStream.
func (s *LLMService) processContext(ctx context.Context, convo *frames.LLMContext, sink llm.Sink) (err error) {
	t := &turn{
		thinking: text.NewTaggedLLMTextParser("<thinking>", "</thinking>"),
		toolUses: map[int32]*toolUse{},
	}
	defer func() { err = errors.Join(err, s.finish(ctx, t, sink)) }()

	s.StartTTFBMetrics(time.Time{})
	rs := s.requestSettings()
	params, err := s.invocationParams(ctx, convo, rs, s.SystemInstruction())
	if err != nil {
		return err
	}
	in, usingNoOp, err := s.streamInput(rs, params)
	if err != nil {
		return err
	}

	out, release, err := s.converseStream(ctx, in)
	if err != nil {
		return completionTimeout(ctx, err)
	}
	defer release()
	stream := out.GetStream()
	defer func() { _ = stream.Close() }()

	events := stream.Events()
	for {
		var ev types.ConverseStreamOutput
		var ok bool
		tasks.Await(func() { ev, ok = <-events })
		if !ok {
			break
		}
		if err := s.handleEvent(ctx, t, sink, ev, usingNoOp); err != nil {
			return err
		}
	}
	if err := stream.Err(); err != nil {
		return completionTimeout(ctx, err)
	}
	if err := s.pushThinkingChunks(ctx, sink, t.thinking.Flush()); err != nil {
		return err
	}
	for _, c := range t.calls {
		if err := sink.Tool(c); err != nil {
			return err
		}
	}
	return nil
}

// converseStream sends the request. With RetryOnTimeout, a stream that has not
// opened within the retry timeout is given up on and the request sent again,
// this time with no limit. The stream lives under the context it was opened
// with, so release ends that context once the stream has been read.
func (s *LLMService) converseStream(
	ctx context.Context, in *bedrockruntime.ConverseStreamInput,
) (out *bedrockruntime.ConverseStreamOutput, release context.CancelFunc, err error) {
	attemptCtx, cancel := context.WithCancel(ctx)
	var timer *time.Timer
	if s.cfg.RetryOnTimeout {
		timer = time.AfterFunc(s.cfg.retryTimeout(), cancel)
	}
	tasks.Await(func() { out, err = s.client.ConverseStream(attemptCtx, in) })
	if timer != nil && (!timer.Stop() || isTimeout(err)) {
		cancel()
		if out != nil {
			_ = out.GetStream().Close()
		}
		if ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
		slog.DebugContext(ctx, "retrying converse_stream due to timeout", "service", s.Name())
		attemptCtx, cancel = context.WithCancel(ctx)
		tasks.Await(func() { out, err = s.client.ConverseStream(attemptCtx, in) })
	}
	if err != nil {
		cancel()
		return nil, nil, err
	}
	return out, cancel, nil
}

// isTimeout reports whether err is a network timeout.
func isTimeout(err error) bool {
	var t interface{ Timeout() bool }
	return errors.As(err, &t) && t.Timeout()
}

// completionTimeout marks err as a completion timeout when it is a network
// timeout, wherever the SDK wrapped it.
func completionTimeout(ctx context.Context, err error) error {
	if ctx.Err() == nil && isTimeout(err) && !errors.Is(err, llm.ErrCompletionTimeout) {
		return fmt.Errorf("%w: %w", llm.ErrCompletionTimeout, err)
	}
	return llm.AsCompletionTimeout(ctx, err)
}

// blockIndex reads a content block index.
func blockIndex(i *int32) int32 { return aws.ToInt32(i) }

// handleEvent handles one streamed event.
func (s *LLMService) handleEvent(
	ctx context.Context, t *turn, sink llm.Sink, ev types.ConverseStreamOutput, usingNoOp bool,
) error {
	switch e := ev.(type) {
	case *types.ConverseStreamOutputMemberContentBlockStart:
		// The events opening the stream carry no model output, so TTFB ends at
		// the first content block.
		s.StopTTFBMetrics(ctx, time.Time{})
		if start, ok := e.Value.Start.(*types.ContentBlockStartMemberToolUse); ok {
			// A turn that only calls tools produces no answer text, so the call
			// itself is what the caller gets and TTFAT ends here.
			s.StopTTFATMetrics(ctx, time.Time{})
			t.toolUses[blockIndex(e.Value.ContentBlockIndex)] = &toolUse{
				id: aws.ToString(start.Value.ToolUseId), name: aws.ToString(start.Value.Name),
			}
		}
	case *types.ConverseStreamOutputMemberContentBlockDelta:
		s.StopTTFBMetrics(ctx, time.Time{})
		return s.handleDelta(ctx, t, sink, e.Value)
	case *types.ConverseStreamOutputMemberContentBlockStop:
		return s.handleBlockStop(ctx, t, sink, blockIndex(e.Value.ContentBlockIndex), usingNoOp)
	case *types.ConverseStreamOutputMemberMetadata:
		if u := e.Value.Usage; u != nil {
			t.promptTokens += int64(aws.ToInt32(u.InputTokens))
			t.completionTokens += int64(aws.ToInt32(u.OutputTokens))
			t.cacheReadInputTokens += int64(aws.ToInt32(u.CacheReadInputTokens))
			t.cacheCreationInputTokens += int64(aws.ToInt32(u.CacheWriteInputTokens))
		}
	}
	return nil
}

// handleDelta handles a content block delta: answer text, a tool call's input,
// or reasoning.
func (s *LLMService) handleDelta(ctx context.Context, t *turn, sink llm.Sink, e types.ContentBlockDeltaEvent) error {
	index := blockIndex(e.ContentBlockIndex)
	switch d := e.Delta.(type) {
	case *types.ContentBlockDeltaMemberText:
		t.textIndex = &index
		t.completionTokensEstimate += estimateTokens(d.Value)
		return s.pushThinkingChunks(ctx, sink, t.thinking.ParseNextChunk(d.Value))
	case *types.ContentBlockDeltaMemberToolUse:
		if d.Value.Input == nil {
			return nil
		}
		// Input for a block that never started as a tool call is dropped with it.
		if tu, ok := t.toolUses[index]; ok {
			tu.input.WriteString(*d.Value.Input)
		}
		t.completionTokensEstimate += estimateTokens(*d.Value.Input)
	case *types.ContentBlockDeltaMemberReasoningContent:
		switch r := d.Value.(type) {
		case *types.ReasoningContentBlockDeltaMemberText:
			if err := s.startReasoning(ctx, t, index); err != nil {
				return err
			}
			t.completionTokensEstimate += estimateTokens(r.Value)
			return s.PushFrame(ctx, frames.NewLLMThoughtTextFrame(r.Value), processor.Downstream)
		case *types.ReasoningContentBlockDeltaMemberSignature:
			if err := s.startReasoning(ctx, t, index); err != nil {
				return err
			}
			t.reasoningSignature = r.Value
		}
	}
	return nil
}

// startReasoning opens a thought for the reasoning block at index, unless one
// is open. The thought is asked back into the conversation as this provider's
// own message, so its signature can be passed back with it.
func (s *LLMService) startReasoning(ctx context.Context, t *turn, index int32) error {
	if t.reasoningIndex != nil {
		return nil
	}
	t.reasoningIndex = &index
	start, err := frames.NewLLMThoughtStartFrame(true, s.adapter.IDForLLMSpecificMessages())
	if err != nil {
		return err
	}
	return s.PushFrame(ctx, start, processor.Downstream)
}

// handleBlockStop handles the end of a content block: a text block flushes its
// thinking parser, a reasoning block ends its thought with the signature, and a
// tool call's input is complete.
func (s *LLMService) handleBlockStop(
	ctx context.Context, t *turn, sink llm.Sink, index int32, usingNoOp bool,
) error {
	if t.textIndex != nil && *t.textIndex == index {
		t.textIndex = nil
		if err := s.pushThinkingChunks(ctx, sink, t.thinking.Flush()); err != nil {
			return err
		}
	}
	if t.reasoningIndex != nil && *t.reasoningIndex == index {
		end := frames.NewLLMThoughtEndFrame()
		if t.reasoningSignature != "" {
			end.Signature = t.reasoningSignature
		}
		t.reasoningIndex, t.reasoningSignature = nil, ""
		if err := s.PushFrame(ctx, end, processor.Downstream); err != nil {
			return err
		}
	}
	tu, ok := t.toolUses[index]
	if !ok {
		return nil
	}
	delete(t.toolUses, index)
	args := json.RawMessage(tu.input.String())
	if len(args) == 0 {
		args = json.RawMessage("{}")
	} else if !json.Valid(args) {
		slog.ErrorContext(ctx, "failed to parse tool arguments", "arguments", tu.input.String(), "service", s.Name())
		return nil
	}
	if usingNoOp {
		slog.DebugContext(ctx, "ignoring no_operation tool call", "service", s.Name())
		return nil
	}
	t.calls = append(t.calls, frames.ToolCall{ID: tu.id, Name: tu.name, Args: args})
	return nil
}

// pushThinkingChunks pushes the parsed text: answer text as text, and a
// leading <thinking> block as a thought.
func (s *LLMService) pushThinkingChunks(ctx context.Context, sink llm.Sink, chunks []text.TaggedChunk) error {
	for _, c := range chunks {
		var err error
		switch c.Kind {
		case text.TaggedText:
			err = sink.Text(c.Text)
		case text.TaggedThoughtStart:
			var start *frames.LLMThoughtStartFrame
			if start, err = frames.NewLLMThoughtStartFrame(false, ""); err == nil {
				err = s.PushFrame(ctx, start, processor.Downstream)
			}
		case text.TaggedThoughtText:
			err = s.PushFrame(ctx, frames.NewLLMThoughtTextFrame(c.Text), processor.Downstream)
		case text.TaggedThoughtEnd:
			err = s.PushFrame(ctx, frames.NewLLMThoughtEndFrame(), processor.Downstream)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// finish closes what a response cut short by an interruption or a failure left
// open (a tagged thought, a reasoning block) and reports the response's token
// usage. An interrupted response gets no complete usage report, so its
// completion is counted from the estimate made while it streamed.
func (s *LLMService) finish(ctx context.Context, t *turn, sink llm.Sink) error {
	err := s.pushThinkingChunks(ctx, sink, t.thinking.Reset())
	if t.reasoningIndex != nil {
		err = errors.Join(err, s.PushFrame(ctx, frames.NewLLMThoughtEndFrame(), processor.Downstream))
	}
	completion := t.completionTokens
	if ctx.Err() != nil {
		completion = t.completionTokensEstimate
	}
	s.reportUsage(ctx, t.promptTokens, completion, t.cacheReadInputTokens, t.cacheCreationInputTokens)
	return err
}

// reportUsage reports a response's usage, unless it counted no tokens at all.
func (s *LLMService) reportUsage(ctx context.Context, prompt, completion, cacheRead, cacheCreation int64) {
	if prompt == 0 && completion == 0 && cacheRead == 0 && cacheCreation == 0 {
		return
	}
	s.StartLLMUsageMetrics(ctx, frames.LLMTokenUsage{
		PromptTokens:     prompt,
		CompletionTokens: completion,
		// Bedrock reports inputTokens net of the cache, so the cached tokens are
		// added back. Its own totalTokens is not used: an interrupted turn
		// reports an estimated completion count, which the total has to agree
		// with.
		TotalTokens:         prompt + cacheCreation + cacheRead + completion,
		CacheReadTokens:     &cacheRead,
		CacheCreationTokens: &cacheCreation,
	})
}

// wordSeparators splits text into the words its token count is estimated from.
//
//nolint:gochecknoglobals // compiled once, read-only
var wordSeparators = regexp.MustCompile(`[^\p{L}\p{N}_]+`)

// estimateTokens estimates how many tokens text is, from its word count.
func estimateTokens(s string) int64 {
	return int64(float64(len(wordSeparators.Split(s, -1))) * 1.3)
}

// RunInference answers the conversation once, off to the side of the pipeline,
// through Converse: no streaming, no frames, just the text. It implements
// llm.Inferencer. Converse has no reply schema, so a response schema is left
// off.
func (s *LLMService) RunInference(
	ctx context.Context, convo *frames.LLMContext, opts llm.InferenceOptions,
) (string, error) {
	s.CheckResponseSchema(ctx, opts.ResponseSchema)
	instruction := opts.SystemInstruction
	if instruction == "" {
		instruction = s.SystemInstruction()
	}
	rs := s.requestSettings()
	params, err := s.invocationParams(ctx, convo, rs, instruction)
	if err != nil {
		return "", err
	}
	if opts.MaxTokens > 0 {
		rs.maxTokens = &opts.MaxTokens
	}
	messages, err := toMessages(params.Messages)
	if err != nil {
		return "", err
	}
	system, err := toSystem(params.System)
	if err != nil {
		return "", err
	}
	in := &bedrockruntime.ConverseInput{
		ModelId:                      aws.String(rs.model),
		Messages:                     messages,
		AdditionalModelRequestFields: document.NewLazyDocument(rs.additional),
		InferenceConfig:              inferenceConfig(rs),
		OutputConfig:                 outputConfig(rs),
		ServiceTier:                  serviceTier(rs),
		System:                       system,
	}
	var out *bedrockruntime.ConverseOutput
	tasks.Await(func() { out, err = s.client.Converse(ctx, in) })
	if err != nil {
		return "", completionTimeout(ctx, err)
	}
	if msg, ok := out.Output.(*types.ConverseOutputMemberMessage); ok {
		for _, b := range msg.Value.Content {
			if t, ok := b.(*types.ContentBlockMemberText); ok && t.Value != "" {
				return t.Value, nil
			}
		}
	}
	return "", nil
}

// ProcessFrame handles an LLMEnablePromptCachingFrame, which turns prompt
// caching on or off, and leaves every other frame to the LLM base.
func (s *LLMService) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	fr, ok := f.(*frames.LLMEnablePromptCachingFrame)
	if !ok {
		return s.Base.ProcessFrame(ctx, f, dir)
	}
	// The LLM base processes it as it does every frame, extensions included,
	// but does not forward it: it stops here.
	if err := s.ProcessServiceFrame(ctx, f, dir); err != nil {
		return err
	}
	slog.DebugContext(ctx, "setting enable prompt caching", "enable", fr.Enable, "service", s.Name())
	delta := &LLMSettings{EnablePromptCaching: settings.Set(fr.Enable)}
	_, err := s.ApplySettingsUpdate(ctx, frames.NewLLMUpdateSettingsFrame(delta))
	return err
}

// LLMAdapter returns the adapter this service converts through, so the base can
// add the tools it implements itself to what every request advertises. It
// implements llm.AdapterHolder.
func (s *LLMService) LLMAdapter() llm.BuiltinToolHolder { return &s.adapter }

// MessagesForLogging renders the conversation as Bedrock will see it, for the
// generation span. It implements llm.TraceRenderer.
func (s *LLMService) MessagesForLogging(convo *frames.LLMContext) []map[string]any {
	return s.adapter.MessagesForLogging(convo)
}

// ToolsForLogging renders the toolset as Bedrock will see it, for the
// generation span. It implements llm.TraceRenderer.
func (s *LLMService) ToolsForLogging(schema frames.ToolsSchema) []any {
	return adapter.ToolsForLogging(&s.adapter, schema)
}

// IsPayloadError implements llm.PayloadErrorClassifier. Bedrock answers most
// refusals with a 4xx, so it is the error code that tells them apart: a
// ValidationException (a bad document name, an unsupported format, a file whose
// bytes do not match its declared type) is a refusal of what the request
// carried, where an AccessDeniedException or a ThrottlingException says nothing
// about it. The code is compared without regard to case: a request refused up
// front reports ValidationException, one refused mid-stream the event stream's
// validationException.
func (s *LLMService) IsPayloadError(err error) bool {
	apiErr, ok := errors.AsType[smithy.APIError](err)
	return ok && strings.EqualFold(apiErr.ErrorCode(), "ValidationException")
}
