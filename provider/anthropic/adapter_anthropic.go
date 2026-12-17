// The LLM adapter in this file converts a universal conversation into the request
// Anthropic takes.

package anthropic

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"

	sdk "github.com/anthropics/anthropic-sdk-go"
	"github.com/anthropics/anthropic-sdk-go/packages/param"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/service/llm/adapter"
)

// emptyText stands in for a message whose content came out empty. Anthropic
// rejects a message with no content, and a turn that produced none is still
// part of the conversation.
const emptyText = "(empty)"

// noOpUserTurn is the minimal user message appended to a conversation ending on
// an assistant message. A full stop says nothing in any language, which is the
// point: it is there to satisfy the shape, not to be read.
const noOpUserTurn = "."

// Params is what one Anthropic call takes from the conversation: the system
// prompt it carries beside the messages, the messages themselves, and the tools
// to advertise.
type Params struct {
	System   []sdk.TextBlockParam
	Messages []sdk.MessageParam
	Tools    []sdk.ToolUnionParam
}

// Adapter converts a universal conversation into an Anthropic request. The zero
// value is ready to use.
type Adapter struct {
	adapter.Base
}

// Compile-time check that the adapter satisfies the contract.
var _ adapter.LLMAdapter[Params, sdk.ToolUnionParam] = (*Adapter)(nil)

// IDForLLMSpecificMessages implements adapter.LLMAdapter.
func (*Adapter) IDForLLMSpecificMessages() string { return "anthropic" }

// LLMInvocationParams converts the conversation into an Anthropic request.
//
// Anthropic carries the system prompt beside the conversation rather than in
// it, so it has one field to put it in: an instruction given for this call
// replaces the conversation's own prompt rather than supplementing it. It has
// neither a system nor a developer input role either, so a message in one of
// those roles enters as the user.
func (a *Adapter) LLMInvocationParams(
	ctx context.Context, convo *frames.LLMContext, opts adapter.Options,
) (Params, error) {
	if err := a.PrepareFileContent(ctx, a, convo); err != nil {
		return Params{}, err
	}
	return a.invocationParams(convo, opts)
}

// SupportsFileURL reports whether Anthropic fetches url itself: it fetches
// image and PDF URLs over http(s), and every other file must be inlined.
func (*Adapter) SupportsFileURL(url, mimeType string) bool {
	return (strings.HasPrefix(url, "http://") || strings.HasPrefix(url, "https://")) &&
		(strings.HasPrefix(mimeType, "image/") || mimeType == mimePDF)
}

// PrefersRawFileBytes reports false: files are inlined as base64.
func (*Adapter) PrefersRawFileBytes() bool { return false }

// invocationParams converts the conversation, reading the file content it
// inlines from the resolver's caches and fetching nothing.
func (a *Adapter) invocationParams(convo *frames.LLMContext, opts adapter.Options) (Params, error) {
	fromContext, msgs := a.ExtractInitialSystem(
		convo.System(), opts.SystemInstruction,
		convo.MessagesFor(a.IDForLLMSpecificMessages()),
	)

	converted, err := a.toMessages(msgs)
	if err != nil {
		return Params{}, err
	}
	if opts.EnsureLastMessageIsUser {
		converted = ensureLastMessageIsUser(converted)
	}
	if opts.EnablePromptCaching {
		converted = withCacheControlMarkers(converted)
	}

	params := Params{
		Messages: converted,
		System:   a.systemBlocks(convo, fromContext, opts),
	}
	if tools := adapter.FromStandardTools(a, convo.ToolsSchema()); len(tools) > 0 {
		params.Tools = tools
	}
	return params, nil
}

// systemBlocks renders the system prompt Anthropic is sent beside the
// conversation.
//
// With caching on, the prompt carries a cache breakpoint of its own, so the
// prompt shared by every turn (and by every conversation using the same one) is
// cached independently of the messages. Anthropic requires a longer-lived
// breakpoint to come before a shorter one, which the system prompt always does,
// so it can be given a longer lifetime than the messages' breakpoints.
//
// When the prompt comes from the conversation, the breakpoint goes on the part
// of it that survives between turns. A cached prefix is only reused while it
// stays byte-identical, and everything after the breakpoint is free to vary
// without disturbing it. The recalled context a memory service refreshes every
// turn is exactly that: putting it inside the breakpoint would rewrite the cache
// on every request and never read one back, which costs more than not caching
// at all.
func (a *Adapter) systemBlocks(
	convo *frames.LLMContext, fromContext string, opts adapter.Options,
) []sdk.TextBlockParam {
	resolved := a.ResolveSystemInstruction(fromContext, opts.SystemInstruction, true)
	if resolved == "" {
		return nil
	}
	if !opts.EnablePromptCaching {
		return []sdk.TextBlockParam{{Text: resolved}}
	}
	cacheControl := systemCacheControl(opts.SystemPromptCacheTTL)
	if resolved != fromContext {
		// The instruction the service or the call was given: one block, cached
		// whole.
		return []sdk.TextBlockParam{{Text: resolved, CacheControl: cacheControl}}
	}

	stable, volatile := convo.SystemParts()
	blocks := make([]sdk.TextBlockParam, 0, 2)
	if stable != "" {
		blocks = append(blocks, sdk.TextBlockParam{Text: stable, CacheControl: cacheControl})
	}
	if volatile != "" {
		blocks = append(blocks, sdk.TextBlockParam{Text: volatile})
	}
	if len(blocks) == 0 {
		return nil
	}
	return blocks
}

// systemCacheControl is the cache breakpoint put on the system prompt, living
// for ttl ("5m" or "1h"); empty leaves Anthropic's default of 5 minutes.
func systemCacheControl(ttl string) sdk.CacheControlEphemeralParam {
	cc := sdk.NewCacheControlEphemeralParam()
	cc.TTL = sdk.CacheControlEphemeralTTL(ttl)
	return cc
}

// toMessages converts the conversation's messages into Anthropic messages.
//
// A system or developer message enters as the user, which is the only input
// role Anthropic offers besides the assistant. Consecutive messages of one role
// are merged, because Anthropic requires the roles to alternate.
func (a *Adapter) toMessages(msgs []frames.Message) ([]sdk.MessageParam, error) {
	out := make([]sdk.MessageParam, 0, len(msgs))
	for _, m := range msgs {
		converted, send, err := a.toMessage(m)
		if err != nil {
			if _, ok := errors.AsType[*adapter.ConversionError](err); ok {
				return nil, err
			}
			return nil, &adapter.ConversionError{Cause: err}
		}
		if !send {
			continue
		}
		out = append(out, converted)
	}
	return mergeSameRole(out), nil
}

// toMessage converts one message, reporting whether there is one to send: a
// thought Anthropic cannot read is left out rather than sent as something else.
func (a *Adapter) toMessage(m frames.Message) (sdk.MessageParam, bool, error) {
	switch {
	case m.IsLLMSpecific():
		return nativeMessage(m)
	case len(m.ToolResults) > 0:
		blocks := make([]sdk.ContentBlockParamUnion, 0, len(m.ToolResults))
		for _, r := range m.ToolResults {
			blocks = append(blocks, sdk.NewToolResultBlock(r.ID, r.Content, false))
		}
		return sdk.NewUserMessage(blocks...), true, nil
	case len(m.ToolCalls) > 0:
		msg, err := toolCallMessage(m)
		return msg, err == nil, err
	case m.Role == frames.RoleAssistant:
		blocks, err := a.contentBlocks(m)
		return sdk.NewAssistantMessage(blocks...), err == nil, err
	default:
		// A user message, and a system or developer message too: Anthropic has
		// neither a system nor a developer input role, so all three enter as the
		// user rather than being dropped.
		blocks, err := a.contentBlocks(m)
		return sdk.NewUserMessage(blocks...), err == nil, err
	}
}

// contentBlocks converts the content of a plain message: its text, or its list
// of parts, an image becoming an image block and a PDF a document block.
//
// When the parts hold a single image or document, as a message built from one
// image or file frame does, it is moved ahead of the text, which is where
// Anthropic recommends it goes.
func (a *Adapter) contentBlocks(m frames.Message) ([]sdk.ContentBlockParamUnion, error) {
	if len(m.Content) == 0 {
		return []sdk.ContentBlockParamUnion{sdk.NewTextBlock(text(m.Text))}, nil
	}
	blocks := make([]sdk.ContentBlockParamUnion, 0, len(m.Content))
	for _, p := range m.Content {
		switch p.Type {
		case frames.ContentPartFileURL:
			block, err := a.fileURLBlock(&p.File)
			if err != nil {
				return nil, err
			}
			blocks = append(blocks, block)
		case frames.ContentPartFileBase64:
			block, err := fileBase64Block(p.File.FileData, p.File.MIMEType)
			if err != nil {
				return nil, err
			}
			blocks = append(blocks, block)
		case frames.ContentPartImageURL:
			block, ok, err := imageBlock(p.ImageURL)
			if err != nil {
				return nil, err
			}
			if !ok {
				slog.Warn("unsupported image url", "url", p.ImageURL)
				continue
			}
			blocks = append(blocks, block)
		case frames.ContentPartInputAudio:
			// Anthropic takes no audio. The part is sent as it stands, so the
			// request is refused with Anthropic's own error rather than the audio
			// being silently lost.
			blocks = append(blocks, param.Override[sdk.ContentBlockParamUnion](map[string]any{
				"type":        string(frames.ContentPartInputAudio),
				"input_audio": map[string]any{"data": p.InputAudio.Data, "format": p.InputAudio.Format},
			}))
		default:
			blocks = append(blocks, sdk.NewTextBlock(text(p.Text)))
		}
	}
	return imageBeforeText(blocks), nil
}

// mimePDF is the MIME type of a PDF, the one document type Anthropic reads.
const mimePDF = "application/pdf"

// errUnsupportedFile is a file of a type Anthropic does not take.
var errUnsupportedFile = errors.New("unsupported 'file' MIME type") //nolint:gochecknoglobals // a sentinel error

// fileURLBlock converts a file given by URL: passed through for Anthropic to
// fetch (an image or a PDF over http(s)), inlined from the file resolver
// otherwise.
func (a *Adapter) fileURLBlock(f *frames.ContentFile) (sdk.ContentBlockParamUnion, error) {
	resolved, err := a.InlinedFileContent(a, f)
	if err != nil {
		return sdk.ContentBlockParamUnion{}, err
	}
	if !resolved.PassThrough {
		return fileBase64Block(resolved.DataURL, f.MIMEType)
	}
	// Only images and PDFs pass through, per SupportsFileURL.
	if strings.HasPrefix(f.MIMEType, "image/") {
		return sdk.NewImageBlock(sdk.URLImageSourceParam{URL: f.URL}), nil
	}
	return sdk.NewDocumentBlock(sdk.URLPDFSourceParam{URL: f.URL}), nil
}

// fileBase64Block converts a file inlined as a base64 data URL: an image
// becomes an image block and a PDF a document block. Any other type is an
// error rather than being dropped, which would leave the text that goes with it
// referring to a file Anthropic never receives.
func fileBase64Block(dataURL, mimeType string) (sdk.ContentBlockParamUnion, error) {
	data, err := dataURLPayload(dataURL)
	if err != nil {
		return sdk.ContentBlockParamUnion{}, err
	}
	switch {
	case strings.HasPrefix(mimeType, "image/"):
		return sdk.NewImageBlockBase64(mimeType, data), nil
	case mimeType == mimePDF:
		return sdk.NewDocumentBlock(sdk.Base64PDFSourceParam{Data: data}), nil
	}
	return sdk.ContentBlockParamUnion{}, fmt.Errorf("%w: %s", errUnsupportedFile, mimeType)
}

// dataURLPayload returns the data a data URL carries, after its comma. A data
// URL with no comma carries none, which fails the conversion rather than
// sending an empty file.
func dataURLPayload(url string) (string, error) {
	_, data, found := strings.Cut(url, ",")
	if !found {
		return "", errNoDataURLPayload
	}
	return data, nil
}

// errNoDataURLPayload is a data URL with no comma, so with no payload.
var errNoDataURLPayload = errors.New("data URL has no payload") //nolint:gochecknoglobals // a sentinel error

// imageBlock converts an image given by URL: a data URL carries the image
// itself, and a web URL is fetched by Anthropic. Any other URL is not one
// Anthropic can read, reported as false. A data URL with no payload is an
// error.
func imageBlock(url string) (sdk.ContentBlockParamUnion, bool, error) {
	switch {
	case strings.HasPrefix(url, "data:"):
		// A data URL reads "data:image/jpeg;base64,<data>".
		data, err := dataURLPayload(url)
		if err != nil {
			return sdk.ContentBlockParamUnion{}, false, err
		}
		header, _, _ := strings.Cut(url, ",")
		mediaType, _, _ := strings.Cut(strings.TrimPrefix(header, "data:"), ";")
		return sdk.NewImageBlockBase64(mediaType, data), true, nil
	case strings.HasPrefix(url, "http"):
		return sdk.NewImageBlock(sdk.URLImageSourceParam{URL: url}), true, nil
	default:
		return sdk.ContentBlockParamUnion{}, false, nil
	}
}

// imageBeforeText moves the only image or document among the blocks ahead of
// the first text block.
func imageBeforeText(blocks []sdk.ContentBlockParamUnion) []sdk.ContentBlockParamUnion {
	image, firstText := -1, -1
	for i, b := range blocks {
		switch {
		case b.OfImage != nil || b.OfDocument != nil:
			if image >= 0 {
				return blocks
			}
			image = i
		case b.OfText != nil && firstText < 0:
			firstText = i
		}
	}
	if image < 0 || firstText < 0 || image < firstText {
		return blocks
	}
	moved := blocks[image]
	blocks = append(blocks[:image], blocks[image+1:]...)
	return slices.Insert(blocks, firstText, moved)
}

// The keys of a message held as plain data, and of the conversation message a
// thought is kept as. The assistant aggregator writes a thought when a provider
// asks for its reasoning back, and this adapter turns it into a thinking block.
const (
	keyType             = "type"
	keyText             = "text"
	thoughtKeySignature = "signature"
	thoughtType         = "thought"
)

// Thought is a reasoning block the model produced, kept in the conversation so
// it can be handed back on the next turn.
//
// Signature is the encrypted reasoning Anthropic decrypts when the block is
// passed back. A thinking block is only valid with one, so a thought without a
// signature cannot be sent and is left out of the conversation entirely. The
// text may legitimately be empty: a model set to omit its reasoning returns
// thinking blocks with none.
type Thought struct {
	Text      string
	Signature string
}

// NewThought builds a conversation message carrying a reasoning block, written
// for Anthropic and sent to no other provider. It is the same message the
// assistant aggregator writes for a thought the Anthropic service streamed.
func NewThought(t Thought) frames.Message {
	return adapter.CreateLLMSpecificMessage(&Adapter{}, map[string]any{
		keyType:             thoughtType,
		keyText:             t.Text,
		thoughtKeySignature: t.Signature,
	})
}

// nativeMessage reads a message written for Anthropic. It is either a thought,
// which becomes a thinking block, or a message already in Anthropic's format.
//
// A thought becomes an assistant message of its own. It is merged into the
// assistant response it preceded afterwards, along with every other run of
// same-role messages.
func nativeMessage(m frames.Message) (sdk.MessageParam, bool, error) {
	if t, ok := m.Native.(map[string]any); ok && t[keyType] == thoughtType {
		// A thinking block is valid to Anthropic only with a signature: it carries
		// the encrypted reasoning the API decrypts when the block is passed back,
		// and a block without one cannot be round-tripped.
		signature, _ := t[thoughtKeySignature].(string)
		if signature == "" {
			return sdk.MessageParam{}, false, nil
		}
		text, _ := t[keyText].(string)
		return sdk.NewAssistantMessage(sdk.NewThinkingBlock(signature, text)), true, nil
	}
	if plain, ok := m.Native.(map[string]any); ok {
		m.Native = withContentBlocks(plain)
	}
	native, err := adapter.NativeMessage[sdk.MessageParam](m)
	if err != nil {
		return sdk.MessageParam{}, false, err
	}
	// The message belongs to the conversation, which other conversions read at
	// the same time, and the request built from it is edited from here on:
	// merged with its neighbors, marked for caching. It is copied whole so none
	// of that reaches the conversation's own.
	copied, err := deepCopy(native)
	if err != nil {
		return sdk.MessageParam{}, false, err
	}
	return copied, true, nil
}

// withContentBlocks returns a message held as plain data with string content
// as the single text block it stands for, which is how the SDK's message type
// holds it, and with empty string content as the placeholder. Anything else is
// returned as it is.
func withContentBlocks(msg map[string]any) map[string]any {
	content, ok := msg["content"].(string)
	if !ok {
		return msg
	}
	out := make(map[string]any, len(msg))
	maps.Copy(out, msg)
	out["content"] = []any{map[string]any{keyType: "text", keyText: text(content)}}
	return out
}

// deepCopy returns a message sharing nothing with msg. A content block union
// holds its block by pointer, so copying the struct, or even its slice of
// blocks, would still leave both pointing at the same blocks. The message is
// round-tripped through its wire form, which is what it is sent as anyway.
func deepCopy(msg sdk.MessageParam) (sdk.MessageParam, error) {
	raw, err := json.Marshal(msg)
	if err != nil {
		return sdk.MessageParam{}, err
	}
	var out sdk.MessageParam
	if err := json.Unmarshal(raw, &out); err != nil {
		return sdk.MessageParam{}, err
	}
	return out, nil
}

// toolCallMessage renders an assistant turn that requested tool calls.
//
// Any text the model spoke alongside the calls is dropped. It was already
// pushed downstream to be spoken and is committed as an assistant message of
// its own when the turn ends, so keeping it here too would say it twice.
func toolCallMessage(m frames.Message) (sdk.MessageParam, error) {
	blocks := make([]sdk.ContentBlockParamUnion, 0, len(m.ToolCalls))
	for _, c := range m.ToolCalls {
		input := any(c.Args)
		if len(c.Args) == 0 {
			input = json.RawMessage("{}")
		} else if !json.Valid(c.Args) {
			return sdk.MessageParam{}, &argumentsError{name: c.Name, id: c.ID}
		}
		blocks = append(blocks, sdk.NewToolUseBlock(c.ID, input, c.Name))
	}
	return sdk.NewAssistantMessage(blocks...), nil
}

// argumentsError reports a tool call whose arguments are not JSON, which
// Anthropic has no representation for: the input of a tool-use block is an
// object, not a string.
type argumentsError struct {
	name string
	id   string
}

// Error implements error.
func (e *argumentsError) Error() string {
	return "tool call " + e.id + " to " + e.name + " has arguments that are not valid JSON"
}

// text substitutes a placeholder for content that came out empty.
func text(s string) string {
	if s == "" {
		return emptyText
	}
	return s
}

// mergeSameRole folds each run of same-role messages into one carrying every
// content block in turn, because Anthropic requires the roles to alternate.
func mergeSameRole(msgs []sdk.MessageParam) []sdk.MessageParam {
	out := make([]sdk.MessageParam, 0, len(msgs))
	for _, m := range msgs {
		if n := len(out); n > 0 && out[n-1].Role == m.Role {
			out[n-1].Content = append(out[n-1].Content, m.Content...)
			continue
		}
		out = append(out, m)
	}
	for i := range out {
		if len(out[i].Content) == 0 {
			out[i].Content = []sdk.ContentBlockParamUnion{sdk.NewTextBlock(emptyText)}
		}
	}
	return out
}

// ensureLastMessageIsUser appends a minimal user message when the conversation
// ends on an assistant message, which a model without assistant-prefill support
// rejects.
func ensureLastMessageIsUser(msgs []sdk.MessageParam) []sdk.MessageParam {
	if n := len(msgs); n > 0 && msgs[n-1].Role == sdk.MessageParamRoleAssistant {
		return append(msgs, sdk.NewUserMessage(sdk.NewTextBlock(noOpUserTurn)))
	}
	return msgs
}

// withCacheControlMarkers marks the two most recent user messages so the prompt
// up to each is cached.
//
// The marker on the most recent user message tells Anthropic to cache the
// prompt up to that point. The one on the message before it tells Anthropic to
// look up the cache written on the previous turn, which ended there. Marking
// only the last would write a cache on every turn and never read one back.
//
// User messages are the ones marked because a turn is generated as soon as the
// user finishes speaking, and Anthropic's roles strictly alternate, so the last
// user message is where the reusable prefix ends.
func withCacheControlMarkers(msgs []sdk.MessageParam) []sdk.MessageParam {
	out := make([]sdk.MessageParam, len(msgs))
	copy(out, msgs)
	marked := 0
	for i := len(out) - 1; i >= 0 && marked < 2; i-- {
		if out[i].Role != sdk.MessageParamRoleUser {
			continue
		}
		marked++
		if len(out[i].Content) == 0 {
			continue
		}
		// The blocks are shared with the caller's messages, so the run is copied
		// before its last block is given a marker.
		blocks := make([]sdk.ContentBlockParamUnion, len(out[i].Content))
		copy(blocks, out[i].Content)
		if err := markCacheControl(&blocks[len(blocks)-1]); err != nil {
			slog.Error("error adding cache control marker", "err", err)
			return out
		}
		out[i].Content = blocks
	}
	return out
}

// markCacheControl puts an ephemeral cache breakpoint on a content block,
// reporting an error for a block of a kind that carries none.
//
// A block union holds its block by pointer, so the marked block is replaced by
// a copy rather than written through: the original is shared with the
// conversation this request was converted from.
func markCacheControl(b *sdk.ContentBlockParamUnion) error {
	raw, err := json.Marshal(*b)
	if err != nil {
		return err
	}
	var copied sdk.ContentBlockParamUnion
	if err := json.Unmarshal(raw, &copied); err != nil {
		return err
	}
	cc := copied.GetCacheControl()
	if cc == nil {
		return errNoCacheControl
	}
	*cc = sdk.NewCacheControlEphemeralParam()
	*b = copied
	return nil
}

// errNoCacheControl is a content block of a kind that takes no cache marker.
//
//nolint:gochecknoglobals // a sentinel error
var errNoCacheControl = errors.New("the last content block takes no cache_control")

// ToProviderToolsFormat implements adapter.LLMAdapter.
//
// Anthropic takes no custom tools: it has no tool this schema cannot describe,
// so anything under a custom key is not for it and is left out.
func (*Adapter) ToProviderToolsFormat(schema frames.ToolsSchema) []sdk.ToolUnionParam {
	out := make([]sdk.ToolUnionParam, 0, len(schema.Standard))
	for _, t := range schema.Standard {
		properties, required := toolSchemaParts(t)
		out = append(out, sdk.ToolUnionParam{OfTool: &sdk.ToolParam{
			Name:        t.Name,
			Description: param.NewOpt(t.Description),
			InputSchema: sdk.ToolInputSchemaParam{Properties: properties, Required: required},
		}})
	}
	return out
}

// toolSchemaParts reads a tool's properties and required parameters, as written
// and in their order, each empty when the tool has none.
func toolSchemaParts(t frames.Tool) (json.RawMessage, []string) {
	var schema struct {
		Properties json.RawMessage `json:"properties"`
	}
	_ = json.Unmarshal(t.DefaultParameters(), &schema)
	return schema.Properties, t.Required()
}

// MessagesForLogging implements adapter.LLMAdapter.
func (a *Adapter) MessagesForLogging(convo *frames.LLMContext) []map[string]any {
	params, err := a.invocationParams(convo, adapter.Options{})
	if err != nil {
		return nil
	}
	out := make([]map[string]any, 0, len(params.Messages))
	for _, m := range params.Messages {
		raw, err := json.Marshal(m)
		if err != nil {
			continue
		}
		var got map[string]any
		if err := json.Unmarshal(raw, &got); err != nil {
			continue
		}
		elideForLogging(got)
		out = append(out, got)
	}
	return out
}

// elided stands in for a value left out of a logged message.
const elided = "..."

// elideForLogging replaces the bulky and opaque values a logged message
// carries with a short placeholder: the data of an image or of an inline
// document, and a thinking block's signature. The log still shows what was
// sent.
func elideForLogging(msg map[string]any) {
	blocks, _ := msg["content"].([]any)
	for _, b := range blocks {
		block, _ := b.(map[string]any)
		if block == nil {
			continue
		}
		if block["type"] == "image" {
			if source, ok := block["source"].(map[string]any); ok {
				source["data"] = elided
			}
		}
		if block["type"] == "thinking" {
			if sig, _ := block["signature"].(string); sig != "" {
				block["signature"] = elided
			}
		}
		if block["type"] == "document" {
			if source, ok := block["source"].(map[string]any); ok {
				if _, ok := source["data"]; ok {
					source["data"] = elided
				}
			}
		}
	}
}
