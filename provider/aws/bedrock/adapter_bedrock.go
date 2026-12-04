// The LLM adapter in this file converts a universal conversation into the
// request the Bedrock Converse API takes.

package bedrock

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"slices"
	"strings"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/service/llm/adapter"
)

// emptyText stands in for content that came out empty: Converse rejects a
// message or a text block with none.
const emptyText = "(empty)"

// noOpUserTurn is the minimal user message appended to a conversation ending on
// an assistant message. A full stop says nothing in any language, which is the
// point: it is there to satisfy the shape, not to be read.
const noOpUserTurn = "."

// The keys of a Converse message and of its content blocks.
const (
	keyRole             = "role"
	keyContent          = "content"
	keyType             = "type"
	keyText             = "text"
	keyImage            = "image"
	keyDocument         = "document"
	keyVideo            = "video"
	keyFormat           = "format"
	keySource           = "source"
	keyBytes            = "bytes"
	keyName             = "name"
	keySignature        = "signature"
	keyToolUse          = "toolUse"
	keyToolResult       = "toolResult"
	keyToolUseID        = "toolUseId"
	keyJSON             = "json"
	keyReasoningContent = "reasoningContent"
	keyReasoningText    = "reasoningText"
)

// The ways a file part can fail to convert.
var (
	errUnresolvedFileURL = errors.New("unresolved file URL for this provider")
	errUnsupportedFile   = errors.New("unsupported 'file' MIME type for Bedrock")
	errUnsupportedS3     = errors.New("unsupported MIME type for Bedrock S3 URI")
	errNoData            = errors.New("data URL has no data")
	errNoImageType       = errors.New("image data URL has no image type")
)

// The Converse document formats, by MIME type.
//
//nolint:gochecknoglobals // a lookup table
var mimeToDocumentFormat = map[string]string{
	"application/pdf":    "pdf",
	"text/csv":           "csv",
	"application/msword": "doc",
	"application/vnd.openxmlformats-officedocument.wordprocessingml.document": "docx",
	"application/vnd.ms-excel": "xls",
	"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet": "xlsx",
	"text/html":     "html",
	"text/plain":    "txt",
	"text/markdown": "md",
}

// The Converse image formats, by MIME type.
//
//nolint:gochecknoglobals // a lookup table
var mimeToImageFormat = map[string]string{
	"image/png":  "png",
	"image/jpeg": "jpeg",
	"image/gif":  "gif",
	"image/webp": "webp",
}

// The Converse video formats, by MIME type.
//
//nolint:gochecknoglobals // a lookup table
var mimeToVideoFormat = map[string]string{
	"video/x-flv":      "flv",
	"video/x-matroska": "mkv",
	"video/quicktime":  "mov",
	"video/mpeg":       "mpeg",
	"video/mp4":        "mp4",
	"video/3gpp":       "three_gp",
	"video/webm":       "webm",
	"video/x-ms-wmv":   "wmv",
}

// videoFormat is the Converse video format for mimeType. Bedrock has both an
// mpeg and an mpg format, which the MIME type alone does not tell apart, so the
// filename's extension decides between them.
func videoFormat(mimeType, filename string) (string, bool) {
	if mimeType == "video/mpeg" && strings.HasSuffix(strings.ToLower(filename), ".mpg") {
		return "mpg", true
	}
	f, ok := mimeToVideoFormat[mimeType]
	return f, ok
}

// Converse documents an audio content block, but ConverseStream refuses it for
// every model, unlike an image, video or document a model does not take, which
// it refuses per model with an error saying so. Audio is left out of the
// request until the live API accepts it.

// Bedrock allows a document name only alphanumerics, whitespace, hyphens,
// parentheses and square brackets, with no run of whitespace. It allows no
// full stop, so an ordinary filename such as "notes.pdf" is refused as it
// stands.
//
//nolint:gochecknoglobals // compiled once, read-only
var (
	documentNameDisallowed = regexp.MustCompile(`[^A-Za-z0-9\s\-()\[\]]`)
	documentNameWhitespace = regexp.MustCompile(`\s+`)
)

// sanitizeDocumentName rewrites name into one Bedrock accepts.
func sanitizeDocumentName(name string) string {
	sanitized := documentNameDisallowed.ReplaceAllString(name, " ")
	sanitized = strings.TrimSpace(documentNameWhitespace.ReplaceAllString(sanitized, " "))
	if sanitized == "" {
		return keyDocument
	}
	return sanitized
}

// Params is what one Converse call takes from the conversation, in the
// Converse API's own JSON shape: the system prompt it carries beside the
// messages, or nil for none, the messages themselves, the tools to advertise
// and the tool choice, which the service puts in Converse's terms.
//
// Inline file content is held as raw bytes ([]byte), which is what the Converse
// API takes.
type Params struct {
	System     []map[string]any
	Messages   []map[string]any
	Tools      []map[string]any
	ToolChoice frames.ToolChoice
}

// Adapter converts a universal conversation into a Converse request. The zero
// value is ready to use.
//
// A message written for this provider (see adapter.CreateLLMSpecificMessage) is
// a Converse message as a map, such as
// {"role": "user", "content": [{"text": "Hello"}]}, and is sent as it stands.
type Adapter struct {
	adapter.Base
}

// Compile-time check that the adapter satisfies the contract.
var _ adapter.LLMAdapter[Params, map[string]any] = (*Adapter)(nil)

// IDForLLMSpecificMessages implements adapter.LLMAdapter.
func (*Adapter) IDForLLMSpecificMessages() string { return "aws" }

// LLMInvocationParams converts the conversation into a Converse request.
//
// Converse carries the system prompt beside the conversation, so an instruction
// given for this call replaces the conversation's own prompt rather than
// supplementing it. Converse has neither a system nor a developer input role,
// so a message in one of those roles enters as the user.
func (a *Adapter) LLMInvocationParams(ctx context.Context, convo *frames.LLMContext, opts adapter.Options) (Params, error) {
	fromContext, messages, err := a.fromUniversalContextMessages(convo, opts.SystemInstruction)
	if err != nil {
		return Params{}, err
	}
	if opts.EnsureLastMessageIsUser {
		messages = ensureLastMessageIsUser(messages)
	}
	params := Params{
		Messages:   messages,
		Tools:      a.ToProviderToolsFormat(a.WithBuiltins(convo.ToolsSchema())),
		ToolChoice: convo.ToolChoice(),
	}
	if system := a.ResolveSystemInstruction(fromContext, opts.SystemInstruction, true); system != "" {
		params.System = []map[string]any{{keyText: system}}
	}
	return params, nil
}

// MessagesForLogging implements adapter.LLMAdapter. The bytes of an image, a
// document or a video, and a reasoning block's signature, are left out.
func (a *Adapter) MessagesForLogging(convo *frames.LLMContext) []map[string]any {
	_, messages, err := a.fromUniversalContextMessages(convo, "")
	if err != nil {
		return nil
	}
	for _, msg := range messages {
		for _, item := range contentList(msg[keyContent]) {
			if block, ok := item.(map[string]any); ok {
				elideForLogging(block)
			}
		}
	}
	return messages
}

// elided stands in for a value left out of a logged message.
const elided = "..."

// elideForLogging replaces the bulky and opaque values of a logged content
// block with a short placeholder.
func elideForLogging(block map[string]any) {
	for _, key := range []string{keyImage, keyDocument, keyVideo} {
		source, ok := field(block, key, keySource).(map[string]any)
		if _, has := source[keyBytes]; ok && has {
			source[keyBytes] = elided
		}
	}
	text, ok := field(block, keyReasoningContent, keyReasoningText).(map[string]any)
	if sig, _ := text[keySignature].(string); ok && sig != "" {
		text[keySignature] = elided
	}
}

// field walks nested maps along keys, returning nil where one is missing.
func field(m map[string]any, keys ...string) any {
	var v any = m
	for _, k := range keys {
		mm, ok := v.(map[string]any)
		if !ok {
			return nil
		}
		v = mm[k]
	}
	return v
}

// supportsFileURL reports whether Bedrock can be handed url to read itself: it
// reads s3:// URIs through AWS IAM, and every other URL has to be inlined.
func supportsFileURL(url string) bool { return strings.HasPrefix(url, "s3://") }

// fromUniversalContextMessages converts the conversation's messages, returning
// the system prompt to send beside them, if the conversation carries one.
//
// Converse has neither a system nor a developer input role, so a message in
// either enters as the user. Consecutive messages of one role are merged,
// because Converse requires the roles to alternate.
func (a *Adapter) fromUniversalContextMessages(
	convo *frames.LLMContext, systemInstruction string,
) (string, []map[string]any, error) {
	system, msgs := a.ExtractInitialSystem(
		convo.System(), systemInstruction, convo.MessagesFor(a.IDForLLMSpecificMessages()),
	)

	messages := make([]map[string]any, 0, len(msgs))
	for _, m := range msgs {
		converted, err := fromUniversalContextMessage(m)
		if err != nil {
			if _, ok := errors.AsType[*adapter.ConversionError](err); ok {
				return "", nil, err
			}
			return "", nil, &adapter.ConversionError{Cause: err}
		}
		if converted != nil {
			messages = append(messages, converted)
		}
	}

	for _, msg := range messages {
		if role := msg[keyRole]; role == string(frames.RoleSystem) || role == string(frames.RoleDeveloper) {
			msg[keyRole] = string(frames.RoleUser)
		}
	}

	for i := 0; i < len(messages)-1; {
		current, next := messages[i], messages[i+1]
		if current[keyRole] != next[keyRole] {
			i++
			continue
		}
		current[keyContent] = append(asContentList(current[keyContent]), asContentList(next[keyContent])...)
		messages = slices.Delete(messages, i+1, i+2)
	}

	for _, msg := range messages {
		switch content := msg[keyContent].(type) {
		case string:
			if content == "" {
				msg[keyContent] = emptyText
			}
		case []any:
			if len(content) == 0 {
				msg[keyContent] = []any{map[string]any{keyType: keyText, keyText: emptyText}}
			}
		}
	}
	return system, messages, nil
}

// contentList is a message's content when it is a list of blocks, or nil.
func contentList(content any) []any {
	list, _ := content.([]any)
	return list
}

// asContentList is a message's content as a list of blocks: text content
// becomes a single text block, so it can be joined with another message's.
func asContentList(content any) []any {
	if s, ok := content.(string); ok {
		return []any{map[string]any{keyType: keyText, keyText: s}}
	}
	return contentList(content)
}

// ensureLastMessageIsUser appends a minimal user message when the conversation
// ends on an assistant message, which a model without assistant-prefill support
// rejects.
func ensureLastMessageIsUser(messages []map[string]any) []map[string]any {
	if n := len(messages); n > 0 && messages[n-1][keyRole] == string(frames.RoleAssistant) {
		return append(messages, map[string]any{
			keyRole:    string(frames.RoleUser),
			keyContent: []any{map[string]any{keyText: noOpUserTurn}},
		})
	}
	return messages
}

// fromUniversalContextMessage converts one message, returning nil for a message
// there is nothing to send for.
func fromUniversalContextMessage(m frames.Message) (map[string]any, error) {
	if m.IsLLMSpecific() {
		return fromBedrockSpecificMessage(m)
	}
	return fromStandardMessage(m)
}

// thoughtType is the type of the conversation message a thought is kept as. The
// assistant aggregator writes it, with the thought's text and signature, when a
// provider asks for its reasoning back.
const thoughtType = "thought"

// fromBedrockSpecificMessage reads a message written for Bedrock: a thought,
// which becomes a reasoning block, or a message already in Converse's shape.
//
// A thought becomes an assistant message of its own, merged afterwards into the
// assistant response that follows it. It is passed back only with its
// signature, which a model such as Claude verifies it by; a thought without one
// is left out.
func fromBedrockSpecificMessage(m frames.Message) (map[string]any, error) {
	native, err := adapter.NativeMessage[map[string]any](m)
	if err != nil {
		return nil, err
	}
	if native[keyType] == thoughtType {
		signature, _ := native[keySignature].(string)
		if signature == "" {
			return nil, nil //nolint:nilnil // a thought that cannot be sent is no error
		}
		text, _ := native[keyText].(string)
		return map[string]any{
			keyRole: string(frames.RoleAssistant),
			keyContent: []any{map[string]any{
				keyReasoningContent: map[string]any{
					keyReasoningText: map[string]any{keyText: text, keySignature: signature},
				},
			}},
		}, nil
	}
	copied, _ := deepCopy(native).(map[string]any)
	return copied, nil
}

// deepCopy copies v so that nothing in the copy is shared with it: the message
// belongs to the conversation, which other conversions read at the same time,
// and the request built from it is edited from here on.
func deepCopy(v any) any {
	switch t := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(t))
		for k, val := range t {
			out[k] = deepCopy(val)
		}
		return out
	case []map[string]any:
		out := make([]any, len(t))
		for i, val := range t {
			out[i] = deepCopy(val)
		}
		return out
	case []any:
		out := make([]any, len(t))
		for i, val := range t {
			out[i] = deepCopy(val)
		}
		return out
	case []byte:
		return slices.Clone(t)
	default:
		return v
	}
}

// fromStandardMessage converts a universal message into Converse's shape: tool
// results become toolResult blocks in a user message, tool calls toolUse
// blocks, and content parts text, image, document and video blocks.
func fromStandardMessage(m frames.Message) (map[string]any, error) {
	switch {
	case len(m.ToolResults) > 0:
		content := make([]any, 0, len(m.ToolResults))
		for _, r := range m.ToolResults {
			content = append(content, map[string]any{
				keyToolResult: map[string]any{
					keyToolUseID: r.ID,
					keyContent:   []any{toolResultContent(r.Content)},
				},
			})
		}
		return map[string]any{keyRole: string(frames.RoleUser), keyContent: content}, nil
	case len(m.ToolCalls) > 0:
		return toolCallMessage(m)
	case len(m.Content) == 0:
		return map[string]any{
			keyRole:    string(m.Role),
			keyContent: []any{map[string]any{keyText: textOrEmpty(m.Text)}},
		}, nil
	}

	content := make([]any, 0, len(m.Content))
	for _, p := range m.Content {
		item, err := contentPartItem(p)
		if err != nil {
			return nil, err
		}
		if item != nil {
			content = append(content, item)
		}
	}
	return map[string]any{keyRole: string(m.Role), keyContent: mediaBeforeText(content)}, nil
}

// toolCallMessage renders an assistant turn that requested tool calls.
//
// Any text the model spoke alongside the calls is left out. It was already
// pushed downstream and is committed as an assistant message of its own.
func toolCallMessage(m frames.Message) (map[string]any, error) {
	content := make([]any, 0, len(m.ToolCalls))
	for _, c := range m.ToolCalls {
		var input any = map[string]any{}
		if len(c.Args) > 0 {
			if err := json.Unmarshal(c.Args, &input); err != nil {
				return nil, fmt.Errorf("tool call %s to %s: arguments: %w", c.ID, c.Name, err)
			}
		}
		content = append(content, map[string]any{
			keyToolUse: map[string]any{keyToolUseID: c.ID, keyName: c.Name, "input": input},
		})
	}
	return map[string]any{keyRole: string(frames.RoleAssistant), keyContent: content}, nil
}

// contentPartItem converts one content part, returning nil for a part that is
// not sent.
func contentPartItem(p frames.ContentPart) (map[string]any, error) {
	switch p.Type {
	case frames.ContentPartText:
		return map[string]any{keyText: textOrEmpty(p.Text)}, nil
	case frames.ContentPartImageURL:
		item, err := imageItem(p.ImageURL)
		if err == nil && item == nil {
			slog.Warn("unsupported 'image_url'", "url", p.ImageURL)
		}
		return item, err
	case frames.ContentPartFileBase64:
		raw, err := decodedFileBytes(p.File.FileData)
		if err != nil {
			return nil, err
		}
		return fileItem(map[string]any{keyBytes: raw}, p.File.Filename, p.File.MIMEType, errUnsupportedFile)
	case frames.ContentPartFileURL:
		if !supportsFileURL(p.File.URL) {
			return nil, fmt.Errorf("%w: %q", errUnresolvedFileURL, p.File.URL)
		}
		source := map[string]any{"s3Location": map[string]any{"uri": p.File.URL}}
		return fileItem(source, p.File.Filename, p.File.MIMEType, errUnsupportedS3)
	default:
		// Audio among them: see the note on audio above.
		return nil, nil //nolint:nilnil // a part left out is no error
	}
}

// textOrEmpty substitutes a placeholder for text that came out empty.
func textOrEmpty(s string) string {
	if s == "" {
		return emptyText
	}
	return s
}

// toolResultContent is a tool result's content block: a JSON block for a result
// that reads as a JSON object, a text block otherwise.
func toolResultContent(result string) map[string]any {
	trimmed := strings.TrimSpace(result)
	if strings.HasPrefix(trimmed, "{") && strings.HasSuffix(trimmed, "}") {
		var v any
		if err := json.Unmarshal([]byte(result), &v); err == nil {
			return map[string]any{keyJSON: v}
		}
	}
	return map[string]any{keyText: result}
}

// imageItem converts an image given by URL. Only a data URL, which carries the
// image itself, can be sent; any other gives nil.
func imageItem(url string) (map[string]any, error) {
	if !strings.HasPrefix(url, "data:") {
		return nil, nil //nolint:nilnil // an image that cannot be sent is left out
	}
	// A data URL reads "data:image/jpeg;base64,<data>".
	header, data, found := strings.Cut(url, ",")
	if !found {
		return nil, fmt.Errorf("image: %w: %.40q", errNoData, url)
	}
	mimeType, _, _ := strings.Cut(strings.TrimPrefix(header, "data:"), ";")
	_, format, found := strings.Cut(mimeType, "/")
	if !found {
		return nil, fmt.Errorf("%w: %.40q", errNoImageType, url)
	}
	raw, err := base64.StdEncoding.DecodeString(data)
	if err != nil {
		return nil, fmt.Errorf("image data URL: %w", err)
	}
	return map[string]any{keyImage: map[string]any{keyFormat: format, keySource: map[string]any{keyBytes: raw}}}, nil
}

// decodedFileBytes decodes the bytes of a file given as a base64 data URL.
func decodedFileBytes(dataURL string) ([]byte, error) {
	_, data, found := strings.Cut(dataURL, ",")
	if !found {
		return nil, fmt.Errorf("file: %w: %.40q", errNoData, dataURL)
	}
	raw, err := base64.StdEncoding.DecodeString(data)
	if err != nil {
		return nil, fmt.Errorf("file data URL: %w", err)
	}
	return raw, nil
}

// fileItem is the Converse content block for a file read from source: an image,
// a video or a document, by its MIME type. unsupported is the error for a type
// Bedrock has no block for.
func fileItem(source map[string]any, filename, mimeType string, unsupported error) (map[string]any, error) {
	if format, ok := mimeToImageFormat[mimeType]; ok {
		return map[string]any{keyImage: map[string]any{keyFormat: format, keySource: source}}, nil
	}
	if format, ok := videoFormat(mimeType, filename); ok {
		return map[string]any{keyVideo: map[string]any{keyFormat: format, keySource: source}}, nil
	}
	format, ok := mimeToDocumentFormat[mimeType]
	if !ok {
		return nil, fmt.Errorf("%w: %s", unsupported, mimeType)
	}
	if filename == "" {
		filename = keyDocument
	}
	return map[string]any{keyDocument: map[string]any{
		keyName: sanitizeDocumentName(filename), keyFormat: format, keySource: source,
	}}, nil
}

// mediaBeforeText moves a lone image, document or video ahead of the first text
// block, which is what a message built from one image frame needs.
func mediaBeforeText(content []any) []any {
	for _, key := range []string{keyImage, keyDocument, keyVideo} {
		media, firstText, count := -1, -1, 0
		for i, item := range content {
			block, _ := item.(map[string]any)
			if _, ok := block[key]; ok {
				media = i
				count++
			}
			if _, ok := block[keyText]; ok && firstText < 0 {
				firstText = i
			}
		}
		if count != 1 || firstText < 0 || media < firstText {
			continue
		}
		moved := content[media]
		content = slices.Delete(content, media, media+1)
		content = slices.Insert(content, firstText, moved)
	}
	return content
}

// ToProviderToolsFormat implements adapter.LLMAdapter.
//
// Bedrock takes no custom tools, so anything under a custom key is left out.
func (*Adapter) ToProviderToolsFormat(schema frames.ToolsSchema) []map[string]any {
	out := make([]map[string]any, 0, len(schema.Standard))
	for _, t := range schema.Standard {
		var params struct {
			Properties map[string]any `json:"properties"`
			Required   []string       `json:"required"`
		}
		if len(t.Parameters) > 0 {
			_ = json.Unmarshal(t.Parameters, &params)
		}
		if params.Properties == nil {
			params.Properties = map[string]any{}
		}
		if params.Required == nil {
			params.Required = []string{}
		}
		out = append(out, map[string]any{
			"toolSpec": map[string]any{
				keyName:       t.Name,
				"description": t.Description,
				"inputSchema": map[string]any{
					keyJSON: map[string]any{
						keyType:      "object",
						"properties": params.Properties,
						"required":   params.Required,
					},
				},
			},
		})
	}
	return out
}
