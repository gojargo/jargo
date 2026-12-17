// The LLM adapter in this file converts a universal conversation into the chat-completions
// request OpenAI takes, and with it every endpoint that speaks OpenAI's API.
//
// The types here are the wire format itself, so a provider that departs from
// OpenAI in some detail can embed this adapter and rewrite what it produces
// rather than convert the conversation a second time.

package chat

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"regexp"
	"strings"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/service/llm/adapter"
)

// The message roles the chat-completions API defines.
const (
	RoleSystem    = "system"
	RoleUser      = "user"
	RoleAssistant = "assistant"
	RoleTool      = "tool"
	RoleDeveloper = "developer"
)

// toolTypeFunction is the only tool type OpenAI's chat API defines.
const toolTypeFunction = "function"

// The content part types this format uses.
const (
	ContentPartText       = "text"
	ContentPartImageURL   = "image_url"
	ContentPartInputAudio = "input_audio"
	ContentPartFile       = "file"
)

// ContentPart is one part of a message's content. The API takes content either
// as a plain string or as a list of parts.
type ContentPart struct {
	Type       string      `json:"type"`
	Text       string      `json:"text,omitempty"`
	ImageURL   *ImageURL   `json:"image_url,omitempty"`
	InputAudio *InputAudio `json:"input_audio,omitempty"`
	File       *FilePart   `json:"file,omitempty"`
}

// MarshalJSON encodes the part. A text part always carries its text, empty or
// not: the API requires the field.
func (p ContentPart) MarshalJSON() ([]byte, error) {
	if p.Type == ContentPartText {
		return json.Marshal(struct {
			Type string `json:"type"`
			Text string `json:"text"`
		}{p.Type, p.Text})
	}
	// plain drops the method set, so marshaling it does not recurse.
	type plain ContentPart
	return json.Marshal(plain(p))
}

// FilePart is the file a file part holds, inline as a base64 data URL.
type FilePart struct {
	Filename string `json:"filename"`
	FileData string `json:"file_data"`
}

// InputAudio is the audio an input_audio part holds.
type InputAudio struct {
	// Data is the audio file, base64-encoded.
	Data string `json:"data"`
	// Format is the audio file's format, such as "wav".
	Format string `json:"format"`
}

// ImageURL is the image an image part holds: a data URL carrying the image,
// or a URL the API fetches it from.
type ImageURL struct {
	URL string `json:"url"`
	// Detail is how closely the model looks at the image, or "" for the API's
	// default.
	Detail string `json:"detail,omitempty"`
}

// TextPart builds a text content part.
func TextPart(text string) ContentPart {
	return ContentPart{Type: ContentPartText, Text: text}
}

// ImageURLPart builds an image content part.
func ImageURLPart(url string) ContentPart {
	return ContentPart{Type: ContentPartImageURL, ImageURL: &ImageURL{URL: url}}
}

// contentParts converts a universal message's list of parts. The format is the
// universal one's own, so each part keeps its type. A file is inlined through
// files, the adapter converting; without one (a conversion that does not take
// files) a file part carries its text alone.
func contentParts(parts []frames.ContentPart, files *Adapter) ([]ContentPart, error) {
	out := make([]ContentPart, 0, len(parts))
	for _, p := range parts {
		switch {
		case files != nil && p.Type == frames.ContentPartFileBase64:
			part, err := inlineFileItem(p.File.FileData, p.File.Filename, p.File.MIMEType)
			if err != nil {
				return nil, err
			}
			out = append(out, part)
		case files != nil && p.Type == frames.ContentPartFileURL:
			part, err := files.fileURLItem(&p.File)
			if err != nil {
				return nil, err
			}
			out = append(out, part)
		case p.Type == frames.ContentPartImageURL:
			part := ImageURLPart(p.ImageURL)
			part.ImageURL.Detail = p.Detail
			out = append(out, part)
		case p.Type == frames.ContentPartInputAudio:
			out = append(out, ContentPart{
				Type:       ContentPartInputAudio,
				InputAudio: &InputAudio{Data: p.InputAudio.Data, Format: p.InputAudio.Format},
			})
		default:
			out = append(out, TextPart(p.Text))
		}
	}
	return out, nil
}

// fileURLItem converts a file given by URL: passed through when the API
// fetches it itself (an image URL), inlined from the file resolver otherwise.
func (a *Adapter) fileURLItem(f *frames.ContentFile) (ContentPart, error) {
	resolved, err := a.InlinedFileContent(a, f)
	if err != nil {
		return ContentPart{}, &adapter.ConversionError{Cause: err}
	}
	if resolved.PassThrough {
		// Only image URLs pass through, per SupportsFileURL.
		return ImageURLPart(f.URL), nil
	}
	return inlineFileItem(resolved.DataURL, f.Filename, f.MIMEType)
}

// inlineFileItem builds the content part for a file inlined as a base64 data
// URL: an image part for an image, a file part for a PDF.
func inlineFileItem(dataURL, filename, mimeType string) (ContentPart, error) {
	switch {
	case strings.HasPrefix(mimeType, "image/"):
		return ImageURLPart(dataURL), nil
	case mimeType == "application/pdf":
		return ContentPart{Type: ContentPartFile, File: &FilePart{Filename: filename, FileData: dataURL}}, nil
	}
	return ContentPart{}, &adapter.ConversionError{
		Cause: fmt.Errorf("%w: %s", errUnsupportedFileMIMEType, mimeType),
	}
}

// errUnsupportedFileMIMEType is a file of a type OpenAI does not take.
//
//nolint:gochecknoglobals // a sentinel error
var errUnsupportedFileMIMEType = errors.New("unsupported 'file' MIME type for OpenAI")

// SupportsFileURL reports whether the API fetches url itself: chat completions
// fetches image URLs, and every other file must be inlined.
func (*Adapter) SupportsFileURL(url, mimeType string) bool {
	return strings.HasPrefix(mimeType, "image/") &&
		(strings.HasPrefix(url, "http://") || strings.HasPrefix(url, "https://"))
}

// PrefersRawFileBytes reports false: files are inlined as base64 data URLs.
func (*Adapter) PrefersRawFileBytes() bool { return false }

// Message is one message of the conversation as the chat-completions API takes
// it.
type Message struct {
	Role       string     `json:"role"`
	Content    string     `json:"content"`
	ToolCalls  []ToolCall `json:"tool_calls,omitempty"`
	ToolCallID string     `json:"tool_call_id,omitempty"`
	// ContentParts carries the content as a list of parts instead of a plain
	// string, and replaces Content when it is set. It is what lets an endpoint
	// that takes two same-role messages as one keep what each said distinct,
	// rather than running their text together.
	ContentParts []ContentPart `json:"-"`
	// Extra sets fields on this message that OpenAI's schema has no place for,
	// merged over the modeled ones when the message is encoded. It is how an
	// endpoint that reads a field of its own is served without that field
	// reaching the endpoints that would reject it.
	Extra map[string]any `json:"-"`
	// Raw is the message exactly as it was given, when it was read from plain
	// data: a message written in this format and held as a map, as one that
	// crossed a process boundary arrives. It is sent as it stands, with Role and
	// Extra applied over it, so the fields this type does not model reach the
	// API untouched. The modeled fields are filled from it for reading.
	Raw map[string]any `json:"-"`
}

// UnmarshalJSON reads a message given as plain data. The whole message is kept
// in Raw, and the modeled fields are filled from it as far as they read.
func (m *Message) UnmarshalJSON(data []byte) error {
	var raw map[string]any
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	var modeled struct {
		Role       string          `json:"role"`
		Content    json.RawMessage `json:"content"`
		ToolCalls  []ToolCall      `json:"tool_calls"`
		ToolCallID string          `json:"tool_call_id"`
	}
	// A field of another shape than the one modeled is left unread here; Raw
	// still carries it.
	_ = json.Unmarshal(data, &modeled)
	out := Message{Role: modeled.Role, ToolCalls: modeled.ToolCalls, ToolCallID: modeled.ToolCallID, Raw: raw}
	if json.Unmarshal(modeled.Content, &out.Content) != nil {
		_ = json.Unmarshal(modeled.Content, &out.ContentParts)
	}
	*m = out
	return nil
}

// MarshalJSON encodes the message, sending the content as parts when it has
// them and merging Extra over the modeled fields. An assistant message that
// carries tool calls and no content is sent without a content key, as the
// conversation writes one.
func (m Message) MarshalJSON() ([]byte, error) {
	if m.Raw != nil {
		out := maps.Clone(m.Raw)
		out["role"] = m.Role
		maps.Copy(out, m.Extra)
		return json.Marshal(out)
	}
	// plain drops the method set, so marshaling it does not recurse.
	type plain Message
	var base any = plain(m)
	if len(m.ToolCalls) > 0 && m.Content == "" && len(m.ContentParts) == 0 {
		base = struct {
			Role       string     `json:"role"`
			ToolCalls  []ToolCall `json:"tool_calls"`
			ToolCallID string     `json:"tool_call_id,omitempty"`
		}{m.Role, m.ToolCalls, m.ToolCallID}
	}
	if len(m.Extra) == 0 && len(m.ContentParts) == 0 {
		return json.Marshal(base)
	}
	over := map[string]any{}
	if len(m.ContentParts) > 0 {
		over["content"] = m.ContentParts
	}
	// Extra is the explicit override, so it wins over the parts.
	maps.Copy(over, m.Extra)
	return MergeExtra(base, over)
}

// Parts returns the message's content as parts, whichever way it carries it. A
// plain string becomes the single text part it stands for.
func (m Message) Parts() []ContentPart {
	if len(m.ContentParts) > 0 {
		return m.ContentParts
	}
	return []ContentPart{TextPart(m.Content)}
}

// DemoteLateSystem sends every system message past the leading run as a user
// message. Several endpoints that otherwise speak this API accept a system
// message only at the start of a conversation and reject one that follows any
// other message.
func DemoteLateSystem(msgs []Message) {
	for i := range msgs {
		if msgs[i].Role == RoleSystem {
			continue
		}
		for j := i; j < len(msgs); j++ {
			if msgs[j].Role == RoleSystem {
				msgs[j].Role = RoleUser
			}
		}
		return
	}
}

// ToolCall is an assistant tool-call entry on a message.
type ToolCall struct {
	ID       string           `json:"id"`
	Type     string           `json:"type"`
	Function ToolCallFunction `json:"function"`
}

// ToolCallFunction is the function a tool call invokes, with its arguments as
// the raw JSON string the model produced.
type ToolCallFunction struct {
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}

// Tool is a tool advertised on the request. A function tool is described by
// Type and Function; a tool the provider implements itself, which this schema
// has no place for, is carried whole in Raw.
type Tool struct {
	Type     string   `json:"type"`
	Function Function `json:"function"`
	// Raw is the tool exactly as the provider takes it, and replaces the modeled
	// fields entirely when set. It is how a provider-native tool (a hosted search
	// tool, say, which the model runs itself rather than calling back for) is
	// advertised without being forced into the function shape.
	Raw map[string]any `json:"-"`
}

// MarshalJSON encodes the tool, sending Raw in place of the modeled fields when
// it is set.
func (t Tool) MarshalJSON() ([]byte, error) {
	if len(t.Raw) > 0 {
		return json.Marshal(t.Raw)
	}
	// plain drops the method set, so marshaling it does not recurse.
	type plain Tool
	return json.Marshal(plain(t))
}

// UnmarshalJSON reads a tool given as plain data into Raw, so it is sent
// exactly as it was given.
func (t *Tool) UnmarshalJSON(data []byte) error {
	var raw map[string]any
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	*t = Tool{Raw: raw}
	return nil
}

// Function describes the tool a model may call.
type Function struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	Parameters  json.RawMessage `json:"parameters,omitempty"`
}

// Params is what one chat-completions call takes from the conversation: the
// messages to send, the tools to advertise, and whether the model may or must
// call one. Everything else on the request is the service's own configuration.
type Params struct {
	Messages []Message
	Tools    []Tool
	// ToolChoice is the conversation's choice as it stands: chat completions
	// takes every shape a conversation's choice can hold. The zero value sends
	// none.
	ToolChoice frames.ToolChoice
}

// MergeExtra encodes v and merges extra over the fields it produced, so a
// caller-supplied field wins over the modeled one of the same name. It is how
// both a message and a whole request carry fields OpenAI's schema has no place
// for.
func MergeExtra(v any, extra map[string]any) ([]byte, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, err
	}
	maps.Copy(m, extra)
	return json.Marshal(m)
}

// Adapter converts a universal conversation into an OpenAI chat-completions
// request. The zero value is ready to use.
type Adapter struct {
	adapter.Base
}

// Compile-time check that the adapter satisfies the contract.
var _ adapter.LLMAdapter[Params, Tool] = (*Adapter)(nil)

// IDForLLMSpecificMessages implements adapter.LLMAdapter.
func (*Adapter) IDForLLMSpecificMessages() string { return "openai" }

// LLMInvocationParams converts the conversation into a chat-completions
// request.
//
// OpenAI takes the system prompt as a leading message rather than beside the
// conversation, so an instruction given for this call and the conversation's own
// prompt can both be sent, and both are: an instruction supplements the
// conversation's prompt rather than silently replacing it.
func (a *Adapter) LLMInvocationParams(
	ctx context.Context, convo *frames.LLMContext, opts adapter.Options,
) (Params, error) {
	system := convo.System()
	msgs := convo.MessagesFor(a.IDForLLMSpecificMessages())
	if err := a.PrepareFileContent(ctx, a, convo); err != nil {
		return Params{}, err
	}
	converted, err := toMessages(msgs, opts.ConvertDeveloperToUser, a)
	if err != nil {
		return Params{}, err
	}

	// The conversation's prompt is its system field, or a system message it
	// opens with. Only the conflict is resolved here, not the prompt's position:
	// OpenAI carries the conversation's prompt in the messages either way.
	initial := system
	if initial == "" && len(converted) > 0 && converted[0].Role == RoleSystem && len(converted[0].ContentParts) == 0 {
		initial = converted[0].Content
	}
	instruction := a.ResolveSystemInstruction(initial, opts.SystemInstruction, false)

	out := make([]Message, 0, len(converted)+2)
	if instruction != "" {
		out = append(out, Message{Role: RoleSystem, Content: instruction})
	}
	if system != "" {
		out = append(out, Message{Role: RoleSystem, Content: system})
	}
	out = append(out, converted...)

	params := Params{Messages: out, ToolChoice: convo.ToolChoice()}
	if tools := adapter.FromStandardTools(a, convo.ToolsSchema()); len(tools) > 0 {
		params.Tools = tools
	}
	return params, nil
}

// ToMessages converts the conversation's messages into chat-completions
// messages. A tool turn becomes an assistant message carrying tool_calls and one
// "tool" message per result.
//
// convertDeveloperToUser sends a developer message as a user message, for an
// endpoint that has no developer role.
//
// A message already written in this format is passed through as it stands.
//
// It is exported so an adapter that embeds this one can convert the conversation
// once and then rewrite what came out.
func ToMessages(msgs []frames.Message, convertDeveloperToUser bool) ([]Message, error) {
	return toMessages(msgs, convertDeveloperToUser, nil)
}

// toMessages is ToMessages, inlining files through files when it is set.
func toMessages(msgs []frames.Message, convertDeveloperToUser bool, files *Adapter) ([]Message, error) {
	out := make([]Message, 0, len(msgs))
	for _, m := range msgs {
		switch {
		case m.IsLLMSpecific():
			native, err := adapter.NativeMessage[Message](m)
			if err != nil {
				return nil, err
			}
			out = append(out, native)
		case len(m.ToolResults) > 0:
			for _, r := range m.ToolResults {
				out = append(out, Message{Role: RoleTool, ToolCallID: r.ID, Content: r.Content})
			}
		case len(m.ToolCalls) > 0:
			out = append(out, assistantToolCalls(m))
		default:
			msg := Message{Role: string(m.Role), Content: m.Text}
			if len(m.Content) > 0 {
				msg.Content = ""
				parts, err := contentParts(m.Content, files)
				if err != nil {
					return nil, err
				}
				msg.ContentParts = parts
			}
			out = append(out, msg)
		}
	}
	if convertDeveloperToUser {
		// Every message is converted, one written in this format included: the
		// endpoint has no developer role whoever wrote the message.
		for i := range out {
			if out[i].Role == RoleDeveloper {
				out[i].Role = RoleUser
			}
		}
	}
	return out, nil
}

// assistantToolCalls renders an assistant turn that requested tool calls.
func assistantToolCalls(m frames.Message) Message {
	msg := Message{Role: RoleAssistant, Content: m.Text}
	for _, c := range m.ToolCalls {
		args := string(c.Args)
		if args == "" {
			args = "{}"
		}
		msg.ToolCalls = append(msg.ToolCalls, ToolCall{
			ID:       c.ID,
			Type:     toolTypeFunction,
			Function: ToolCallFunction{Name: c.Name, Arguments: args},
		})
	}
	return msg
}

// ToProviderToolsFormat implements adapter.LLMAdapter.
func (*Adapter) ToProviderToolsFormat(schema frames.ToolsSchema) []Tool {
	out := make([]Tool, 0, len(schema.Standard))
	for _, t := range schema.Standard {
		out = append(out, Tool{
			Type: toolTypeFunction,
			Function: Function{
				Name:        t.Name,
				Description: t.Description,
				Parameters:  t.Parameters,
			},
		})
	}
	// A custom tool that cannot be read is left out rather than failing the whole
	// conversion: the tools are advertised alongside a conversation that is
	// otherwise sendable, and the mismatch is reported when the schema is built.
	custom, err := adapter.CustomToolsFor[Tool](schema, frames.AdapterTypeOpenAI)
	if err != nil {
		slog.Error("leaving out a custom tool the adapter cannot read", "err", err)
		return out
	}
	return append(out, custom...)
}

// MessagesForLogging implements adapter.LLMAdapter. It renders the conversation
// with [UniversalMessagesForLogging].
func (a *Adapter) MessagesForLogging(convo *frames.LLMContext) []map[string]any {
	return UniversalMessagesForLogging(convo, a.IDForLLMSpecificMessages())
}

// UniversalMessagesForLogging renders the conversation for a log or a trace:
// its system prompt and its messages for the provider named llm, with their
// large values shortened (see frames.MessagesOptions). A universal message is
// rendered in the universal format (see frames.Message.StandardForm), file parts
// and all; a message written in the provider's own format is rendered through
// its own encoding.
//
// It is exported for the adapters whose log shows the universal conversation
// rather than what they send.
func UniversalMessagesForLogging(convo *frames.LLMContext, llm string) []map[string]any {
	var out []map[string]any
	if system := convo.System(); system != "" {
		out = append(out, map[string]any{"role": RoleSystem, "content": system})
	}
	for _, m := range convo.MessagesFor(llm, frames.MessagesOptions{TruncateLargeValues: true}) {
		for _, v := range m.StandardForm() {
			if got, ok := asMap(v); ok {
				out = append(out, got)
			}
		}
	}
	return out
}

// asMap renders v through its own encoding, reporting whether it encodes as a
// JSON object.
func asMap(v any) (map[string]any, bool) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, false
	}
	var got map[string]any
	if err := json.Unmarshal(raw, &got); err != nil {
		return nil, false
	}
	return got, true
}

// ResponseFormat asks the chat-completions API to hold the reply to a JSON
// schema.
type ResponseFormat struct {
	// Type is "json_schema".
	Type string `json:"type"`
	// JSONSchema is the schema and how strictly it is applied.
	JSONSchema ResponseJSONSchema `json:"json_schema"`
}

// ResponseJSONSchema is the schema a reply must follow.
type ResponseJSONSchema struct {
	// Name labels the schema. The API requires one.
	Name string `json:"name"`
	// Schema is the JSON schema itself.
	Schema json.RawMessage `json:"schema"`
	// Strict has the API enforce the schema rather than only suggest it.
	Strict bool `json:"strict"`
}

// JSONSchemaFormat is the strict response format for schema. Strict mode needs
// every object to list all its properties as required and to set
// additionalProperties to false.
func JSONSchemaFormat(schema json.RawMessage) *ResponseFormat {
	return &ResponseFormat{
		Type:       "json_schema",
		JSONSchema: ResponseJSONSchema{Name: "response", Schema: schema, Strict: true},
	}
}

// modelWithoutResponseSchema matches the OpenAI models that predate strict JSON
// schema replies: gpt-3.5, gpt-4 and gpt-4-turbo, the first gpt-4o snapshot,
// chatgpt-4o and the o1 previews.
//
//nolint:gochecknoglobals // a compiled pattern
var modelWithoutResponseSchema = regexp.MustCompile(
	`^(gpt-3\.5|gpt-4($|-)|gpt-4o-2024-05-13|chatgpt-4o|o1-mini|o1-preview)`)

// ModelSupportsResponseSchema reports whether an OpenAI model can enforce a
// response schema. Models before gpt-4o-mini and gpt-4o-2024-08-06 cannot.
func ModelSupportsResponseSchema(model string) bool {
	return !modelWithoutResponseSchema.MatchString(model)
}
