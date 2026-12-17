// The LLM adapter in this file converts a universal conversation into the request
// OpenAI's Responses API takes, over HTTP and over the WebSocket alike: the two
// transports carry the same request.

package responses

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/provider/openai/chat"
	"github.com/gojargo/jargo/service/llm/adapter"
)

// The kinds of entry a Responses request's input list holds.
const (
	ItemMessage    = "message"
	ItemFuncCall   = "function_call"
	ItemFuncOutput = "function_call_output"
	ItemReasoning  = "reasoning"
)

// SummaryTypeText is the type of a reasoning summary's text part.
const SummaryTypeText = "summary_text"

// The roles the Responses API takes on an input message. It has no system role:
// what would be a system message enters as a developer message, which is the
// role it reserves for instructions given out of band.
const (
	RoleUser      = "user"
	RoleAssistant = "assistant"
	RoleDeveloper = "developer"
)

// toolTypeFunction is the only tool type the Responses API defines.
const toolTypeFunction = "function"

// InputItem is one entry of a Responses request's input list: a message, a
// function call the model made, the result of one, or the model's reasoning
// before a reply.
type InputItem struct {
	// Type is the kind of entry. It is empty for a message the adapter writes,
	// which the API takes as a role and a content with no type.
	Type string `json:"type"`
	// Role and Content carry a message.
	Role    string `json:"role,omitempty"`
	Content string `json:"content,omitempty"`
	// CallID, Name and Arguments carry a function call.
	CallID    string `json:"call_id,omitempty"`
	Name      string `json:"name,omitempty"`
	Arguments string `json:"arguments,omitempty"`
	// Output carries a function call's result.
	Output string `json:"output,omitempty"`
	// ID, Summary and EncryptedContent carry a reasoning item: the id the
	// server gave it, the summary of the reasoning, and the reasoning itself,
	// encrypted, which is what carries it across turns.
	ID               string        `json:"id,omitempty"`
	Summary          []SummaryPart `json:"summary,omitempty"`
	EncryptedContent string        `json:"encrypted_content,omitempty"`
	// ContentParts carries a message's content as a list of parts instead of a
	// plain string, and replaces Content when it is set.
	ContentParts []ContentPart `json:"-"`
	// Raw is the item exactly as it was given, when it was read from plain data:
	// an item written in this format and held as a map, as one that crossed a
	// process boundary arrives. It is sent as it stands, except for a reasoning
	// item, which is always sent in the shape the API takes one in. The modeled
	// fields are filled from it for reading.
	Raw map[string]any `json:"-"`
}

// UnmarshalJSON reads an item given as plain data. The whole item is kept in
// Raw, and the modeled fields are filled from it as far as they read.
func (i *InputItem) UnmarshalJSON(data []byte) error {
	var raw map[string]any
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	// plain drops the method set, so decoding it does not recurse.
	type plain InputItem
	var modeled struct {
		plain
		Content json.RawMessage `json:"content"`
	}
	// A field of another shape than the one modeled is left unread here; Raw
	// still carries it.
	_ = json.Unmarshal(data, &modeled)
	out := InputItem(modeled.plain)
	if json.Unmarshal(modeled.Content, &out.Content) != nil {
		_ = json.Unmarshal(modeled.Content, &out.ContentParts)
	}
	out.Raw = raw
	*i = out
	return nil
}

// The content part types a message's list of parts uses.
const (
	ContentInputText  = "input_text"
	ContentInputImage = "input_image"
	ContentInputAudio = "input_audio"
	ContentInputFile  = "input_file"
)

// ContentPart is one part of a message's content: text, an image given by a
// data URL or a URL the API fetches, or audio.
type ContentPart struct {
	Type     string `json:"type"`
	Text     string `json:"text,omitempty"`
	ImageURL string `json:"image_url,omitempty"`
	// Detail is how closely the model looks at an image: "auto" lets it
	// decide.
	Detail     string      `json:"detail,omitempty"`
	InputAudio *InputAudio `json:"input_audio,omitempty"`
	// Filename is the name of a file inlined in an input_file part, sent even
	// when empty.
	Filename *string `json:"filename,omitempty"`
	// FileData is the file of an input_file part, as a base64 data URL.
	FileData string `json:"file_data,omitempty"`
	// FileURL is where the API fetches the file of an input_file part.
	FileURL string `json:"file_url,omitempty"`
}

// InputAudio is the audio an input_audio part holds. The API does not take
// audio input yet; the part is sent in the shape it announced for it.
type InputAudio struct {
	// Data is the audio file, base64-encoded.
	Data string `json:"data"`
	// Format is the audio file's format, such as "wav".
	Format string `json:"format"`
}

// contentParts converts a universal message's list of parts. A file given by
// URL is inlined through the adapter's file resolver when the API cannot fetch
// it.
func (a *Adapter) contentParts(parts []frames.ContentPart) ([]ContentPart, error) {
	out := make([]ContentPart, 0, len(parts))
	for _, p := range parts {
		switch p.Type {
		case frames.ContentPartFileBase64:
			out = append(out, inlineFilePart(p.File.FileData, p.File.Filename, p.File.MIMEType))
		case frames.ContentPartFileURL:
			resolved, err := a.InlinedFileContent(a, &p.File)
			if err != nil {
				return nil, &adapter.ConversionError{Cause: err}
			}
			switch {
			case !resolved.PassThrough:
				out = append(out, inlineFilePart(resolved.DataURL, p.File.Filename, p.File.MIMEType))
			case strings.HasPrefix(p.File.MIMEType, "image/"):
				out = append(out, ContentPart{Type: ContentInputImage, ImageURL: p.File.URL})
			default:
				out = append(out, ContentPart{Type: ContentInputFile, FileURL: p.File.URL})
			}
		case frames.ContentPartImageURL:
			detail := p.Detail
			if detail == "" {
				detail = "auto"
			}
			out = append(out, ContentPart{Type: ContentInputImage, ImageURL: p.ImageURL, Detail: detail})
		case frames.ContentPartInputAudio:
			out = append(out, ContentPart{
				Type:       ContentInputAudio,
				InputAudio: &InputAudio{Data: p.InputAudio.Data, Format: p.InputAudio.Format},
			})
		default:
			out = append(out, ContentPart{Type: ContentInputText, Text: p.Text})
		}
	}
	return out, nil
}

// MarshalJSON encodes the part. A text part always carries its text, empty or
// not: the API requires the field.
func (p ContentPart) MarshalJSON() ([]byte, error) {
	if p.Type == ContentInputText {
		return json.Marshal(struct {
			Type string `json:"type"`
			Text string `json:"text"`
		}{p.Type, p.Text})
	}
	// plain drops the method set, so marshaling it does not recurse.
	type plain ContentPart
	return json.Marshal(plain(p))
}

// inlineFilePart builds the part for a file inlined as a base64 data URL: an
// input_image for an image, an input_file otherwise.
func inlineFilePart(dataURL, filename, mimeType string) ContentPart {
	if strings.HasPrefix(mimeType, "image/") {
		return ContentPart{Type: ContentInputImage, ImageURL: dataURL}
	}
	return ContentPart{Type: ContentInputFile, Filename: &filename, FileData: dataURL}
}

// SupportsFileURL reports whether the API fetches url itself: the Responses API
// fetches image and file URLs over http(s).
func (*Adapter) SupportsFileURL(url, _ string) bool {
	return strings.HasPrefix(url, "http://") || strings.HasPrefix(url, "https://")
}

// PrefersRawFileBytes reports false: files are inlined as base64 data URLs.
func (*Adapter) PrefersRawFileBytes() bool { return false }

// SummaryPart is one part of a reasoning item's summary.
type SummaryPart struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

// MarshalJSON encodes the item. A message the adapter writes is sent as its role
// and its content, and a function call and its output with every field, empty
// or not. A reasoning item always carries its summary, empty or not, since the
// API requires one; its encrypted content is left off when there is none rather
// than sent empty.
func (i InputItem) MarshalJSON() ([]byte, error) {
	if i.Raw != nil && i.Type != ItemReasoning {
		return json.Marshal(i.Raw)
	}
	switch i.Type {
	case "":
		var content any = i.Content
		if len(i.ContentParts) > 0 {
			content = i.ContentParts
		}
		return json.Marshal(struct {
			Role    string `json:"role"`
			Content any    `json:"content"`
		}{i.Role, content})
	case ItemFuncCall:
		return json.Marshal(struct {
			Type      string `json:"type"`
			CallID    string `json:"call_id"`
			Name      string `json:"name"`
			Arguments string `json:"arguments"`
		}{i.Type, i.CallID, i.Name, i.Arguments})
	case ItemFuncOutput:
		return json.Marshal(struct {
			Type   string `json:"type"`
			CallID string `json:"call_id"`
			Output string `json:"output"`
		}{i.Type, i.CallID, i.Output})
	}
	// plain drops the method set, so marshaling it does not recurse.
	type plain InputItem
	if i.Type != ItemReasoning && len(i.ContentParts) > 0 {
		return json.Marshal(struct {
			plain
			Content []ContentPart `json:"content"`
		}{plain(i), i.ContentParts})
	}
	if i.Type != ItemReasoning {
		return json.Marshal(plain(i))
	}
	summary := i.Summary
	if summary == nil {
		summary = []SummaryPart{}
	}
	return json.Marshal(struct {
		Type             string        `json:"type"`
		ID               string        `json:"id"`
		Summary          []SummaryPart `json:"summary"`
		EncryptedContent string        `json:"encrypted_content,omitempty"`
	}{i.Type, i.ID, summary, i.EncryptedContent})
}

// NewReasoningMessage is a reasoning item the model produced, as a message of
// this adapter's own kind: appended to the conversation, it goes back to the
// model as a reasoning input item placed before the reply it led to, which is
// how the model keeps its reasoning across turns.
func NewReasoningMessage(id string, summary []SummaryPart, encryptedContent string) frames.Message {
	return frames.NewLLMSpecificMessage(LLMSpecificID, InputItem{
		Type: ItemReasoning, ID: id, Summary: summary, EncryptedContent: encryptedContent,
	})
}

// LLMSpecificID is the id the adapter's own messages are tagged with.
const LLMSpecificID = "openai_responses"

// Tool is a tool advertised on the request. The Responses API flattens the
// function fields onto the tool rather than nesting them. A tool the provider
// implements itself, which this schema has no place for, is carried whole in
// Raw.
type Tool struct {
	Type       string          `json:"type"`
	Name       string          `json:"name"`
	Parameters json.RawMessage `json:"parameters"`
	// Strict is whether the API holds the call's arguments to the parameters
	// schema. Nil, sent as null, leaves the API's default.
	Strict      *bool  `json:"strict"`
	Description string `json:"description"`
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

// Params is what one Responses call takes from the conversation: the input list,
// the instructions carried beside it, and the tools to advertise.
type Params struct {
	Input        []InputItem
	Instructions string
	Tools        []Tool
}

// Adapter converts a universal conversation into a Responses request. The zero
// value is ready to use.
type Adapter struct {
	adapter.Base
}

// Compile-time check that the adapter satisfies the contract.
var _ adapter.LLMAdapter[Params, Tool] = (*Adapter)(nil)

// IDForLLMSpecificMessages implements adapter.LLMAdapter. It is not the chat
// adapter's id: the two OpenAI APIs take different native messages, so a
// conversation shared by both services keeps each one's messages to itself.
func (*Adapter) IDForLLMSpecificMessages() string { return LLMSpecificID }

// LLMInvocationParams converts the conversation into a Responses request.
//
// The conversation's own system prompt stays in the input, as a developer
// message at its head. The instruction given for the call (the service's
// composed system instruction) goes in the request's instructions field beside
// it, so both reach the model. The only exception is a conversation with
// nothing in it at all: the API requires at least one input item when
// instructions are given, so the instruction becomes that item instead.
func (a *Adapter) LLMInvocationParams(
	ctx context.Context, convo *frames.LLMContext, opts adapter.Options,
) (Params, error) {
	system := convo.System()
	msgs := convo.MessagesFor(a.IDForLLMSpecificMessages())
	// The conversation's prompt is its system field, or a system message it
	// opens with. Only the conflict is reported here: both are sent either way.
	initial := system
	if initial == "" && len(msgs) > 0 && !msgs[0].IsLLMSpecific() && msgs[0].Role == frames.RoleSystem &&
		msgs[0].Content == nil {
		initial = msgs[0].Text
	}
	a.ResolveSystemInstruction(initial, opts.SystemInstruction, false)

	if err := a.PrepareFileContent(ctx, a, convo); err != nil {
		return Params{}, err
	}
	converted, err := a.toInput(msgs)
	if err != nil {
		return Params{}, err
	}
	input := converted
	if system != "" {
		input = append([]InputItem{{Role: RoleDeveloper, Content: system}}, converted...)
	}
	params := Params{Input: input}
	if instruction := opts.SystemInstruction; instruction != "" {
		if len(params.Input) == 0 {
			params.Input = []InputItem{
				{Role: RoleDeveloper, Content: instruction},
			}
		} else {
			params.Instructions = instruction
		}
	}
	if tools := adapter.FromStandardTools(a, convo.ToolsSchema()); len(tools) > 0 {
		params.Tools = tools
	}
	return params, nil
}

// toInput converts the conversation's messages into the Responses input list. A
// tool turn becomes a function_call item and a function_call_output item
// answering it, paired by the call id.
func (a *Adapter) toInput(msgs []frames.Message) ([]InputItem, error) {
	items := make([]InputItem, 0, len(msgs))
	for _, m := range msgs {
		switch {
		case m.IsLLMSpecific():
			native, err := adapter.NativeMessage[InputItem](m)
			if err != nil {
				return nil, err
			}
			items = append(items, native)
		case len(m.ToolResults) > 0:
			for _, r := range m.ToolResults {
				items = append(items, InputItem{
					Type: ItemFuncOutput, CallID: r.ID, Output: r.Content,
				})
			}
		case len(m.ToolCalls) > 0:
			items = append(items, toolCallItems(m)...)
		default:
			role, ok := inputRole(m.Role)
			if !ok {
				// A role the API has no place for is left out.
				continue
			}
			item := InputItem{Role: role, Content: m.Text}
			if len(m.Content) > 0 {
				item.Content = ""
				parts, err := a.contentParts(m.Content)
				if err != nil {
					return nil, err
				}
				item.ContentParts = parts
			}
			items = append(items, item)
		}
	}
	return items, nil
}

// inputRole maps a conversation role to the one the Responses API takes,
// reporting false for one it has no place for. It has no system role, so a
// system message enters as a developer message: that is the role it reserves for
// instructions given out of band, which is what a system message is.
func inputRole(role frames.Role) (string, bool) {
	switch role {
	case frames.RoleSystem, frames.RoleDeveloper:
		return RoleDeveloper, true
	case frames.RoleUser:
		return RoleUser, true
	case frames.RoleAssistant:
		return RoleAssistant, true
	}
	return "", false
}

// toolCallItems renders an assistant turn's tool calls, one function_call item
// each. The turn's text is not sent beside them.
func toolCallItems(m frames.Message) []InputItem {
	items := make([]InputItem, 0, len(m.ToolCalls))
	for _, call := range m.ToolCalls {
		args := string(call.Args)
		if args == "" {
			args = "{}"
		}
		items = append(items, InputItem{
			Type: ItemFuncCall, CallID: call.ID, Name: call.Name, Arguments: args,
		})
	}
	return items
}

// ToProviderToolsFormat implements adapter.LLMAdapter.
func (*Adapter) ToProviderToolsFormat(schema frames.ToolsSchema) []Tool {
	out := make([]Tool, 0, len(schema.Standard))
	for _, t := range schema.Standard {
		out = append(out, Tool{
			Type:        toolTypeFunction,
			Name:        t.Name,
			Description: t.Description,
			Parameters:  t.DefaultParameters(),
		})
	}
	custom, err := adapter.CustomToolsFor[Tool](schema, frames.AdapterTypeOpenAI)
	if err != nil {
		slog.Error("leaving out a custom tool the adapter cannot read", "err", err)
		return out
	}
	return append(out, custom...)
}

// MessagesForLogging implements adapter.LLMAdapter. It renders the
// conversation in the universal form (see chat.UniversalMessagesForLogging),
// with a reasoning item's encrypted content elided: it is opaque noise in a
// log.
func (a *Adapter) MessagesForLogging(convo *frames.LLMContext) []map[string]any {
	msgs := chat.UniversalMessagesForLogging(convo, a.IDForLLMSpecificMessages())
	for _, m := range msgs {
		if s, _ := m["encrypted_content"].(string); s != "" {
			m["encrypted_content"] = "..."
		}
	}
	return msgs
}
