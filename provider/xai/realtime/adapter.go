// The LLM adapter in this file converts a universal conversation into what
// xAI's Voice Agent API takes on a session: the system instruction, the
// conversation items to seed it with, and the tools it carries.

package realtime

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/provider/openai/chat"
	"github.com/gojargo/jargo/service/llm/adapter"
	"github.com/google/uuid"
)

// The item and content types the adapter writes.
const (
	itemMessage      = "message"
	itemFunctionCall = "function_call"
	contentInputText = "input_text"
	toolTypeFunction = "function"
	roleUser         = "user"
	roleAssistant    = "assistant"
	// The modalities a response is made of.
	modalityText  = "text"
	modalityAudio = "audio"
)

// The text wrapped around a conversation packed into one message, telling the
// model what it is reading and what to do once it has.
const (
	packedIntro = `
        This is a previously saved conversation. Please treat this conversation history as a
        starting point for the current conversation.`
	packedTrailer = `
        This is the end of the previously saved conversation. Please continue the conversation
        from here. If the last message is a user instruction or question, act on that instruction
        or answer the question. If the last message is an assistant response, simply say that you
        are ready to continue the conversation.`
)

// ConversationItem is an item of the session's conversation: a message, a
// function call, or a function call's output. It is what the session is seeded
// with and what the server reports adding.
type ConversationItem struct {
	// ID identifies the item. The adapter gives every item it builds a fresh
	// one, so the service can recognize the server's echo of it.
	ID     string `json:"id,omitempty"`
	Type   string `json:"type"`
	Status string `json:"status,omitempty"`
	// Role is the speaker of a message item.
	Role    string        `json:"role,omitempty"`
	Content []ItemContent `json:"content,omitempty"`
	// CallID, Name and Arguments describe a function call item. The arguments
	// are the JSON text the model wrote.
	CallID    string `json:"call_id,omitempty"` //nolint:tagliatelle // xAI wire field
	Name      string `json:"name,omitempty"`
	Arguments string `json:"arguments,omitempty"`
	// Output is a function call output item's result.
	Output string `json:"output,omitempty"`
}

// ItemContent is one part of a message item's content.
type ItemContent struct {
	Type string `json:"type"`
	Text string `json:"text,omitempty"`
}

// newConversationItem builds an item of the given type under a fresh id.
func newConversationItem(itemType string) ConversationItem {
	return ConversationItem{ID: strings.ReplaceAll(uuid.NewString(), "-", ""), Type: itemType}
}

// Params is what a session takes from the conversation: its system
// instruction, the items to seed it with, and its tools.
type Params struct {
	// SystemInstruction is the instruction in effect, empty when there is none.
	SystemInstruction string
	// Messages are the items to seed the session with.
	Messages []ConversationItem
	// Tools are the tools the session carries, in the API's form.
	Tools []map[string]any
}

// Adapter converts a universal conversation into Voice Agent session
// parameters. The zero value is ready to use.
type Adapter struct {
	adapter.Base
}

// Compile-time check that the adapter satisfies the contract.
var _ adapter.LLMAdapter[Params, map[string]any] = (*Adapter)(nil)

// IDForLLMSpecificMessages implements adapter.LLMAdapter.
func (*Adapter) IDForLLMSpecificMessages() string { return "grok-realtime" }

// LLMInvocationParams converts the conversation into what a session takes from
// it.
//
// The system instruction given in opts wins over the conversation's own prompt,
// the API having one place for it. The tools are the conversation's own when it
// advertises any, else the ones in opts.ServiceTools; the built-in tools ride
// along with whichever set is in use, and are the set when there is neither.
func (a *Adapter) LLMInvocationParams(convo *frames.LLMContext, opts adapter.Options) (Params, error) {
	items, fromContext, err := a.fromMessages(convo.System(), convo.MessagesFor(a.IDForLLMSpecificMessages()))
	if err != nil {
		return Params{}, err
	}
	return Params{
		SystemInstruction: a.ResolveSystemInstruction(fromContext, opts.SystemInstruction, true),
		Messages:          items,
		Tools:             a.ToProviderToolsFormat(a.RealtimeSessionTools(convo.ToolsSchema(), opts.ServiceTools)),
	}, nil
}

// fromMessages converts the conversation's prompt and messages into the items a
// session is seeded with, returning the prompt as the instruction it carries.
//
// The realtime API does not take a long history item by item, so a single user
// message goes in as it stands, and anything more is packed into one user
// message holding the whole history, with a word to the model on what it is
// reading. Messages written for another provider, or for this one, are left
// out: a packed history cannot carry them.
func (a *Adapter) fromMessages(system string, all []frames.Message) ([]ConversationItem, string, error) {
	msgs := make([]frames.Message, 0, len(all))
	for _, m := range all {
		if m.IsLLMSpecific() {
			continue
		}
		// The API takes no system or developer messages, so they are the user's.
		if m.Role == frames.RoleSystem || m.Role == frames.RoleDeveloper {
			m.Role = frames.RoleUser
		}
		msgs = append(msgs, m)
	}
	if len(msgs) == 0 {
		return nil, system, nil
	}
	if len(msgs) == 1 && msgs[0].Role == frames.RoleUser && len(msgs[0].ToolResults) == 0 {
		item, err := fromMessage(msgs[0])
		if err != nil {
			return nil, "", err
		}
		return []ConversationItem{item}, system, nil
	}

	history, err := chat.ToMessages(msgs, false)
	if err != nil {
		return nil, "", err
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(history); err != nil {
		return nil, "", err
	}
	item := newConversationItem(itemMessage)
	item.Role = roleUser
	item.Content = []ItemContent{{
		Type: contentInputText,
		Text: strings.Join([]string{packedIntro, strings.TrimSuffix(buf.String(), "\n"), packedTrailer}, "\n\n"),
	}}
	return []ConversationItem{item}, system, nil
}

// fromMessage converts one message into an item: a user message, its text
// parts joined, or the first call of an assistant message calling functions.
func fromMessage(m frames.Message) (ConversationItem, error) {
	switch {
	case m.Role == frames.RoleUser:
		text := m.Text
		if len(m.Content) > 0 {
			parts := make([]string, 0, len(m.Content))
			for _, p := range m.Content {
				if p.Type != frames.ContentPartText {
					slog.Error("unhandled content type in a conversation message", "type", p.Type)
					continue
				}
				if p.Text != "" {
					parts = append(parts, p.Text)
				}
			}
			text = strings.TrimSpace(strings.Join(parts, " "))
		}
		item := newConversationItem(itemMessage)
		item.Role = roleUser
		item.Content = []ItemContent{{Type: contentInputText, Text: text}}
		return item, nil
	case m.Role == frames.RoleAssistant && len(m.ToolCalls) > 0:
		call := m.ToolCalls[0]
		item := newConversationItem(itemFunctionCall)
		item.CallID, item.Name, item.Arguments = call.ID, call.Name, string(call.Args)
		return item, nil
	default:
		return ConversationItem{}, &adapter.ConversionError{Cause: &unhandledMessageError{role: string(m.Role)}}
	}
}

// unhandledMessageError reports a message the API has no item for.
type unhandledMessageError struct{ role string }

// Error implements error.
func (e *unhandledMessageError) Error() string {
	return "xairealtime: unhandled message with role " + e.role
}

// ToProviderToolsFormat implements adapter.LLMAdapter. The API flattens a
// function's fields onto the tool. Custom tools are not read: xAI's own tools
// (web, X and file search) are configured on the service.
func (*Adapter) ToProviderToolsFormat(schema frames.ToolsSchema) []map[string]any {
	out := make([]map[string]any, 0, len(schema.Standard))
	for _, t := range schema.Standard {
		out = append(out, functionFormat(t))
	}
	return out
}

// functionFormat renders a tool as a function: its name, description, and the
// object schema of its parameters.
func functionFormat(t frames.Tool) map[string]any {
	var params struct {
		Properties map[string]any `json:"properties"`
		Required   []string       `json:"required"`
	}
	if len(t.Parameters) > 0 {
		if err := json.Unmarshal(t.Parameters, &params); err != nil {
			slog.Error("a tool's parameters are not a JSON object schema", "tool", t.Name, "err", err)
		}
	}
	if params.Properties == nil {
		params.Properties = map[string]any{}
	}
	if params.Required == nil {
		params.Required = []string{}
	}
	return map[string]any{
		keyType:       toolTypeFunction,
		"name":        t.Name,
		"description": t.Description,
		"parameters": map[string]any{
			keyType:      "object",
			"properties": params.Properties,
			"required":   params.Required,
		},
	}
}

// MessagesForLogging implements adapter.LLMAdapter. It renders the
// conversation's messages in the universal form, as the session receives them
// before they are packed.
func (a *Adapter) MessagesForLogging(convo *frames.LLMContext) []map[string]any {
	msgs, err := chat.ToMessages(convo.MessagesFor(a.IDForLLMSpecificMessages()), false)
	if err != nil {
		return nil
	}
	out := make([]map[string]any, 0, len(msgs))
	for _, m := range msgs {
		raw, err := json.Marshal(m)
		if err != nil {
			continue
		}
		var got map[string]any
		if json.Unmarshal(raw, &got) == nil {
			out = append(out, got)
		}
	}
	return out
}
