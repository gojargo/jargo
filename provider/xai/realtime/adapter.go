// The LLM adapter in this file converts a universal conversation into what
// xAI's Voice Agent API takes on a session: the system instruction, the
// conversation items to seed it with, and the tools it carries.

package realtime

import (
	"context"
	"encoding/json"
	"log/slog"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/provider/openai/chat"
	"github.com/gojargo/jargo/service/llm/adapter"
)

// The content types of a message's text: input_text for any message but the
// assistant's, output_text for the assistant's.
const (
	contentInputText  = "input_text"
	contentOutputText = "output_text"
)

// Params is what a session takes from the conversation: its system
// instruction, the items to seed it with, and its tools.
type Params struct {
	// SystemInstruction is the instruction in effect, empty when there is none.
	SystemInstruction string
	// Messages are the items to seed the session with.
	Messages []ConversationItem
	// ItemMessages is, for each item of Messages, the context message it was made
	// from, behind the pointer the conversation holds it by.
	ItemMessages []*frames.Message
	// Tools are the tools the session carries, in the API's form: rendered
	// from the universal form, or passed through as the service was configured
	// with them.
	Tools []any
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
// advertises any, else the service's (opts.ServiceProviderTools as they stand
// when set, opts.ServiceTools otherwise); the built-in tools ride along with
// whichever set is in the universal form, and are the set when there is neither.
func (a *Adapter) LLMInvocationParams(
	_ context.Context, convo *frames.LLMContext, opts adapter.Options,
) (Params, error) {
	messages, fromContext := leadingSystem(convo)
	var (
		items        []ConversationItem
		itemMessages []*frames.Message
	)
	for _, m := range messages {
		for _, item := range a.ToConversationItems(*m) {
			items = append(items, item)
			itemMessages = append(itemMessages, m)
		}
	}
	return Params{
		SystemInstruction: a.ResolveSystemInstruction(fromContext, opts.SystemInstruction, true),
		Messages:          items,
		ItemMessages:      itemMessages,
		Tools:             a.realtimeSessionTools(convo.ToolsSchema(), opts),
	}, nil
}

// realtimeSessionTools settles the tools a session carries, in the API's form:
// the conversation's own when it advertises any, else the service's.
func (a *Adapter) realtimeSessionTools(contextTools frames.ToolsSchema, opts adapter.Options) []any {
	if contextTools.Empty() && opts.ServiceProviderTools != nil {
		return a.ProviderTools(opts.ServiceProviderTools)
	}
	return toolList(a.ToProviderToolsFormat(a.RealtimeSessionTools(contextTools, opts.ServiceTools)))
}

// FromStandardTools renders the tools a service was configured with in the API's
// form, for a session update made before any conversation has arrived: tools in
// the API's own form pass through as they are, and tools in the universal form
// are rendered with the built-in tools added. It is nil when there are no tools
// at all, so the update leaves the field out.
func (a *Adapter) FromStandardTools(tools frames.ToolsSchema, providerTools []any) []any {
	if providerTools != nil {
		return a.ProviderTools(providerTools)
	}
	rendered := adapter.FromStandardTools(a, tools)
	if len(rendered) == 0 {
		return nil
	}
	return toolList(rendered)
}

// toolList widens rendered tools to the list a session carries.
func toolList(tools []map[string]any) []any {
	out := make([]any, 0, len(tools))
	for _, t := range tools {
		out = append(out, t)
	}
	return out
}

// leadingSystem returns the conversation's messages and its system prompt: the
// system field, or else a system message the conversation opens with, which
// becomes the session's instructions and is left out of the messages.
func leadingSystem(convo *frames.LLMContext) ([]*frames.Message, string) {
	messages := convo.MessagePointers()
	if system := convo.System(); system != "" {
		return messages, system
	}
	if len(messages) == 0 || messages[0].IsLLMSpecific() || messages[0].Role != frames.RoleSystem {
		return messages, ""
	}
	first := messages[0]
	if len(first.Content) > 0 {
		return messages[1:], first.Content[0].Text
	}
	return messages[1:], first.Text
}

// ToConversationItems converts a context message to the conversation items that
// carry it, in the order they go into the conversation.
//
// A message's text becomes a message item (see MessageItem), each function call
// of an assistant message a function_call item, and a function call's result a
// function_call_output item. A result that has yet to arrive gets no item, and
// neither does a message in a provider's own format.
func (a *Adapter) ToConversationItems(m frames.Message) []ConversationItem {
	if m.IsLLMSpecific() {
		return nil
	}
	var items []ConversationItem
	if len(m.ToolResults) > 0 {
		for _, r := range m.ToolResults {
			if r.Content == frames.ToolResultInProgress {
				continue
			}
			item := NewConversationItem(ItemFunctionCallOutput)
			item.CallID, item.Output = r.ID, &r.Content
			items = append(items, item)
		}
		return items
	}
	if text := m.StandardText(); text != "" {
		items = append(items, a.MessageItem(text, m.Role))
	}
	for _, call := range m.ToolCalls {
		item := NewConversationItem(ItemFunctionCall)
		item.CallID, item.Name, item.Arguments = call.ID, call.Name, string(call.Args)
		items = append(items, item)
	}
	return items
}

// MessageItem builds the message item that carries text in a context message's
// role.
//
// A user or an assistant message keeps its role. Any other becomes a user item:
// the model does not answer a system item that the conversation ends on.
func (*Adapter) MessageItem(text string, role frames.Role) ConversationItem {
	itemRole := roleUser
	if role == frames.RoleAssistant {
		itemRole = roleAssistant
	}
	// An assistant message's text is output_text. Any other message's is
	// input_text.
	contentType := contentInputText
	if itemRole == roleAssistant {
		contentType = contentOutputText
	}
	item := NewConversationItem(ItemMessage)
	item.Role = itemRole
	item.Content = []ItemContent{{Type: contentType, Text: text}}
	return item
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
		keyType:       ToolTypeFunction,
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
// conversation in the universal form (see chat.UniversalMessagesForLogging).
func (a *Adapter) MessagesForLogging(convo *frames.LLMContext) []map[string]any {
	return chat.UniversalMessagesForLogging(convo, a.IDForLLMSpecificMessages())
}
