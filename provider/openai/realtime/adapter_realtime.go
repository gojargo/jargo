// The LLM adapter in this file converts a universal conversation into what OpenAI's
// Realtime API takes on a session: the system instruction, the conversation
// items to seed it with, and the tools it carries.

package realtime

import (
	"context"
	"log/slog"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/provider/openai/chat"
	"github.com/gojargo/jargo/provider/openai/realtime/protocol"
	"github.com/gojargo/jargo/service/llm/adapter"
)

// The content types of a message's text: input_text for any message but the
// assistant's, output_text for the assistant's.
const (
	contentInputText  = "input_text"
	contentOutputText = "output_text"
)

// toolTypeFunction is the type of a function tool.
const toolTypeFunction = "function"

// Params is what a session takes from the conversation: its system
// instruction, the items to seed it with, and its tools.
type Params struct {
	// SystemInstruction is the instruction in effect, empty when there is none.
	SystemInstruction string
	// Messages are the items to seed the session with.
	Messages []protocol.ConversationItem
	// ItemMessages is, for each item of Messages, the context message it was made
	// from, behind the pointer the conversation holds it by.
	ItemMessages []*frames.Message
	// Tools are the tools the session carries, in the API's form.
	Tools []map[string]any
}

// Adapter converts a universal conversation into Realtime session parameters.
// The zero value is ready to use.
type Adapter struct {
	adapter.Base
}

// Compile-time check that the adapter satisfies the contract.
var _ adapter.LLMAdapter[Params, map[string]any] = (*Adapter)(nil)

// IDForLLMSpecificMessages implements adapter.LLMAdapter.
func (*Adapter) IDForLLMSpecificMessages() string { return "openai-realtime" }

// LLMInvocationParams converts the conversation into what a session takes from
// it.
//
// The system instruction given in opts wins over the conversation's own prompt,
// the API having one place for it. The tools are the conversation's own when it
// advertises any, else the ones in opts.ServiceTools; the built-in tools ride
// along with whichever set is in use, and are the set when there is neither.
func (a *Adapter) LLMInvocationParams(
	_ context.Context, convo *frames.LLMContext, opts adapter.Options,
) (Params, error) {
	messages, fromContext := leadingSystem(convo)
	var (
		items        []protocol.ConversationItem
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
		Tools:             a.ToProviderToolsFormat(a.RealtimeSessionTools(convo.ToolsSchema(), opts.ServiceTools)),
	}, nil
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
func (a *Adapter) ToConversationItems(m frames.Message) []protocol.ConversationItem {
	if m.IsLLMSpecific() {
		return nil
	}
	var items []protocol.ConversationItem
	if len(m.ToolResults) > 0 {
		for _, r := range m.ToolResults {
			if r.Content == frames.ToolResultInProgress {
				continue
			}
			item := protocol.NewConversationItem(protocol.ItemFunctionCallOutput)
			item.CallID, item.Output = r.ID, &r.Content
			items = append(items, item)
		}
		return items
	}
	if text := m.StandardText(); text != "" {
		items = append(items, a.MessageItem(text, m.Role))
	}
	for _, call := range m.ToolCalls {
		item := protocol.NewConversationItem(protocol.ItemFunctionCall)
		item.CallID, item.Name, item.Arguments = call.ID, call.Name, string(call.Args)
		items = append(items, item)
	}
	return items
}

// MessageItem builds the message item that carries text in a context message's
// role.
//
// A user or an assistant message keeps its role. Any other becomes a system item,
// since the API has no developer item.
func (*Adapter) MessageItem(text string, role frames.Role) protocol.ConversationItem {
	itemRole := roleSystem
	if role == frames.RoleUser || role == frames.RoleAssistant {
		itemRole = string(role)
	}
	// An assistant message's text is output_text. Any other message's is
	// input_text.
	contentType := contentInputText
	if itemRole == roleAssistant {
		contentType = contentOutputText
	}
	item := protocol.NewConversationItem(protocol.ItemMessage)
	item.Role = itemRole
	item.Content = []protocol.ItemContent{{Type: contentType, Text: text}}
	return item
}

// ToProviderToolsFormat implements adapter.LLMAdapter. The Realtime API
// flattens a function's fields onto the tool, and reads the custom tools written
// for OpenAI like the other OpenAI APIs.
func (*Adapter) ToProviderToolsFormat(schema frames.ToolsSchema) []map[string]any {
	out := make([]map[string]any, 0, len(schema.Standard))
	for _, t := range schema.Standard {
		out = append(out, functionFormat(t))
	}
	custom, err := adapter.CustomToolsFor[map[string]any](schema, frames.AdapterTypeOpenAI)
	if err != nil {
		slog.Error("leaving out a custom tool the adapter cannot read", "err", err)
		return out
	}
	return append(out, custom...)
}

// functionFormat renders a tool as a Realtime function: its name, description,
// and the object schema of its parameters.
func functionFormat(t frames.Tool) map[string]any {
	return map[string]any{
		"type":        toolTypeFunction,
		"name":        t.Name,
		"description": t.Description,
		"parameters": map[string]any{
			"type":       "object",
			"properties": t.Properties(),
			"required":   t.Required(),
		},
	}
}

// MessagesForLogging implements adapter.LLMAdapter. It renders the
// conversation in the universal form (see chat.UniversalMessagesForLogging).
func (a *Adapter) MessagesForLogging(convo *frames.LLMContext) []map[string]any {
	return chat.UniversalMessagesForLogging(convo, a.IDForLLMSpecificMessages())
}
