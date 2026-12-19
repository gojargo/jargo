// The LLM adapter in this file converts a universal conversation into what a
// Muse Realtime Voice session starts with: instructions, a text-only
// conversation history, and the functions of the delegation backend in the
// server's tool format.

package realtime

import (
	"context"
	"encoding/json"
	"log/slog"
	"sync/atomic"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/provider/meta/realtime/protocol"
	"github.com/gojargo/jargo/provider/openai/chat"
	"github.com/gojargo/jargo/service/llm/adapter"
)

// Params is the session configuration derived from a conversation.
type Params struct {
	// SystemInstruction is the instructions for the voice model, empty when
	// there are none.
	SystemInstruction string
	// PreseededHistory is the conversation's text turns, oldest first.
	PreseededHistory []protocol.HistoryEntry
	// Tools are the function tools in the server's format, for the delegation
	// backend.
	Tools []any
}

// Adapter converts a universal conversation into a Muse Realtime Voice
// session configuration. The zero value is ready to use.
type Adapter struct {
	adapter.Base
	// warnedHistoryTrimmed keeps the report of a history cut to fit to one.
	warnedHistoryTrimmed atomic.Bool
}

// Compile-time check that the adapter satisfies the contract.
var _ adapter.LLMAdapter[Params, map[string]any] = (*Adapter)(nil)

// typeKey is the key a JSON schema, and a tool, names its type under.
const typeKey = "type"

// IDForLLMSpecificMessages implements adapter.LLMAdapter.
func (*Adapter) IDForLLMSpecificMessages() string { return "meta-realtime" }

// LLMInvocationParams derives a session configuration from a conversation.
//
// The conversation's system prompt becomes the instructions, unless
// opts.SystemInstruction is set; with no prompt, a leading system message is
// the prompt. The other text messages become the preseeded history: system and
// developer messages as developer turns, and user and assistant messages as
// theirs. Function calls, their results and async-tool progress messages are
// left out, and only the most recent turns that fit the session's history limit
// are kept. Messages written in a provider's own format have no place in a
// text-only history and are left out too.
func (a *Adapter) LLMInvocationParams(
	_ context.Context, convo *frames.LLMContext, opts adapter.Options,
) (Params, error) {
	var messages []frames.Message
	for _, m := range convo.MessagesFor(a.IDForLLMSpecificMessages()) {
		if !m.IsLLMSpecific() {
			messages = append(messages, m)
		}
	}
	fromContext := convo.System()
	if fromContext == "" && len(messages) > 0 && messages[0].Role == frames.RoleSystem {
		fromContext = messages[0].StandardText()
		messages = messages[1:]
	}
	return Params{
		SystemInstruction: a.ResolveSystemInstruction(fromContext, opts.SystemInstruction, true),
		PreseededHistory:  a.toHistory(messages),
		Tools:             a.realtimeSessionTools(convo.ToolsSchema(), opts),
	}, nil
}

// realtimeSessionTools settles the tools a session carries, in the server's
// form: the conversation's own when it advertises any, else the service's.
func (a *Adapter) realtimeSessionTools(contextTools frames.ToolsSchema, opts adapter.Options) []any {
	if contextTools.Empty() && opts.ServiceProviderTools != nil {
		return a.ProviderTools(opts.ServiceProviderTools)
	}
	rendered := a.ToProviderToolsFormat(a.RealtimeSessionTools(contextTools, opts.ServiceTools))
	out := make([]any, 0, len(rendered))
	for _, t := range rendered {
		out = append(out, t)
	}
	return out
}

// MessagesForLogging implements adapter.LLMAdapter. It renders the
// conversation in the universal form (see chat.UniversalMessagesForLogging).
func (a *Adapter) MessagesForLogging(convo *frames.LLMContext) []map[string]any {
	return chat.UniversalMessagesForLogging(convo, a.IDForLLMSpecificMessages())
}

// ToProviderToolsFormat implements adapter.LLMAdapter, rendering the functions
// in the server's format. The parameter schemas go as given: Meta's Model API,
// where the delegation backend runs, validates them.
func (*Adapter) ToProviderToolsFormat(schema frames.ToolsSchema) []map[string]any {
	out := make([]map[string]any, 0, len(schema.Standard))
	for _, t := range schema.Standard {
		out = append(out, museFunction(t))
	}
	return out
}

// museFunction renders one function: its name, its description when it has
// one, and its parameters when it has any.
func museFunction(t frames.Tool) map[string]any {
	tool := map[string]any{typeKey: "function", "name": t.Name}
	if t.Description != "" {
		tool["description"] = t.Description
	}
	if len(t.Properties()) > 0 {
		parameters := map[string]any{typeKey: "object", "properties": rawProperties(t)}
		if required := t.Required(); len(required) > 0 {
			parameters["required"] = required
		}
		tool["parameters"] = parameters
	}
	return tool
}

// rawProperties is the properties object of a tool's parameters as written, so
// they go in their own order.
func rawProperties(t frames.Tool) json.RawMessage {
	var schema struct {
		Properties json.RawMessage `json:"properties"`
	}
	_ = json.Unmarshal(t.Parameters, &schema)
	return schema.Properties
}

// toHistory converts the conversation's messages into the session's history.
func (a *Adapter) toHistory(messages []frames.Message) []protocol.HistoryEntry {
	var history []protocol.HistoryEntry
	for _, m := range messages {
		if len(m.ToolResults) > 0 || len(m.ToolCalls) > 0 {
			continue
		}
		if _, ok := frames.ParseAsyncToolMessage(m); ok {
			continue
		}
		text := m.StandardText()
		if text == "" {
			continue
		}
		switch m.Role {
		case frames.RoleSystem, frames.RoleDeveloper:
			history = append(history, protocol.HistoryEntry{Role: protocol.HistoryRoleDeveloper, Text: text})
		case frames.RoleUser:
			history = append(history, protocol.HistoryEntry{Role: protocol.HistoryRoleUser, Text: text})
		case frames.RoleAssistant:
			history = append(history, protocol.HistoryEntry{Role: protocol.HistoryRoleAssistant, Text: text})
		}
	}
	return a.trimHistory(history)
}

// trimHistory keeps the most recent turns that fit the session's history
// limit.
func (a *Adapter) trimHistory(history []protocol.HistoryEntry) []protocol.HistoryEntry {
	start, total := len(history), 0
	for start > 0 {
		total += len(history[start-1].Text)
		if total > protocol.MaxHistoryChars {
			break
		}
		start--
	}
	if start > 0 && a.warnedHistoryTrimmed.CompareAndSwap(false, true) {
		slog.Warn("the conversation's turns hold more history than a Muse Realtime Voice session starts with; "+
			"keeping the most recent", "max_chars", protocol.MaxHistoryChars)
	}
	return history[start:]
}
