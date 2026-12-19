package omnio

import (
	"context"
	"encoding/json"
	"log/slog"
	"slices"
	"unicode/utf8"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/provider/openai/chat"
	"github.com/gojargo/jargo/provider/openai/responses"
	"github.com/gojargo/jargo/service/llm/adapter"
)

// The limits Omnio puts on create's history.
const (
	// MaxHistoryItems is the most history items create takes.
	MaxHistoryItems = 500
	// MaxHistoryChars is the most characters the history's text fields hold.
	MaxHistoryChars = 50_000
)

// LLMSpecificID is the identifier Omnio's own messages are held under in a
// context. Such a message is one create.history item, a map[string]any.
const LLMSpecificID = "soniox-omnio"

// historyTextFields are the fields of a history item that count toward
// MaxHistoryChars.
//
//nolint:gochecknoglobals // a fixed list
var historyTextFields = []string{keyText, keyContent, keyArguments, keyOutput}

// functionToolFields are the fields Omnio's function tool takes.
//
//nolint:gochecknoglobals // a fixed list
var functionToolFields = []string{keyType, keyName, "description", "parameters"}

// Params are the parts of create that come from the context.
type Params struct {
	// Instructions is the leading system message, or the system instruction
	// given for the call.
	Instructions string
	// History is the rest of the conversation, in Omnio's transcript form.
	History []map[string]any
	// Tools are the function tool definitions.
	Tools []map[string]any
}

// Adapter converts contexts and tools to Omnio's formats. The zero value is
// ready to use.
type Adapter struct {
	adapter.Base
	responses             responses.Adapter
	warnedHistoryTruncate bool
}

// Compile-time check that the adapter satisfies the contract.
var _ adapter.LLMAdapter[Params, map[string]any] = (*Adapter)(nil)

// IDForLLMSpecificMessages implements adapter.LLMAdapter.
func (*Adapter) IDForLLMSpecificMessages() string { return LLMSpecificID }

// LLMInvocationParams splits the context into instructions, history and
// tools.
//
// The context's system prompt, or a system message it opens with, becomes the
// instructions (the system instruction given for the call wins if both are
// set). The remaining messages become the history, and an Omnio-specific
// message goes into it as is, as one history item.
func (a *Adapter) LLMInvocationParams(
	_ context.Context, convo *frames.LLMContext, opts adapter.Options,
) (Params, error) {
	messages, fromContext := leadingSystem(convo, a.IDForLLMSpecificMessages())
	instructions := a.ResolveSystemInstruction(fromContext, opts.SystemInstruction, true)
	history, err := a.toHistory(messages)
	if err != nil {
		return Params{}, err
	}
	tools := adapter.FromStandardTools(a, convo.ToolsSchema())
	if tools == nil {
		tools = []map[string]any{}
	}
	return Params{Instructions: instructions, History: history, Tools: tools}, nil
}

// leadingSystem returns the context's messages for Omnio, and its system
// prompt: the system field, or else a universal system message it opens with,
// which is then left out of the messages.
func leadingSystem(convo *frames.LLMContext, id string) ([]frames.Message, string) {
	messages := convo.MessagesFor(id)
	if system := convo.System(); system != "" {
		return messages, system
	}
	if len(messages) > 0 && !messages[0].IsLLMSpecific() && messages[0].Role == frames.RoleSystem {
		return messages[1:], messages[0].StandardText()
	}
	return messages, ""
}

// MessagesForLogging implements adapter.LLMAdapter. Binary data (images,
// audio) is replaced with short placeholders.
func (a *Adapter) MessagesForLogging(convo *frames.LLMContext) []map[string]any {
	return chat.UniversalMessagesForLogging(convo, a.IDForLLMSpecificMessages())
}

// ToProviderToolsFormat converts tools to Omnio function tool definitions.
// Only function tools are kept, with the fields Omnio's function tool takes.
func (a *Adapter) ToProviderToolsFormat(schema frames.ToolsSchema) []map[string]any {
	var tools []map[string]any
	for _, tool := range a.responses.ToProviderToolsFormat(schema) {
		fields, ok := toolFields(tool)
		if !ok || fields[keyType] != "function" {
			continue
		}
		kept := map[string]any{}
		for _, key := range functionToolFields {
			if v, ok := fields[key]; ok {
				kept[key] = v
			}
		}
		tools = append(tools, kept)
	}
	return tools
}

// toolFields is a tool as the JSON object it is sent as.
func toolFields(tool responses.Tool) (map[string]any, bool) {
	raw, err := json.Marshal(tool)
	if err != nil {
		return nil, false
	}
	var fields map[string]any
	if json.Unmarshal(raw, &fields) != nil {
		return nil, false
	}
	return fields, true
}

// toHistory converts context messages to create.history items.
//
// Messages with no history form (images, placeholder results of tool calls
// still running, async-tool messages) are skipped. The most recent items
// within MaxHistoryItems and MaxHistoryChars are kept, minus any tool result
// whose call was dropped.
func (a *Adapter) toHistory(messages []frames.Message) ([]map[string]any, error) {
	var items []map[string]any
	for _, message := range messages {
		converted, err := historyItems(message)
		if err != nil {
			return nil, err
		}
		items = append(items, converted...)
	}
	var kept []map[string]any
	chars := 0
	for _, item := range slices.Backward(items) {
		for _, field := range historyTextFields {
			if s, ok := item[field].(string); ok {
				chars += utf8.RuneCountInString(s)
			}
		}
		if len(kept) == MaxHistoryItems || chars > MaxHistoryChars {
			break
		}
		kept = append(kept, item)
	}
	slices.Reverse(kept)

	if len(kept) < len(items) {
		kept = dropOrphanedResults(kept)
		if !a.warnedHistoryTruncate {
			a.warnedHistoryTruncate = true
			slog.Warn("context has more history than Omnio accepts; keeping the most recent items",
				"items", len(items), "max_items", MaxHistoryItems, "max_chars", MaxHistoryChars, "kept", len(kept))
		}
	}
	if kept == nil {
		kept = []map[string]any{}
	}
	return kept, nil
}

// historyItems converts one context message to its history items: none for a
// message with no history form.
func historyItems(message frames.Message) ([]map[string]any, error) {
	if message.IsLLMSpecific() {
		native, err := adapter.NativeMessage[map[string]any](message)
		if err != nil {
			return nil, err
		}
		return []map[string]any{native}, nil
	}
	if _, ok := frames.ParseAsyncToolMessage(message); ok {
		return nil, nil
	}
	var items []map[string]any
	text := message.StandardText()
	switch {
	case len(message.ToolResults) > 0:
		for _, r := range message.ToolResults {
			items = append(items, toToolResult(r)...)
		}
	case message.Role == frames.RoleUser && text != "":
		items = append(items, map[string]any{keyType: "user_input", keyText: text})
	case message.Role == frames.RoleAssistant:
		if text != "" {
			items = append(items, map[string]any{keyType: "agent_output", keyText: text})
		}
		for _, call := range message.ToolCalls {
			items = append(items, map[string]any{
				keyType: typeToolCall, keyCallID: call.ID, keyName: call.Name, keyArguments: string(call.Args),
			})
		}
	case (message.Role == frames.RoleSystem || message.Role == frames.RoleDeveloper) && text != "":
		items = append(items, map[string]any{keyType: typeEvent, "source": SourceSystem, keyContent: text})
	default:
		slog.Debug("skipping context message with no history form", "role", string(message.Role))
	}
	return items, nil
}

// dropOrphanedResults drops the tool results whose call is not in items.
func dropOrphanedResults(items []map[string]any) []map[string]any {
	callIDs := map[any]bool{}
	for _, item := range items {
		if item[keyType] == typeToolCall {
			callIDs[item[keyCallID]] = true
		}
	}
	return slices.DeleteFunc(items, func(item map[string]any) bool {
		return item[keyType] == typeToolResult && !callIDs[item[keyCallID]]
	})
}

// toToolResult converts a tool result to a tool_result item, or none for a
// running call. A call without a result reads to Omnio as canceled.
func toToolResult(r frames.ToolResult) []map[string]any {
	switch r.Content {
	case frames.ToolResultInProgress:
		return nil
	case frames.ToolResultCanceled:
		//nolint:misspell // the wire value
		return []map[string]any{{keyType: typeToolResult, keyCallID: r.ID, keyOutput: "", "status": "cancelled"}}
	}
	return []map[string]any{{keyType: typeToolResult, keyCallID: r.ID, keyOutput: r.Content, "status": "ok"}}
}
