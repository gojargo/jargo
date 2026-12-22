package frames

import (
	"bytes"
	"encoding/json"
	"strings"
)

// This file is the single source of truth for the on-the-wire shape of the
// async-tool message protocol.
//
// When a tool is registered to survive interruptions (CancelOnInterruption
// false), the assistant context aggregator appends async-tool messages to the
// conversation as the underlying work progresses:
//
//   - a started message (a tool-result message) as soon as the tool starts,
//   - an intermediate message (a developer message) for each intermediate result
//     the handler reports,
//   - a final message (a developer message) when the work finishes.
//
// The final message exists so that a result arriving after the model has moved
// on still reaches it. When the result arrives first, with nothing since the
// started message but the model's own output and other calls' bookkeeping, there
// is nothing to catch up on: the started message is overwritten with the result,
// as a synchronous call's placeholder is, and no final message is written. A
// cancellation always gets one, because it has to say the work did not complete.
//
// AsyncToolMessage is the canonical structured form; the JSON string carried in
// the message is always derived from it and never stored separately, so the two
// representations cannot drift.

// AsyncToolKind identifies which stage of the async-tool protocol a message is.
type AsyncToolKind string

const (
	// AsyncToolStarted marks the message appended when the tool starts running.
	AsyncToolStarted AsyncToolKind = "started"
	// AsyncToolIntermediate marks an intermediate result reported while the tool
	// is still running.
	AsyncToolIntermediate AsyncToolKind = "intermediate"
	// AsyncToolFinal marks the tool's final result.
	AsyncToolFinal AsyncToolKind = "final"
)

const (
	// AsyncToolPayloadType identifies an async-tool payload. Both the builders and
	// the parser use it; the literal is not duplicated anywhere else.
	AsyncToolPayloadType = "async_tool"
	// AsyncToolStatusRunning is the status of a started or intermediate message.
	AsyncToolStatusRunning = "running"
	// AsyncToolStatusFinished is the status of a final message.
	AsyncToolStatusFinished = "finished"
)

// ToolResultInProgress is the placeholder written as a tool call's result the
// moment the call starts, so the tool-use block is never left unanswered while
// the call runs. It is replaced in place once the call reports.
const ToolResultInProgress = "IN_PROGRESS"

const (
	// ToolResultCanceled replaces the placeholder when the call is canceled.
	// The spelling is the protocol's, not prose.
	ToolResultCanceled = "CANCELLED" //nolint:misspell // the literal written to the conversation
	// ToolResultCompleted stands in for a call that finished having produced no
	// result of its own.
	ToolResultCompleted = "COMPLETED"
)

// The descriptions shipped on each stage say only what the model has to act on.
// None of them describes the shape of the message a result will arrive in: a
// model told the shape of a message it should expect will try to produce one,
// and a function call is the only structured channel it has, so it calls the
// tool again with the protocol payload as the arguments. The payload's own
// fields are read when the conversation is parsed, never by the model, so
// describing them buys nothing either.
const (
	asyncToolStartedDescription = "This tool is still running. You will be given its result later. " +
		"Do not call it again and do not invent a result in the meantime."

	asyncToolIntermediateDescription = "This is a partial result and the task is still running. " +
		"More may follow. Do not call this tool again and do not treat this as the final answer."

	asyncToolFinalDescription = "This is the final result for the asynchronous task associated with this " +
		"tool_call_id. The task has completed. No further results will arrive for " +
		"this tool_call_id. You must convey this result to the user, even if the " +
		"conversation has moved on. Never leave it unsaid. If the user has said " +
		"something you have not answered yet, first finish responding to that, " +
		"then deliver the result at the end of your response; if you have already " +
		"answered, deliver just the result and do not repeat your earlier reply. " +
		"How you deliver it depends on its size: if the result is short, simply " +
		"state it; if it is long or complex, name what has come back and offer " +
		"the details. Convey it once; do not repeat it in later responses."

	// The spelling below is the protocol's, not prose: it is text the model
	// reads, and it has to read the same wherever the protocol is spoken.
	//
	//nolint:misspell // the literal written to the conversation
	asyncToolCanceledDescription = "The asynchronous task associated with this tool_call_id was cancelled " +
		"before it produced a result, either because it ran past its deadline or " +
		"because cancellation was requested. No further results will arrive for " +
		"this tool_call_id. If the user is still waiting on it, tell them it did " +
		"not complete rather than leaving it unanswered."
)

// AsyncToolInstructions is the standing guidance composed into the system
// instruction whenever a tool that outlives the reply is registered.
//
// The message carrying each result says the same thing, but it arrives buried in
// a conversation whose most recent turn is the user asking for something else,
// and a model weighing the two follows the nearer, louder request. This states
// the policy before any result exists, so it is already in force when one
// arrives.
const AsyncToolInstructions = `ASYNC TOOLS:
Some of your tools keep running after you have replied. Their results arrive later as ` +
	`messages in the conversation, on whatever turn happens to be in progress by then.

A result that has arrived is owed to the user, whatever the conversation has moved on to. ` +
	`If the user has said something you have not answered yet, answer that first, then add the ` +
	`result at the end of that same reply: never before your answer. If you have already ` +
	`answered everything the user said, deliver just the result: do not repeat or rephrase ` +
	`your earlier reply. State a short result outright; for a long one, say what came back and ` +
	`offer the details. Say it once, and do not repeat it in later replies.`

// asyncToolCanceledResult is the result a canceled call settles with. It names
// the tool call as the thing that ended: a bare marker says nothing about
// whatever the tool looks up, and a model relaying one will tell the user their
// flight, order or booking is off. The spelling is the protocol's, not prose.
//
//nolint:misspell // the literal written to the conversation
const asyncToolCanceledResult = "CANCELLED: this tool call was cancelled before it returned a result"

// AsyncToolMessage is the structured contents of an async-tool message.
type AsyncToolMessage struct {
	// Kind is which of the three stages this message is.
	Kind AsyncToolKind
	// ToolCallID is the id of the tool invocation the message relates to.
	ToolCallID string
	// Status is "running" for started and intermediate messages, "finished" for
	// the final one.
	Status string
	// Description is the human-readable description carried in the payload. It
	// may be empty.
	Description string
	// Result is the result string for intermediate and final messages, and empty
	// for a started message. HasResult distinguishes the two.
	Result string
	// HasResult reports whether the payload carried a result field at all.
	HasResult bool
}

// asyncToolPayload is the JSON form of an AsyncToolMessage. Result is a pointer
// so a started message omits it rather than carrying an empty string.
type asyncToolPayload struct {
	Type        string  `json:"type"`
	Status      string  `json:"status"`
	ToolCallID  string  `json:"tool_call_id"`
	Description string  `json:"description"`
	Result      *string `json:"result,omitempty"`
}

// json renders the message as its on-the-wire JSON string. Fields that do not
// apply to the message's kind are omitted, notably the result of a started
// message, whose task has not produced one yet.
func (m AsyncToolMessage) json() string {
	p := asyncToolPayload{
		Type:        AsyncToolPayloadType,
		Status:      m.Status,
		ToolCallID:  m.ToolCallID,
		Description: m.Description,
	}
	if m.HasResult {
		result := m.Result
		p.Result = &result
	}
	// The result is already serialized, so it is carried as it is: HTML
	// escaping would rewrite &, < and > in it, and the model would read the
	// escapes rather than the result.
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(p); err != nil {
		return ""
	}
	return strings.TrimSuffix(buf.String(), "\n")
}

// message wraps the payload in the conversation message shape its kind calls
// for. A started message is a tool-result message carrying the tool call's id,
// so it sits alongside ordinary tool results; an intermediate or final message
// is a developer message, whose id lives only inside the payload.
func (m AsyncToolMessage) message() Message {
	content := m.json()
	if m.Kind == AsyncToolStarted {
		return Message{
			Role:        RoleUser,
			ToolResults: []ToolResult{{ID: m.ToolCallID, Content: content}},
		}
	}
	return Message{Role: RoleDeveloper, Text: content}
}

// NewAsyncToolStartedMessage builds the message appended to the context as soon
// as an asynchronous tool call starts running. It tells the model that work is in
// flight and that its results arrive later as developer messages.
func NewAsyncToolStartedMessage(toolCallID string) Message {
	return AsyncToolMessage{
		Kind:        AsyncToolStarted,
		ToolCallID:  toolCallID,
		Status:      AsyncToolStatusRunning,
		Description: asyncToolStartedDescription,
	}.message()
}

// NewAsyncToolIntermediateMessage builds the message appended each time a running
// asynchronous tool reports a non-final result.
func NewAsyncToolIntermediateMessage(toolCallID, result string) Message {
	return AsyncToolMessage{
		Kind:        AsyncToolIntermediate,
		ToolCallID:  toolCallID,
		Status:      AsyncToolStatusRunning,
		Description: asyncToolIntermediateDescription,
		Result:      result,
		HasResult:   true,
	}.message()
}

// NewAsyncToolFinalMessage builds the message appended when an asynchronous tool
// finishes. No further async-tool messages arrive for the call after it. result
// is the tool's result, or "COMPLETED" when the handler produced none, which is
// the convention a synchronous call uses too.
func NewAsyncToolFinalMessage(toolCallID, result string) Message {
	return AsyncToolMessage{
		Kind:        AsyncToolFinal,
		ToolCallID:  toolCallID,
		Status:      AsyncToolStatusFinished,
		Description: asyncToolFinalDescription,
		Result:      result,
		HasResult:   true,
	}.message()
}

// NewAsyncToolCanceledMessage builds the message that settles an asynchronous
// call canceled before it returned a result, whether by its own deadline or at
// the model's request. It settles the tool call the same way a final result
// does, carrying a cancellation notice in place of one.
//
//nolint:misspell // the protocol's own spelling
func NewAsyncToolCanceledMessage(toolCallID string) Message {
	return AsyncToolMessage{
		Kind:        AsyncToolFinal,
		ToolCallID:  toolCallID,
		Status:      AsyncToolStatusFinished,
		Description: asyncToolCanceledDescription,
		Result:      asyncToolCanceledResult,
		HasResult:   true,
	}.message()
}

// IsPendingToolResult reports whether a tool result still awaits its function
// call's result.
//
// A function call in progress holds one such result in the context: the
// ToolResultInProgress placeholder of a synchronous call, or the started
// message of an async one. The call's result takes its place, or for an async
// call that the conversation moved past, follows in a final message.
func IsPendingToolResult(r ToolResult) bool {
	if r.Content == ToolResultInProgress {
		return true
	}
	p, ok := ParseAsyncToolMessage(Message{Role: RoleUser, ToolResults: []ToolResult{r}})
	return ok && p.Kind == AsyncToolStarted
}

// ParseAsyncToolMessage decodes an async-tool payload out of a conversation
// message, reporting false when the message is not one. A realtime LLM service
// uses it to spot async-tool messages as it walks the context, so it can deliver
// the result through its own tool-result channel.
func ParseAsyncToolMessage(m Message) (AsyncToolMessage, bool) {
	content, ok := asyncToolContent(m)
	if !ok {
		return AsyncToolMessage{}, false
	}
	var p asyncToolPayload
	if err := json.Unmarshal([]byte(content), &p); err != nil {
		return AsyncToolMessage{}, false
	}
	if p.Type != AsyncToolPayloadType {
		return AsyncToolMessage{}, false
	}
	if p.ToolCallID == "" {
		return AsyncToolMessage{}, false
	}
	if p.Status != AsyncToolStatusRunning && p.Status != AsyncToolStatusFinished {
		return AsyncToolMessage{}, false
	}
	out := AsyncToolMessage{
		ToolCallID:  p.ToolCallID,
		Status:      p.Status,
		Description: p.Description,
	}
	switch {
	case p.Result == nil:
		out.Kind = AsyncToolStarted
	case p.Status == AsyncToolStatusFinished:
		out.Kind = AsyncToolFinal
		out.Result = *p.Result
		out.HasResult = true
	default:
		out.Kind = AsyncToolIntermediate
		out.Result = *p.Result
		out.HasResult = true
	}
	return out, true
}

// asyncToolContent returns the payload string a message may carry: the content of
// its single tool result for a started message, or the text of a developer
// message. Any other message shape cannot hold an async-tool payload.
func asyncToolContent(m Message) (string, bool) {
	if m.Role == RoleDeveloper {
		return m.Text, m.Text != ""
	}
	if len(m.ToolResults) == 1 {
		return m.ToolResults[0].Content, m.ToolResults[0].Content != ""
	}
	return "", false
}
