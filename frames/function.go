package frames

import (
	"context"
	"encoding/json"
)

// FunctionCallFromLLM is one function call the model returned, to be run.
type FunctionCallFromLLM struct {
	// FunctionName is the name of the function to call.
	FunctionName string
	// ToolCallID identifies the call.
	ToolCallID string
	// Arguments is the raw JSON arguments the model produced.
	Arguments json.RawMessage
	// Context is the conversation the call was made in, which its result is
	// written back into.
	Context *LLMContext
}

// FunctionCallsStartedFrame announces that the model requested one or more tool
// calls in the current assistant turn. The assistant context aggregator records
// the calls as awaiting results; it writes nothing to the context, because each
// call's own FunctionCallInProgressFrame writes the assistant tool-call message
// and its placeholder result. It is a system frame so it reaches the aggregator
// ahead of the queued frames of the turn it belongs to.
type FunctionCallsStartedFrame struct {
	BaseSystemFrame
	// FunctionCalls are the function calls the model requested this turn.
	FunctionCalls []FunctionCallFromLLM
	// GroupID is shared by the calls of one model response when they run as a
	// group, so the aggregator can tell which calls it must wait for before
	// running inference, even before their in-progress frames arrive. It is
	// empty when the calls are not grouped.
	GroupID string
}

// NewFunctionCallsStartedFrame builds a FunctionCallsStartedFrame.
func NewFunctionCallsStartedFrame(calls []FunctionCallFromLLM) *FunctionCallsStartedFrame {
	return &FunctionCallsStartedFrame{
		BaseSystemFrame: NewBaseSystemFrame("FunctionCallsStartedFrame"),
		FunctionCalls:   calls,
	}
}

// FunctionCallInProgressFrame reports that a specific tool call has started
// executing. The assistant context aggregator writes the assistant tool-call
// message and a placeholder tool result from it, which is what keeps the pair
// balanced for every inference that follows. It is uninterruptible because the
// context must be updated even when the turn is cut off.
type FunctionCallInProgressFrame struct {
	BaseControlFrame
	UninterruptibleMixin
	// ToolCallID is the id of the call that is executing.
	ToolCallID string
	// FunctionName is the tool's name.
	FunctionName string
	// Arguments is the raw JSON arguments the model produced for the call.
	Arguments json.RawMessage
	// CancelOnInterruption reports whether the call is canceled when the turn is
	// interrupted. A call registered with it false is asynchronous: the
	// conversation is not held while it runs, and a result that arrives after the
	// conversation has moved on is delivered as a developer message (see
	// AsyncToolMessage). A result that arrives before then settles in place, like
	// the result of a call the model waited on.
	CancelOnInterruption bool
	// GroupID is shared by every call the model requested in one response, so the
	// aggregator can tell when the last of them completes.
	GroupID string
	// ClientFunction reports that the client executes the call: the function
	// was registered with the LLM service's RegisterClientFunction. Whatever
	// speaks the client's protocol sends the client the call's name, id and
	// arguments, and returns its answer as a ClientFunctionCallResultFrame.
	ClientFunction bool
}

// NewFunctionCallInProgressFrame builds a FunctionCallInProgressFrame.
func NewFunctionCallInProgressFrame(
	toolCallID, name string, args json.RawMessage, cancelOnInterruption bool, groupID string,
) *FunctionCallInProgressFrame {
	return &FunctionCallInProgressFrame{
		BaseControlFrame:     NewBaseControlFrame("FunctionCallInProgressFrame"),
		ToolCallID:           toolCallID,
		FunctionName:         name,
		Arguments:            args,
		CancelOnInterruption: cancelOnInterruption,
		GroupID:              groupID,
	}
}

// FunctionCallResultProperties tunes how a tool result is applied. A handler
// passes it to its result callback; a nil value means the defaults, which are to
// treat the result as final and to let the aggregator decide whether to
// re-generate.
type FunctionCallResultProperties struct {
	// RunLLM forces whether generation re-runs after this result. Nil leaves the
	// decision to the aggregator, which re-runs once the last call in the group
	// completes.
	RunLLM *bool
	// OnContextUpdated runs once the result has been written to the context. It
	// runs on its own goroutine so it never blocks the pipeline.
	OnContextUpdated func(ctx context.Context) error
	// IsFinal reports whether this is the call's final result. Nil means final.
	// A false value marks an intermediate update, which is only meaningful for an
	// asynchronous call (one registered with CancelOnInterruption false). A
	// speech-to-speech service takes one output per call, so it puts an
	// intermediate result to its model some other way (a conversation item, a
	// text event, a response that keeps the call open), and RunLLM says whether
	// the model should answer it or just take it in. A service that cannot do
	// that at all says so with AcceptsIntermediateFunctionCallResults and drops
	// intermediate results with a warning.
	IsFinal *bool
}

// Final reports whether the properties describe a final result. Nil properties,
// and properties that leave IsFinal unset, both mean final.
func (p *FunctionCallResultProperties) Final() bool {
	return p == nil || p.IsFinal == nil || *p.IsFinal
}

// FunctionCallResultFrame carries the result of one tool call. The assistant
// context aggregator updates the call's placeholder result in place, so the
// tool-use and tool-result pair stays adjacent and balanced. It is
// uninterruptible because a result that was produced must always reach the
// context.
type FunctionCallResultFrame struct {
	BaseDataFrame
	UninterruptibleMixin
	// ToolCallID pairs the result to its call.
	ToolCallID string
	// FunctionName is the tool's name.
	FunctionName string
	// Arguments is the raw JSON arguments the call was made with.
	Arguments json.RawMessage
	// Result is the tool-result content.
	Result string
	// Error is what went wrong, on a call whose handler failed, and "" on one
	// that returned. Result still carries what the model is told, which names
	// the function and nothing else: the failure itself is for whoever is
	// watching the conversation rather than for the model.
	Error string
	// RunLLM forces whether generation re-runs after this result. Nil leaves the
	// decision to the aggregator. Properties, when it sets RunLLM, wins over it.
	RunLLM *bool
	// Properties tunes how the result is applied; nil means the defaults.
	Properties *FunctionCallResultProperties
}

// NewFunctionCallResultFrame builds a FunctionCallResultFrame.
func NewFunctionCallResultFrame(toolCallID, name string, args json.RawMessage, result string) *FunctionCallResultFrame {
	return &FunctionCallResultFrame{
		BaseDataFrame: NewBaseDataFrame("FunctionCallResultFrame"),
		ToolCallID:    toolCallID,
		FunctionName:  name,
		Arguments:     args,
		Result:        result,
	}
}

// FunctionCallCancelFrame reports that a tool call was canceled, which happens
// when a barge-in interrupts a call registered to be canceled on interruption.
// The assistant context aggregator marks the call's placeholder result canceled
// so the pair stays balanced. It is a system frame because cancellation must
// overtake the queued frames of the turn being abandoned.
type FunctionCallCancelFrame struct {
	BaseSystemFrame
	// ToolCallID identifies the canceled call.
	ToolCallID string
	// FunctionName is the tool's name.
	FunctionName string
	// RunLLM asks for inference once the cancellation is settled in the
	// conversation. Only a call canceled by its own deadline sets it: an
	// interruption must not trigger inference, and a cancellation the model
	// asked for already runs inference through the result of the tool that
	// requested it.
	RunLLM bool
}

// NewFunctionCallCancelFrame builds a FunctionCallCancelFrame.
func NewFunctionCallCancelFrame(toolCallID, name string) *FunctionCallCancelFrame {
	return &FunctionCallCancelFrame{
		BaseSystemFrame: NewBaseSystemFrame("FunctionCallCancelFrame"),
		ToolCallID:      toolCallID,
		FunctionName:    name,
	}
}

// LLMCancelFunctionCallsFrame asks the LLM service to cancel some of the function
// calls it is running.
//
// The service cancels each listed call it is running, whether or not the call
// survives interruptions, the way its CancelFunctionCall does: the handler's
// context is canceled, a FunctionCallCancelFrame settles the call, and
// EventFunctionCallsCancelled fires. No inference runs for the cancellations.
// Ids of calls the service is not running are ignored.
//
// The context aggregators push it when an LLMMessagesUpdateFrame or an
// LLMMessagesTransformFrame removes the tool message of a call still in
// progress.
type LLMCancelFunctionCallsFrame struct {
	BaseSystemFrame
	// ToolCallIDs are the calls to cancel.
	ToolCallIDs []string
	// Reason is what asked for the cancellation, for the logs.
	Reason string
}

// NewLLMCancelFunctionCallsFrame builds an LLMCancelFunctionCallsFrame with the
// default reason.
func NewLLMCancelFunctionCallsFrame(toolCallIDs []string) *LLMCancelFunctionCallsFrame {
	return &LLMCancelFunctionCallsFrame{
		BaseSystemFrame: NewBaseSystemFrame("LLMCancelFunctionCallsFrame"),
		ToolCallIDs:     toolCallIDs,
		Reason:          "cancelled", //nolint:misspell // the default reason's spelling
	}
}

// ClientFunctionCallResultFrame is the client's result for a function call it
// executes.
//
// It answers a call whose FunctionCallInProgressFrame has ClientFunction set,
// and is pushed toward the LLM service by whatever received the client's
// answer. The service settles the call with Result only if ToolCallID is a
// client function call it is still waiting on; any other result is ignored,
// so a client can't answer a call the server runs.
type ClientFunctionCallResultFrame struct {
	BaseSystemFrame
	// ToolCallID identifies the call this result answers.
	ToolCallID string
	// Result is the function's result.
	Result string
}

// NewClientFunctionCallResultFrame builds a ClientFunctionCallResultFrame.
func NewClientFunctionCallResultFrame(toolCallID, result string) *ClientFunctionCallResultFrame {
	return &ClientFunctionCallResultFrame{
		BaseSystemFrame: NewBaseSystemFrame("ClientFunctionCallResultFrame"),
		ToolCallID:      toolCallID,
		Result:          result,
	}
}

// ExternalFunctionCall is a function call made outside this pipeline, as
// announced to it: what an ExternalFunctionCallsStartedFrame carries, one per
// call.
type ExternalFunctionCall struct {
	// FunctionName is the name of the function called.
	FunctionName string
	// ToolCallID identifies the call.
	ToolCallID string
}

// ExternalFunctionCallsStartedFrame reports function calls made outside this
// pipeline: FunctionCallsStartedFrame's counterpart.
//
// Nothing in the pipeline acts on one; observers report it as they report the
// pipeline's own. The calls ran elsewhere, in a backend worker's pipeline on
// behalf of a tool here say, and belong to that pipeline's conversation, not this
// one. Like its counterpart it carries every call announced together, which may
// be one. Each call's later phases come as an ExternalFunctionCallInProgressFrame,
// an ExternalFunctionCallResultFrame and an ExternalFunctionCallCancelFrame.
type ExternalFunctionCallsStartedFrame struct {
	BaseSystemFrame
	// FunctionCalls are the calls made.
	FunctionCalls []ExternalFunctionCall
}

// NewExternalFunctionCallsStartedFrame builds an
// ExternalFunctionCallsStartedFrame.
func NewExternalFunctionCallsStartedFrame(calls []ExternalFunctionCall) *ExternalFunctionCallsStartedFrame {
	return &ExternalFunctionCallsStartedFrame{
		BaseSystemFrame: NewBaseSystemFrame("ExternalFunctionCallsStartedFrame"),
		FunctionCalls:   calls,
	}
}

// ExternalFunctionCallInProgressFrame reports an external function call is
// running: FunctionCallInProgressFrame's counterpart.
//
// Nothing in the pipeline acts on one; observers report it as they report the
// pipeline's own. The call ran elsewhere and belongs to that pipeline's
// conversation, not this one.
type ExternalFunctionCallInProgressFrame struct {
	BaseSystemFrame
	// ToolCallID identifies the call.
	ToolCallID string
	// FunctionName is the name of the function called.
	FunctionName string
	// Arguments is the raw JSON arguments passed to the function.
	Arguments json.RawMessage
}

// NewExternalFunctionCallInProgressFrame builds an
// ExternalFunctionCallInProgressFrame.
func NewExternalFunctionCallInProgressFrame(
	toolCallID, name string, args json.RawMessage,
) *ExternalFunctionCallInProgressFrame {
	return &ExternalFunctionCallInProgressFrame{
		BaseSystemFrame: NewBaseSystemFrame("ExternalFunctionCallInProgressFrame"),
		ToolCallID:      toolCallID,
		FunctionName:    name,
		Arguments:       args,
	}
}

// ExternalFunctionCallResultFrame reports an external function call produced a
// result: FunctionCallResultFrame's counterpart.
//
// Nothing in the pipeline acts on one; observers report it as they report the
// pipeline's own.
type ExternalFunctionCallResultFrame struct {
	BaseSystemFrame
	// ToolCallID identifies the call.
	ToolCallID string
	// FunctionName is the name of the function called.
	FunctionName string
	// Arguments is the raw JSON arguments passed to the function.
	Arguments json.RawMessage
	// Result is the result.
	Result string
	// IsFinal reports whether this result completes the call, rather than being
	// one of a stream of intermediate results before the final one.
	IsFinal bool
}

// NewExternalFunctionCallResultFrame builds an ExternalFunctionCallResultFrame
// for a final result.
func NewExternalFunctionCallResultFrame(
	toolCallID, name string, args json.RawMessage, result string,
) *ExternalFunctionCallResultFrame {
	return &ExternalFunctionCallResultFrame{
		BaseSystemFrame: NewBaseSystemFrame("ExternalFunctionCallResultFrame"),
		ToolCallID:      toolCallID,
		FunctionName:    name,
		Arguments:       args,
		Result:          result,
		IsFinal:         true,
	}
}

// ExternalFunctionCallCancelFrame reports an external function call was
// canceled: FunctionCallCancelFrame's counterpart.
//
// Nothing in the pipeline acts on one; observers report it as they report the
// pipeline's own.
type ExternalFunctionCallCancelFrame struct {
	BaseSystemFrame
	// ToolCallID identifies the call.
	ToolCallID string
	// FunctionName is the name of the function called.
	FunctionName string
}

// NewExternalFunctionCallCancelFrame builds an ExternalFunctionCallCancelFrame.
func NewExternalFunctionCallCancelFrame(toolCallID, name string) *ExternalFunctionCallCancelFrame {
	return &ExternalFunctionCallCancelFrame{
		BaseSystemFrame: NewBaseSystemFrame("ExternalFunctionCallCancelFrame"),
		ToolCallID:      toolCallID,
		FunctionName:    name,
	}
}

// BackgroundWorkStartedFrame reports that background work has started: work the
// bot runs without blocking the conversation. It is a system frame.
//
// The component that starts the work broadcasts it, the LLM service for an
// asynchronous function call (WithCancelOnInterruption(false)) and the
// BackendConnector for a task delegated to an LLMWithBackend backend, with a
// BackgroundWorkFinishedFrame carrying the same WorkID once the work is over.
// Anything else that dispatches such work, like a job sent to another worker,
// should broadcast the same pair.
type BackgroundWorkStartedFrame struct {
	BaseSystemFrame
	// WorkID identifies the work; the finished frame carries the same one.
	WorkID string
}

// NewBackgroundWorkStartedFrame builds a BackgroundWorkStartedFrame.
func NewBackgroundWorkStartedFrame(workID string) *BackgroundWorkStartedFrame {
	return &BackgroundWorkStartedFrame{
		BaseSystemFrame: NewBaseSystemFrame("BackgroundWorkStartedFrame"),
		WorkID:          workID,
	}
}

// BackgroundWorkFinishedFrame reports that background work is over, whether by
// result, error or cancellation. It is a system frame.
type BackgroundWorkFinishedFrame struct {
	BaseSystemFrame
	// WorkID is the work that finished, as its started frame named it.
	WorkID string
}

// NewBackgroundWorkFinishedFrame builds a BackgroundWorkFinishedFrame.
func NewBackgroundWorkFinishedFrame(workID string) *BackgroundWorkFinishedFrame {
	return &BackgroundWorkFinishedFrame{
		BaseSystemFrame: NewBaseSystemFrame("BackgroundWorkFinishedFrame"),
		WorkID:          workID,
	}
}

// Compile-time interface checks.
var (
	_ SystemFrame     = (*FunctionCallsStartedFrame)(nil)
	_ ControlFrame    = (*FunctionCallInProgressFrame)(nil)
	_ Uninterruptible = (*FunctionCallInProgressFrame)(nil)
	_ DataFrame       = (*FunctionCallResultFrame)(nil)
	_ Uninterruptible = (*FunctionCallResultFrame)(nil)
	_ SystemFrame     = (*FunctionCallCancelFrame)(nil)
	_ SystemFrame     = (*ExternalFunctionCallsStartedFrame)(nil)
	_ SystemFrame     = (*ExternalFunctionCallInProgressFrame)(nil)
	_ SystemFrame     = (*ExternalFunctionCallResultFrame)(nil)
	_ SystemFrame     = (*ExternalFunctionCallCancelFrame)(nil)
	_ SystemFrame     = (*BackgroundWorkStartedFrame)(nil)
	_ SystemFrame     = (*BackgroundWorkFinishedFrame)(nil)
)
