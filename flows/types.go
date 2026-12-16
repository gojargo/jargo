package flows

import (
	"context"
	"encoding/json"
	"log/slog"

	"github.com/gojargo/jargo/frames"
)

// Handler runs when the model calls a node function.
//
// args carries the raw JSON arguments the model produced, and fm is the manager
// driving the flow. It returns the result to feed back to the model as the tool
// result and, optionally, the next node to move to: a non-nil next transitions
// the flow, a nil next leaves it on the current node and answers from the
// result, and NoResponse leaves it there without the assistant being asked to
// say anything.
//
// Returning an empty result marks the function as transition-only: the manager
// substitutes an acknowledgement, since the model called the function and is
// owed an answer whether or not the function had one of its own.
type Handler func(ctx context.Context, args json.RawMessage, fm *FlowManager) (string, *NodeConfig, error)

// NoResponse is the sentinel a Handler returns in its next-node slot to finish
// the call without transitioning and without generation re-running.
//
// It is for a tool that has already said its piece: one that plays audio of its
// own, or that ends the conversation. A result ordinarily goes back to the model
// for it to answer from, and that answer would be spoken over whatever the tool
// started. The result still reaches the conversation, so the model knows what
// happened when the user speaks next.
//
//nolint:gochecknoglobals // sentinel node, compared by identity
var NoResponse = &NodeConfig{Name: "no-response"}

// TransitionInYAML is the sentinel a Handler returns in its next-node slot to
// defer the transition to a flow config.
//
// Return it from a tool that a FlowConfig names: the config's transition_to for
// that entry decides the next node. Only a flow built from a config accepts it;
// a node built in code rejects it, since nothing there can decide.
//
//nolint:gochecknoglobals // sentinel node, compared by identity
var TransitionInYAML = &NodeConfig{Name: "transition-in-yaml"}

// ActionHandler runs one action. It is given the action that named it and the
// manager driving the flow, so an action can read the flow's state or move it.
type ActionHandler func(ctx context.Context, action ActionConfig, fm *FlowManager) error

// LegacyActionHandler runs one action given only the action.
//
// Deprecated: Use an ActionHandler, which is given the manager as well. A
// Flow's handlers accept one as they are; elsewhere, convert it with its
// ActionHandler method.
type LegacyActionHandler func(ctx context.Context, action ActionConfig) error

// ActionHandler returns h as an ActionHandler. A manager logs that h is
// deprecated the first time it runs one.
func (h LegacyActionHandler) ActionHandler() ActionHandler {
	return func(ctx context.Context, action ActionConfig, fm *FlowManager) error {
		if fm != nil && fm.warnedLegacyActionHandler.CompareAndSwap(false, true) {
			slog.WarnContext(ctx, "flows: a LegacyActionHandler, func(ctx, action), "+
				"is deprecated and will be removed. Use an ActionHandler, func(ctx, action, fm), instead.")
		}
		return h(ctx, action)
	}
}

// ZeroArgFunctionHandler runs when the model calls a function, given neither
// the arguments nor the manager. It returns what a Handler returns.
//
// Deprecated: Use a Handler. Convert one with its Handler method.
type ZeroArgFunctionHandler func(ctx context.Context) (string, *NodeConfig, error)

// Handler returns h as a Handler. A manager logs that h is deprecated the
// first time it runs one.
func (h ZeroArgFunctionHandler) Handler() Handler {
	return func(ctx context.Context, _ json.RawMessage, fm *FlowManager) (string, *NodeConfig, error) {
		if fm != nil && fm.warnedZeroArgHandler.CompareAndSwap(false, true) {
			slog.WarnContext(ctx, "flows: a ZeroArgFunctionHandler, func(ctx), "+
				"is deprecated and will be removed. Use a Handler, func(ctx, args, fm), instead.")
		}
		return h(ctx)
	}
}

// LegacyFunctionHandler runs when the model calls a function, given the
// arguments but not the manager. It returns what a Handler returns.
//
// Deprecated: Use a Handler. Convert one with its Handler method.
type LegacyFunctionHandler func(ctx context.Context, args json.RawMessage) (string, *NodeConfig, error)

// Handler returns h as a Handler. A manager logs that h is deprecated the
// first time it runs one.
func (h LegacyFunctionHandler) Handler() Handler {
	return func(ctx context.Context, args json.RawMessage, fm *FlowManager) (string, *NodeConfig, error) {
		if fm != nil && fm.warnedLegacyHandler.CompareAndSwap(false, true) {
			slog.WarnContext(ctx, "flows: a LegacyFunctionHandler, func(ctx, args), "+
				"is deprecated and will be removed. Use a Handler, func(ctx, args, fm), instead.")
		}
		return h(ctx, args)
	}
}

// FlowResult is a convention for a function's result: a status, and an error
// when it failed. Marshal it to JSON for the result string.
//
// Deprecated: No replacement. Nothing requires or reads it; a result is any
// text, JSON or otherwise.
type FlowResult struct {
	Status string `json:"status,omitempty"`
	Error  string `json:"error,omitempty"`
}

// ActionConfig configures one action to run on entering or leaving a node.
//
// Type names the action, and is what decides which handler runs: one of the
// built-ins ("tts_say", "end_conversation", "function") or a type registered
// with FlowManager.RegisterAction. A config carrying a Handler registers it
// under Type the first time the action is seen, so an action can bring its own
// implementation rather than being registered up front.
type ActionConfig struct {
	// Type identifies the action. It is required.
	Type string
	// Handler runs the action. It is required for the "function" action, which is
	// nothing but a handler to run in pipeline order, and optional otherwise: for
	// any other type it registers the handler under Type when the action is first
	// seen.
	Handler ActionHandler
	// Text is what "tts_say" speaks, or the optional goodbye "end_conversation"
	// speaks before ending.
	Text string
	// AppendTextToContext controls whether the text the built-in speaking actions
	// say is written to the conversation. Nil defaults to true.
	AppendTextToContext *bool
	// Params carries whatever else the action needs, for a custom handler to
	// read. The built-in actions do not look at it.
	Params map[string]any
}

// appendTextToContext reports whether a speaking action's text is written to the
// conversation. The zero value (nil) means it is.
func (a ActionConfig) appendTextToContext() bool {
	return a.AppendTextToContext == nil || *a.AppendTextToContext
}

// ContextStrategy says what happens to the conversation when a node is entered.
type ContextStrategy string

const (
	// ContextStrategyAppend adds the node's task messages to the conversation,
	// keeping everything said so far. It is the default.
	ContextStrategyAppend ContextStrategy = "append"
	// ContextStrategyReset replaces the conversation with the node's task
	// messages, so the node starts from a clean slate.
	ContextStrategyReset ContextStrategy = "reset"
	// ContextStrategyResetWithSummary replaces the conversation with a summary of
	// what was said, followed by the node's task messages. It keeps the substance
	// of a long conversation without its length.
	//
	// Deprecated: Use the context summarization of the aggregators instead: push
	// a frames.LLMSummarizeContextFrame in a pre-action to summarize on demand
	// during a node transition.
	ContextStrategyResetWithSummary ContextStrategy = "reset_with_summary"
)

// ContextStrategyConfig configures how the conversation is updated when a node
// is entered. Set it on the manager for every node, or on a node to override it
// for that one.
type ContextStrategyConfig struct {
	// Strategy is what happens to the conversation.
	Strategy ContextStrategy
	// SummaryPrompt guides the summary, and is required by
	// ContextStrategyResetWithSummary.
	//
	// Deprecated: Use frames.SummaryConfig.SummarizationPrompt, with the
	// deprecated ContextStrategyResetWithSummary.
	SummaryPrompt string
}

// Validate reports whether the configuration is usable.
func (c ContextStrategyConfig) Validate() error {
	if c.Strategy == ContextStrategyResetWithSummary && c.SummaryPrompt == "" {
		return errf(ErrFlow, "summary_prompt is required when using RESET_WITH_SUMMARY strategy")
	}
	return nil
}

// FunctionSchema is a tool offered to the model, at a node or across the whole
// flow. It pairs the schema the model sees with the handler that runs when the
// model calls it, and with the options the call runs under.
type FunctionSchema struct {
	// Name is the tool name the model calls. It must be unique within a node and
	// is required.
	Name string
	// Description tells the model when to call the tool.
	Description string
	// Properties describes the tool's arguments, as the properties of a JSON
	// Schema object: a map of argument name to its schema.
	Properties map[string]any
	// Required names the arguments the model must supply.
	Required []string
	// Handler runs the call and may return the next node. It is required.
	Handler Handler
	// CancelOnInterruption sets whether a call to this tool is canceled when the
	// user interrupts. Nil leaves the flow default, which does not cancel: a flow
	// function is usually doing work the conversation still needs whether or not
	// the user spoke over it.
	CancelOnInterruption *bool
	// TimeoutSecs bounds how long a call to this tool may take, overriding the
	// service-wide bound. Nil leaves the service-wide one.
	TimeoutSecs *float64
	// Metadata is JSON-serializable data the application attaches to the
	// function. The flow never acts on it and never sends it to the LLM. An
	// RTVI client receives it when the function's call enters a node, so keep
	// anything the end user should not see out of it.
	Metadata map[string]any
}

// parameters renders the function's arguments as the JSON Schema object a tool
// advertises. A function with no properties advertises an empty object, which
// is how a tool that takes no arguments is described.
func (f FunctionSchema) parameters() (json.RawMessage, error) {
	props := f.Properties
	if props == nil {
		props = map[string]any{}
	}
	required := f.Required
	if required == nil {
		required = []string{}
	}
	return json.Marshal(map[string]any{
		locType:      typeObject,
		kwProperties: props,
		kwRequired:   required,
	})
}

// cancelOnInterruption returns the call option this function registers with. A
// flow function defaults to surviving an interruption, which is not the LLM
// service's own default, so the flow default is stated rather than left out.
func (f FunctionSchema) cancelOnInterruption() *bool {
	if f.CancelOnInterruption != nil {
		return f.CancelOnInterruption
	}
	stay := false
	return &stay
}

// NodeConfig defines one state of a conversation: the assistant's task at this
// point, the tools it may call, what runs on the way in and out, and whether it
// speaks on entry.
type NodeConfig struct {
	// Name labels the node in logs. It is optional; an unnamed node is given a
	// generated name so two of them are told apart.
	Name string
	// RoleMessage is the assistant's persona. It is sent as the LLM service's
	// system instruction on entry and, being sticky, persists across later
	// transitions until another node sets its own. Leave it empty to keep the
	// current persona.
	RoleMessage string
	// RoleMessages are the assistant's persona as messages, put at the head of
	// the node's messages in the conversation. RoleMessage takes their place
	// when both are set.
	//
	// Deprecated: Use RoleMessage, which sets the persona as the LLM service's
	// system instruction.
	RoleMessages []frames.Message
	// TaskMessages state the assistant's objective at this node. They are added to
	// the conversation on entry, as the node's context strategy says.
	//
	// It is required: a nil slice is a node that never said what it is for, and is
	// rejected. An empty non-nil slice is a node that deliberately adds nothing,
	// which is allowed.
	TaskMessages []frames.Message
	// Functions are the tools available at this node. A function whose handler
	// returns a next node is an edge that transitions the flow; one that returns
	// no next node only gathers data.
	Functions []FunctionSchema
	// PreActions run before the node's context is applied, so what they say is
	// spoken ahead of anything the node generates.
	PreActions []ActionConfig
	// PostActions run after the node's context is applied. On a node that speaks
	// on entry they run immediately; on one that waits for the user they are held
	// back until the assistant's first turn at this node is over.
	PostActions []ActionConfig
	// ContextStrategy overrides the manager's strategy for this node. Nil uses the
	// manager's.
	ContextStrategy *ContextStrategyConfig
	// RespondImmediately controls whether the assistant generates a response as
	// soon as the node is entered. It defaults to true; point it at false for a
	// node that should wait for the user to speak first, such as the opening node
	// of a call the user initiates.
	RespondImmediately *bool
	// Metadata is JSON-serializable data the application attaches to the node.
	// The flow never acts on it and never sends it to the LLM. An RTVI client
	// receives it when the node is entered, so keep anything the end user
	// should not see out of it.
	Metadata map[string]any
	// Parent is, for a node of a subflow, the name of the node that runs the
	// subflow. A Flow sets it.
	Parent string
	// RenderPlaceholders fills the {{ key }} placeholders in the node's prompts
	// from the flow manager's state each time the node is entered. It is off by
	// default; a Flow sets it on every node it builds. Leave it off for a node
	// whose prompt text includes caller or LLM input, which would otherwise be
	// read as placeholders.
	RenderPlaceholders bool
}

// NodeEntered is where a flow has just arrived, as passed to the handlers of
// EventNodeEntered.
type NodeEntered struct {
	// Node is the node entered, by name.
	Node string
	// PreviousNode is the node the flow left, or "" when this is the first
	// node.
	PreviousNode string
	// Function is the function whose call caused the move, or "" when the node
	// was set directly (Initialize, SetNodeFromConfig).
	Function string
	// Metadata is the entered node's Metadata, or nil.
	Metadata map[string]any
	// FunctionMetadata is the Metadata of Function, or nil.
	FunctionMetadata map[string]any
	// Parent is, when the entered node is a node of a subflow, the name of the
	// node that runs the subflow; "" otherwise.
	Parent string
}

// respondsImmediately reports whether the node should generate a response on
// entry. The zero value (nil) means it should.
func (n *NodeConfig) respondsImmediately() bool {
	return n.RespondImmediately == nil || *n.RespondImmediately
}
