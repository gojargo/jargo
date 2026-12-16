package flows

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"maps"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/pytext"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/aggregators"
	"github.com/gojargo/jargo/processor/rtvi"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/transport"
	"github.com/google/uuid"
)

// EventNodeEntered fires each time the flow enters a node, including the first
// node and a node it re-enters, with a NodeEntered. Handlers run in order
// before the node's LLM response starts, so they must be fast; start a
// goroutine for slow work.
//
//	event.On(fm.Events(), flows.EventNodeEntered,
//	    func(ctx context.Context, entered flows.NodeEntered) { … })
const EventNodeEntered = "on_node_entered"

// placeholder is a {{ key }} or {{ key.sub.key }} placeholder in a node's
// prompt text. Only identifiers and dots are accepted, so prose braces are left
// alone. A leading backslash escapes it: \{{ key }} renders as {{ key }}.
var placeholder = regexp.MustCompile(
	`(\\?)\{\{\s*([A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)*)\s*\}\}`)

// acknowledged is the tool result reported for a function that returned no
// result of its own. The model called it and is owed an answer either way.
const acknowledged = `{"status": "acknowledged"}`

// summaryTimeout bounds how long a transition waits for the conversation
// summary the reset-with-summary strategy needs. A transition that waits longer
// than this falls back to appending, which keeps the conversation whole.
const summaryTimeout = 5 * time.Second

// Worker is the pipeline worker a flow runs on; *pipeline.Worker satisfies it.
//
// Everything a flow does to the conversation it does by queueing a frame, so the
// change is ordered against whatever else is in flight. The frames reaching the
// end of the pipeline are how an action learns it has finished and when the
// assistant's turn is over, and the flow says which frames it wants to hear
// about.
type Worker interface {
	QueueFrame(f frames.Frame, dir ...processor.Direction)
	QueueFrames(fs []frames.Frame, dir ...processor.Direction)
	// Events is where the handler for the frames reaching the end of the
	// pipeline is attached.
	Events() *event.Registry
	SetReachedDownstreamFilter(f func(frames.Frame) bool)
}

// Config configures a FlowManager. The references are the same instances wired
// into the pipeline.
type Config struct {
	// Worker is the pipeline worker the flow queues its frames on. It is
	// required.
	Worker Worker
	// Task is the pipeline worker the flow queues its frames on.
	//
	// Deprecated: Use Worker. Setting both is an error.
	Task Worker
	// Transport is the pipeline's transport, for handlers to reach through
	// FlowManager.Transport. It is optional.
	Transport transport.Transport
	// Aggregators are the conversation aggregators the pipeline shares. The flow
	// reads the conversation through them, and asks the assistant side whether a
	// turn's tool calls have all reported before it transitions.
	Aggregators *aggregators.Pair
	// LLM answers the one-shot inference the reset-with-summary strategy needs. It
	// is only required by that strategy; the concrete LLM services satisfy it.
	LLM Inferencer
	// ContextStrategy is what happens to the conversation when a node is entered.
	// Nil appends, keeping everything said so far.
	ContextStrategy *ContextStrategyConfig
	// GlobalFunctions are offered at every node, ahead of the node's own.
	GlobalFunctions []FunctionSchema
}

// FlowManager drives a conversation through a graph of nodes.
//
// It is not a pipeline processor. It holds the conversation and the task and
// steers the conversation by queueing frames as nodes are entered: the persona,
// the node's objective and its toolset. The LLM service's tool loop then carries
// out each transition. Build one with New and enter the graph with Initialize.
//
// A node with RenderPlaceholders set may refer to the flow's state with
// {{ key }} placeholders, in RoleMessage, the text of TaskMessages, and
// "tts_say" text. They are filled in each time the node is entered, so a value
// a handler stored earlier in the conversation can appear in a later prompt,
// including after a context reset. {{ order.size }} walks into a stored map, a
// key that is missing fails the entry with ErrFlow, and \{{ key }} is left as
// the literal {{ key }}. A Flow sets RenderPlaceholders on the nodes it builds.
// Any other node is sent as written, so text a handler builds from caller or
// LLM input is never read as a placeholder.
//
// An RTVI client is told about each node too, so it can follow the
// conversation through the flow. On entering a node the manager queues an
// rtvi.FlowNodeEnteredFrame, which reaches the client as a flow-node-entered
// message carrying the fields of NodeEntered; a field with no value is left
// out. The message is sent to RTVI clients of protocol 2.4.0 or later, and to
// any client before it sends client-ready, so keep anything the end user
// should not see out of node names, function names and metadata. Metadata that
// cannot be written as a JSON object is left out of the message, with a
// warning; the handlers of EventNodeEntered still receive it.
type FlowManager struct {
	events event.Registry

	worker    Worker
	transport transport.Transport
	aggs      *aggregators.Pair
	llm       Inferencer
	strategy  ContextStrategyConfig
	globals   []FunctionSchema
	actions   *actionManager
	adapter   summaryAdapter

	mu          sync.Mutex
	initialized bool
	current     string
	currentFns  map[string]bool
	// currentFnMetadata is the metadata of the current node's functions that
	// have any, by function name.
	currentFnMetadata map[string]map[string]any
	// pending holds a transition waiting for the turn's tool calls to finish. It
	// is set by an edge function and taken by the context-updated callback.
	pending *pendingTransition

	stateMu sync.Mutex
	state   map[string]any

	warnedResetWithSummary bool
	warnedRoleMessages     bool

	// The deprecated handler shapes warn once each, from whichever handler
	// runs first; a handler run without a manager does not warn.
	warnedLegacyActionHandler atomic.Bool
	warnedZeroArgHandler      atomic.Bool
	warnedLegacyHandler       atomic.Bool
}

// pendingTransition is a transition an edge function asked for, held until the
// turn's calls have all reported.
type pendingTransition struct {
	next     *NodeConfig
	function string
}

// New builds a FlowManager from cfg.
func New(cfg Config) (*FlowManager, error) {
	worker := cfg.Worker
	if worker != nil && cfg.Task != nil {
		return nil, errf(ErrFlow, "Pass either Worker or Task (deprecated), not both.")
	}
	if cfg.Task != nil {
		slog.Warn("flows: Config.Task is deprecated and will be removed. Use Worker instead.")
		worker = cfg.Task
	}
	if worker == nil {
		return nil, errf(ErrFlow, "FlowManager requires a Worker (PipelineWorker).")
	}
	if cfg.ContextStrategy != nil {
		if err := cfg.ContextStrategy.Validate(); err != nil {
			return nil, err
		}
	}
	for _, fn := range cfg.GlobalFunctions {
		if err := validateFunction(fn); err != nil {
			return nil, err
		}
	}

	strategy := ContextStrategyConfig{Strategy: ContextStrategyAppend}
	if cfg.ContextStrategy != nil {
		strategy = *cfg.ContextStrategy
	}

	fm := &FlowManager{
		worker:     worker,
		transport:  cfg.Transport,
		aggs:       cfg.Aggregators,
		llm:        cfg.LLM,
		strategy:   strategy,
		globals:    cfg.GlobalFunctions,
		currentFns: make(map[string]bool),
		state:      make(map[string]any),
	}
	fm.actions = newActionManager(worker, fm)
	fm.events.Register(EventNodeEntered, true)
	return fm, nil
}

// Events is the registry the manager raises its events on: see
// EventNodeEntered.
func (fm *FlowManager) Events() *event.Registry { return &fm.events }

// State is the data a flow keeps across nodes: what the assistant has gathered
// so far, and anything else the handlers need to share. It is safe for
// concurrent use.
func (fm *FlowManager) State() *State { return &State{fm: fm} }

// State reads and writes a flow's shared data.
type State struct{ fm *FlowManager }

// Get returns the value stored under key, and whether there was one.
func (s *State) Get(key string) (any, bool) {
	s.fm.stateMu.Lock()
	defer s.fm.stateMu.Unlock()
	v, ok := s.fm.state[key]
	return v, ok
}

// Set stores value under key.
func (s *State) Set(key string, value any) {
	s.fm.stateMu.Lock()
	s.fm.state[key] = value
	s.fm.stateMu.Unlock()
}

// Delete removes key.
func (s *State) Delete(key string) {
	s.fm.stateMu.Lock()
	delete(s.fm.state, key)
	s.fm.stateMu.Unlock()
}

// Pop removes key and returns the value it held, and whether there was one.
func (s *State) Pop(key string) (any, bool) {
	s.fm.stateMu.Lock()
	defer s.fm.stateMu.Unlock()
	v, ok := s.fm.state[key]
	delete(s.fm.state, key)
	return v, ok
}

// Update stores every value of values under its key.
func (s *State) Update(values map[string]any) {
	s.fm.stateMu.Lock()
	maps.Copy(s.fm.state, values)
	s.fm.stateMu.Unlock()
}

// Clear removes every key.
func (s *State) Clear() {
	s.fm.stateMu.Lock()
	clear(s.fm.state)
	s.fm.stateMu.Unlock()
}

// Len returns the number of keys stored.
func (s *State) Len() int {
	s.fm.stateMu.Lock()
	defer s.fm.stateMu.Unlock()
	return len(s.fm.state)
}

// Snapshot returns a copy of the state, which later changes do not touch.
func (s *State) Snapshot() map[string]any {
	s.fm.stateMu.Lock()
	defer s.fm.stateMu.Unlock()
	return maps.Clone(s.fm.state)
}

// All iterates over a snapshot of the state, so the loop body may read and
// write the state as it goes.
func (s *State) All() iter.Seq2[string, any] {
	return maps.All(s.Snapshot())
}

// Worker returns the pipeline worker the flow queues its frames on, so a
// handler given the manager can queue frames of its own.
func (fm *FlowManager) Worker() Worker { return fm.worker }

// Task returns the pipeline worker the flow queues its frames on.
//
// Deprecated: Use Worker.
func (fm *FlowManager) Task() Worker {
	slog.Warn("flows: FlowManager.Task is deprecated and will be removed. Use Worker instead.")
	return fm.worker
}

// Transport returns the transport given in Config, or nil, so a handler given
// the manager can reach it.
func (fm *FlowManager) Transport() transport.Transport { return fm.transport }

// CurrentNode returns the name of the node the flow is on, or "" before
// Initialize.
func (fm *FlowManager) CurrentNode() string {
	fm.mu.Lock()
	defer fm.mu.Unlock()
	return fm.current
}

// CurrentContext returns the conversation as it stands.
func (fm *FlowManager) CurrentContext() ([]frames.Message, error) {
	if fm.aggs == nil {
		return nil, errf(ErrFlow, "No context aggregator available")
	}
	return fm.aggs.Context().Messages(), nil
}

// RegisterAction records a handler for an action type, so a node may use it in
// its pre- or post-actions. The built-in types ("tts_say", "end_conversation"
// and "function") are registered already.
func (fm *FlowManager) RegisterAction(actionType string, h ActionHandler) error {
	return fm.actions.register(actionType, h)
}

// Initialize enters the flow.
//
// Passing a node starts the conversation there. Passing nil initializes the
// manager without entering a node, for a flow whose opening node is decided
// later and set with SetNodeFromConfig. Initializing twice is reported and
// otherwise ignored.
func (fm *FlowManager) Initialize(ctx context.Context, node *NodeConfig) error {
	fm.mu.Lock()
	if fm.initialized {
		fm.mu.Unlock()
		slog.WarnContext(ctx, "flows: manager is already initialized")
		return nil
	}
	fm.initialized = true
	fm.mu.Unlock()

	slog.DebugContext(ctx, "flows: initialized")

	if node == nil {
		return nil
	}
	if err := fm.setNode(ctx, nodeName(node), node, ""); err != nil {
		fm.mu.Lock()
		fm.initialized = false
		fm.mu.Unlock()
		return wrapErr(ErrFlowInitialization, err, "Failed to initialize flow: "+err.Error())
	}
	return nil
}

// SetNodeFromConfig transitions the flow to node. Enter the flow with
// Initialize first.
//
// It is the manual transition, for a caller that is not part of the graph: a
// processor moving the conversation on something the model was never asked
// about. A node function transitions by returning the next node instead, which
// keeps the move on the tool loop that made it.
func (fm *FlowManager) SetNodeFromConfig(ctx context.Context, node *NodeConfig) error {
	if node == nil {
		return errf(ErrFlowTransition, "node is nil")
	}
	return fm.setNode(ctx, nodeName(node), node, "")
}

// setNode enters a node, reporting any failure against the node that failed.
// via names the function whose call caused the move, if any.
func (fm *FlowManager) setNode(ctx context.Context, id string, node *NodeConfig, via string) error {
	fm.mu.Lock()
	initialized := fm.initialized
	fm.mu.Unlock()
	if !initialized {
		return errf(ErrFlowTransition, "FlowManager must be initialized first")
	}
	if err := fm.enterNode(ctx, id, node, via); err != nil {
		slog.ErrorContext(ctx, "flows: error setting node", "node", id, "err", err)
		return wrapErr(ErrFlow, err, fmt.Sprintf("Failed to set node %s: %v", id, err))
	}
	return nil
}

// enterNode does the work of entering a node: it runs the pre-actions, applies
// the persona, the objective and the toolset, calls the EventNodeEntered
// handlers and tells an RTVI client, asks for a response where the node speaks
// on entry, and runs the post-actions.
func (fm *FlowManager) enterNode(ctx context.Context, id string, node *NodeConfig, via string) (err error) {
	fm.mu.Lock()
	// Whatever transition was pending belongs to the node being left. Clearing it
	// here covers every way of arriving: the tool loop, which has already taken
	// it, and a manual transition, which never had one.
	fm.pending = nil
	fm.mu.Unlock()

	if err = validateNode(id, node); err != nil {
		return err
	}
	node, err = fm.prepareNode(id, node)
	if err != nil {
		return err
	}
	slog.DebugContext(ctx, "flows: setting node", "node", id)

	restorePostActions := fm.setAsidePostActions()
	tookOver := false
	defer func() {
		if err != nil && !tookOver {
			restorePostActions()
		}
	}()

	if err = fm.registerActions(node); err != nil {
		return err
	}

	if err = fm.actions.executeActions(ctx, node.PreActions); err != nil {
		return err
	}

	tools, names, metadata, err := fm.nodeTools(node)
	if err != nil {
		return err
	}

	fm.updateContext(ctx, node, fm.roleMessages(ctx, node), tools)

	// via is a function of the node being left, so its metadata is read before
	// that node's functions are replaced.
	fm.mu.Lock()
	entered := NodeEntered{
		Node:         id,
		PreviousNode: fm.current,
		Function:     via,
		Metadata:     node.Metadata,
		Parent:       node.Parent,
	}
	if via != "" {
		entered.FunctionMetadata = fm.currentFnMetadata[via]
	}
	fm.current = id
	tookOver = true
	fm.currentFns = names
	fm.currentFnMetadata = metadata
	fm.mu.Unlock()

	fm.events.Call(ctx, EventNodeEntered, fm, entered)
	fm.worker.QueueFrame(rtvi.NewFlowNodeEnteredFrame(nodeEnteredData(ctx, entered)))

	respond := node.respondsImmediately()
	if respond {
		fm.worker.QueueFrame(frames.NewLLMRunFrame())
	}

	if len(node.PostActions) > 0 {
		if respond {
			if err = fm.actions.executeActions(ctx, node.PostActions); err != nil {
				return err
			}
		} else {
			// The node waits for the user, so its post-actions wait for the turn that
			// eventually happens rather than running into the silence.
			fm.actions.scheduleDeferredPostActions(node.PostActions)
		}
	}

	slog.DebugContext(ctx, "flows: set node", "node", id)
	return nil
}

// registerActions registers the handlers a node's actions bring with them.
func (fm *FlowManager) registerActions(node *NodeConfig) error {
	for _, actions := range [][]ActionConfig{node.PreActions, node.PostActions} {
		for _, a := range actions {
			if err := fm.actions.registerFromConfig(a); err != nil {
				return err
			}
		}
	}
	return nil
}

// nodeEnteredData is the flow-node-entered message data that announces a node.
// Metadata that cannot be written as a JSON object is left out.
func nodeEnteredData(ctx context.Context, entered NodeEntered) rtvi.FlowNodeEnteredData {
	return rtvi.FlowNodeEnteredData{
		Node:             entered.Node,
		PreviousNode:     entered.PreviousNode,
		Function:         entered.Function,
		Metadata:         asJSONObject(ctx, entered.Metadata, "metadata", entered.Node),
		FunctionMetadata: asJSONObject(ctx, entered.FunctionMetadata, "function_metadata", entered.Node),
		Parent:           entered.Parent,
	}
}

// asJSONObject is value as a client receives it, or nil when it cannot be
// written as a JSON object.
func asJSONObject(ctx context.Context, value map[string]any, field, node string) map[string]any {
	if value == nil {
		return nil
	}
	var sent map[string]any
	raw, err := json.Marshal(value)
	if err == nil {
		err = json.Unmarshal(raw, &sent)
	}
	if err != nil || sent == nil {
		slog.WarnContext(ctx, "flows: not a JSON object, so it is left out of the RTVI message",
			"node", node, "field", field)
		return nil
	}
	return sent
}

// prepareNode copies the node for one entry, filling placeholders if it asks
// for it. Every task message and action is copied, so the context and the
// deferred post-actions never hold the application's own slices: an in-place
// edit to them cannot change a node that is entered again or shared by other
// conversations.
//
// With RenderPlaceholders set, {{ key }} placeholders are filled from the
// flow's state in RoleMessage, the text of each of TaskMessages, and "tts_say"
// action text. {{ order.size }} walks into a stored map, and \{{ key }} is left
// as the literal {{ key }}. This happens on every entry, so a prompt sees
// whatever handlers have stored by then. A placeholder naming a key that is not
// in state is an ErrFlow.
func (fm *FlowManager) prepareNode(id string, node *NodeConfig) (*NodeConfig, error) {
	var failure error
	render := func(text string) string {
		if !node.RenderPlaceholders {
			return text
		}
		return placeholder.ReplaceAllStringFunc(text, func(match string) string {
			groups := placeholder.FindStringSubmatch(match)
			if groups[1] != "" {
				return match[1:]
			}
			value, ok := fm.stateValue(groups[2])
			if !ok {
				if failure == nil {
					failure = errf(ErrFlow, fmt.Sprintf(
						"node '%s' uses '{{ %s }}', which is not in state", id, groups[2]))
				}
				return match
			}
			return value
		})
	}

	rendered := *node
	if node.RoleMessage != "" {
		rendered.RoleMessage = render(node.RoleMessage)
	}
	rendered.TaskMessages = make([]frames.Message, len(node.TaskMessages))
	for i, message := range node.TaskMessages {
		if message.Content == nil {
			message.Text = render(message.Text)
		}
		rendered.TaskMessages[i] = message
	}
	renderActions := func(actions []ActionConfig) []ActionConfig {
		if len(actions) == 0 {
			return actions
		}
		out := make([]ActionConfig, len(actions))
		for i, action := range actions {
			if action.Type == actionTTSSay {
				action.Text = render(action.Text)
			}
			out[i] = action
		}
		return out
	}
	rendered.PreActions = renderActions(node.PreActions)
	rendered.PostActions = renderActions(node.PostActions)
	if failure != nil {
		return nil, failure
	}
	return &rendered, nil
}

// stateValue reads the value at a dotted path in the flow's state, written out
// as text by pytext.Str: a string as itself, True, None, 2.0, [1, 2] and
// {'a': 1}. Each part but the last must name a map with string keys.
func (fm *FlowManager) stateValue(path string) (string, bool) {
	fm.stateMu.Lock()
	defer fm.stateMu.Unlock()
	var current any = fm.state
	for part := range strings.SplitSeq(path, ".") {
		v := reflect.ValueOf(current)
		if v.Kind() != reflect.Map || v.Type().Key().Kind() != reflect.String {
			return "", false
		}
		item := v.MapIndex(reflect.ValueOf(part).Convert(v.Type().Key()))
		if !item.IsValid() {
			return "", false
		}
		current = item.Interface()
	}
	return pytext.Str(current), true
}

// nodeTools builds the toolset a node advertises: the global functions followed
// by the node's own, each carrying the handler that runs it. It also returns
// their names, and the metadata of those that have any.
func (fm *FlowManager) nodeTools(
	node *NodeConfig,
) ([]frames.Tool, map[string]bool, map[string]map[string]any, error) {
	all := make([]FunctionSchema, 0, len(fm.globals)+len(node.Functions))
	all = append(all, fm.globals...)
	all = append(all, node.Functions...)

	tools := make([]frames.Tool, 0, len(all))
	names := make(map[string]bool, len(all))
	metadata := make(map[string]map[string]any)
	for _, fn := range all {
		if err := validateFunction(fn); err != nil {
			return nil, nil, nil, err
		}
		params, err := fn.parameters()
		if err != nil {
			return nil, nil, nil, errf(ErrInvalidFunction,
				fmt.Sprintf("function %q has parameters that cannot be described: %v", fn.Name, err))
		}
		tools = append(tools, frames.Tool{
			Name:                 fn.Name,
			Description:          fn.Description,
			Parameters:           params,
			Handler:              fm.transitionFunc(fn),
			CancelOnInterruption: fn.cancelOnInterruption(),
			TimeoutSecs:          fn.TimeoutSecs,
		})
		names[fn.Name] = true
		if fn.Metadata != nil {
			metadata[fn.Name] = fn.Metadata
		}
	}
	return tools, names, metadata, nil
}

// roleMessages returns the node's deprecated RoleMessages when they are its
// persona, which they are unless RoleMessage is set too.
func (fm *FlowManager) roleMessages(ctx context.Context, node *NodeConfig) []frames.Message {
	if len(node.RoleMessages) == 0 {
		return nil
	}
	if node.RoleMessage != "" {
		slog.WarnContext(ctx, "flows: Both 'role_message' and 'role_messages' specified; using 'role_message'")
		return nil
	}
	if !fm.warnedRoleMessages {
		fm.warnedRoleMessages = true
		slog.WarnContext(ctx, "flows: NodeConfig.RoleMessages is deprecated and will be removed. "+
			"Use RoleMessage (a single string) instead.")
	}
	return node.RoleMessages
}

// setAsidePostActions sets aside the previous node's deferred post-actions, so
// they cannot run while a node is set up, and returns what puts them back if
// setup fails. A pre-action may itself have moved the flow on, so they only
// come back if the previous node is still current.
func (fm *FlowManager) setAsidePostActions() (restore func()) {
	fm.mu.Lock()
	previousNode := fm.current
	fm.mu.Unlock()
	previous := fm.actions.clearDeferredPostActions()
	return func() {
		if len(previous) == 0 {
			return
		}
		fm.mu.Lock()
		stillCurrent := fm.current == previousNode
		fm.mu.Unlock()
		if stillCurrent {
			fm.actions.scheduleDeferredPostActions(previous)
		}
	}
}

// updateContext queues the frames that make the node current: the persona, the
// node's objective and its toolset, in that order. roleMessages are the
// deprecated persona as messages, which lead the node's messages.
func (fm *FlowManager) updateContext(
	ctx context.Context, node *NodeConfig, roleMessages []frames.Message, tools []frames.Tool,
) {
	out := make([]frames.Frame, 0, 3)

	if node.RoleMessage != "" {
		// The persona is the LLM service's system instruction, so it stands until
		// another node replaces it rather than being one more thing said.
		out = append(out, frames.NewLLMUpdateSettingsFrame(&settings.LLM{
			SystemInstruction: settings.Set(node.RoleMessage),
		}))
	}

	// A strategy that falls back to appending stays that way for every later
	// entry that uses it, so a summary that failed is not retried on each node.
	strategy := &fm.strategy
	if node.ContextStrategy != nil {
		strategy = node.ContextStrategy
	}

	messages := make([]frames.Message, 0, len(roleMessages)+len(node.TaskMessages)+1)
	messages = append(messages, roleMessages...)

	if strategy.Strategy == ContextStrategyResetWithSummary && !fm.warnedResetWithSummary {
		fm.warnedResetWithSummary = true
		slog.WarnContext(ctx, "flows: ContextStrategyResetWithSummary is deprecated and will be removed. "+
			"Use the context summarization of the aggregators instead: to summarize on demand during a "+
			"node transition, push an LLMSummarizeContextFrame in a pre-action.")
	}

	if strategy.Strategy == ContextStrategyResetWithSummary && fm.aggs != nil {
		summary, timedOut := fm.summarize(ctx, strategy.SummaryPrompt)
		switch {
		case summary != "":
			messages = append(messages, fm.adapter.formatSummaryMessage(summary))
		case timedOut:
			slog.WarnContext(ctx, "flows: summary generation timed out, falling back to APPEND strategy")
			strategy.Strategy = ContextStrategyAppend
		default:
			// Without a summary a reset would throw the conversation away, so the
			// node appends instead and nothing is lost.
			slog.WarnContext(ctx, "flows: failed to generate summary, falling back to APPEND strategy")
			strategy.Strategy = ContextStrategyAppend
		}
	}

	messages = append(messages, node.TaskMessages...)

	var contextFrame frames.Frame
	switch strategy.Strategy {
	case ContextStrategyReset, ContextStrategyResetWithSummary:
		contextFrame = frames.NewLLMMessagesUpdateFrame(messages)
	default:
		contextFrame = frames.NewLLMMessagesAppendFrame(messages)
	}

	// A node's context and tools must land even if the user interrupts while
	// they are queued, or the LLM runs with the previous node's.
	contextFrame.Base().SetInterruptible(false)
	toolsFrame := frames.NewLLMSetToolsFrame(frames.ToolsSchema{Standard: tools})
	toolsFrame.SetInterruptible(false)
	out = append(out, contextFrame, toolsFrame)

	fm.worker.QueueFrames(out)
	slog.DebugContext(ctx, "flows: updated context", "strategy", strategy.Strategy)
}

// summarize produces the conversation summary the reset-with-summary strategy
// puts at the head of the new context, or "" when it cannot, saying whether it
// gave up waiting for it.
func (fm *FlowManager) summarize(ctx context.Context, prompt string) (string, bool) {
	if fm.llm == nil {
		slog.ErrorContext(ctx, "flows: summary generation failed: no LLM to summarize with")
		return "", false
	}
	summaryCtx, cancel := context.WithTimeout(ctx, summaryTimeout)
	defer cancel()
	summary := fm.adapter.generateSummary(summaryCtx, fm.llm, prompt, fm.aggs.Context())
	timedOut := summary == "" && ctx.Err() == nil && errors.Is(summaryCtx.Err(), context.DeadlineExceeded)
	return summary, timedOut
}

// transitionFunc adapts a node function into the handler the LLM service runs.
//
// It runs the function, reports what it produced, and says what should happen
// next: answer from the result, stay silent, or transition once the turn's calls
// have all reported.
func (fm *FlowManager) transitionFunc(fn FunctionSchema) llm.FunctionCallHandler {
	return func(ctx context.Context, params llm.FunctionCallParams) error {
		slog.DebugContext(ctx, "flows: function called", "function", fn.Name)

		result, next, err := fn.Handler(ctx, params.Arguments, fm)
		if err != nil {
			// The model called the function and is owed an answer. Reporting the
			// failure as the result lets it say something about it, where reporting
			// nothing would leave the call showing as in progress.
			slog.ErrorContext(ctx, "flows: function failed", "function", fn.Name, "err", err)
			return params.Result(ctx, fmt.Sprintf(`{"status": "error", "error": %q}`, err.Error()), nil)
		}

		// The model called the function and is owed an answer, whether or not the
		// function had one of its own.
		if result == "" {
			result = acknowledged
		}

		switch next {
		case TransitionInYAML:
			err := errf(ErrInvalidFunction, fmt.Sprintf(
				"Function %s returned TransitionInYAML, but this node was not built from a flow config, "+
					"so nothing can decide the transition; return a NodeConfig or nil", fn.Name))
			slog.ErrorContext(ctx, "flows: function failed", "function", fn.Name, "err", err)
			return params.Result(ctx, fmt.Sprintf(`{"status": "error", "error": %q}`, err.Error()), nil)

		case NoResponse:
			// The function has already said its piece. The result still reaches the
			// conversation, so the model knows what happened when the user speaks
			// next, but nothing is generated from it.
			stay := false
			return params.Result(ctx, result, &frames.FunctionCallResultProperties{RunLLM: &stay})

		case nil:
			// A node function: stay here and answer from the result.
			run := true
			return params.Result(ctx, result, &frames.FunctionCallResultProperties{RunLLM: &run})

		default:
			// An edge function. The transition waits until the result is in the
			// conversation and the turn's other calls have reported, so the node is
			// entered against a finished turn rather than a half-finished one.
			fm.mu.Lock()
			fm.pending = &pendingTransition{next: next, function: fn.Name}
			fm.mu.Unlock()

			run := false
			return params.Result(ctx, result, &frames.FunctionCallResultProperties{
				RunLLM:           &run,
				OnContextUpdated: fm.checkAndExecuteTransition,
			})
		}
	}
}

// checkAndExecuteTransition makes the pending transition once the turn's tool
// calls have all reported. It runs after a result has been written to the
// conversation, which is where a turn with several calls finally settles.
func (fm *FlowManager) checkAndExecuteTransition(ctx context.Context) error {
	fm.mu.Lock()
	pending := fm.pending
	fm.mu.Unlock()
	if pending == nil {
		return nil
	}

	if fm.aggs != nil && fm.aggs.Assistant().HasFunctionCallsInProgress() {
		// Another call of this turn is still running. Whichever reports last comes
		// back through here and makes the move.
		return nil
	}

	fm.mu.Lock()
	pending = fm.pending
	fm.pending = nil
	fm.mu.Unlock()
	if pending == nil {
		return nil
	}

	slog.DebugContext(ctx, "flows: transitioning",
		"function", pending.function, "node", nodeName(pending.next))
	return fm.setNode(ctx, nodeName(pending.next), pending.next, pending.function)
}

// validateNode checks that a node can be entered.
func validateNode(id string, node *NodeConfig) error {
	if node == nil {
		return errf(ErrFlow, "node is nil")
	}
	if node.TaskMessages == nil {
		return errf(ErrFlow, fmt.Sprintf("Node '%s' missing required 'task_messages' field", id))
	}
	if node.ContextStrategy != nil {
		if err := node.ContextStrategy.Validate(); err != nil {
			return err
		}
	}
	for _, fn := range node.Functions {
		if err := validateFunction(fn); err != nil {
			return err
		}
	}
	return nil
}

// validateFunction checks that a function can be offered.
func validateFunction(fn FunctionSchema) error {
	switch {
	case fn.Name == "":
		return errf(ErrInvalidFunction, "function has no name")
	case fn.Handler == nil:
		return errf(ErrInvalidFunction, fmt.Sprintf("function %q has no handler", fn.Name))
	}
	return nil
}

// nodeName returns the node's name, generating one when it has none so two
// unnamed nodes are told apart in the logs.
func nodeName(node *NodeConfig) string {
	if node.Name != "" {
		return node.Name
	}
	return uuid.NewString()
}
