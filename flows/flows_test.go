package flows

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/aggregators"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/service/settings"
)

// An LLM switcher is an LLM a flow can summarize through.
var _ Inferencer = (*pipeline.LLMSwitcher)(nil)

// Failures the fakes below are told to return, so a test can assert on what the
// manager does with a handler or an inference that did not work.
var (
	errTestHandler     = errors.New("kaboom")
	errTestInference   = errors.New("no")
	errPreActionFailed = errors.New("pre-action failed")
)

// fakeEnq records the frames a FlowManager queues and, like the pipeline,
// reports each one as having reached the end so the actions waiting on them do
// not hang.
type fakeEnq struct {
	registry event.Registry
	mu       sync.Mutex
	queued   []frames.Frame
	filter   func(frames.Frame) bool
}

func newFakeEnq() *fakeEnq {
	e := &fakeEnq{}
	// Declared synchronous, unlike the worker's, so a frame queued by a test is
	// reported before the assertion that follows it. What is under test here is
	// what the action manager does with the frame, not when it hears about it.
	e.registry.Register(pipeline.EventFrameReachedDownstream, true)
	return e
}

func (e *fakeEnq) QueueFrame(f frames.Frame, _ ...processor.Direction) {
	e.mu.Lock()
	e.queued = append(e.queued, f)
	filter := e.filter
	e.mu.Unlock()
	// Report the frame the way the worker does, to whoever asked for it.
	if filter == nil || !filter(f) {
		return
	}
	e.registry.Call(context.Background(), pipeline.EventFrameReachedDownstream, e, f)
}

func (e *fakeEnq) QueueFrames(fs []frames.Frame, _ ...processor.Direction) {
	for _, f := range fs {
		e.QueueFrame(f)
	}
}

func (e *fakeEnq) Events() *event.Registry { return &e.registry }

func (e *fakeEnq) SetReachedDownstreamFilter(f func(frames.Frame) bool) {
	e.mu.Lock()
	e.filter = f
	e.mu.Unlock()
}

func (e *fakeEnq) frames() []frames.Frame {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]frames.Frame(nil), e.queued...)
}

func (e *fakeEnq) reset() {
	e.mu.Lock()
	e.queued = nil
	e.mu.Unlock()
}

// advertisedTools returns the tools of the most recent LLMSetToolsFrame queued.
// The manager advertises a node's tools this way, each carrying the handler the
// LLM service registers when it sees them.
func advertisedTools(fs []frames.Frame) []frames.Tool {
	var tools []frames.Tool
	for _, f := range fs {
		if set, ok := f.(*frames.LLMSetToolsFrame); ok {
			tools = set.Tools.Standard
		}
	}
	return tools
}

// advertisedHandler returns the handler advertised for name.
func advertisedHandler(t *testing.T, fs []frames.Frame, name string) llm.FunctionCallHandler {
	t.Helper()
	for _, tool := range advertisedTools(fs) {
		if tool.Name != name {
			continue
		}
		h, ok := tool.Handler.(llm.FunctionCallHandler)
		if !ok {
			t.Fatalf("tool %q carries a %T, want llm.FunctionCallHandler", name, tool.Handler)
		}
		return h
	}
	t.Fatalf("no tool advertised for %q", name)
	return nil
}

// call runs an advertised handler the way the service would and reports what it
// delivered through the result callback.
func call(
	t *testing.T, h llm.FunctionCallHandler,
) (result string, props *frames.FunctionCallResultProperties, err error) {
	t.Helper()
	reported := false
	err = h(context.Background(), llm.FunctionCallParams{
		FunctionName: "test",
		ToolCallID:   "call-1",
		Arguments:    json.RawMessage(`{}`),
		Result: func(_ context.Context, r string, p *frames.FunctionCallResultProperties) error {
			reported, result, props = true, r, p
			return nil
		},
	})
	if err == nil && !reported {
		t.Fatal("handler returned without reporting a result")
	}
	return result, props, err
}

// fakeInferencer stands in for the LLM the summary strategy runs on.
type fakeInferencer struct {
	summary string
	err     error
	prompt  string
	convo   *frames.LLMContext
}

func (f *fakeInferencer) RunInference(
	_ context.Context, convo *frames.LLMContext, opts llm.InferenceOptions,
) (string, error) {
	f.prompt, f.convo = opts.SystemInstruction, convo
	return f.summary, f.err
}

func newManager(t *testing.T, opts ...func(*Config)) (*FlowManager, *fakeEnq) {
	t.Helper()
	enq := newFakeEnq()
	cfg := Config{
		Worker:      enq,
		Aggregators: aggregators.New(frames.NewLLMContext("")),
	}
	for _, o := range opts {
		o(&cfg)
	}
	fm, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return fm, enq
}

// node builds a minimal valid node: one whose TaskMessages were given.
func node(name string, fns ...FunctionSchema) *NodeConfig {
	return &NodeConfig{Name: name, TaskMessages: []frames.Message{}, Functions: fns}
}

func stay(_ context.Context, _ json.RawMessage, _ *FlowManager) (string, *NodeConfig, error) {
	return "ok", nil, nil
}

// captureWarnings records what is logged at warning level until the test ends.
func captureWarnings(t *testing.T) *strings.Builder {
	t.Helper()
	var buf strings.Builder
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return &buf
}

func TestWorkerAndTaskArguments(t *testing.T) {
	worker := newFakeEnq()

	// Worker is the canonical argument.
	fm, err := New(Config{Worker: worker})
	if err != nil {
		t.Fatalf("New(Worker) = %v", err)
	}
	if fm.Worker() != worker {
		t.Error("Worker() is not the worker given")
	}

	// Task still works but is deprecated.
	warnings := captureWarnings(t)
	fm, err = New(Config{Task: worker})
	if err != nil {
		t.Fatalf("New(Task) = %v", err)
	}
	if !strings.Contains(warnings.String(), "deprecated") {
		t.Errorf("New(Task) logged %q, want a deprecation warning", warnings)
	}
	if fm.Worker() != worker {
		t.Error("Worker() is not the task given")
	}

	// The Task accessor still resolves to the worker, but is deprecated.
	warnings.Reset()
	if fm.Task() != worker {
		t.Error("Task() is not the worker")
	}
	if !strings.Contains(warnings.String(), "deprecated") {
		t.Errorf("Task() logged %q, want a deprecation warning", warnings)
	}

	// Passing both is an error.
	if _, err := New(Config{Worker: worker, Task: worker}); !errors.Is(err, ErrFlow) {
		t.Errorf("New(Worker and Task) = %v, want an error", err)
	}

	// Passing neither is an error.
	if _, err := New(Config{}); !errors.Is(err, ErrFlow) {
		t.Errorf("New(neither) = %v, want an error", err)
	}
}

func TestSetNodeBeforeInitializeIsRefused(t *testing.T) {
	fm, _ := newManager(t)
	err := fm.SetNodeFromConfig(context.Background(), node("second"))
	if !errors.Is(err, ErrFlowTransition) {
		t.Errorf("SetNodeFromConfig before Initialize = %v, want ErrFlowTransition", err)
	}
	// Every flow error is also an ErrFlow, so a caller may match either.
	if !errors.Is(err, ErrFlow) {
		t.Errorf("SetNodeFromConfig before Initialize = %v, want it to match ErrFlow too", err)
	}
}

func TestInitializeWithoutANodeEntersNothing(t *testing.T) {
	fm, enq := newManager(t)
	if err := fm.Initialize(context.Background(), nil); err != nil {
		t.Fatalf("Initialize(nil): %v", err)
	}
	if got := fm.CurrentNode(); got != "" {
		t.Errorf("CurrentNode = %q, want empty", got)
	}
	if len(enq.frames()) != 0 {
		t.Errorf("queued %d frames, want 0", len(enq.frames()))
	}
	// Initialized, so a node may now be set.
	if err := fm.SetNodeFromConfig(context.Background(), node("first")); err != nil {
		t.Fatalf("SetNodeFromConfig: %v", err)
	}
	if fm.CurrentNode() != "first" {
		t.Errorf("CurrentNode = %q, want first", fm.CurrentNode())
	}
}

func TestInitializeTwiceIsIgnored(t *testing.T) {
	fm, enq := newManager(t)
	if err := fm.Initialize(context.Background(), node("first")); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	enq.reset()
	if err := fm.Initialize(context.Background(), node("second")); err != nil {
		t.Fatalf("second Initialize: %v", err)
	}
	if fm.CurrentNode() != "first" {
		t.Errorf("CurrentNode = %q, want first: the second Initialize must not enter a node",
			fm.CurrentNode())
	}
	if len(enq.frames()) != 0 {
		t.Errorf("queued %d frames on the second Initialize, want 0", len(enq.frames()))
	}
}

func TestNodeRequiresTaskMessages(t *testing.T) {
	fm, _ := newManager(t)
	if err := fm.Initialize(context.Background(), nil); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	// A nil TaskMessages is a node that never said what it is for.
	err := fm.SetNodeFromConfig(context.Background(), &NodeConfig{Name: "bad"})
	if !errors.Is(err, ErrFlow) {
		t.Errorf("SetNodeFromConfig(no TaskMessages) = %v, want ErrFlow", err)
	}
	if !strings.Contains(err.Error(), "missing required 'task_messages' field") {
		t.Errorf("error = %q, want it to name TaskMessages", err)
	}
	// An empty non-nil TaskMessages is a node that deliberately adds nothing.
	if err := fm.SetNodeFromConfig(context.Background(), node("ok")); err != nil {
		t.Errorf("SetNodeFromConfig(empty TaskMessages) = %v, want it accepted", err)
	}
}

func TestSetNodeQueuesPersonaObjectiveAndTools(t *testing.T) {
	fm, enq := newManager(t)
	n := &NodeConfig{
		Name:         "start",
		RoleMessage:  "be nice",
		TaskMessages: []frames.Message{{Role: frames.RoleDeveloper, Text: "greet"}},
		Functions:    []FunctionSchema{{Name: "go_next", Handler: stay}},
	}
	if err := fm.Initialize(context.Background(), n); err != nil {
		t.Fatalf("Initialize: %v", err)
	}

	fs := enq.frames()

	// The persona is the LLM service's system instruction, not something said.
	settingsIdx, appendIdx, toolsIdx, runIdx := -1, -1, -1, -1
	for i, f := range fs {
		switch fr := f.(type) {
		case *frames.LLMUpdateSettingsFrame:
			settingsIdx = i
			delta, ok := fr.Delta.(*settings.LLM)
			if !ok {
				t.Fatalf("settings delta = %T, want *settings.LLM", fr.Delta)
			}
			if got, _ := delta.SystemInstruction.Value(); got != "be nice" {
				t.Errorf("system instruction = %q, want %q", got, "be nice")
			}
		case *frames.LLMMessagesAppendFrame:
			appendIdx = i
			if len(fr.Messages) != 1 || fr.Messages[0].Text != "greet" {
				t.Errorf("appended = %+v, want one 'greet' message", fr.Messages)
			}
			// The role is kept: a developer message is not something the user said.
			if fr.Messages[0].Role != frames.RoleDeveloper {
				t.Errorf("role = %q, want developer", fr.Messages[0].Role)
			}
		case *frames.LLMSetToolsFrame:
			toolsIdx = i
		case *frames.LLMRunFrame:
			runIdx = i
		}
	}

	if settingsIdx < 0 || appendIdx < 0 || toolsIdx < 0 || runIdx < 0 {
		t.Fatalf("missing frames: settings=%d append=%d tools=%d run=%d",
			settingsIdx, appendIdx, toolsIdx, runIdx)
	}
	// The persona is applied before the objective that assumes it, and the node
	// is asked to speak only once its context and tools are in place.
	if settingsIdx > appendIdx {
		t.Error("the settings frame must come before the messages frame")
	}
	if toolsIdx > runIdx {
		t.Error("the tools frame must come before the run frame")
	}

	tools := advertisedTools(fs)
	if len(tools) != 1 || tools[0].Name != "go_next" {
		t.Fatalf("tools = %+v, want [go_next]", tools)
	}
	if tools[0].Handler == nil {
		t.Error("the advertised tool carries no handler")
	}
	if fm.CurrentNode() != "start" {
		t.Errorf("CurrentNode = %q, want start", fm.CurrentNode())
	}
}

func TestNodeWithoutRoleMessageLeavesThePersonaAlone(t *testing.T) {
	fm, enq := newManager(t)
	if err := fm.Initialize(context.Background(), &NodeConfig{
		Name: "first", RoleMessage: "be nice", TaskMessages: []frames.Message{},
	}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	enq.reset()

	if err := fm.SetNodeFromConfig(context.Background(), node("second")); err != nil {
		t.Fatalf("SetNodeFromConfig: %v", err)
	}
	for _, f := range enq.frames() {
		if _, ok := f.(*frames.LLMUpdateSettingsFrame); ok {
			t.Error("a node with no RoleMessage must not touch the system instruction")
		}
	}
}

func TestWaitNodeDoesNotAskForAResponse(t *testing.T) {
	fm, enq := newManager(t)
	no := false
	n := &NodeConfig{Name: "inbound", TaskMessages: []frames.Message{}, RespondImmediately: &no}
	if err := fm.Initialize(context.Background(), n); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	for _, f := range enq.frames() {
		if _, ok := f.(*frames.LLMRunFrame); ok {
			t.Error("a node that waits for the user must not ask for a response")
		}
	}
}

func TestGlobalFunctionsComeBeforeTheNodesOwn(t *testing.T) {
	fm, enq := newManager(t, func(c *Config) {
		c.GlobalFunctions = []FunctionSchema{{Name: "help", Handler: stay}}
	})
	if err := fm.Initialize(context.Background(), node("first",
		FunctionSchema{Name: "order", Handler: stay})); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	tools := advertisedTools(enq.frames())
	if len(tools) != 2 || tools[0].Name != "help" || tools[1].Name != "order" {
		t.Errorf("tools = %+v, want [help order]", tools)
	}
}

func TestFlowFunctionsSurviveAnInterruptionByDefault(t *testing.T) {
	fm, enq := newManager(t)
	timeout := 12.5
	yes := true
	if err := fm.Initialize(context.Background(), node("first",
		FunctionSchema{Name: "defaults", Handler: stay},
		FunctionSchema{Name: "overrides", Handler: stay, CancelOnInterruption: &yes, TimeoutSecs: &timeout},
	)); err != nil {
		t.Fatalf("Initialize: %v", err)
	}

	tools := advertisedTools(enq.frames())
	byName := map[string]frames.Tool{}
	for _, tool := range tools {
		byName[tool.Name] = tool
	}

	// A flow function is doing work the conversation still needs whether or not
	// the user spoke over it, so the flow default is not to cancel. That is not
	// the LLM service's own default, so it must be stated.
	d := byName["defaults"]
	if d.CancelOnInterruption == nil || *d.CancelOnInterruption {
		t.Errorf("defaults CancelOnInterruption = %v, want an explicit false", d.CancelOnInterruption)
	}
	if d.TimeoutSecs != nil {
		t.Errorf("defaults TimeoutSecs = %v, want nil", d.TimeoutSecs)
	}

	o := byName["overrides"]
	if o.CancelOnInterruption == nil || !*o.CancelOnInterruption {
		t.Errorf("overrides CancelOnInterruption = %v, want true", o.CancelOnInterruption)
	}
	if o.TimeoutSecs == nil || *o.TimeoutSecs != 12.5 {
		t.Errorf("overrides TimeoutSecs = %v, want 12.5", o.TimeoutSecs)
	}
}

func TestAdvertisedParametersDescribeTheArguments(t *testing.T) {
	fm, enq := newManager(t)
	if err := fm.Initialize(context.Background(), node("first", FunctionSchema{
		Name:       "record",
		Handler:    stay,
		Properties: map[string]any{"drink": map[string]any{"type": "string"}},
		Required:   []string{"drink"},
	})); err != nil {
		t.Fatalf("Initialize: %v", err)
	}

	var schema struct {
		Type       string                    `json:"type"`
		Properties map[string]map[string]any `json:"properties"`
		Required   []string                  `json:"required"`
	}
	if err := json.Unmarshal(advertisedTools(enq.frames())[0].Parameters, &schema); err != nil {
		t.Fatalf("unmarshal parameters: %v", err)
	}
	if schema.Type != "object" {
		t.Errorf("type = %q, want object", schema.Type)
	}
	if schema.Properties["drink"]["type"] != "string" {
		t.Errorf("properties = %+v, want drink to be a string", schema.Properties)
	}
	if len(schema.Required) != 1 || schema.Required[0] != "drink" {
		t.Errorf("required = %v, want [drink]", schema.Required)
	}
}

func TestFunctionWithoutNameOrHandlerIsRefused(t *testing.T) {
	fm, _ := newManager(t)
	if err := fm.Initialize(context.Background(), nil); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	err := fm.SetNodeFromConfig(context.Background(), node("a", FunctionSchema{Handler: stay}))
	if !errors.Is(err, ErrInvalidFunction) {
		t.Errorf("function with no name = %v, want ErrInvalidFunction", err)
	}
	err = fm.SetNodeFromConfig(context.Background(), node("b", FunctionSchema{Name: "x"}))
	if !errors.Is(err, ErrInvalidFunction) {
		t.Errorf("function with no handler = %v, want ErrInvalidFunction", err)
	}
}

func TestFunctionSchemaStaysAndAnswers(t *testing.T) {
	fm, enq := newManager(t)
	if err := fm.Initialize(context.Background(), node("first",
		FunctionSchema{Name: "note", Handler: stay})); err != nil {
		t.Fatalf("Initialize: %v", err)
	}

	res, props, err := call(t, advertisedHandler(t, enq.frames(), "note"))
	if err != nil {
		t.Fatalf("note handler: %v", err)
	}
	if res != "ok" {
		t.Errorf("result = %q, want ok", res)
	}
	// A node function answers from its result.
	if props == nil || props.RunLLM == nil || !*props.RunLLM {
		t.Errorf("properties = %+v, want RunLLM true", props)
	}
	if props.OnContextUpdated != nil {
		t.Error("a node function schedules no transition")
	}
	if fm.CurrentNode() != "first" {
		t.Errorf("CurrentNode = %q, want first", fm.CurrentNode())
	}
}

// A tool that has already spoken for itself, one that plays audio of its own or
// ends the call, must not have the model answer from its result: that answer is
// synthesized over whatever the tool started.
func TestNoResponseStaysSilentAndDoesNotTransition(t *testing.T) {
	fm, enq := newManager(t)
	play := func(_ context.Context, _ json.RawMessage, _ *FlowManager) (string, *NodeConfig, error) {
		return "playing", NoResponse, nil
	}
	if err := fm.Initialize(context.Background(), node("first",
		FunctionSchema{Name: "play", Handler: play})); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	h := advertisedHandler(t, enq.frames(), "play")
	enq.reset()

	res, props, err := call(t, h)
	if err != nil {
		t.Fatalf("play handler: %v", err)
	}
	// The model is still owed its answer: it has to know what was put on when the
	// user speaks next.
	if res != "playing" {
		t.Errorf("result = %q, want playing", res)
	}
	if props == nil || props.RunLLM == nil || *props.RunLLM {
		t.Errorf("properties = %+v, want RunLLM false", props)
	}
	if props.OnContextUpdated != nil {
		t.Error("NoResponse schedules no transition")
	}
	if fm.CurrentNode() != "first" {
		t.Errorf("CurrentNode = %q, want first", fm.CurrentNode())
	}
	if len(enq.frames()) != 0 {
		t.Errorf("queued %d frames, want 0: NoResponse writes nothing", len(enq.frames()))
	}
}

func TestEdgeFunctionDefersTheTransition(t *testing.T) {
	fm, enq := newManager(t)
	next := node("second", FunctionSchema{Name: "stay", Handler: stay})
	next.RoleMessage = "second persona"
	advance := func(_ context.Context, _ json.RawMessage, _ *FlowManager) (string, *NodeConfig, error) {
		return "", next, nil
	}
	if err := fm.Initialize(context.Background(), node("first",
		FunctionSchema{Name: "advance", Handler: advance})); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	h := advertisedHandler(t, enq.frames(), "advance")
	enq.reset()

	res, props, err := call(t, h)
	if err != nil {
		t.Fatalf("advance handler: %v", err)
	}
	// A function that transitioned without a result of its own is still owed an
	// answer, so an acknowledgement stands in.
	if res != acknowledged {
		t.Errorf("result = %q, want %q", res, acknowledged)
	}
	// The transition waits for the result to reach the conversation, so nothing
	// is generated here and nothing has moved yet.
	if props == nil || props.RunLLM == nil || *props.RunLLM {
		t.Errorf("properties = %+v, want RunLLM false", props)
	}
	if props.OnContextUpdated == nil {
		t.Fatal("an edge function must schedule its transition")
	}
	if fm.CurrentNode() != "first" {
		t.Errorf("CurrentNode = %q, want first: the move waits for the callback",
			fm.CurrentNode())
	}
	if len(enq.frames()) != 0 {
		t.Errorf("queued %d frames before the callback, want 0", len(enq.frames()))
	}

	// The callback runs once the result is in the conversation.
	if err := props.OnContextUpdated(context.Background()); err != nil {
		t.Fatalf("OnContextUpdated: %v", err)
	}
	if fm.CurrentNode() != "second" {
		t.Errorf("CurrentNode = %q, want second", fm.CurrentNode())
	}
	tools := advertisedTools(enq.frames())
	if len(tools) != 1 || tools[0].Name != "stay" {
		t.Errorf("tools = %+v, want [stay]", tools)
	}
}

func TestTransitionRunsOnlyOnce(t *testing.T) {
	fm, enq := newManager(t)
	next := node("second")
	advance := func(_ context.Context, _ json.RawMessage, _ *FlowManager) (string, *NodeConfig, error) {
		return "done", next, nil
	}
	if err := fm.Initialize(context.Background(), node("first",
		FunctionSchema{Name: "advance", Handler: advance})); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	_, props, err := call(t, advertisedHandler(t, enq.frames(), "advance"))
	if err != nil {
		t.Fatalf("advance handler: %v", err)
	}

	ctx := context.Background()
	if err := props.OnContextUpdated(ctx); err != nil {
		t.Fatalf("first OnContextUpdated: %v", err)
	}
	enq.reset()
	// A second callback for the same transition finds nothing pending.
	if err := props.OnContextUpdated(ctx); err != nil {
		t.Fatalf("second OnContextUpdated: %v", err)
	}
	if len(enq.frames()) != 0 {
		t.Errorf("queued %d frames on the second callback, want 0", len(enq.frames()))
	}
}

func TestFailingHandlerAnswersTheModel(t *testing.T) {
	fm, enq := newManager(t)
	boom := func(_ context.Context, _ json.RawMessage, _ *FlowManager) (string, *NodeConfig, error) {
		return "", nil, errTestHandler
	}
	if err := fm.Initialize(context.Background(), node("first",
		FunctionSchema{Name: "boom", Handler: boom})); err != nil {
		t.Fatalf("Initialize: %v", err)
	}

	res, _, err := call(t, advertisedHandler(t, enq.frames(), "boom"))
	if err != nil {
		t.Fatalf("handler returned an error instead of reporting it: %v", err)
	}
	// The model called the function and is owed an answer; reporting nothing
	// would leave the call showing as in progress forever.
	if !strings.Contains(res, "error") || !strings.Contains(res, "kaboom") {
		t.Errorf("result = %q, want it to carry the failure", res)
	}
}

func TestContextStrategyReset(t *testing.T) {
	reset := ContextStrategyConfig{Strategy: ContextStrategyReset}
	fm, enq := newManager(t, func(c *Config) { c.ContextStrategy = &reset })
	if err := fm.Initialize(context.Background(), node("first")); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	assertResets := func(which string) {
		t.Helper()
		var sawUpdate bool
		for _, f := range enq.frames() {
			switch f.(type) {
			case *frames.LLMMessagesUpdateFrame:
				sawUpdate = true
			case *frames.LLMMessagesAppendFrame:
				t.Errorf("the %s node appended: the reset strategy must replace the conversation", which)
			}
		}
		if !sawUpdate {
			t.Errorf("the %s node queued no messages-update frame", which)
		}
	}
	assertResets("first")

	enq.reset()
	if err := fm.SetNodeFromConfig(context.Background(), node("second")); err != nil {
		t.Fatalf("SetNodeFromConfig: %v", err)
	}
	assertResets("second")
}

// TestContextAndToolsFramesAreUninterruptible checks a node's context and tools
// frames survive an interruption, under either strategy.
func TestContextAndToolsFramesAreUninterruptible(t *testing.T) {
	for _, tc := range []struct {
		name     string
		strategy ContextStrategy
		isCtx    func(frames.Frame) bool
	}{
		{"append", ContextStrategyAppend, func(f frames.Frame) bool {
			_, ok := f.(*frames.LLMMessagesAppendFrame)
			return ok
		}},
		{"reset", ContextStrategyReset, func(f frames.Frame) bool {
			_, ok := f.(*frames.LLMMessagesUpdateFrame)
			return ok
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := ContextStrategyConfig{Strategy: tc.strategy}
			fm, enq := newManager(t, func(c *Config) { c.ContextStrategy = &cfg })
			if err := fm.Initialize(context.Background(), node("first")); err != nil {
				t.Fatalf("Initialize: %v", err)
			}
			enq.reset()
			if err := fm.SetNodeFromConfig(context.Background(), node("second")); err != nil {
				t.Fatalf("SetNodeFromConfig: %v", err)
			}
			var checked []frames.Frame
			for _, f := range enq.frames() {
				if _, tools := f.(*frames.LLMSetToolsFrame); tools || tc.isCtx(f) {
					checked = append(checked, f)
				}
			}
			if len(checked) != 2 {
				t.Fatalf("got %d context and tools frames, want 2", len(checked))
			}
			for _, f := range checked {
				if frames.Interruptible(f) {
					t.Errorf("%s is interruptible, want it kept through an interruption", f.Name())
				}
			}
		})
	}
}

func TestContextStrategyDefaultsToAppendingOnEveryNode(t *testing.T) {
	fm, enq := newManager(t)
	if err := fm.Initialize(context.Background(), node("first")); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	// Even the opening node appends, so anything a pre-action already put in the
	// conversation survives.
	for _, f := range enq.frames() {
		if _, ok := f.(*frames.LLMMessagesUpdateFrame); ok {
			t.Error("the default strategy must append, not replace")
		}
	}
	enq.reset()
	if err := fm.SetNodeFromConfig(context.Background(), node("second")); err != nil {
		t.Fatalf("SetNodeFromConfig: %v", err)
	}
	var sawAppend bool
	for _, f := range enq.frames() {
		if _, ok := f.(*frames.LLMMessagesAppendFrame); ok {
			sawAppend = true
		}
	}
	if !sawAppend {
		t.Error("a later node must append too")
	}
}

func TestNodeStrategyOverridesTheManagers(t *testing.T) {
	appendAll := ContextStrategyConfig{Strategy: ContextStrategyAppend}
	fm, enq := newManager(t, func(c *Config) { c.ContextStrategy = &appendAll })
	if err := fm.Initialize(context.Background(), node("first")); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	enq.reset()

	reset := ContextStrategyConfig{Strategy: ContextStrategyReset}
	n := node("second")
	n.ContextStrategy = &reset
	if err := fm.SetNodeFromConfig(context.Background(), n); err != nil {
		t.Fatalf("SetNodeFromConfig: %v", err)
	}
	var sawUpdate bool
	for _, f := range enq.frames() {
		if _, ok := f.(*frames.LLMMessagesUpdateFrame); ok {
			sawUpdate = true
		}
	}
	if !sawUpdate {
		t.Error("the node's strategy must override the manager's")
	}
}

func TestResetWithSummaryNeedsAPrompt(t *testing.T) {
	bad := ContextStrategyConfig{Strategy: ContextStrategyResetWithSummary}
	if err := bad.Validate(); err == nil {
		t.Error("reset-with-summary without a prompt must be refused")
	}
	good := ContextStrategyConfig{
		Strategy: ContextStrategyResetWithSummary, SummaryPrompt: "Summarize",
	}
	if err := good.Validate(); err != nil {
		t.Errorf("reset-with-summary with a prompt = %v, want it accepted", err)
	}
}

func TestResetWithSummaryDeprecationWarning(t *testing.T) {
	inf := &fakeInferencer{summary: "Conversation summary"}
	strategy := ContextStrategyConfig{
		Strategy: ContextStrategyResetWithSummary, SummaryPrompt: "Summarize the conversation",
	}
	fm, _ := newManager(t, func(c *Config) {
		c.ContextStrategy = &strategy
		c.LLM = inf
	})
	if err := fm.Initialize(context.Background(), nil); err != nil {
		t.Fatalf("Initialize: %v", err)
	}

	// The first node using the strategy warns that it is deprecated.
	warnings := captureWarnings(t)
	if err := fm.SetNodeFromConfig(context.Background(), node("first")); err != nil {
		t.Fatalf("SetNodeFromConfig(first): %v", err)
	}
	if !strings.Contains(warnings.String(), "ContextStrategyResetWithSummary is deprecated") {
		t.Errorf("first node logged %q, want the deprecation warning", warnings)
	}

	// The second does not warn again.
	warnings.Reset()
	if err := fm.SetNodeFromConfig(context.Background(), node("second")); err != nil {
		t.Fatalf("SetNodeFromConfig(second): %v", err)
	}
	if strings.Contains(warnings.String(), "deprecated") {
		t.Errorf("second node logged %q, want the warning given once", warnings)
	}
}

func TestFormatSummaryMessage(t *testing.T) {
	got := summaryAdapter{}.formatSummaryMessage("Test summary")
	want := frames.Message{
		Role: frames.RoleDeveloper,
		Text: "Here's a summary of the conversation:\nTest summary",
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("summary message = %+v, want %+v", got, want)
	}
}

func TestSummaryGenerationContent(t *testing.T) {
	inf := &fakeInferencer{summary: "Generated summary"}
	strategy := ContextStrategyConfig{
		Strategy: ContextStrategyResetWithSummary, SummaryPrompt: "Create a detailed summary",
	}
	fm, _ := newManager(t, func(c *Config) {
		c.ContextStrategy = &strategy
		c.LLM = inf
	})
	fm.aggs.Context().SetMessages([]frames.Message{
		{Role: frames.RoleUser, Text: "Hello"},
		{Role: frames.RoleAssistant, Text: "Hi there"},
	})
	if err := fm.Initialize(context.Background(), node("first")); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if err := fm.SetNodeFromConfig(context.Background(), node("second")); err != nil {
		t.Fatalf("SetNodeFromConfig: %v", err)
	}

	if inf.prompt != "Create a detailed summary" {
		t.Errorf("summary prompt = %q, want the configured one", inf.prompt)
	}
	var history []string
	for _, m := range inf.convo.Messages() {
		history = append(history, m.Text)
	}
	if !strings.Contains(strings.Join(history, "\n"), "Hello") {
		t.Errorf("summary context = %q, want it to carry the conversation", history)
	}
}

func TestResetWithSummaryPutsTheSummaryFirst(t *testing.T) {
	inf := &fakeInferencer{summary: "they ordered a latte"}
	strategy := ContextStrategyConfig{
		Strategy: ContextStrategyResetWithSummary, SummaryPrompt: "Summarize the conversation",
	}
	fm, enq := newManager(t, func(c *Config) {
		c.ContextStrategy = &strategy
		c.LLM = inf
	})
	n := node("first")
	n.TaskMessages = []frames.Message{{Role: frames.RoleDeveloper, Text: "new task"}}
	if err := fm.Initialize(context.Background(), n); err != nil {
		t.Fatalf("Initialize: %v", err)
	}

	var update *frames.LLMMessagesUpdateFrame
	for _, f := range enq.frames() {
		if u, ok := f.(*frames.LLMMessagesUpdateFrame); ok {
			update = u
		}
	}
	if update == nil {
		t.Fatal("reset-with-summary must replace the conversation")
	}
	if len(update.Messages) != 2 {
		t.Fatalf("messages = %+v, want the summary then the task", update.Messages)
	}
	if !strings.Contains(update.Messages[0].Text, "they ordered a latte") {
		t.Errorf("first message = %q, want it to carry the summary", update.Messages[0].Text)
	}
	if update.Messages[0].Role != frames.RoleDeveloper {
		t.Errorf("summary role = %q, want developer", update.Messages[0].Role)
	}
	if update.Messages[1].Text != "new task" {
		t.Errorf("second message = %q, want the node's task", update.Messages[1].Text)
	}
	if inf.prompt != "Summarize the conversation" {
		t.Errorf("summary prompt = %q, want the configured one", inf.prompt)
	}
}

func TestSummaryFailureFallsBackToAppending(t *testing.T) {
	inf := &fakeInferencer{err: errTestInference}
	strategy := ContextStrategyConfig{
		Strategy: ContextStrategyResetWithSummary, SummaryPrompt: "Summarize",
	}
	fm, enq := newManager(t, func(c *Config) {
		c.ContextStrategy = &strategy
		c.LLM = inf
	})
	if err := fm.Initialize(context.Background(), node("first")); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	// Without a summary a reset would throw the conversation away, so it appends
	// instead and nothing is lost.
	var sawAppend bool
	for _, f := range enq.frames() {
		switch f.(type) {
		case *frames.LLMMessagesAppendFrame:
			sawAppend = true
		case *frames.LLMMessagesUpdateFrame:
			t.Error("a failed summary must not reset the conversation")
		}
	}
	if !sawAppend {
		t.Error("a failed summary must fall back to appending")
	}
}

func TestSummaryTimeoutFallsBackToAppending(t *testing.T) {
	inf := &fakeInferencer{err: context.DeadlineExceeded}
	strategy := ContextStrategyConfig{
		Strategy: ContextStrategyResetWithSummary, SummaryPrompt: "Summarize the conversation",
	}
	fm, enq := newManager(t, func(c *Config) {
		c.ContextStrategy = &strategy
		c.LLM = inf
	})
	if err := fm.Initialize(context.Background(), node("first")); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	enq.reset()

	if err := fm.SetNodeFromConfig(context.Background(), node("second")); err != nil {
		t.Fatalf("SetNodeFromConfig: %v", err)
	}
	var sawAppend bool
	for _, f := range enq.frames() {
		switch f.(type) {
		case *frames.LLMMessagesAppendFrame:
			sawAppend = true
		case *frames.LLMMessagesUpdateFrame:
			t.Error("a summary that timed out must not reset the conversation")
		}
	}
	if !sawAppend {
		t.Error("a summary that timed out must fall back to appending")
	}
}

// The persona travels as a settings update and the summary as the head of the
// new conversation, the persona first.
func TestResetWithSummaryAndARoleMessageCoexist(t *testing.T) {
	inf := &fakeInferencer{summary: "Conversation summary"}
	strategy := ContextStrategyConfig{
		Strategy: ContextStrategyResetWithSummary, SummaryPrompt: "Summarize the conversation",
	}
	fm, enq := newManager(t, func(c *Config) {
		c.ContextStrategy = &strategy
		c.LLM = inf
	})
	if err := fm.Initialize(context.Background(), &NodeConfig{
		Name:         "first",
		RoleMessage:  "You are a helpful assistant.",
		TaskMessages: []frames.Message{{Role: frames.RoleDeveloper, Text: "First task."}},
	}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	enq.reset()

	if err := fm.SetNodeFromConfig(context.Background(), &NodeConfig{
		Name:         "second",
		RoleMessage:  "You are now a different assistant.",
		TaskMessages: []frames.Message{{Role: frames.RoleDeveloper, Text: "Second task."}},
	}); err != nil {
		t.Fatalf("SetNodeFromConfig: %v", err)
	}

	settingsIdx, updateIdx, settingsCount := -1, -1, 0
	for i, f := range enq.frames() {
		switch fr := f.(type) {
		case *frames.LLMUpdateSettingsFrame:
			settingsIdx = i
			settingsCount++
			delta, _ := fr.Delta.(*settings.LLM)
			if got, _ := delta.SystemInstruction.Value(); got != "You are now a different assistant." {
				t.Errorf("system instruction = %q, want the second node's persona", got)
			}
		case *frames.LLMMessagesUpdateFrame:
			updateIdx = i
			if len(fr.Messages) != 2 || !strings.Contains(fr.Messages[0].Text, "Conversation summary") ||
				fr.Messages[1].Text != "Second task." {
				t.Errorf("messages = %+v, want the summary then the task, without the persona", fr.Messages)
			}
		}
	}
	if settingsCount != 1 || updateIdx < 0 {
		t.Fatalf("settings frames = %d, update at %d, want one of each", settingsCount, updateIdx)
	}
	if settingsIdx > updateIdx {
		t.Error("the persona must be set before the conversation is replaced")
	}
}

// A reset node without a persona leaves the one an earlier node set: it lives
// in the LLM service's settings, not in the conversation the reset replaces.
func TestRoleMessagePersistsAcrossAReset(t *testing.T) {
	reset := ContextStrategyConfig{Strategy: ContextStrategyReset}
	fm, enq := newManager(t, func(c *Config) { c.ContextStrategy = &reset })
	if err := fm.Initialize(context.Background(), &NodeConfig{
		Name:         "first",
		RoleMessage:  "You are a helpful assistant.",
		TaskMessages: []frames.Message{{Role: frames.RoleDeveloper, Text: "First task."}},
	}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	var personas []string
	for _, f := range enq.frames() {
		if s, ok := f.(*frames.LLMUpdateSettingsFrame); ok {
			delta, _ := s.Delta.(*settings.LLM)
			got, _ := delta.SystemInstruction.Value()
			personas = append(personas, got)
		}
	}
	if len(personas) != 1 || personas[0] != "You are a helpful assistant." {
		t.Fatalf("personas = %q, want the first node's", personas)
	}
	enq.reset()

	task := []frames.Message{{Role: frames.RoleDeveloper, Text: "Second task."}}
	if err := fm.SetNodeFromConfig(context.Background(), &NodeConfig{Name: "second", TaskMessages: task}); err != nil {
		t.Fatalf("SetNodeFromConfig: %v", err)
	}
	var updates []*frames.LLMMessagesUpdateFrame
	for _, f := range enq.frames() {
		switch fr := f.(type) {
		case *frames.LLMUpdateSettingsFrame:
			t.Error("a node with no persona must not touch the system instruction")
		case *frames.LLMMessagesUpdateFrame:
			updates = append(updates, fr)
		}
	}
	if len(updates) != 1 || len(updates[0].Messages) != 1 || updates[0].Messages[0].Text != "Second task." {
		t.Errorf("updates = %+v, want one carrying only the node's task", updates)
	}
}

// A function a new node declares again under the same name answers with the
// new node's handler, not the one before it.
func TestRedeclaredFunctionRebindsTheNewHandler(t *testing.T) {
	fm, enq := newManager(t)
	var calls []string
	handler := func(name string) Handler {
		return func(context.Context, json.RawMessage, *FlowManager) (string, *NodeConfig, error) {
			calls = append(calls, name)
			return "from " + name, nil, nil
		}
	}
	if err := fm.Initialize(context.Background(),
		node("a", FunctionSchema{Name: "go", Description: "A's go", Handler: handler("A")})); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if err := fm.SetNodeFromConfig(context.Background(),
		node("b", FunctionSchema{Name: "go", Description: "B's go", Handler: handler("B")})); err != nil {
		t.Fatalf("SetNodeFromConfig: %v", err)
	}

	result, _, err := call(t, advertisedHandler(t, enq.frames(), "go"))
	if err != nil {
		t.Fatalf("handler: %v", err)
	}
	if len(calls) != 1 || calls[0] != "B" || result != "from B" {
		t.Errorf("calls = %v, result = %q, want node B's handler alone", calls, result)
	}
}

func TestPreAndPostActionsSpeak(t *testing.T) {
	fm, enq := newManager(t)
	n := node("first")
	n.PreActions = []ActionConfig{{Type: "tts_say", Text: "Pre action"}}
	n.PostActions = []ActionConfig{{Type: "tts_say", Text: "Post action"}}
	if err := fm.Initialize(context.Background(), n); err != nil {
		t.Fatalf("Initialize: %v", err)
	}

	var spoken []string
	for _, f := range enq.frames() {
		if s, ok := f.(*frames.TTSSpeakFrame); ok {
			spoken = append(spoken, s.Text)
		}
	}
	if len(spoken) != 2 || spoken[0] != "Pre action" || spoken[1] != "Post action" {
		t.Errorf("spoken = %v, want [Pre action, Post action]", spoken)
	}
}

func TestTTSActionCarriesAppendTextToContext(t *testing.T) {
	fm, enq := newManager(t)
	yes, no := true, false
	n := node("first")
	n.PreActions = []ActionConfig{
		{Type: "tts_say", Text: "kept"},
		{Type: "tts_say", Text: "dropped", AppendTextToContext: &no},
		{Type: "tts_say", Text: "also kept", AppendTextToContext: &yes},
	}
	if err := fm.Initialize(context.Background(), n); err != nil {
		t.Fatalf("Initialize: %v", err)
	}

	var spoken []*frames.TTSSpeakFrame
	for _, f := range enq.frames() {
		if s, ok := f.(*frames.TTSSpeakFrame); ok {
			spoken = append(spoken, s)
		}
	}
	if len(spoken) != 3 {
		t.Fatalf("spoke %d times, want 3", len(spoken))
	}
	if !spoken[0].AppendToContext {
		t.Error("the default must write the spoken text to the conversation")
	}
	if spoken[1].AppendToContext {
		t.Error("AppendTextToContext false must keep the text out of the conversation")
	}
	if !spoken[2].AppendToContext {
		t.Error("AppendTextToContext true must write the text to the conversation")
	}
}

func TestEndConversationAction(t *testing.T) {
	fm, enq := newManager(t)
	if err := fm.actions.executeActions(context.Background(),
		[]ActionConfig{{Type: "end_conversation"}}); err != nil {
		t.Fatalf("executeActions: %v", err)
	}
	ended := false
	for _, f := range enq.frames() {
		switch f.(type) {
		case *frames.EndFrame:
			ended = true
		case *frames.TTSSpeakFrame:
			t.Error("an end_conversation without text must not speak")
		}
	}
	if !ended {
		t.Error("end_conversation must queue an EndFrame")
	}
}

func TestEndConversationSpeaksThenEnds(t *testing.T) {
	fm, enq := newManager(t)
	n := node("first")
	n.PreActions = []ActionConfig{{Type: "end_conversation", Text: "Goodbye!"}}
	if err := fm.Initialize(context.Background(), n); err != nil {
		t.Fatalf("Initialize: %v", err)
	}

	speakIdx, endIdx := -1, -1
	for i, f := range enq.frames() {
		switch f.(type) {
		case *frames.TTSSpeakFrame:
			speakIdx = i
		case *frames.EndFrame:
			endIdx = i
		}
	}
	if speakIdx < 0 || endIdx < 0 {
		t.Fatalf("speak=%d end=%d, want both", speakIdx, endIdx)
	}
	if speakIdx > endIdx {
		t.Error("the goodbye must be spoken before the conversation ends")
	}
}

func TestEndConversationCarriesAppendTextToContext(t *testing.T) {
	yes, no := true, false
	for _, tc := range []struct {
		name   string
		append *bool
		want   bool
	}{
		{"false", &no, false},
		{"true", &yes, true},
		// Omitted, the goodbye is written to the conversation.
		{"omitted", nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			enq := newFakeEnq()
			am := newActionManager(enq, nil)
			err := am.executeActions(context.Background(), []ActionConfig{
				{Type: "end_conversation", Text: "Goodbye!", AppendTextToContext: tc.append},
			})
			if err != nil {
				t.Fatalf("executeActions: %v", err)
			}

			var spoken []*frames.TTSSpeakFrame
			ended := false
			for _, f := range enq.frames() {
				switch fr := f.(type) {
				case *frames.TTSSpeakFrame:
					spoken = append(spoken, fr)
				case *frames.EndFrame:
					ended = true
				}
			}
			if len(spoken) != 1 {
				t.Fatalf("spoke %d times, want 1", len(spoken))
			}
			if spoken[0].AppendToContext != tc.want {
				t.Errorf("AppendToContext = %v, want %v", spoken[0].AppendToContext, tc.want)
			}
			if !ended {
				t.Error("the conversation was not ended")
			}
		})
	}
}

func TestRegisteringANilActionHandlerIsRefused(t *testing.T) {
	fm, _ := newManager(t)
	err := fm.RegisterAction("invalid", nil)
	if !errors.Is(err, ErrAction) {
		t.Fatalf("RegisterAction(nil) = %v, want ErrAction", err)
	}
	if !strings.Contains(err.Error(), "must be callable") {
		t.Errorf("error = %q, want it to say the handler must not be nil", err)
	}
	if _, ok := fm.actions.registered("invalid"); ok {
		t.Error("the nil handler was registered")
	}
}

func TestNoActionsQueueNothing(t *testing.T) {
	for name, actions := range map[string][]ActionConfig{"nil": nil, "empty": {}} {
		t.Run(name, func(t *testing.T) {
			enq := newFakeEnq()
			am := newActionManager(enq, nil)
			if err := am.executeActions(context.Background(), actions); err != nil {
				t.Fatalf("executeActions: %v", err)
			}
			if fs := enq.frames(); len(fs) != 0 {
				t.Errorf("queued %d frames, want none", len(fs))
			}
		})
	}
}

func TestActionExecutionErrorsAreReported(t *testing.T) {
	enq := newFakeEnq()
	am := newActionManager(enq, nil)

	// An action with no handler.
	err := am.executeActions(context.Background(), []ActionConfig{{Type: "nonexistent_action"}})
	if !errors.Is(err, ErrAction) {
		t.Errorf("an action with no handler = %v, want ErrAction", err)
	}

	// An action whose handler fails.
	if err := am.register("failing_action", func(context.Context, ActionConfig, *FlowManager) error {
		return errTestHandler
	}); err != nil {
		t.Fatalf("register: %v", err)
	}
	err = am.executeActions(context.Background(), []ActionConfig{{Type: "failing_action"}})
	if !errors.Is(err, ErrAction) || !errors.Is(err, errTestHandler) {
		t.Errorf("a failing action = %v, want ErrAction caused by the handler's error", err)
	}
}

func TestInvalidAction(t *testing.T) {
	enq := newFakeEnq()
	am := newActionManager(enq, nil)

	err := am.executeActions(context.Background(), []ActionConfig{{}})
	if !errors.Is(err, ErrAction) || !strings.Contains(err.Error(), "missing required 'type' field") {
		t.Errorf("an action with no type = %v, want an ErrAction saying the type is missing", err)
	}

	err = am.executeActions(context.Background(), []ActionConfig{{Type: "invalid"}})
	if !errors.Is(err, ErrAction) || !strings.Contains(err.Error(), "No handler registered") {
		t.Errorf("an unknown action = %v, want an ErrAction saying no handler is registered", err)
	}
}

func TestActionsStopAtEndConversation(t *testing.T) {
	fm, enq := newManager(t)
	n := node("first")
	n.PreActions = []ActionConfig{
		{Type: "end_conversation", Text: "Goodbye!"},
		{Type: "tts_say", Text: "never said"},
	}
	if err := fm.Initialize(context.Background(), n); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	for _, f := range enq.frames() {
		if s, ok := f.(*frames.TTSSpeakFrame); ok && s.Text == "never said" {
			t.Error("nothing after end_conversation may run: the pipeline is stopping")
		}
	}
}

func TestFunctionActionsRunInOrder(t *testing.T) {
	fm, _ := newManager(t)
	var mu sync.Mutex
	var order []string
	record := func(name string) ActionHandler {
		return func(context.Context, ActionConfig, *FlowManager) error {
			mu.Lock()
			order = append(order, name)
			mu.Unlock()
			return nil
		}
	}
	n := node("first")
	n.PreActions = []ActionConfig{
		{Type: "function", Handler: record("first")},
		{Type: "function", Handler: record("second")},
	}
	if err := fm.Initialize(context.Background(), n); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(order) != 2 || order[0] != "first" || order[1] != "second" {
		t.Errorf("order = %v, want [first second]", order)
	}
}

func TestUnknownActionIsRefused(t *testing.T) {
	fm, _ := newManager(t)
	n := node("first")
	n.PreActions = []ActionConfig{{Type: "nope"}}
	err := fm.Initialize(context.Background(), n)
	if !errors.Is(err, ErrAction) {
		t.Errorf("unknown action = %v, want ErrAction", err)
	}
	// Initialization failed, so the manager reports it as such.
	if !errors.Is(err, ErrFlowInitialization) {
		t.Errorf("error = %v, want it to report a failed initialization", err)
	}
}

func TestActionMissingItsTypeIsRefused(t *testing.T) {
	fm, _ := newManager(t)
	n := node("first")
	n.PreActions = []ActionConfig{{Text: "no type"}}
	if err := fm.Initialize(context.Background(), n); !errors.Is(err, ErrAction) {
		t.Errorf("action with no type = %v, want ErrAction", err)
	}
}

func TestCustomActionFromConfigIsRegistered(t *testing.T) {
	fm, _ := newManager(t)
	ran := false
	n := node("first")
	n.PreActions = []ActionConfig{{
		Type: "notify",
		Handler: func(context.Context, ActionConfig, *FlowManager) error {
			ran = true
			return nil
		},
	}}
	if err := fm.Initialize(context.Background(), n); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if !ran {
		t.Error("an action carrying a handler must register and run it")
	}
}

func TestRegisteredActionIsReusable(t *testing.T) {
	fm, _ := newManager(t)
	count := 0
	if err := fm.RegisterAction("notify", func(context.Context, ActionConfig, *FlowManager) error {
		count++
		return nil
	}); err != nil {
		t.Fatalf("RegisterAction: %v", err)
	}
	n := node("first")
	n.PreActions = []ActionConfig{{Type: "notify"}}
	if err := fm.Initialize(context.Background(), n); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if count != 1 {
		t.Errorf("ran %d times, want 1", count)
	}
}

func TestPostActionsAreDeferredOnAWaitNode(t *testing.T) {
	fm, enq := newManager(t)
	no := false
	n := node("first")
	n.RespondImmediately = &no
	n.PostActions = []ActionConfig{{Type: "tts_say", Text: "after the turn"}}
	if err := fm.Initialize(context.Background(), n); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	for _, f := range enq.frames() {
		if _, ok := f.(*frames.TTSSpeakFrame); ok {
			t.Fatal("a wait node's post-actions must wait for the assistant's turn")
		}
	}

	// The assistant's turn ends, which is when they run.
	enq.QueueFrame(frames.NewBotStoppedSpeakingFrame())

	var spoken []string
	for _, f := range enq.frames() {
		if s, ok := f.(*frames.TTSSpeakFrame); ok {
			spoken = append(spoken, s.Text)
		}
	}
	if len(spoken) != 1 || spoken[0] != "after the turn" {
		t.Errorf("spoken = %v, want [after the turn]", spoken)
	}
}

func TestLeavingANodeDropsItsDeferredPostActions(t *testing.T) {
	fm, enq := newManager(t)
	no := false
	first := node("first")
	first.RespondImmediately = &no
	first.PostActions = []ActionConfig{{Type: "tts_say", Text: "belongs to first"}}
	if err := fm.Initialize(context.Background(), first); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if err := fm.SetNodeFromConfig(context.Background(), node("second")); err != nil {
		t.Fatalf("SetNodeFromConfig: %v", err)
	}
	enq.reset()

	enq.QueueFrame(frames.NewBotStoppedSpeakingFrame())
	for _, f := range enq.frames() {
		if s, ok := f.(*frames.TTSSpeakFrame); ok && s.Text == "belongs to first" {
			t.Error("the post-actions of the node that was left must not run")
		}
	}
}

func TestAFailedTransitionKeepsThePreviousNodesPostActions(t *testing.T) {
	fm, enq := newManager(t)
	var ran []string
	record := func(_ context.Context, a ActionConfig, _ *FlowManager) error {
		ran = append(ran, "a_post")
		return nil
	}
	no := false
	first := node("a")
	first.RespondImmediately = &no
	first.PostActions = []ActionConfig{{Type: "function", Handler: record}}
	if err := fm.Initialize(context.Background(), first); err != nil {
		t.Fatalf("Initialize: %v", err)
	}

	fail := func(context.Context, ActionConfig, *FlowManager) error {
		return errPreActionFailed
	}
	broken := node("b")
	broken.PreActions = []ActionConfig{{Type: "fail", Handler: fail}}
	if err := fm.SetNodeFromConfig(context.Background(), broken); !errors.Is(err, ErrFlow) {
		t.Fatalf("SetNodeFromConfig = %v, want an ErrFlow", err)
	}

	if got := fm.CurrentNode(); got != "a" {
		t.Errorf("CurrentNode = %q, want a", got)
	}
	enq.QueueFrame(frames.NewBotStoppedSpeakingFrame())
	if !slices.Equal(ran, []string{"a_post"}) {
		t.Errorf("ran = %v, want [a_post]", ran)
	}
}

func TestStateSurvivesTransitions(t *testing.T) {
	fm, _ := newManager(t)
	if err := fm.Initialize(context.Background(), node("first")); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	fm.State().Set("drink", "latte")
	if err := fm.SetNodeFromConfig(context.Background(), node("second")); err != nil {
		t.Fatalf("SetNodeFromConfig: %v", err)
	}
	got, ok := fm.State().Get("drink")
	if !ok || got != "latte" {
		t.Errorf("state = %v (%v), want latte", got, ok)
	}
	fm.State().Delete("drink")
	if _, ok := fm.State().Get("drink"); ok {
		t.Error("Delete must remove the key")
	}
}

func TestCurrentContextReadsTheConversation(t *testing.T) {
	fm, _ := newManager(t)
	if err := fm.Initialize(context.Background(), node("first")); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	want := []frames.Message{{Role: frames.RoleDeveloper, Text: "Test message"}}
	fm.aggs.Context().SetMessages(want)
	got, err := fm.CurrentContext()
	if err != nil {
		t.Fatalf("CurrentContext: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("CurrentContext = %+v, want %+v", got, want)
	}

	// Without aggregators there is no conversation to read.
	bare, err := New(Config{Worker: newFakeEnq()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if _, err := bare.CurrentContext(); !errors.Is(err, ErrFlow) {
		t.Errorf("CurrentContext without aggregators = %v, want ErrFlow", err)
	}
}

func TestUnnamedNodesAreToldApart(t *testing.T) {
	fm, _ := newManager(t)
	if err := fm.Initialize(context.Background(), &NodeConfig{
		TaskMessages: []frames.Message{},
	}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	first := fm.CurrentNode()
	if first == "" {
		t.Fatal("an unnamed node must still be given a name")
	}
	if err := fm.SetNodeFromConfig(context.Background(), &NodeConfig{
		TaskMessages: []frames.Message{},
	}); err != nil {
		t.Fatalf("SetNodeFromConfig: %v", err)
	}
	if fm.CurrentNode() == first {
		t.Error("two unnamed nodes must be told apart")
	}
}

func TestFailureNamesTheNode(t *testing.T) {
	fm, _ := newManager(t)
	if err := fm.Initialize(context.Background(), nil); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	n := node("checkout")
	n.PreActions = []ActionConfig{{Type: "nope"}}
	err := fm.SetNodeFromConfig(context.Background(), n)
	if !errors.Is(err, ErrAction) {
		t.Errorf("err = %v, want it to match ErrAction", err)
	}
	if !strings.Contains(err.Error(), "checkout") {
		t.Errorf("err = %q, want it to name the node that failed", err)
	}
}

func TestRoleMessagesDeprecatedWarning(t *testing.T) {
	fm, enq := newManager(t)
	if err := fm.Initialize(context.Background(), nil); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	node := &NodeConfig{
		RoleMessages: []frames.Message{{Role: frames.RoleDeveloper, Text: "You are a helpful assistant."}},
		TaskMessages: []frames.Message{{Role: frames.RoleDeveloper, Text: "Do the task."}},
	}

	warnings := captureWarnings(t)
	if err := fm.SetNodeFromConfig(context.Background(), node); err != nil {
		t.Fatalf("SetNodeFromConfig: %v", err)
	}
	if !strings.Contains(warnings.String(), "RoleMessages is deprecated") ||
		!strings.Contains(warnings.String(), "Use RoleMessage") {
		t.Errorf("logged %q, want the deprecation warning", warnings)
	}

	// The node still works: the legacy messages go into the conversation, not
	// the system instruction.
	var appends []*frames.LLMMessagesAppendFrame
	for _, f := range enq.frames() {
		switch fr := f.(type) {
		case *frames.LLMUpdateSettingsFrame:
			t.Error("RoleMessages must not set the system instruction")
		case *frames.LLMMessagesAppendFrame:
			appends = append(appends, fr)
		}
	}
	if len(appends) != 1 || appends[0].Messages[0].Text != "You are a helpful assistant." {
		t.Fatalf("appends = %+v, want one led by the role message", appends)
	}

	// The warning is given once.
	warnings.Reset()
	if err := fm.SetNodeFromConfig(context.Background(), node); err != nil {
		t.Fatalf("SetNodeFromConfig: %v", err)
	}
	if strings.Contains(warnings.String(), "deprecated") {
		t.Errorf("second node logged %q, want the warning given once", warnings)
	}
}

func TestRoleMessageAndRoleMessagesBothSpecified(t *testing.T) {
	fm, enq := newManager(t)
	if err := fm.Initialize(context.Background(), nil); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	warnings := captureWarnings(t)
	if err := fm.SetNodeFromConfig(context.Background(), &NodeConfig{
		RoleMessage:  "I am the preferred role.",
		RoleMessages: []frames.Message{{Role: frames.RoleDeveloper, Text: "I am the deprecated role."}},
		TaskMessages: []frames.Message{{Role: frames.RoleDeveloper, Text: "Do the task."}},
	}); err != nil {
		t.Fatalf("SetNodeFromConfig: %v", err)
	}
	if !strings.Contains(warnings.String(),
		"Both 'role_message' and 'role_messages' specified; using 'role_message'") {
		t.Errorf("logged %q, want the warning that both are given", warnings)
	}

	var personas []string
	for _, f := range enq.frames() {
		if s, ok := f.(*frames.LLMUpdateSettingsFrame); ok {
			delta, _ := s.Delta.(*settings.LLM)
			got, _ := delta.SystemInstruction.Value()
			personas = append(personas, got)
		}
	}
	if len(personas) != 1 || personas[0] != "I am the preferred role." {
		t.Errorf("personas = %q, want the role message", personas)
	}
}

func TestRoleMessagesListFormatStillWorks(t *testing.T) {
	fm, enq := newManager(t)
	if err := fm.Initialize(context.Background(), nil); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	warnings := captureWarnings(t)
	if err := fm.SetNodeFromConfig(context.Background(), &NodeConfig{
		RoleMessages: []frames.Message{
			{Role: frames.RoleDeveloper, Text: "You are a helpful assistant."},
			{Role: frames.RoleDeveloper, Text: "Be concise."},
		},
		TaskMessages: []frames.Message{{Role: frames.RoleDeveloper, Text: "Do the task."}},
	}); err != nil {
		t.Fatalf("SetNodeFromConfig: %v", err)
	}
	if strings.Count(warnings.String(), "deprecated") != 1 {
		t.Errorf("logged %q, want one deprecation warning", warnings)
	}

	var appends []*frames.LLMMessagesAppendFrame
	for _, f := range enq.frames() {
		switch fr := f.(type) {
		case *frames.LLMUpdateSettingsFrame:
			t.Error("RoleMessages must not set the system instruction")
		case *frames.LLMMessagesAppendFrame:
			appends = append(appends, fr)
		}
	}
	if len(appends) != 1 {
		t.Fatalf("appends = %d, want 1", len(appends))
	}
	var got []string
	for _, m := range appends[0].Messages {
		got = append(got, m.Text)
	}
	want := []string{"You are a helpful assistant.", "Be concise.", "Do the task."}
	if !slices.Equal(got, want) {
		t.Errorf("messages = %q, want %q", got, want)
	}
}

func TestActionHandlerSignatures(t *testing.T) {
	fm, _ := newManager(t)
	warnings := captureWarnings(t)

	// A legacy handler is given only the action, and warns once.
	var legacy []any
	legacyHandler := LegacyActionHandler(func(_ context.Context, action ActionConfig) error {
		legacy = append(legacy, action.Params["data"])
		return nil
	})
	if err := fm.RegisterAction("legacy", legacyHandler.ActionHandler()); err != nil {
		t.Fatalf("RegisterAction(legacy): %v", err)
	}
	for range 2 {
		if err := fm.actions.executeActions(context.Background(),
			[]ActionConfig{{Type: "legacy", Params: map[string]any{"data": "legacy"}}}); err != nil {
			t.Fatalf("executeActions(legacy): %v", err)
		}
	}
	if !slices.Equal(legacy, []any{"legacy", "legacy"}) {
		t.Errorf("legacy handler saw %v, want the action's data twice", legacy)
	}
	if strings.Count(warnings.String(), "LegacyActionHandler") != 1 {
		t.Errorf("logged %q, want one deprecation warning", warnings)
	}

	// A modern handler is given the manager too.
	var got *FlowManager
	if err := fm.RegisterAction("modern", func(_ context.Context, action ActionConfig, m *FlowManager) error {
		if action.Params["data"] != "modern" {
			t.Errorf("modern handler saw %v, want the action's data", action.Params["data"])
		}
		got = m
		return nil
	}); err != nil {
		t.Fatalf("RegisterAction(modern): %v", err)
	}
	if err := fm.actions.executeActions(context.Background(),
		[]ActionConfig{{Type: "modern", Params: map[string]any{"data": "modern"}}}); err != nil {
		t.Fatalf("executeActions(modern): %v", err)
	}
	if got != fm {
		t.Error("modern handler was not given the manager")
	}
}

func TestBuiltinActionsEmitNoDeprecationWarning(t *testing.T) {
	fm, _ := newManager(t)
	warnings := captureWarnings(t)
	if err := fm.actions.executeActions(context.Background(), []ActionConfig{
		{Type: "tts_say", Text: "Hello"},
		{Type: "function", Handler: func(context.Context, ActionConfig, *FlowManager) error { return nil }},
		{Type: "end_conversation"},
	}); err != nil {
		t.Fatalf("executeActions: %v", err)
	}
	if strings.Contains(warnings.String(), "deprecated") {
		t.Errorf("logged %q, want no deprecation warning", warnings)
	}
}

func TestFunctionHandlerSignatures(t *testing.T) {
	fm, _ := newManager(t)
	warnings := captureWarnings(t)
	args := json.RawMessage(`{"test": "value"}`)

	zero := ZeroArgFunctionHandler(func(context.Context) (string, *NodeConfig, error) {
		return "zero", nil, nil
	}).Handler()
	legacy := LegacyFunctionHandler(func(_ context.Context, got json.RawMessage) (string, *NodeConfig, error) {
		return string(got), nil, nil
	}).Handler()

	for range 2 {
		if result, _, _ := zero(context.Background(), args, fm); result != "zero" {
			t.Errorf("zero-argument handler = %q, want its result", result)
		}
		if result, _, _ := legacy(context.Background(), args, fm); result != string(args) {
			t.Errorf("args-only handler = %q, want the arguments it was given", result)
		}
	}
	if strings.Count(warnings.String(), "ZeroArgFunctionHandler") != 1 ||
		strings.Count(warnings.String(), "LegacyFunctionHandler") != 1 {
		t.Errorf("logged %q, want one deprecation warning for each", warnings)
	}
}

func TestNodeSetErrorKeepsTheManagerInitialized(t *testing.T) {
	fm, _ := newManager(t)
	if err := fm.Initialize(context.Background(), nil); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	bad := node("bad", FunctionSchema{Name: "broken"})
	if err := fm.SetNodeFromConfig(context.Background(), bad); !errors.Is(err, ErrFlow) {
		t.Fatalf("SetNodeFromConfig(bad) = %v, want an ErrFlow", err)
	}
	fm.mu.Lock()
	initialized := fm.initialized
	fm.mu.Unlock()
	if !initialized {
		t.Error("a node that fails to be set must leave the manager initialized")
	}
}

func TestHandlerWithFlowManager(t *testing.T) {
	fm, enq := newManager(t)
	var (
		gotArgs json.RawMessage
		gotFM   *FlowManager
	)
	handler := func(_ context.Context, args json.RawMessage, m *FlowManager) (string, *NodeConfig, error) {
		gotArgs, gotFM = args, m
		return `{"status": "success"}`, nil, nil
	}
	if err := fm.Initialize(context.Background(),
		node("first", FunctionSchema{Name: "modern", Description: "d", Handler: handler})); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if result := invokeWith(t, enq, "modern", `{"test": "value"}`); result != `{"status": "success"}` {
		t.Errorf("result = %q, want the handler's", result)
	}
	if gotFM != fm {
		t.Error("the handler was not given the manager")
	}
	if string(gotArgs) != `{"test": "value"}` {
		t.Errorf("the handler was given %s, want the call's arguments", gotArgs)
	}
}

// registrySpy reads the tools an LLM service has registered, as its
// extensions are shown them.
type registrySpy struct {
	llm.BaseExtension
	registered map[string]llm.FunctionCallRegistryItem
}

func (s *registrySpy) BuiltinTools(registered llm.FunctionCallRegistry) []llm.ExtensionTool {
	s.registered = maps.Collect(registered.All())
	return nil
}

func TestFunctionCallOptionsReachTheLLMService(t *testing.T) {
	fm, enq := newManager(t)
	yes, timeout, directTimeout := true, 12.5, 7.0
	direct, err := NewDirectFunctionWrapper(directTool, "A direct tool.",
		ToolOptions{CancelOnInterruption: true, TimeoutSecs: &directTimeout})
	if err != nil {
		t.Fatalf("NewDirectFunctionWrapper: %v", err)
	}
	if err := fm.Initialize(context.Background(), node("first",
		FunctionSchema{Name: "defaults", Description: "d", Handler: stay},
		FunctionSchema{
			Name: "overrides", Description: "d", Handler: stay,
			CancelOnInterruption: &yes, TimeoutSecs: &timeout,
		},
		direct.FunctionSchema(),
	)); err != nil {
		t.Fatalf("Initialize: %v", err)
	}

	// Register the advertised tools the way the LLM service does on inference.
	svc := llm.New("FakeLLM", nil)
	spy := &registrySpy{}
	if err := svc.AddExtension(spy); err != nil {
		t.Fatalf("AddExtension: %v", err)
	}
	svc.SyncToolHandlers(context.Background(), frames.ToolsSchema{Standard: advertisedTools(enq.frames())})

	// A FunctionSchema's default survives: the flow's false, not the service's
	// true.
	defaults := spy.registered["defaults"]
	if defaults.CancelOnInterruption || defaults.Timeout != 0 {
		t.Errorf("defaults = %+v, want no cancel on interruption and the service's timeout", defaults)
	}
	// Explicit overrides are honored.
	overrides := spy.registered["overrides"]
	if !overrides.CancelOnInterruption || overrides.Timeout != 12500*time.Millisecond {
		t.Errorf("overrides = %+v, want cancel on interruption and a 12.5s timeout", overrides)
	}
	// A direct function's tool options are honored.
	honored := spy.registered["directTool"]
	if !honored.CancelOnInterruption || honored.Timeout != 7*time.Second {
		t.Errorf("direct tool = %+v, want cancel on interruption and a 7s timeout", honored)
	}
}

func directTool(context.Context, *FlowManager) (string, *NodeConfig, error) { return "", nil, nil }

type sizeArgs struct {
	Size string `json:"size" description:"The size of the pizza."`
}

func chooseSize(_ context.Context, fm *FlowManager, args sizeArgs) (string, *NodeConfig, error) {
	fm.State().Set("size", args.Size)
	return "chose " + args.Size, nil, nil
}

// A direct function offered at a node is called with the model's arguments and
// the manager.
func TestDirectFunctionAtANode(t *testing.T) {
	fm, enq := newManager(t)
	direct, err := NewDirectFunctionWrapper(chooseSize, "Choose the pizza's size.")
	if err != nil {
		t.Fatalf("NewDirectFunctionWrapper: %v", err)
	}
	if err := fm.Initialize(context.Background(), node("first", direct.FunctionSchema())); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	tools := advertisedTools(enq.frames())
	if len(tools) != 1 || tools[0].Name != "chooseSize" || tools[0].Description != "Choose the pizza's size." {
		t.Fatalf("tools = %+v, want chooseSize described", tools)
	}
	if !strings.Contains(string(tools[0].Parameters), `"size":{"description":"The size of the pizza.","type":"string"}`) {
		t.Errorf("parameters = %s, want size described", tools[0].Parameters)
	}
	if result := invokeWith(t, enq, "chooseSize", `{"size": "large"}`); result != "chose large" {
		t.Errorf("result = %q, want the function's", result)
	}
	if size, _ := fm.State().Get("size"); size != "large" {
		t.Errorf("state size = %v, want large", size)
	}
}
