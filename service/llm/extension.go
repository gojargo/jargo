package llm

import (
	"context"
	"fmt"
	"log/slog"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
)

// ExtensionTool is a tool an extension adds to the service's built-in tools.
//
// Built-in tools go to the model on every inference, beside the tools the
// conversation advertises. Once a tool is added its name is reserved: an
// application cannot register a tool of its own under it.
type ExtensionTool struct {
	// Schema is the tool, carrying its handler in Handler, which must be a
	// FunctionCallHandler.
	Schema frames.Tool
	// CancelOnInterruption says whether a call of the tool is canceled when the
	// user interrupts. Nil means true; false makes it an asynchronous tool.
	CancelOnInterruption *bool
	// AnnounceCallStart says whether the service announces a call of the tool
	// when it starts, with EventFunctionCallsStarted and a
	// FunctionCallsStartedFrame, as it does for an application's own tools.
	// False, the default, suits a tool that is the extension's own mechanism,
	// which the application and the rest of the pipeline need not hear about.
	// Either way, the call's FunctionCallInProgressFrame and
	// FunctionCallResultFrame are pushed, and the call and its result go into
	// the conversation.
	AnnounceCallStart bool
}

// cancelOnInterruption resolves CancelOnInterruption, whose default is true.
func (t ExtensionTool) cancelOnInterruption() bool {
	return t.CancelOnInterruption == nil || *t.CancelOnInterruption
}

// Extension is a pluggable feature or behavior of an LLM service. It can add
// to the service's system instruction, watch the frames the service processes,
// filter what the service pushes, and push frames of its own. It can also have
// the service act: run function calls, process a frame, or cancel its inference
// in progress.
//
// An extension embeds BaseExtension, which gives it the defaults for every
// method below, the PushFrame and BroadcastFrame it pushes its own frames
// with, and the RunFunctionCalls, QueueFrame and CancelInferenceInProgress it
// has the service act with, and overrides what it needs.
//
// Extensions wrap the service the way middleware wraps a handler: as the layers
// of an onion, with the service at the center. Order places an extension among
// the layers: one with a lower order sits "closer" to the service, one with a
// higher order "farther" from it. An incoming frame, one the service
// processes, goes through the layers from the outside in. An outgoing frame,
// one pushed from the service, goes through them from the inside out. With
// extensions A, B and C, A "closest" to the service:
//
//	incoming:  C.ProcessFrame, B.ProcessFrame, A.ProcessFrame, the service
//	outgoing:  the service, A.FilterPushFrame, B.FilterPushFrame, C.FilterPushFrame
//
// To an extension, everything inside its layer is "the service": the service
// itself and the extensions "closer" to it. So an extension's author needs to
// know nothing about what else is attached, and has two guarantees:
//
//   - FilterPushFrame sees every frame pushed from inside the layer, whether
//     the service pushed it or a "closer" extension did.
//   - ProcessFrame sees an incoming frame before FilterPushFrame sees anything
//     produced in reaction to it.
//
// The second guarantee has one limit: the service starts and stops before its
// extensions see the lifecycle frame. Frames the service pushes as it starts
// or stops reach FilterPushFrame before the StartFrame, EndFrame or
// CancelFrame that caused them reaches ProcessFrame.
//
// An extension is attached to a service by a component that has the service in
// hand, before the pipeline runs (Base.AddExtension), or by an
// LLMUpdateSettingsFrame whose delta lists it in Extensions. An extension
// belongs to one service. From then on the service:
//
//   - composes SystemInstruction onto its system instruction, after the
//     application's prompt;
//   - adds the tools BuiltinTools returns to its built-in tools, synced with
//     the registered tools before each inference;
//   - hands it every incoming frame, in ProcessFrame, before the extensions
//     "closer" to the service, and the service, handle the frame;
//   - passes every frame pushed from inside its layer through
//     FilterPushFrame, which can hold the frame back, drop it, or add frames;
//   - passes the function calls it is about to run through
//     FilterFunctionCalls, which can drop some;
//   - sends the frames it pushes with PushFrame and BroadcastFrame through the
//     extensions "farther" from the service than it, then out of the service;
//   - acts when it asks: runs function calls (RunFunctionCalls), processes a
//     frame (QueueFrame), or cancels its inference in progress
//     (CancelInferenceInProgress).
//
// A service holds one extension of each type, which GetExtension finds. A
// developer who needs a parameterized extension twice should make a type of its
// own for the second, embedding the first.
//
// The service calls an extension from more than one goroutine: the frames it
// processes arrive on one, and the frames it pushes leave from the generation
// and from each tool call. An extension guards its own state.
type Extension interface {
	// Order is where the extension sits among the layers around a service: an
	// extension with a lower order is "closer" to the service. The "closest"
	// one filters an outgoing frame first and sees an incoming frame last.
	// Instructions compose lowest first. Among extensions of equal order, one
	// attached earlier sits "closer".
	//
	// Use a small integer. The framework's own extensions use -1, 0 and 1, so
	// an application's extension that needs to sit inside or outside one of
	// them takes a value just below or above. Orders from -100 to 100 are an
	// application's to use; values beyond are reserved for the framework's own
	// extensions.
	Order() int
	// SystemInstruction is the standing instructions the extension
	// contributes, or "". It is composed onto the service's system instruction
	// after the application's prompt, in extension order, each time the service
	// composes it.
	SystemInstruction() string
	// BuiltinTools are the tools the extension adds, given the tools registered
	// with the service, the extensions' own included, in the order they were
	// registered; the empty name keys a catch-all handler. It is called whenever the service syncs its
	// registered tools, before an inference; the service advertises what is
	// returned and withdraws what no longer is. SystemInstruction is read after
	// it, so an instruction can describe the tools.
	BuiltinTools(registered FunctionCallRegistry) []ExtensionTool
	// Setup sets the extension up, as the service it extends is set up.
	Setup(ctx context.Context, s processor.Setup) error
	// Cleanup releases what the extension holds, as the service is cleaned up.
	Cleanup(ctx context.Context) error
	// ProcessFrame watches an incoming frame, before the service handles it.
	// The extensions "farther" from the service than this one have seen the
	// frame. The ones "closer" to it handle the frame next, then the service
	// does. Anything they produce in reaction reaches FilterPushFrame after
	// this returns.
	ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error
	// FilterPushFrame filters a frame pushed from inside this extension's
	// layer: the service pushed it, or an extension "closer" to it did. It
	// returns the frames to push in its place, in the same direction: the frame
	// alone to pass it on, none to hold it back or drop it, or more frames to
	// add some. The frames returned go on through the extensions "farther" from
	// the service than this one. A frame for the other direction is pushed with
	// PushFrame or BroadcastFrame.
	FilterPushFrame(ctx context.Context, f frames.Frame, dir processor.Direction) ([]frames.Frame, error)
	// FilterFunctionCalls filters the function calls the service is about to
	// run. It returns the calls to run: all of them to let them through, fewer
	// or none to drop some. A dropped call is not run, and nothing of it
	// reaches the conversation or the pipeline. The calls returned go on
	// through the extensions "farther" from the service than this one.
	FilterFunctionCalls(ctx context.Context, calls []frames.FunctionCallFromLLM) ([]frames.FunctionCallFromLLM, error)

	// extensionBase is the embedded BaseExtension, which the service wires
	// the extension's own pushes through.
	extensionBase() *BaseExtension
}

// extensionPush is how a service takes the frames an extension pushes.
type extensionPush func(ctx context.Context, f frames.Frame, dir processor.Direction) error

// extensionBroadcast is how a service takes the frames an extension
// broadcasts.
type extensionBroadcast func(ctx context.Context, build func() frames.Frame) error

// extensionRunCalls is how a service takes the function calls an extension
// runs.
type extensionRunCalls func(ctx context.Context, calls []frames.FunctionCallFromLLM) error

// BaseExtension is embedded by every LLM extension. It gives the defaults: an
// order of zero, no instruction, no tools, nothing done with the frames the
// service processes, every frame pushed passed on, and every function call let
// through. It also holds what the service wired the extension with, which
// PushFrame and BroadcastFrame send the extension's own frames through, and
// RunFunctionCalls its own function calls.
type BaseExtension struct {
	mu sync.Mutex
	// id and name identify the extension. The name is the one given with
	// SetName, or the extension's type and a count once a service takes it.
	id   uint64
	name string
	// taskManager runs the extension's tasks, known once the extension is set
	// up.
	taskManager *tasks.Manager
	// service is the service the extension is wired to, nil until that service
	// is set up.
	service   *Base
	push      extensionPush
	broadcast extensionBroadcast
	runCalls  extensionRunCalls
}

// extensionBase implements Extension.
func (e *BaseExtension) extensionBase() *BaseExtension { return e }

// Order implements Extension: zero by default.
func (e *BaseExtension) Order() int { return 0 }

// SystemInstruction implements Extension: none by default.
func (e *BaseExtension) SystemInstruction() string { return "" }

// BuiltinTools implements Extension: none by default.
func (e *BaseExtension) BuiltinTools(FunctionCallRegistry) []ExtensionTool {
	return nil
}

// Setup implements Extension: it takes the task manager of the session, which
// runs the tasks the extension creates. An extension with a Setup of its own
// calls this one first.
func (e *BaseExtension) Setup(_ context.Context, s processor.Setup) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.taskManager = s.TaskManager
	return nil
}

// ID is the extension's identifier, unique among extensions.
func (e *BaseExtension) ID() uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.id == 0 {
		e.id = extensionIDs.Add(1)
	}
	return e.id
}

// Name is the extension's name: the one SetName gave it, or its type and a
// count, known once a service has taken the extension.
func (e *BaseExtension) Name() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.name
}

// SetName names the extension.
func (e *BaseExtension) SetName(name string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.name = name
}

// TaskManager is the task manager of the session, nil before the extension is
// set up.
func (e *BaseExtension) TaskManager() *tasks.Manager {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.taskManager
}

// CreateTask starts fn as a task of the extension, named after it, so the
// work is tracked, can be canceled, and takes turns with the rest of the
// session. The extension cancels the tasks it creates in its Cleanup.
func (e *BaseExtension) CreateTask(ctx context.Context, name string, fn func(ctx context.Context)) *tasks.Task {
	return e.TaskManager().CreateTask(ctx, e.Name()+"::"+name, fn)
}

// CancelTask cancels a task the extension created and waits for it to finish
// (see processor.Base.CancelTask).
func (e *BaseExtension) CancelTask(ctx context.Context, task *tasks.Task, timeout time.Duration) error {
	return e.TaskManager().CancelTask(ctx, task, timeout)
}

// extensionIDs numbers the extensions, and extensionCounts the extensions of
// each type, for their default names.
//
//nolint:gochecknoglobals // process-wide counters
var (
	extensionIDs    atomic.Uint64
	extensionCounts sync.Map
)

// nameAfter names an extension that has no name yet after its type.
func (e *BaseExtension) nameAfter(extension Extension) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.name != "" {
		return
	}
	t := reflect.TypeOf(extension)
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	count, _ := extensionCounts.LoadOrStore(t, new(atomic.Uint64))
	n, _ := count.(*atomic.Uint64)
	e.name = fmt.Sprintf("%s#%d", t.Name(), n.Add(1)-1)
}

// Cleanup implements Extension: nothing to release by default.
func (e *BaseExtension) Cleanup(context.Context) error { return nil }

// ProcessFrame implements Extension: nothing is done with the frame by
// default.
func (e *BaseExtension) ProcessFrame(context.Context, frames.Frame, processor.Direction) error {
	return nil
}

// FilterPushFrame implements Extension: the frame is passed on by default.
func (e *BaseExtension) FilterPushFrame(
	_ context.Context, f frames.Frame, _ processor.Direction,
) ([]frames.Frame, error) {
	return []frames.Frame{f}, nil
}

// FilterFunctionCalls implements Extension: every call is let through by
// default.
func (e *BaseExtension) FilterFunctionCalls(
	_ context.Context, calls []frames.FunctionCallFromLLM,
) ([]frames.FunctionCallFromLLM, error) {
	return calls, nil
}

// AttachedService is the service the extension is attached to, known once that
// service is set up; nil before.
func (e *BaseExtension) AttachedService() *Base {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.service
}

// PushFrame pushes a frame of the extension's own. The frame goes through the
// FilterPushFrame of each extension "farther" from the service than this one,
// then leaves the service. Before the service is set up there is nowhere for it
// to go, and it is dropped.
func (e *BaseExtension) PushFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	e.mu.Lock()
	push := e.push
	e.mu.Unlock()
	if push == nil {
		return nil
	}
	return push(ctx, f, dir)
}

// BroadcastFrame broadcasts a frame of the extension's own, upstream and
// downstream. build is called once per direction, and the two frames are paired
// as siblings. Each goes through the FilterPushFrame of each extension
// "farther" from the service than this one, then leaves the service.
func (e *BaseExtension) BroadcastFrame(ctx context.Context, build func() frames.Frame) error {
	e.mu.Lock()
	broadcast := e.broadcast
	e.mu.Unlock()
	if broadcast == nil {
		return nil
	}
	return broadcast(ctx, build)
}

// RunFunctionCalls runs function calls of the extension's own, as the service
// runs its model's. The calls go through the FilterFunctionCalls of each
// extension "farther" from the service than this one, then run. Before the
// service is set up there is nothing to run them, and they are dropped.
func (e *BaseExtension) RunFunctionCalls(ctx context.Context, calls []frames.FunctionCallFromLLM) error {
	e.mu.Lock()
	runCalls := e.runCalls
	e.mu.Unlock()
	if runCalls == nil {
		return nil
	}
	return runCalls(ctx, calls)
}

// QueueFrame queues a frame for the service to process, as if it came from the
// pipeline. The frame goes through every extension's ProcessFrame, this one's
// included, then the service handles it. Before the service is set up there is
// nothing to process it, and it is dropped.
func (e *BaseExtension) QueueFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	service := e.AttachedService()
	if service == nil {
		return nil
	}
	return service.QueueFrame(ctx, f, dir)
}

// CancelInferenceInProgress cancels the service's inference for a context
// frame, if it is the one in progress. The response ends there: what the
// inference already pushed stays, and the frames queued behind the context
// frame are processed next. If the service is processing any other frame,
// nothing happens.
//
// Call it while processing a system frame, which the service handles apart
// from its inference. A call from the inference itself (from FilterPushFrame or
// FilterFunctionCalls on what the inference outputs) is refused, and logged as
// an error.
func (e *BaseExtension) CancelInferenceInProgress(ctx context.Context, contextFrame *frames.LLMContextFrame) {
	service := e.AttachedService()
	if service == nil {
		return
	}
	if _, err := service.CancelFrameInProgress(contextFrame); err != nil {
		slog.ErrorContext(ctx, "an extension could not cancel the inference in progress",
			"service", service.Name(), "error", err)
	}
}

// wire takes the service's handlers for the extension's own frames and
// function calls.
func (e *BaseExtension) wire(
	service *Base, push extensionPush, broadcast extensionBroadcast, runCalls extensionRunCalls,
) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.service, e.push, e.broadcast, e.runCalls = service, push, broadcast, runCalls
}

// unwire drops the service's handlers.
func (e *BaseExtension) unwire() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.service, e.push, e.broadcast, e.runCalls = nil, nil, nil, nil
}

// ExtensionHolder is implemented by a service that holds LLM extensions. *Base
// implements it.
type ExtensionHolder interface {
	// Extensions are the extensions attached, from the one "closest" to the
	// service to the one "farthest" from it.
	Extensions() []Extension
}

// GetExtension is the extension of type T attached to the service, exactly:
// an extension of a type embedding T is an extension of its own. It reports
// false if none of that type is attached.
func GetExtension[T Extension](service ExtensionHolder) (T, bool) {
	for _, extension := range service.Extensions() {
		if found, ok := extension.(T); ok {
			return found, true
		}
	}
	var zero T
	return zero, false
}
