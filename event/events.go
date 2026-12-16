// Package event is the event-handler registry an object exposes to report
// what it did, for the things a caller wants to observe but the frame path does
// not carry: a summary being applied, a socket failing to open, a worker
// becoming ready.
//
// An object declares the events it raises with Register, once, at construction.
// A caller then attaches handlers to a declared name with Add. Attaching to a
// name the object never declared is a mistake the registry reports rather than
// accepts, so a typo in an event name is caught instead of silently never
// firing.
//
// An event is either synchronous or asynchronous, fixed when it is declared. A
// synchronous event runs its handlers inline, in the order they were added, and
// Call returns only once they have all finished; the object raising it is
// therefore waiting on them. An asynchronous event runs each handler as a task
// of its own (see package tasks) and Call returns straight away, leaving the
// object free to carry on. Cleanup waits for the handlers still running.
//
// Fired from a task of a session, the handlers' tasks run on that session's
// loop. They start in the order they were created, so a handler sees the
// firings of one object in the order that object raised them, and they take
// turns with the rest of the session: a handler that blocks without going
// through package tasks holds the whole session up. Fired from a goroutine that
// is not a task, the handlers run on a loop of the registry's own instead, so
// they too run one at a time, in the order they were fired.
//
// A handler that panics is reported and does not bring down the object that
// raised the event, nor stop the other handlers for it.
package event

import (
	"context"
	"fmt"
	"log/slog"
	"reflect"
	"runtime/debug"
	"sync"

	"github.com/gojargo/jargo/tasks"
)

// Handler is called when the event it is attached to fires. source is the
// object that raised the event, and args are the event's own arguments, whose
// number and types belong to that event. See On for a typed single-argument
// handler, which is the shape of every event that carries one value.
type Handler func(ctx context.Context, source any, args ...any)

// HandlerID identifies a handler that was added, so it can be removed again. Go
// functions are not comparable, so a handler cannot be removed by passing the
// same function back; Add returns this instead.
type HandlerID uint64

// event is one declared event: the handlers attached to it and whether they run
// inline.
type event struct {
	name     string
	sync     bool
	handlers []registered
	// deprecated is the warning logged when a handler is added, empty for an
	// event that is not deprecated.
	deprecated string
	// skipIfRunning skips a call of the event while a handler task from an
	// earlier call is still running. It only applies to an asynchronous event.
	skipIfRunning bool
}

// registered is one attached handler and the id that removes it.
type registered struct {
	id HandlerID
	fn Handler
}

// Registry holds the events an object declares and the handlers attached to
// them. Embed it in the object that raises the events:
//
//	type Summarizer struct {
//	    events.Registry
//	    …
//	}
//
//	func New() *Summarizer {
//	    s := &Summarizer{}
//	    s.Register("on_summary_applied", false)
//	    return s
//	}
//
// The zero value is ready to use. It is safe for concurrent use.
type Registry struct {
	mu     sync.Mutex
	events map[string]*event
	nextID HandlerID

	// eventTasks are the tasks running handlers of asynchronous events, with
	// the name of the event each runs for. A task drops out when it finishes,
	// and Cleanup waits for the ones still there.
	eventTasks map[*tasks.Task]string
	// manager creates the handlers' tasks on the loop of the task firing the
	// event, kept while firings keep coming from that loop.
	manager *tasks.Manager
	// ownLoop runs the handlers of the events fired from outside any session,
	// one at a time and in the order they were fired, the way a session's loop
	// would. It is made with the first such firing and closed by Cleanup.
	ownLoop *tasks.Loop
}

// Register declares an event this object raises. sync fixes how its handlers
// run: inline and awaited when true, each as a task of its own when false.
//
// Call it once per event, at construction. Declaring the same name twice is
// reported and leaves the first declaration in place.
func (r *Registry) Register(name string, sync bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.events == nil {
		r.events = make(map[string]*event)
	}
	if _, ok := r.events[name]; ok {
		slog.Warn("event handler already registered", "event", name)
		return
	}
	r.events[name] = &event{name: name, sync: sync}
}

// SkipIfRunning has a call of a declared asynchronous event skipped while a
// handler task from an earlier call is still running, instead of running the
// handlers again alongside it. Call it at construction, after Register. It has
// no effect on a synchronous event.
func (r *Registry) SkipIfRunning(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.events[name]
	if !ok {
		slog.Warn("event handler not registered", "event", name)
		return
	}
	e.skipIfRunning = true
}

// Deprecate marks a declared event deprecated: adding a handler to it still
// works, and logs message as a warning so the caller learns what to use
// instead. Call it at construction, after Register.
func (r *Registry) Deprecate(name, message string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.events[name]
	if !ok {
		slog.Warn("event handler not registered", "event", name)
		return
	}
	e.deprecated = message
}

// Add attaches h to the event named name and returns the id that removes it
// again. Handlers run in the order they were added.
//
// Adding to a name that was never declared with Register attaches nothing and
// is reported: the event would otherwise never fire and the caller would have no
// way to tell. The returned id is then zero, which Remove ignores.
func (r *Registry) Add(name string, h Handler) HandlerID {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.events[name]
	if !ok {
		slog.Warn("event handler not registered", "event", name)
		return 0
	}
	if e.deprecated != "" {
		slog.Warn(e.deprecated, "event", name)
	}
	r.nextID++
	id := r.nextID
	e.handlers = append(e.handlers, registered{id: id, fn: h})
	return id
}

// On attaches a typed handler to an event carrying a single value, which is the
// shape of most of them, and returns the id that removes it again.
//
// It is Add with the value already read out of the arguments, so a handler is
// written against what the event carries rather than against a slice of any. A
// firing that carries something else is reported and skipped, since a handler
// that cannot read its own event would otherwise do so silently.
//
//	events.On(&worker.Registry, workers.EventJobCompleted,
//	    func(ctx context.Context, result jobcontext.GroupResponse) { … })
func On[T any](r *Registry, name string, fn func(ctx context.Context, value T)) HandlerID {
	return r.Add(name, func(ctx context.Context, _ any, args ...any) {
		if len(args) == 0 {
			slog.Warn("event carries no value for a typed handler", "event", name)
			return
		}
		value, ok := args[0].(T)
		if !ok {
			slog.Warn("event carries a value of another type than the handler reads",
				"event", name,
				"carried", fmt.Sprintf("%T", args[0]),
				"wanted", fmt.Sprintf("%T", value))
			return
		}
		fn(ctx, value)
	})
}

// OnSignal attaches a handler to an event that carries nothing, and returns the
// id that removes it again. Such an event says only that something happened: a
// pipeline went idle, a heartbeat stopped arriving.
func OnSignal(r *Registry, name string, fn func(ctx context.Context)) HandlerID {
	return r.Add(name, func(ctx context.Context, _ any, _ ...any) { fn(ctx) })
}

// Remove detaches the handler Add returned id for. It is a no-op if the event
// was never declared, or the handler was already removed, or id is zero.
func (r *Registry) Remove(name string, id HandlerID) {
	if id == 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.events[name]
	if !ok {
		return
	}
	for i, h := range e.handlers {
		if h.id == id {
			e.handlers = append(e.handlers[:i:i], e.handlers[i+1:]...)
			return
		}
	}
}

// Call fires the event named name, passing source and args to every handler
// attached to it. Firing an event that was never declared does nothing, which is
// what lets an object raise an event unconditionally whether or not anything
// declared interest in it.
//
// For a synchronous event Call runs the handlers inline and returns once they
// have all finished. For an asynchronous one it creates a task per handler and
// returns straight away. The tasks are created on the loop of the task Call is
// made from, so on a session they start in the order they were created; Cleanup
// waits for them.
//
// Call never blocks on an asynchronous event, so a handler is free to raise
// another event on the same object.
func (r *Registry) Call(ctx context.Context, name string, source any, args ...any) {
	r.mu.Lock()
	e, ok := r.events[name]
	if !ok {
		r.mu.Unlock()
		return
	}
	if e.skipIfRunning && !e.sync && r.isEventRunning(name) {
		r.mu.Unlock()
		slog.Debug("skipping event, a previous call is still running",
			"source", sourceName(source), "event", name)
		return
	}
	// Copy under the lock: a handler is free to add or remove handlers, and the
	// slice would otherwise be rewritten while it is being walked.
	handlers := append([]registered(nil), e.handlers...)
	isSync := e.sync
	r.mu.Unlock()

	for _, h := range handlers {
		if isSync {
			// Just run the handler.
			run(ctx, name, h.fn, source, args)
			continue
		}
		// A task per handler: an object can have several handlers for one
		// event.
		r.createEventTask(ctx, name, h.fn, source, args)
	}
}

// createEventTask runs one handler of an asynchronous event as a task, tracked
// until it finishes so Cleanup can wait for it.
//
// The task is detached from the firing's cancellation: the firing is often the
// last thing a task does before it ends, and its handlers still run.
func (r *Registry) createEventTask(ctx context.Context, name string, fn Handler, source any, args []any) {
	loop := tasks.Current().Loop()
	r.mu.Lock()
	defer r.mu.Unlock()
	if loop == nil {
		if r.ownLoop == nil {
			r.ownLoop = tasks.New(tasks.Config{})
		}
		loop = r.ownLoop
	}
	if r.manager == nil || r.manager.EventLoop() != loop {
		r.manager = tasks.NewManager(loop)
	}
	if r.eventTasks == nil {
		r.eventTasks = make(map[*tasks.Task]string)
	}
	task := r.manager.CreateTask(context.WithoutCancel(ctx), name, func(ctx context.Context) {
		defer r.eventTaskFinished(tasks.Current())
		run(ctx, name, fn, source, args)
	})
	r.eventTasks[task] = name
}

// isEventRunning reports whether a handler task for the event has not finished
// yet. Callers hold r.mu.
func (r *Registry) isEventRunning(name string) bool {
	for task, n := range r.eventTasks {
		if n != name {
			continue
		}
		select {
		case <-task.Done():
		default:
			return true
		}
	}
	return false
}

// eventTaskFinished drops a handler's task that has finished from the ones
// Cleanup waits for.
func (r *Registry) eventTaskFinished(task *tasks.Task) {
	r.mu.Lock()
	delete(r.eventTasks, task)
	r.mu.Unlock()
}

// Cleanup waits for the handlers of asynchronous events that are still running.
// Call it when the object raising the events is done with, so a handler is not
// left running past the thing it was observing.
//
// Called from one of those handlers, it waits for all the others but not for
// the one it is called from, which could never finish while it waited.
func (r *Registry) Cleanup(ctx context.Context) {
	current := tasks.Current()
	r.mu.Lock()
	running := make([]*tasks.Task, 0, len(r.eventTasks))
	names := make([]string, 0, len(r.eventTasks))
	for task, name := range r.eventTasks {
		if task != current {
			running = append(running, task)
			names = append(names, name)
		}
	}
	r.mu.Unlock()
	if len(running) > 0 {
		slog.Debug("waiting on event handlers to finish", "events", names)
		if !tasks.Wait(ctx, 0, running...) {
			return
		}
	}
	r.closeOwnLoop(current)
}

// closeOwnLoop closes the registry's own loop once no handler runs on it, so
// its watchdog does not outlive the object. A later firing makes a new one.
func (r *Registry) closeOwnLoop(current *tasks.Task) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.ownLoop == nil || len(r.eventTasks) > 0 || current.Loop() == r.ownLoop {
		return
	}
	r.ownLoop.Close()
	r.ownLoop = nil
}

// run calls one handler, turning a panic into a report. A handler belongs to the
// caller, so a fault in it must not propagate into the object that raised the
// event or stop the other handlers for it.
func run(ctx context.Context, name string, fn Handler, source any, args []any) {
	defer func() {
		if v := recover(); v != nil {
			slog.Error("uncaught panic in event handler",
				"event", name,
				"source", sourceName(source),
				"panic", v,
				"stack", string(debug.Stack()))
		}
	}()
	fn(ctx, source, args...)
}

// sourceName identifies the object that raised an event for a log line: its
// name when it has one ("OpenAILLM#3"), and the name of its type otherwise.
//
// The object itself is never formatted. It is the thing that raised the event,
// which is very often a service holding an API key, and writing out its fields
// would put that key in the log.
func sourceName(source any) string {
	switch s := source.(type) {
	case nil:
		return "<nil>"
	case interface{ Name() string }:
		return s.Name()
	default:
		return reflect.TypeOf(source).String()
	}
}
