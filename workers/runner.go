package workers

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"runtime"
	"sync"
	"syscall"

	"github.com/gojargo/jargo/bus"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/registry"
	"github.com/gojargo/jargo/tasks"
	"github.com/google/uuid"
)

// The events a runner raises.
const (
	// EventRunnerReady fires once the runner has set itself up and started the
	// workers added to it.
	EventRunnerReady = "on_ready"
	// EventRunnerError fires when a worker added to the runner fails to start.
	EventRunnerError = "on_error"
)

// StoppableWhenDone is a worker that can be asked to finish what it is doing
// and then stop, rather than being stopped where it stands. A worker driving a
// pipeline is one; a worker that only listens on the bus is not.
type StoppableWhenDone interface {
	Worker
	// StopWhenDone stops the worker once it has finished what it is doing.
	StopWhenDone()
}

// RunnerConfig configures a Runner.
type RunnerConfig struct {
	// Name identifies the runner, and must be unique among the runners sharing
	// a bus. Empty generates one.
	Name string
	// Bus is the bus to host and share with the workers; nil builds an
	// in-process one.
	Bus *bus.Bus
	// HandleInterrupt cancels the runner on an interrupt signal; nil defaults
	// to true.
	HandleInterrupt *bool
	// HandleTerminate cancels the runner on a termination signal.
	HandleTerminate bool
	// ForceGC collects garbage once every worker has finished.
	ForceGC bool
	// CheckDanglingTasks warns, once every worker has finished, about the
	// tasks still running on the runner's task manager; nil defaults to true.
	CheckDanglingTasks *bool
	// TaskManager creates the tasks the runner runs its workers as, and is the
	// one a worker built with none of its own runs its tasks on, so that the
	// workers of a runner take turns on one loop; nil builds one on a loop of
	// its own.
	TaskManager *tasks.Manager
}

// RunOptions are the choices running offers.
type RunOptions struct {
	// AutoEnd ends the runner once every root worker has finished, which is
	// what makes a single-pipeline bot end when its pipeline does; nil defaults
	// to true. Set it false for a host that adds and removes workers across
	// many sessions, which should outlive any of them.
	AutoEnd *bool
	// Worker is added to the runner before it sets up, as AddWorkers would.
	//
	// Deprecated: add the worker with Runner.AddWorkers before calling Run.
	Worker Worker
}

// workerEntry is one worker registered on the runner, and the task running it.
type workerEntry struct {
	worker Worker
	// task is the task running the worker, and is nil until it has been
	// started.
	task *tasks.Task
}

// running reports whether the worker is still going.
func (e *workerEntry) running() bool {
	if e.task == nil {
		return false
	}
	select {
	case <-e.task.Done():
		return false
	default:
		return true
	}
}

// finished reports whether the worker has run and stopped. One that has not been
// started has not finished either, so it is still owed the message that tells it
// to wind down.
func (e *workerEntry) finished() bool {
	return e.task != nil && !e.running()
}

// Runner runs workers to completion. It owns the bus they talk over, the
// registry they find each other through, and the task manager they run on.
//
// Add the workers with AddWorkers and then call Run:
//
//	runner := workers.NewRunner(workers.RunnerConfig{})
//	runner.AddWorkers(ctx, worker)
//	err := runner.Run(ctx, workers.RunOptions{})
//
// Run ends once every root worker has finished, so a bot with one pipeline
// ends when that pipeline does. A bot whose helpers wait on the bus forever
// ends by calling End or Cancel instead.
type Runner struct {
	event.Registry

	name   string
	msgBus *bus.Bus
	reg    *registry.WorkerRegistry
	tm     *tasks.Manager
	// ownsLoop is whether the runner built its task manager's loop, and so
	// closes it once it has finished.
	ownsLoop bool
	forceGC  bool
	// checkDanglingTasks is whether the run reports the tasks left on tm once
	// every worker has finished.
	checkDanglingTasks bool

	handleInterrupt bool
	handleTerminate bool

	mu sync.Mutex
	// entries are the workers registered on the runner, by name, and order
	// keeps them in the order they were added.
	entries map[string]*workerEntry
	order   []string
	// knownRunners are the other runners this one has heard from.
	knownRunners map[string]struct{}
	started      bool
	// runCtx is what the workers run on while the runner is running, so a
	// worker added from a request handler lives as long as the runner rather
	// than the request.
	runCtx  context.Context
	autoEnd bool
	// cancelReason is why the runner was canceled, carried on the messages the
	// exit path sends out.
	cancelReason string
	// shutdownEvent is set when the runner is asked to stop, whichever way,
	// and shutdown records that it has been.
	shutdownEvent tasks.Event
	shutdown      bool
}

// NewRunner builds a runner.
func NewRunner(cfg RunnerConfig) *Runner {
	r := &Runner{
		name:               cfg.Name,
		msgBus:             cfg.Bus,
		tm:                 cfg.TaskManager,
		forceGC:            cfg.ForceGC,
		checkDanglingTasks: cfg.CheckDanglingTasks == nil || *cfg.CheckDanglingTasks,
		handleInterrupt:    cfg.HandleInterrupt == nil || *cfg.HandleInterrupt,
		handleTerminate:    cfg.HandleTerminate,
		entries:            make(map[string]*workerEntry),
		knownRunners:       make(map[string]struct{}),
		autoEnd:            true,
	}
	if r.name == "" {
		r.name = "runner-" + uuid.NewString()[:8]
	}
	if r.msgBus == nil {
		r.msgBus = bus.NewAsyncQueueBus().Bus
	}
	if r.tm == nil {
		r.tm = tasks.NewManager(tasks.New(tasks.Config{}))
		r.ownsLoop = true
	}
	r.reg = registry.New(r.name)

	r.Register(EventRunnerReady, false)
	r.Register(EventRunnerError, false)

	return r
}

// Name identifies the runner on the bus.
func (r *Runner) Name() string { return r.name }

// Bus is the bus this runner hosts and shares with its workers.
func (r *Runner) Bus() *bus.Bus { return r.msgBus }

// WorkerRegistry is the registry this runner owns and shares with its workers.
func (r *Runner) WorkerRegistry() *registry.WorkerRegistry { return r.reg }

// TaskManager is the task manager the runner runs its workers on.
func (r *Runner) TaskManager() *tasks.Manager { return r.tm }

// AddWorkers registers workers on the runner, attaching each to the bus and
// registry and starting it.
//
// A worker added before Run is started when the runner sets itself up; one
// added while it is running starts there and then. Either way it runs on the
// runner's own lifetime: ctx only covers the adding, so a worker added from a
// request handler outlives the request. A name already registered is reported
// and skipped.
func (r *Runner) AddWorkers(ctx context.Context, added ...Worker) {
	for _, worker := range added {
		r.mu.Lock()
		if _, ok := r.entries[worker.Name()]; ok {
			r.mu.Unlock()
			slog.Error("worker of that name is already on the runner, skipping",
				"runner", r.name, "worker", worker.Name())
			continue
		}
		r.mu.Unlock()

		// Attached, and so subscribed, before anything else happens: a worker
		// added later has to be listening before the ones already there send
		// their first messages.
		worker.Attach(ctx, r.reg, r.msgBus, r)
		r.reg.Watch(ctx, worker.Name(), r.name, r.onLocalWorkerReady)

		// Recorded only once attached, so a run setting up meanwhile cannot
		// start a worker that has no bus yet; whether it then starts here is
		// read in the same step, so it is started once, here or by the setup.
		entry := &workerEntry{worker: worker}
		r.mu.Lock()
		// Another add of the same name may have got here first; this one
		// replaces it where it stands.
		if _, ok := r.entries[worker.Name()]; !ok {
			r.order = append(r.order, worker.Name())
		}
		r.entries[worker.Name()] = entry
		startNow, runCtx := r.started, r.runCtx
		r.mu.Unlock()
		slog.Debug("worker added to the runner", "runner", r.name, "worker", worker.Name())

		if startNow {
			r.startWorker(runCtx, entry)
		}
	}
}

// Worker returns the worker of that name added to this runner, or nil.
//
// Only a worker added to this runner has a value here to return. A worker on
// another runner is reached over the bus by its name, and has no value here, so
// it looks the same as an unknown name.
func (r *Runner) Worker(name string) Worker {
	r.mu.Lock()
	defer r.mu.Unlock()
	entry, ok := r.entries[name]
	if !ok {
		return nil
	}
	return entry.worker
}

// Run starts the workers added to the runner and blocks until it stops.
//
// Canceling ctx stops the runner the way Cancel does: the workers still going
// are sent a cancel message over the bus and waited for. They run on a lifetime
// of the runner's own, so they hear that message rather than being cut off.
func (r *Runner) Run(ctx context.Context, opts RunOptions) error {
	if opts.Worker != nil {
		slog.Warn("workers: `RunOptions.Worker` is deprecated and will be removed. " +
			"Add the worker with `Runner.AddWorkers` before `Run` instead.")
	}

	slog.Debug("runner started", "runner", r.name)

	// An End or Cancel from before this run, or the one that ended the last,
	// is forgotten: the runner can be run again.
	r.mu.Lock()
	r.autoEnd = opts.AutoEnd == nil || *opts.AutoEnd
	r.shutdown = false
	r.shutdownEvent.Clear()
	r.mu.Unlock()

	// The bus and the workers outlive ctx until the teardown below is done:
	// the cancel messages it sends have to be carried and handled.
	runCtx, endRun := context.WithCancel(context.WithoutCancel(ctx))
	defer endRun()

	if opts.Worker != nil {
		r.AddWorkers(ctx, opts.Worker)
	}

	stopSignals, err := r.setupSession(runCtx)
	if err != nil {
		return err
	}
	defer stopSignals()

	r.Call(ctx, EventRunnerReady, r)

	// Wait for shutdown. With AutoEnd, the last root worker to finish sets the
	// event.
	r.shutdownEvent.Wait(ctx, tasks.Current())

	r.stopRemainingWorkers(runCtx)
	r.Registry.Cleanup(runCtx) // the event registry, not the worker one
	r.msgBus.Stop()

	r.mu.Lock()
	r.started = false
	r.runCtx = nil
	r.mu.Unlock()

	if r.forceGC {
		runtime.GC()
	}

	// Reported once everything has been torn down, so only what was truly left
	// behind is named.
	r.printDanglingTasks()
	// Shut a loop the runner built down as asyncio.run does: whatever is still
	// on it is canceled and waited for, then it is closed.
	if r.ownsLoop {
		r.tm.CancelAll(runCtx)
		r.tm.EventLoop().Close()
	}

	slog.Debug("runner finished", "runner", r.name)
	return nil
}

// StopWhenDone asks every root worker that can to finish what it is doing and
// then stop.
func (r *Runner) StopWhenDone() {
	slog.Debug("runner scheduled to stop once its workers are done", "runner", r.name)
	for _, entry := range r.rootEntries() {
		if stoppable, ok := entry.worker.(StoppableWhenDone); ok {
			stoppable.StopWhenDone()
		}
	}
}

// End asks every worker that has not finished to stop gracefully. Calling it
// again does nothing.
func (r *Runner) End(ctx context.Context, reason string) {
	if !r.beginShutdown(nil) {
		return
	}
	slog.Debug("runner ending gracefully", "runner", r.name, "reason", reason)
	r.finishRunningWorkers(ctx, func(target string) bus.Message {
		m := &bus.EndWorkerMessage{Reason: reason}
		m.From = r.name
		m.To = target
		return m
	})
}

// Cancel stops every worker at once. It records why and signals the shutdown,
// which the run answers by canceling each worker still going and waiting for
// it. Calling it again does nothing.
//
// The messages go out from that one exit path rather than from here, so a worker
// is told once rather than twice on an ordinary shutdown, and the caller's reason
// travels with them.
func (r *Runner) Cancel(_ context.Context, reason string) {
	// The reason is recorded with the signal, not after it: the run may be
	// telling the workers why by the time this call returns.
	if !r.beginShutdown(func() { r.cancelReason = reason }) {
		return
	}
	slog.Debug("runner canceling", "runner", r.name, "reason", reason)
}

// finishRunningWorkers asks each root worker that has not finished to wind down,
// and reports the entries that were messaged.
//
// Both messages it is used with end a worker, gracefully or not. A worker whose
// run has returned is skipped; one that has not started yet has not finished
// either, so it is still told.
//
// Sending is all this does. The workers finish in their own time, which is what
// the returned entries are for.
func (r *Runner) finishRunningWorkers(
	ctx context.Context, build func(target string) bus.Message,
) []*workerEntry {
	var messaged []*workerEntry
	for _, entry := range r.allEntries() {
		if entry.finished() {
			continue
		}
		messaged = append(messaged, entry)
		if entry.worker.base().Parent() != "" {
			continue
		}
		r.msgBus.Send(ctx, build(entry.worker.Name()))
	}
	return messaged
}

// OnBusMessage handles the messages that are the runner's business rather than
// any one worker's.
func (r *Runner) OnBusMessage(ctx context.Context, m bus.Message) {
	if m.Source() == r.name {
		return
	}
	switch msg := m.(type) {
	case *bus.EndMessage:
		r.End(ctx, msg.Reason)
	case *bus.CancelMessage:
		r.Cancel(ctx, msg.Reason)
	case *bus.AddWorkerMessage:
		if worker, ok := msg.Worker.(Worker); ok {
			r.AddWorkers(ctx, worker)
		}
	case *bus.WorkerRegistryMessage:
		r.handleWorkerRegistry(ctx, msg)
	}
}

// setupSession is the once-per-run setup: the signal handlers, the bus, and the
// workers added so far. It returns the function that releases the signal
// handlers, or the error the bus failed to start with.
func (r *Runner) setupSession(ctx context.Context) (func(), error) {
	r.mu.Lock()
	if r.started {
		r.mu.Unlock()
		return func() {}, nil
	}
	r.mu.Unlock()

	stopSignals := r.setupSignals(ctx)

	r.msgBus.Subscribe(r)
	if err := r.msgBus.Start(ctx); err != nil {
		stopSignals()
		return nil, fmt.Errorf("start the bus: %w", err)
	}

	r.mu.Lock()
	entries := r.entriesLocked()
	r.started = true
	r.runCtx = ctx
	r.mu.Unlock()

	for _, entry := range entries {
		r.startWorker(ctx, entry)
	}

	return stopSignals, nil
}

// setupSignals cancels the runner on the signals it was asked to handle.
func (r *Runner) setupSignals(ctx context.Context) func() {
	var wanted []os.Signal
	if r.handleInterrupt {
		wanted = append(wanted, os.Interrupt)
	}
	if r.handleTerminate {
		wanted = append(wanted, syscall.SIGTERM)
	}
	if len(wanted) == 0 {
		return func() {}
	}

	signals := make(chan os.Signal, 1)
	signal.Notify(signals, wanted...)
	done := make(chan struct{})

	go func() {
		select {
		case <-signals:
			slog.Warn("interruption detected, canceling the runner", "runner", r.name)
			r.Cancel(ctx, "interrupt signal")
		case <-done:
		}
	}()

	return func() {
		signal.Stop(signals)
		close(done)
	}
}

// startWorker runs one worker as a task of the runner's.
//
// The entry is marked started before the task can run, so a worker that
// finishes at once still sees itself started when it checks whether it was the
// last.
func (r *Runner) startWorker(ctx context.Context, entry *workerEntry) {
	slog.Debug("runner starting a worker", "runner", r.name, "worker", entry.worker.Name())

	r.mu.Lock()
	task := r.tm.CreateTask(ctx, "task_"+entry.worker.Name(), func(context.Context) {
		defer r.maybeAutoEnd(entry)
		// The worker runs on the loop, as one of its tasks; what it waits for,
		// it waits for on the loop too.
		if err := entry.worker.Run(ctx, Params{TaskManager: r.tm}); err != nil {
			slog.Error("worker stopped with an error",
				"runner", r.name, "worker", entry.worker.Name(), "error", err)
			r.Call(ctx, EventRunnerError, r, entry.worker.Name(), err)
		}
	})
	entry.task = task
	r.mu.Unlock()
	// The worker task gets its first turn now, rather than whenever the caller
	// next waits.
	tasks.Current().Yield()
}

// maybeAutoEnd ends the runner once the last root worker has finished, when it
// was asked to. The worker that just finished does not count itself: its
// goroutine is what is running this.
func (r *Runner) maybeAutoEnd(finished *workerEntry) {
	r.mu.Lock()
	if !r.autoEnd || finished.worker.base().Parent() != "" {
		r.mu.Unlock()
		return
	}
	for _, entry := range r.entriesLocked() {
		if entry == finished || entry.worker.base().Parent() != "" {
			continue
		}
		if entry.running() {
			r.mu.Unlock()
			return
		}
	}
	r.mu.Unlock()

	r.beginShutdown(nil)
}

// stopRemainingWorkers tells the root workers still going that the runner is
// leaving, and waits for them all.
func (r *Runner) stopRemainingWorkers(ctx context.Context) {
	r.mu.Lock()
	reason := r.cancelReason
	r.mu.Unlock()
	if reason == "" {
		reason = "runner exiting"
	}

	var running []*tasks.Task
	for _, entry := range r.finishRunningWorkers(ctx, func(target string) bus.Message {
		m := &bus.CancelWorkerMessage{Reason: reason}
		m.From = r.name
		m.To = target
		return m
	}) {
		// One never started has nothing to wait for.
		if entry.task != nil {
			running = append(running, entry.task)
		}
	}
	tasks.Wait(ctx, 0, running...)
}

// printDanglingTasks warns about the tasks left on the runner's task manager:
// work something started on it and never ended.
func (r *Runner) printDanglingTasks() {
	if !r.checkDanglingTasks {
		return
	}
	var names []string
	for _, task := range r.tm.CurrentTasks() {
		names = append(names, task.Name())
	}
	if len(names) > 0 {
		slog.Warn("dangling tasks detected", "runner", r.name, "tasks", names)
	}
}

// onLocalWorkerReady announces this runner's workers when one of its own root
// workers becomes ready, so the other runners on the bus learn of it.
func (r *Runner) onLocalWorkerReady(ctx context.Context, data registry.WorkerReadyData) {
	if data.Runner != r.name {
		return
	}
	r.mu.Lock()
	entry, ok := r.entries[data.WorkerName]
	r.mu.Unlock()
	if !ok || entry.worker.base().Parent() != "" {
		return
	}
	r.sendRegistry(ctx)
}

// sendRegistry broadcasts the workers this runner knows about.
func (r *Runner) sendRegistry(ctx context.Context) {
	entries := r.allEntries()
	if len(entries) == 0 {
		return
	}

	workers := make([]registry.WorkerRegistryEntry, 0, len(entries))
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		base := entry.worker.base()
		workers = append(workers, registry.WorkerRegistryEntry{
			Name:      entry.worker.Name(),
			Parent:    base.Parent(),
			Active:    base.Active(),
			Bridged:   entry.worker.Bridged(),
			StartedAt: base.StartedAt(),
		})
		names = append(names, entry.worker.Name())
	}

	slog.Debug("runner broadcasting its registry", "runner", r.name, "workers", names)
	m := &bus.WorkerRegistryMessage{Runner: r.name, Workers: workers}
	m.From = r.name
	r.msgBus.Send(ctx, m)
}

// handleWorkerRegistry takes another runner's snapshot, and answers with this
// runner's own the first time it hears from one.
func (r *Runner) handleWorkerRegistry(ctx context.Context, m *bus.WorkerRegistryMessage) {
	names := make([]string, 0, len(m.Workers))
	for _, entry := range m.Workers {
		names = append(names, entry.Name)
	}
	slog.Debug("runner received a registry", "runner", r.name, "from", m.Runner, "workers", names)

	for _, entry := range m.Workers {
		r.reg.Register(ctx, registry.WorkerReadyData{WorkerName: entry.Name, Runner: m.Runner})
	}

	r.mu.Lock()
	_, known := r.knownRunners[m.Runner]
	if !known {
		r.knownRunners[m.Runner] = struct{}{}
	}
	r.mu.Unlock()

	if !known {
		slog.Debug("runner heard from a new runner, answering with its own registry",
			"runner", r.name, "other", m.Runner)
		r.sendRegistry(ctx)
	}
}

// beginShutdown signals the shutdown and reports whether this call is the one
// that started it, which is what makes ending and canceling do nothing the second
// time. record, when given, runs with the lock held just before the signal.
func (r *Runner) beginShutdown(record func()) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.shutdown {
		return false
	}
	if record != nil {
		record()
	}
	r.shutdown = true
	r.shutdownEvent.Set()
	return true
}

// allEntries are the registered workers, in the order they were added.
func (r *Runner) allEntries() []*workerEntry {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.entriesLocked()
}

// entriesLocked is allEntries with the lock already held.
func (r *Runner) entriesLocked() []*workerEntry {
	out := make([]*workerEntry, 0, len(r.order))
	for _, name := range r.order {
		if entry, ok := r.entries[name]; ok {
			out = append(out, entry)
		}
	}
	return out
}

// rootEntries are the registered workers with no parent, which are the ones the
// runner addresses directly; a child is its parent's business.
func (r *Runner) rootEntries() []*workerEntry {
	var out []*workerEntry
	for _, entry := range r.allEntries() {
		if entry.worker.base().Parent() == "" {
			out = append(out, entry)
		}
	}
	return out
}

// String names the runner in a message.
func (r *Runner) String() string { return fmt.Sprintf("runner %q", r.name) }
