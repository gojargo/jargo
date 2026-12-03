package pipeline

import (
	"context"
	"fmt"
	"log/slog"
	"reflect"
	"runtime"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"
	"weak"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
)

// observerDrainTimeout bounds how long the pipeline waits, once it has stopped,
// for an observer to work through what is still queued for it. An observer that
// has not finished by then is dropped where it stands rather than holding up the
// shutdown for good.
const observerDrainTimeout = 5 * time.Second

// observerProxy stands in for the observers a task runs with. It is the one
// observer handed to the processors; every frame reported to it is passed on to
// each of the real observers.
//
// The point of it is that watching does not slow the pipeline down. Observers
// are reported to from the task the frame is traveling on, so anything one of
// them does slowly would be done in the middle of the conversation. Each
// observer here gets a queue and a task of its own instead, so a slow one falls
// behind on its own rather than holding up the frames or the other observers.
//
// Delivery to a single observer stays in order, which is what the stateful ones
// need: a turn cannot end before it starts.
//
// It also tells a frame's first push from the ones that follow, and only passes
// the first one to observers that want a frame once.
type observerProxy struct {
	mu        sync.Mutex
	observers []*observerWorker
	// tm creates the observers' tasks. It is set when the proxy starts.
	tm      *tasks.Manager
	started bool
	stopped bool
	// initial are the observers registered when the proxy started, which
	// setupObservers sets up. One added later is set up on its own task.
	initial []*observerWorker
	// framesPushed holds the frames pushed so far, weakly: an entry goes away
	// with its frame, so this tracks the frames in flight, not every frame ever
	// pushed. A frame is known by its identity rather than its id, since a frame
	// rebuilt from a bus carries none.
	framesPushed map[weak.Pointer[frames.BaseFrame]]struct{}
}

// observerWorker is one observer with the queue of reports waiting for it and
// the task that delivers them.
type observerWorker struct {
	observer processor.Observer
	// everyPush is whether the observer observes every push of a frame, rather
	// than only its first.
	everyPush bool
	queue     *tasks.Queue[any]
	// task delivers the reports. It is nil until the proxy starts.
	task *tasks.Task
	// tm is the task manager the observer is set up with.
	tm *tasks.Manager
	// self is the task delivering to the observer, as that task sees itself,
	// so an observer removing itself from one of its own callbacks is
	// recognized.
	self atomic.Pointer[tasks.Task]
	// removed says the observer was removed while the pipeline runs, so its
	// task ends once the report it is delivering has been delivered.
	removed atomic.Bool
}

// pipelineStarted is what a worker queues to itself to report the pipeline
// having started, so the report reaches the observer in order with the frames
// rather than overtaking them.
type pipelineStarted struct{}

// setupStarted is what a worker queues to report that it has begun setting its
// processors up. It carries the instant rather than leaving the observer to read
// a clock, since it is delivered off the frame path and so a moment later.
type setupStarted struct{ at time.Time }

// setupSignal is queued first to an observer added after the proxy started, so
// it is set up on its own task before it gets any report.
type setupSignal struct{}

// finishReports is queued behind everything else when the pipeline stops: the
// task delivers what is ahead of it and then ends.
type finishReports struct{}

func newObserverWorker(o processor.Observer) *observerWorker {
	return &observerWorker{
		observer:  o,
		everyPush: processor.ObservesEveryPush(o),
		queue:     tasks.NewQueue[any](),
	}
}

// newObserverProxy builds a proxy over the given observers. An observer listed
// more than once is managed once.
func newObserverProxy(observers []processor.Observer) *observerProxy {
	p := &observerProxy{framesPushed: map[weak.Pointer[frames.BaseFrame]]struct{}{}}
	for _, o := range observers {
		if p.find(o) == nil {
			p.observers = append(p.observers, newObserverWorker(o))
		}
	}
	return p
}

// find is the worker delivering to o, or nil when o is not managed. The caller
// holds p.mu, or owns p outright.
func (p *observerProxy) find(o processor.Observer) *observerWorker {
	for _, w := range p.observers {
		if sameObserver(w.observer, o) {
			return w
		}
	}
	return nil
}

// sameObserver reports whether a and b are the same observer. An observer of a
// type that cannot be compared is only ever itself, and comparing it would
// panic, so it is never the same as another.
func sameObserver(a, b processor.Observer) bool {
	ta := reflect.TypeOf(a)
	if ta != reflect.TypeOf(b) || !ta.Comparable() {
		return false
	}
	return a == b
}

// start creates a task per observer through tm. Reports made before this are
// dropped, as there is nothing yet to deliver them.
func (p *observerProxy) start(tm *tasks.Manager) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.started {
		return
	}
	p.started = true
	p.tm = tm
	p.initial = append([]*observerWorker(nil), p.observers...)
	for _, w := range p.observers {
		p.createProxyTask(w)
	}
}

// setupObservers sets up, one after the other, the observers registered when
// the proxy started. The worker calls it before any processor is set up, so
// nothing has been reported to them yet. It stops at the first that fails, or
// once ctx ends.
func (p *observerProxy) setupObservers(ctx context.Context) error {
	p.mu.Lock()
	initial := p.initial
	p.initial = nil
	p.mu.Unlock()
	for _, w := range initial {
		if w.removed.Load() {
			continue
		}
		so, ok := w.observer.(processor.SetupObserver)
		if !ok {
			continue
		}
		if err := so.Setup(ctx, w.tm); err != nil {
			return fmt.Errorf("setting up observer %T: %w", w.observer, err)
		}
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	return nil
}

// createProxyTask starts the task delivering to one observer. The caller holds
// p.mu.
func (p *observerProxy) createProxyTask(w *observerWorker) {
	w.tm = p.tm
	w.task = p.tm.CreateTask(context.Background(), "observer_proxy::proxy_task_handler", w.run)
}

// stop ends the observer tasks and waits for them to finish.
//
// What is still queued is delivered first. An observer runs behind the frames,
// so at the moment the pipeline stops it is typically still working through the
// end of the conversation, and the reports it has not reached yet are the ones
// that say how the conversation ended. Dropping them loses exactly the part a
// stateful observer needs to close its books.
//
// The wait is bounded by observerDrainTimeout, so an observer that cannot keep
// up does not hold the shutdown open for good.
func (p *observerProxy) stop() {
	p.mu.Lock()
	if p.stopped || !p.started {
		p.stopped = true
		p.mu.Unlock()
		return
	}
	p.stopped = true
	workers := p.observers
	p.mu.Unlock()

	for _, w := range workers {
		w.queue.Put(finishReports{})
	}
	for _, w := range workers {
		p.finish(w)
	}
	for _, w := range workers {
		cleanupObserver(w.observer)
	}
}

// finish waits for a worker to deliver what is left, giving up after
// observerDrainTimeout and canceling its task where it stands.
func (p *observerProxy) finish(w *observerWorker) {
	ctx, cancel := context.WithTimeout(context.Background(), observerDrainTimeout)
	defer cancel()
	if w.task.Wait(ctx) != nil {
		_ = p.tm.CancelTask(context.Background(), w.task, processor.DefaultCancelTaskTimeout)
	}
}

// cleanupObserver lets an observer release what it holds, once nothing reports
// to it any more. Tearing down is best effort: an observer that fails is logged
// and the rest are still cleaned up.
func cleanupObserver(o processor.Observer) {
	c, ok := o.(processor.CleanupObserver)
	if !ok {
		return
	}
	if err := c.Cleanup(context.Background()); err != nil {
		slog.Error("cleaning up an observer failed", "observer", fmt.Sprintf("%T", o), "err", err)
	}
}

// add registers another observer while the pipeline runs, starting its task if
// the others are already running. Adding one already registered does nothing.
func (p *observerProxy) add(o processor.Observer) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stopped || p.find(o) != nil {
		return
	}
	w := newObserverWorker(o)
	p.observers = append(p.observers, w)
	if !p.started {
		return
	}
	// Set up on its own task, ahead of any report, so a slow setup holds up
	// neither the pipeline nor the other observers.
	w.queue.Put(setupSignal{})
	p.createProxyTask(w)
}

// remove drops an observer while the pipeline runs. It stops reporting to it
// before returning, so a caller may release whatever the observer holds.
//
// An observer removing itself does so from one of its own callbacks, on the
// task delivering to it, which cannot be canceled from inside. That task ends
// itself instead, once the callback returns.
func (p *observerProxy) remove(o processor.Observer) {
	p.mu.Lock()
	var found *observerWorker
	kept := p.observers[:0:0]
	for _, w := range p.observers {
		if found == nil && sameObserver(w.observer, o) {
			found = w
			continue
		}
		kept = append(kept, w)
	}
	p.observers = kept
	started := p.started
	p.mu.Unlock()

	// Nothing is running before the pipeline starts, so there is no task to
	// end: dropping it from the list is the whole of it.
	if found == nil || !started {
		return
	}
	found.removed.Store(true)
	if !found.onWorkerTask() {
		_ = p.tm.CancelTask(context.Background(), found.task, processor.DefaultCancelTaskTimeout)
	}
	// The pipeline cleans up only the observers still registered when it stops,
	// so a removed one is cleaned up here.
	cleanupObserver(o)
}

// pipelineStarted reports the pipeline having started to every observer. It goes
// through the same queues as the frames, so an observer hears it in order.
func (p *observerProxy) pipelineStarted() { p.send(pipelineStarted{}) }

// setupStarted reports the pipeline having begun setting its processors up.
func (p *observerProxy) setupStarted(at time.Time) { p.send(setupStarted{at: at}) }

// OnPushFrame implements processor.Observer, queueing the push for the
// observers. A repeated push only reaches the observers that want every push.
func (p *observerProxy) OnPushFrame(data processor.FramePushed) {
	p.mu.Lock()
	workers := p.observers
	if !p.started || len(workers) == 0 {
		p.mu.Unlock()
		return
	}
	base := data.Frame.Base()
	key := weak.Make(base)
	_, seen := p.framesPushed[key]
	data.FirstPush = !seen
	if data.FirstPush {
		p.framesPushed[key] = struct{}{}
		runtime.AddCleanup(base, p.forget, key)
	}
	p.mu.Unlock()

	for _, w := range workers {
		if data.FirstPush || w.everyPush {
			w.queue.Put(data)
		}
	}
}

// forget drops a frame the pipeline has let go of from the frames pushed.
func (p *observerProxy) forget(key weak.Pointer[frames.BaseFrame]) {
	p.mu.Lock()
	delete(p.framesPushed, key)
	p.mu.Unlock()
}

// pushedFrames is how many frames the proxy is tracking, for tests.
func (p *observerProxy) pushedFrames() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.framesPushed)
}

// OnProcessorSetup implements processor.SetupTimingObserver.
func (p *observerProxy) OnProcessorSetup(data processor.SetupTiming) { p.send(data) }

// OnProcessFrame implements processor.ProcessObserver.
func (p *observerProxy) OnProcessFrame(data processor.FrameProcessed) { p.send(data) }

// send hands a report to every observer's queue without blocking the pipeline.
func (p *observerProxy) send(data any) {
	p.mu.Lock()
	workers := p.observers
	started := p.started
	p.mu.Unlock()
	if !started {
		return
	}
	for _, w := range workers {
		w.queue.Put(data)
	}
}

// run delivers this observer's reports, in order, until its task is canceled,
// the observer is removed, or everything queued before the pipeline stopped has
// been delivered.
func (w *observerWorker) run(ctx context.Context) {
	t := tasks.Current()
	w.self.Store(t)
	for {
		data, ok := w.queue.Get(ctx, t)
		if !ok {
			return
		}
		if _, done := data.(finishReports); done {
			return
		}
		w.deliver(ctx, data)
		// Stop once the observer has removed itself (see remove).
		if w.removed.Load() {
			return
		}
	}
}

// onWorkerTask reports whether the caller is the task delivering to this
// worker's observer.
func (w *observerWorker) onWorkerTask() bool {
	self := w.self.Load()
	return self != nil && self == tasks.Current()
}

// deliver passes one report to the observer. An observer that panics, or fails
// to set up, is logged and given the next report all the same: an observer left
// behind would get nothing more while its queue kept growing.
func (w *observerWorker) deliver(ctx context.Context, data any) {
	defer func() {
		if r := recover(); r != nil {
			slog.Error("uncaught panic in observer",
				"observer", fmt.Sprintf("%T", w.observer), "panic", r, "stack", string(debug.Stack()))
		}
	}()
	switch d := data.(type) {
	case setupSignal:
		if so, ok := w.observer.(processor.SetupObserver); ok {
			if err := so.Setup(ctx, w.tm); err != nil && ctx.Err() == nil {
				slog.Error("setting up an observer failed",
					"observer", fmt.Sprintf("%T", w.observer), "err", err)
			}
		}
	case processor.FramePushed:
		w.observer.OnPushFrame(d)
	case processor.FrameProcessed:
		if po, ok := w.observer.(processor.ProcessObserver); ok {
			po.OnProcessFrame(d)
		}
	case processor.SetupTiming:
		if so, ok := w.observer.(processor.SetupTimingObserver); ok {
			so.OnProcessorSetup(d)
		}
	case setupStarted:
		if so, ok := w.observer.(processor.SetupStartedObserver); ok {
			so.OnPipelineSetupStarted(d.at)
		}
	case pipelineStarted:
		if ps, ok := w.observer.(processor.PipelineStartedObserver); ok {
			ps.OnPipelineStarted()
		}
	}
}

// Compile-time interface checks.
var (
	_ processor.Observer        = (*observerProxy)(nil)
	_ processor.ProcessObserver = (*observerProxy)(nil)
)
