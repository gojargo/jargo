package tasks

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gojargo/jargo/internal/goid"
)

// Task is a goroutine started through a [Manager]: it has a name, can be
// canceled, and can be waited for. With a [Loop] it also takes turns with the
// other tasks of its session.
//
// The waits of this package take the calling task, which a task gets from
// [Current] when it starts. A Task passed to a wait must be the one the calling
// goroutine runs.
type Task struct {
	name string
	// l is the loop that runs the task, or nil when it runs as a plain
	// goroutine.
	l *Loop
	// grant receives a token each time the loop is handed to this task.
	grant chan struct{}
	// holding says whether the task holds the loop right now. Only the task's
	// own goroutine reads or writes it.
	holding bool
	gid     atomic.Uint64

	// pmu guards the fields below.
	pmu sync.Mutex
	// parked is the wait the task is in, if any.
	parked *parking
	// cancels counts the times the task has been asked to cancel, and
	// timeouts the times a [WaitFor] it runs has timed out.
	cancels, timeouts int
	// mustCancel says a cancel has been asked for that no wait has been ended
	// by yet: it ends the next one.
	mustCancel bool
	// awaiting says the task has let go of the loop in [Task.Await].
	awaiting bool

	// cancel ends the context the task's function runs under, and done is
	// closed when that function has returned. Both are nil for the short-lived
	// task of [Loop.Run].
	cancel context.CancelFunc
	done   chan struct{}
	// fin is set when the function has returned, which wakes the tasks waiting
	// for it in the order they started waiting, as asyncio's done callbacks
	// do.
	fin Event
	// fmu guards finished and callbacks, the completion callbacks of the waits
	// that count tasks ([Wait], [Gather]).
	fmu       sync.Mutex
	finished  bool
	callbacks []func()
}

// running maps a goroutine to the task it runs, so a blocking call deep in code
// that was not handed the task can still find it.
//
//nolint:gochecknoglobals // goroutine-keyed registry; there is no other place to hang it
var running sync.Map

// Current returns the task the calling goroutine runs, or nil when it is not a
// task. It costs about a microsecond, so a task that waits often calls it once
// when it starts and keeps the result.
func Current() *Task {
	if v, ok := running.Load(goid.Current()); ok {
		t, _ := v.(*Task)
		return t
	}
	return nil
}

// Name is the name the task was created with. Names are not unique.
func (t *Task) Name() string {
	if t == nil {
		return ""
	}
	return t.name
}

// Loop returns the loop that runs t, or nil when it runs as a plain goroutine.
func (t *Task) Loop() *Loop {
	if t == nil {
		return nil
	}
	return t.l
}

// Cancel asks the task to stop, and reports false when it has already
// finished. It does not wait; see [Manager.CancelTask].
//
// It is asyncio's task.cancel(), and like it can be sent again. Each call ends
// the wait of this package the task is in, whatever context that wait was
// given, and makes the task ready from this call rather than whenever its
// goroutine notices. A task waiting for other tasks ([Manager.CancelTask],
// [Gather]) passes the cancel on to them and waits on. A task that is in no
// wait gets the cancel in its next one.
//
// The first call also ends the context the task's function runs under, which
// stays ended. That is how the cancel reaches a task blocked in [Task.Await],
// which nothing else can interrupt: a later cancel that finds the task there
// ends its next wait instead.
func (t *Task) Cancel() bool {
	if t == nil || t.cancel == nil || t.isFinished() {
		return false
	}
	t.pmu.Lock()
	t.cancels++
	p := t.parked
	switch {
	case p == nil:
		// The context delivers a first cancel to a task that is off the loop.
		if (t.l != nil && !t.awaiting) || t.cancels > 1 {
			t.mustCancel = true
		}
	case p.forward == nil && !p.shielded:
		t.parked = nil
	}
	t.pmu.Unlock()
	t.cancel()
	if p != nil && !t.deliver(p) {
		// The wait is ending, or cannot take the cancel: it is raised when the
		// task resumes.
		t.setMustCancel()
	}
	return true
}

// deliver gives a cancel of t to p, the wait it is in, and reports false when
// the wait could not take it.
func (t *Task) deliver(p *parking) bool {
	switch {
	case p.forward != nil:
		return p.forward()
	case p.shielded:
		return false
	case p.interrupt != nil:
		close(p.interrupt)
	case p.withdraw():
		p.how = canceled
		t.l.enqueue(t)
	default:
		// The waker got there first.
		return false
	}
	return true
}

// timeOut ends the wait t is in, as a cancel does, for a [WaitFor] that has
// timed out. end ends the context that wait was given. A task that is in no
// wait learns of the timeout from that context alone.
func (t *Task) timeOut(end func()) {
	if t == nil {
		end()
		return
	}
	t.pmu.Lock()
	t.timeouts++
	p := t.parked
	if p != nil && p.forward == nil && !p.shielded {
		t.parked = nil
	}
	t.pmu.Unlock()
	end()
	if p != nil {
		t.deliver(p)
	}
}

// Canceling is how many times the task has been asked to cancel. A caller
// compares two readings to tell whether a cancel arrived in between.
func (t *Task) Canceling() int {
	if t == nil {
		return 0
	}
	t.pmu.Lock()
	defer t.pmu.Unlock()
	return t.cancels
}

func (t *Task) isFinished() bool {
	t.fmu.Lock()
	defer t.fmu.Unlock()
	return t.finished
}

// canceledErr is the error of a wait a cancel ended: ctx's when ctx has ended,
// and otherwise [context.Canceled], since a cancel ends a wait whatever context
// it was given.
func canceledErr(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return context.Canceled
}

// Done is closed when the task's function has returned.
func (t *Task) Done() <-chan struct{} {
	return t.done
}

// Wait blocks until the task has finished or ctx is done, letting the other
// tasks run. It is asyncio's await task: the caller is made ready when the task
// finishes, and a cancel of the caller is passed on to the task, which Wait
// goes on waiting for. It returns an error when ctx ended the wait or the
// caller was canceled during it.
func (t *Task) Wait(ctx context.Context) error {
	cur := Current()
	requested := cur.Canceling()
	how := t.fin.wait(cur, &parking{ctx: ctx, forward: t.Cancel})
	if how != woken || cur.Canceling() > requested {
		return canceledErr(ctx)
	}
	return nil
}

// WaitFor is Wait bounded by timeout: asyncio.wait_for on the task. When the
// timeout elapses the task is canceled, and WaitFor goes on waiting until it
// has finished. It reports whether the task finished before the timeout, and an
// error as Wait does. A timeout of zero or less only reports whether the task
// has finished.
func (t *Task) WaitFor(ctx context.Context, timeout time.Duration) (bool, error) {
	if timeout <= 0 {
		return t.fin.IsSet(), nil
	}
	cur := Current()
	requested := cur.Canceling()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	var timedOut atomic.Bool
	how := t.fin.wait(cur, &parking{ctx: ctx, forward: t.Cancel, timer: timer.C, onTimer: func() {
		timedOut.Store(true)
		t.Cancel()
	}})
	if how != woken || cur.Canceling() > requested {
		return false, canceledErr(ctx)
	}
	return !timedOut.Load(), nil
}

// finish marks the task's function as returned: Done is closed, the tasks
// waiting for it are made ready, and the completion callbacks run. It is called
// on the task's goroutine, while it still holds the loop.
func (t *Task) finish() {
	t.fmu.Lock()
	t.finished = true
	callbacks := t.callbacks
	t.callbacks = nil
	t.fmu.Unlock()
	close(t.done)
	t.fin.Set()
	for _, cb := range callbacks {
		cb()
	}
}

// onFinish registers cb to run when the task finishes, and reports false,
// registering nothing, when it already has.
func (t *Task) onFinish(cb func()) bool {
	t.fmu.Lock()
	defer t.fmu.Unlock()
	if t.finished {
		return false
	}
	t.callbacks = append(t.callbacks, cb)
	return true
}

// start runs fn on a new goroutine as task t, on loop l when there is one. On
// a loop the task takes its place behind the tasks already ready at the moment
// start is called, so tasks started one after the other first run in that
// order.
func start(l *Loop, t *Task, fn func()) {
	if l != nil {
		t.l = l
		t.grant = make(chan struct{}, 1)
		l.enqueue(t)
	}
	go func() {
		if l != nil {
			<-t.grant
			t.holding = true
		}
		gid := goid.Current()
		t.gid.Store(gid)
		running.Store(gid, t)
		defer func() {
			running.Delete(gid)
			if t.holding {
				t.release()
			}
		}()
		fn()
	}()
}

// Await runs fn, which may block, letting the other tasks of the loop run
// meanwhile. It returns once fn has returned and the task holds the loop again.
// It is how a task waits for anything this package has no wait for (a network
// call, a channel, a lock held for long) and how it runs work that takes real
// CPU time without holding its session up.
//
// What fn touches is no longer protected by the loop: it runs alongside the
// session's other tasks, like any goroutine.
//
// The task gets the loop back as a task of asyncio does once its I/O or timer
// completes: the return is observed where the loop's current iteration ends,
// and the task runs a turn after that (see the package documentation).
//
// On a nil task, one with no loop, or one that has already let go, it just
// runs fn.
func (t *Task) Await(fn func()) {
	if t == nil || !t.holding {
		fn()
		return
	}
	t.pmu.Lock()
	t.awaiting = true
	if t.cancels == 1 {
		// The context delivers a first cancel in here.
		t.mustCancel = false
	}
	t.pmu.Unlock()
	t.release()
	defer func() {
		t.acquireReturned()
		t.pmu.Lock()
		t.awaiting = false
		t.pmu.Unlock()
	}()
	fn()
}

// Await is [Task.Await] for the task the calling goroutine runs, for code that
// did not keep its task. It just runs fn on a goroutine that is not a task.
func Await(fn func()) {
	Current().Await(fn)
}

// Yield lets every task that is ready run before the caller carries on. It is
// asyncio.sleep(0): the caller takes its place behind them in the same step as
// it lets go of the loop, so no task made ready after the call runs first.
func (t *Task) Yield() {
	if t == nil || !t.holding {
		return
	}
	t.l.requeue(t)
	<-t.grant
	t.holding = true
}

// Sleep waits for d, until ctx is done or until the caller is canceled, letting
// the other tasks run. It returns an error when the sleep was cut short. A
// sleep of zero lets every task that is ready run and returns.
//
// The end of the sleep is observed where the loop's iteration ends, as asyncio
// fires its due timers.
func Sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		Current().Yield()
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	cur := Current()
	p := &parking{ctx: ctx, timer: timer.C, withdraw: func() bool { return true }}
	var how wake
	if t := cur.usable(); t != nil {
		how = t.park(p)
	} else {
		how = cur.block(p, nil)
	}
	if how == canceled {
		return canceledErr(ctx)
	}
	return nil
}

// WaitFor runs fn on the calling task and reports whether it took longer than
// timeout. It is asyncio.wait_for on a coroutine: when the timeout elapses, the
// wait fn is in is ended the way a cancel of the task would end it, and the
// context fn was given ends. fn returns when it notices, and WaitFor then
// does. A timeout of zero or less runs fn without a bound.
//
// The timeout is observed where the loop's iteration ends, as asyncio fires its
// due timers, and the task is ready again in the turn after.
func WaitFor(ctx context.Context, timeout time.Duration, fn func(ctx context.Context)) (timedOut bool) {
	fnCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	if timeout <= 0 {
		fn(fnCtx)
		return false
	}
	cur := Current()
	var expired, over atomic.Bool
	expire := func() {
		if !over.Load() {
			expired.Store(true)
			cur.timeOut(cancel)
		}
	}
	timer := time.AfterFunc(timeout, func() {
		if l := cur.Loop(); l != nil {
			l.enqueueTimerCallback(expire)
			return
		}
		expire()
	})
	fn(fnCtx)
	over.Store(true)
	timer.Stop()
	return expired.Load()
}

// Gather runs every fn as a task beside the calling one and returns once they
// have all returned, letting the other tasks run meanwhile. On a loop the tasks
// first run in the order they were given.
//
// It is asyncio.gather: the caller is made ready in the turn after the last of
// them finishes, the turn asyncio takes to run gather's completion callback,
// and a cancel of the caller is passed on to those still running, which Gather
// goes on waiting for.
func Gather(ctx context.Context, fns ...func(ctx context.Context)) {
	cur := Current()
	children := make([]*Task, 0, len(fns))
	for _, fn := range fns {
		childCtx, cancel := context.WithCancel(ctx)
		child := &Task{name: "gather", cancel: cancel, done: make(chan struct{})}
		children = append(children, child)
		start(cur.Loop(), child, func() {
			defer child.finish()
			defer cancel()
			fn(childCtx)
		})
	}
	waitAll(cur, children, &parking{forward: func() bool {
		running := false
		for _, child := range children {
			if child.Cancel() {
				running = true
			}
		}
		return running
	}})
}

// Wait waits until every task in ts has finished, timeout has elapsed, ctx is
// done or the caller is canceled, letting the other tasks run, and reports
// whether they all finished.
// A timeout of zero or less waits without a bound. The tasks are not canceled
// when the wait ends without them.
//
// It is asyncio.wait with ALL_COMPLETED. The caller is made ready in the turn
// after the last task finishes, the turn asyncio takes to run wait's
// completion callback, and a timeout is observed where the loop's iteration
// ends, as asyncio fires its due timers. A wait on tasks that have all finished
// already still suspends the caller for those two turns, as asyncio's does; a
// wait on no task at all returns at once.
func Wait(ctx context.Context, timeout time.Duration, ts ...*Task) bool {
	p := &parking{ctx: ctx}
	if timeout > 0 {
		tm := time.NewTimer(timeout)
		defer tm.Stop()
		p.timer = tm.C
	}
	return waitAll(Current(), ts, p)
}

// waitAll is [Wait] for cur, the calling task or nil, as the wait p.
func waitAll(cur *Task, ts []*Task, p *parking) bool {
	if len(ts) == 0 {
		// asyncio.wait refuses an empty set, so its callers never wait on one.
		return true
	}
	w := &allFinished{}
	w.mu.Lock()
	for _, t := range ts {
		if t.onFinish(w.taskFinished) {
			w.left++
		}
	}
	t := cur.usable()
	if w.left == 0 && t == nil {
		w.mu.Unlock()
		return true
	}
	if t != nil {
		w.waiter = t
		if w.left == 0 {
			// Every task has already finished. asyncio still adds a completion
			// callback to each, which runs in the next turn and wakes the
			// waiter in the turn after: the wait is a suspension all the same.
			w.done = true
			t.l.enqueueCallback(t)
		}
		w.mu.Unlock()
		p.withdraw = w.abandon
		return t.park(p) == woken
	}
	w.ch = make(chan struct{})
	w.mu.Unlock()
	return cur.block(p, w.ch) == woken || !w.abandon()
}

// allFinished counts the tasks a [Wait] or [Gather] waits for down to zero.
type allFinished struct {
	mu   sync.Mutex
	left int
	// waiter is the task waiting, or ch is closed for a waiter that is not
	// one.
	waiter *Task
	ch     chan struct{}
	// done is set once the last task has finished, abandoned once the wait
	// ended without them.
	done, abandoned bool
}

// taskFinished counts one task out, and wakes the waiter after the last one.
func (w *allFinished) taskFinished() {
	w.mu.Lock()
	w.left--
	if w.left > 0 || w.abandoned {
		w.mu.Unlock()
		return
	}
	w.done = true
	waiter, ch := w.waiter, w.ch
	w.mu.Unlock()
	switch {
	case waiter != nil:
		waiter.l.enqueueCallback(waiter)
	case ch != nil:
		close(ch)
	}
}

// abandon gives the wait up, and reports false when the last task had already
// finished.
func (w *allFinished) abandon() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.done {
		return false
	}
	w.abandoned = true
	return true
}

// usable returns t when a wait can park it, and nil when the wait has to block
// plainly: there is no task, it has no loop, or it has let go of its loop with
// Await.
func (t *Task) usable() *Task {
	if t == nil || !t.holding {
		return nil
	}
	return t
}
