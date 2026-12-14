// Package tasks runs the goroutines of one session as tasks: started, named,
// canceled and waited for through a [Manager], and run one at a time by a
// [Loop].
//
// A pipeline is many goroutines: two per processor, plus whatever the
// processors start. Left to the Go scheduler they run in parallel and are
// preempted anywhere, so two of them can interleave between any two statements.
// A [Loop] takes that freedom away for the goroutines it runs. Exactly one of
// its tasks runs at any moment, and it keeps running until it blocks: on a
// queue, an [Event], a timer, the network. What a task does between two such
// points therefore happens as one step that no other task of the session can
// observe half done, and tasks made ready are run in the order they were made
// ready.
//
// The loop runs in iterations, as asyncio's does: each runs the tasks that were
// ready when it began, and a task they make ready runs in the next one. A
// blocking call that returns ([Await], and the waits built on it) is observed
// only where one iteration ends and the next begins, the point at which asyncio
// polls for I/O and fires its due timers, and it then makes its task ready in
// one more turn, the turn asyncio's I/O or timer callback takes to wake the
// task. A task woken by another task of the session therefore keeps its place
// ahead of one whose network read or timer happened to return first.
//
// Sessions stay independent: each has its own loop, and loops run in parallel
// on every core. Work that should not hold a session up (inference, encoding,
// anything that takes real CPU time) is run with [Await], which lets the other
// tasks of the session run meanwhile.
//
// # Writing a task
//
// A goroutine becomes a task by being started with [Manager.CreateTask]. From
// then on it holds the loop whenever it runs, and the one rule is that it must
// not block while holding it. Everything that can block goes through this
// package: wait on an [Event] or a [Queue] with the task, and wrap any other
// blocking call in [Await]:
//
//	var resp *http.Response
//	tasks.Await(func() { resp, err = client.Do(req) })
//
// A task that blocks without letting go stalls its session, because no other
// task can run until it returns. [Config.StallTimeout] reports that with the
// stack of the task at fault. Never wait for the loop, or block through this
// package, while holding a mutex another task takes: the task that holds the
// loop would wait for the mutex, and the mutex's holder for the loop.
//
// A [Manager] built without a loop starts its tasks as plain goroutines, and
// every wait here then blocks plainly. Code written against this package runs
// unchanged with or without a loop.
//
// # Experimental
//
// This package is experimental and may change in a minor release.
package tasks

import (
	"context"
	"sync"
	"time"

	"github.com/gojargo/jargo/internal/goid"
)

// Config configures a [Loop].
type Config struct {
	// StallTimeout is how long one task may hold the loop before it is reported
	// as a stall. Zero uses [DefaultStallTimeout]; a negative value disables
	// the check. A task that holds the loop this long
	// is either blocking without [Await] or computing something that belongs
	// off the loop.
	StallTimeout time.Duration
	// OnStall is called once for each stall, from a goroutine of the loop's
	// own. Nil logs a warning.
	OnStall func(Stall)
}

// Stall describes a task that held the loop for longer than
// [Config.StallTimeout].
type Stall struct {
	// Task is the name of the task that holds the loop.
	Task string
	// Held is how long the task had held the loop when the stall was noticed.
	Held time.Duration
	// Stack is the stack of the task's goroutine at that moment, which shows
	// what it is blocked on. It is collected for an OnStall callback, and for
	// the log when the default logger logs at debug level.
	Stack string
}

// Loop runs its tasks one at a time, in the order they become ready. See the
// package documentation.
type Loop struct {
	cfg Config

	mu sync.Mutex
	// running is the task that holds the loop, or nil when it is free.
	running *Task
	// ready are the turns waiting for the loop, oldest first, from head on.
	ready []turn
	head  int
	// left is how many of the ready turns the current iteration still runs:
	// those that were ready when it began.
	left int
	// returned are the tasks whose [Await] has returned, in the order they
	// returned, waiting for the end of the iteration to be observed.
	returned []*Task
	// grants counts how many times the loop has changed hands, and since is
	// when it last did. The watchdog tells one stall from the next by them.
	grants uint64
	since  time.Time
	// watching is set once the watchdog has started, which it does when a task
	// first takes the loop.
	watching bool

	stopOnce sync.Once
	stop     chan struct{}
}

// turn is one turn of the loop: a task's, or one that makes a task ready
// rather than running it. That is the turn in which asyncio observes a wait
// that returned and runs its callback, or runs the completion callback of
// gather and wait, which wakes the waiting task in turn.
type turn struct {
	t *Task
	// observe marks the turn that makes t ready rather than running it.
	observe bool
}

// DefaultStallTimeout is how long a task may hold a loop before it is reported,
// for a loop given no timeout of its own.
const DefaultStallTimeout = 100 * time.Millisecond

// New returns a loop. Call [Loop.Close] when the session is over.
//
// The stall watchdog starts when a task first takes the loop, so a loop no task
// ever uses runs nothing in the background.
func New(cfg Config) *Loop {
	if cfg.StallTimeout == 0 {
		cfg.StallTimeout = DefaultStallTimeout
	}
	l := &Loop{cfg: cfg}
	if cfg.StallTimeout > 0 {
		l.stop = make(chan struct{})
	}
	return l
}

// Close stops the loop's watchdog. The tasks are not affected: they end when
// their functions return.
func (l *Loop) Close() {
	if l == nil || l.stop == nil {
		return
	}
	l.stopOnce.Do(func() { close(l.stop) })
}

// Running reports whether the calling goroutine is a task of this loop that
// holds it right now. It is false on a nil loop. It costs about a microsecond
// and is meant for checks, not for the frame path.
func (l *Loop) Running() bool {
	if l == nil {
		return false
	}
	cur := Current()
	return cur != nil && cur.l == l && cur.holding
}

// Run runs fn holding the loop and returns when it has. It is how a goroutine
// that is not a task (a test, an application calling in) does something as one
// step among the session's tasks.
//
// Called from a task of this loop it just runs fn. Called from a task of
// another loop it lets go of that loop for as long as it waits and runs, so two
// sessions calling into each other cannot deadlock.
func (l *Loop) Run(fn func()) {
	if l == nil {
		fn()
		return
	}
	cur := Current()
	switch {
	case cur != nil && cur.l == l && cur.holding:
		fn()
	case cur != nil && cur.l == l:
		cur.acquire()
		defer cur.release()
		fn()
	case cur != nil && cur.holding:
		cur.release()
		defer cur.acquire()
		l.doOutside(fn, cur)
	default:
		l.doOutside(fn, cur)
	}
}

// doOutside runs fn as a short-lived task of l on the calling goroutine. prev
// is the task that goroutine runs for another loop, if any, put back
// afterwards.
func (l *Loop) doOutside(fn func(), prev *Task) {
	t := &Task{name: "run", l: l, grant: make(chan struct{}, 1)}
	gid := goid.Current()
	t.gid.Store(gid)
	t.acquire()
	running.Store(gid, t)
	defer func() {
		if prev != nil {
			running.Store(gid, prev)
		} else {
			running.Delete(gid)
		}
		if t.holding {
			t.release()
		}
	}()
	fn()
}

// enqueue makes t ready: it is handed the loop now if the loop is free, and
// otherwise once every task made ready before it has had its turn.
func (l *Loop) enqueue(t *Task) {
	l.mu.Lock()
	if l.running == nil {
		l.running = t
		l.noteGrant()
		l.mu.Unlock()
		t.grant <- struct{}{}
		return
	}
	l.ready = append(l.ready, turn{t: t})
	l.mu.Unlock()
}

// enqueueReturned makes t, whose [Await] has returned, ready the way asyncio
// makes a task whose I/O completed ready: observed where the current iteration
// ends, then made ready in a turn of its own. A free loop observes it at once.
func (l *Loop) enqueueReturned(t *Task) {
	l.mu.Lock()
	if l.running == nil {
		l.running = t
		l.noteGrant()
		l.mu.Unlock()
		t.grant <- struct{}{}
		return
	}
	l.returned = append(l.returned, t)
	l.mu.Unlock()
}

// enqueueCallback makes t ready one turn later than [Loop.enqueue] would: after
// the turn asyncio takes to run the completion callback of gather or wait,
// which is what wakes the task waiting on them. A free loop is handed to t at
// once.
func (l *Loop) enqueueCallback(t *Task) {
	l.mu.Lock()
	if l.running == nil {
		l.running = t
		l.noteGrant()
		l.mu.Unlock()
		t.grant <- struct{}{}
		return
	}
	l.ready = append(l.ready, turn{t: t, observe: true})
	l.mu.Unlock()
}

// nextLocked takes the task the loop goes to next, or nil when there is none.
// The caller holds l.mu.
func (l *Loop) nextLocked() *Task {
	for {
		if l.left == 0 {
			// The iteration is over: the next one begins with what returned
			// during it, behind the turns already ready.
			for _, t := range l.returned {
				l.ready = append(l.ready, turn{t: t, observe: true})
			}
			clear(l.returned)
			l.returned = l.returned[:0]
			l.left = len(l.ready) - l.head
			if l.left == 0 {
				return nil
			}
		}
		next := l.ready[l.head]
		l.ready[l.head] = turn{}
		l.head++
		l.left--
		if l.head == len(l.ready) {
			l.ready, l.head = l.ready[:0], 0
		}
		if !next.observe {
			return next.t
		}
		l.ready = append(l.ready, turn{t: next.t})
	}
}

// requeue makes t, which holds the loop, ready behind the tasks already ready
// and hands the loop to the next of them, in one step.
func (l *Loop) requeue(t *Task) {
	l.mu.Lock()
	if l.running != t {
		l.mu.Unlock()
		//nolint:forbidigo // a broken invariant of the loop itself; carrying on would run two tasks at once
		panic("tasks: loop yielded by a task that does not hold it")
	}
	t.holding = false
	l.ready = append(l.ready, turn{t: t})
	next := l.nextLocked()
	l.running = next
	l.noteGrant()
	l.mu.Unlock()
	next.grant <- struct{}{}
}

// acquire waits for the loop behind the tasks already ready.
func (t *Task) acquire() {
	t.l.enqueue(t)
	<-t.grant
	t.holding = true
}

// acquireReturned is acquire for a task whose [Await] has returned.
func (t *Task) acquireReturned() {
	t.l.enqueueReturned(t)
	<-t.grant
	t.holding = true
}

// release hands the loop to the task that has been ready longest, or frees it.
func (t *Task) release() {
	l := t.l
	l.mu.Lock()
	if l.running != t {
		l.mu.Unlock()
		//nolint:forbidigo // a broken invariant of the loop itself; carrying on would run two tasks at once
		panic("tasks: loop released by a task that does not hold it")
	}
	t.holding = false
	next := l.nextLocked()
	l.running = next
	l.noteGrant()
	l.mu.Unlock()
	if next != nil {
		next.grant <- struct{}{}
	}
}

// wake is what ended a task's wait.
type wake int

const (
	// woken: the task or goroutine the wait was for made the task ready.
	woken wake = iota
	// canceled: the wait's context ended.
	canceled
	// timedOut: the wait's timer fired.
	timedOut
)

// parking is the wait a task is parked in, for whoever ends it: the waker, the
// task's own cancellation, its context or its timer. The first to take it off
// the task ends the wait and says how.
type parking struct {
	ctx      context.Context
	withdraw func() bool
	how      wake
}

// park lets go of the loop until another task makes t ready, ctx is done or
// timer fires, and reports which ended the wait. Either way t holds the loop
// again when it returns. A nil timer never fires.
//
// The caller has registered t wherever its waker will find it, while still
// holding the loop, so a wake cannot be missed. withdraw takes that
// registration back and reports whether it was still there: false means the
// waker got to it first and t is on its way to being handed the loop.
//
// The three ways out make t ready the way asyncio would. A waker makes it ready
// at once, as the callback of the future it set does. A fired timer is
// observed where the iteration ends, as asyncio's due timers are. A context
// ended by [Task.Cancel] makes it ready at once, from the canceling call, as
// task.cancel() does; one that ends any other way is noticed when it ends.
func (t *Task) park(ctx context.Context, timer <-chan time.Time, withdraw func() bool) wake {
	p := &parking{ctx: ctx, withdraw: withdraw}
	t.pmu.Lock()
	t.parked = p
	t.pmu.Unlock()
	t.release()
	select {
	case <-t.grant:
	case <-ctx.Done():
		if t.unpark(p) && withdraw() {
			p.how = canceled
			t.l.enqueue(t)
		}
		<-t.grant
	case <-timer:
		if t.unpark(p) && withdraw() {
			p.how = timedOut
			t.l.enqueueReturned(t)
		}
		<-t.grant
	}
	t.unpark(p)
	t.holding = true
	if p.how != canceled && ctx.Err() != nil {
		// Woken, or timed out, but canceled before it resumed: asyncio raises
		// the cancellation when the task resumes, whatever woke it.
		p.how = canceled
	}
	return p.how
}

// unpark takes p off t and reports whether it was still there: whoever takes
// it ends the wait.
func (t *Task) unpark(p *parking) bool {
	t.pmu.Lock()
	defer t.pmu.Unlock()
	if t.parked != p {
		return false
	}
	t.parked = nil
	return true
}

// wakeCanceled makes t ready now if it is parked in a wait its cancellation has
// just ended.
func (t *Task) wakeCanceled() {
	t.pmu.Lock()
	p := t.parked
	t.pmu.Unlock()
	if p == nil || p.ctx.Err() == nil {
		return
	}
	if t.unpark(p) && p.withdraw() {
		p.how = canceled
		t.l.enqueue(t)
	}
}

// noteGrant records that the loop changed hands. The caller holds l.mu.
func (l *Loop) noteGrant() {
	l.grants++
	if l.cfg.StallTimeout > 0 {
		l.since = time.Now()
		if !l.watching {
			l.watching = true
			go l.watch()
		}
	}
}
