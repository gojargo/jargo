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
	"sync/atomic"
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
	// returned are the tasks whose [Await] has returned and the timer
	// callbacks that have come due, in the order they did, waiting for the end
	// of the iteration to be observed.
	returned []turn
	// callback stands for the loop itself as the holder while it runs a timer
	// callback.
	callback *Task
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

// turn is one turn of the loop: a task's, one that makes a task ready rather
// than running it, or a timer callback. The second is the turn in which asyncio
// observes a wait that returned and runs its callback, or runs the completion
// callback of gather and wait, which wakes the waiting task in turn.
type turn struct {
	t *Task
	// observe marks the turn that makes t ready rather than running it.
	observe bool
	// fn is the callback of a due timer, run by the loop itself.
	fn func()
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
	l := &Loop{cfg: cfg, callback: &Task{name: "timer callback"}}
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
	l.returned = append(l.returned, turn{t: t, observe: true})
	l.mu.Unlock()
}

// enqueueTimerCallback has the loop run fn where the current iteration ends,
// as asyncio runs the callback of a timer that has come due. fn runs with the
// loop held by no task, so what it makes ready runs after it. A free loop runs
// it at once.
func (l *Loop) enqueueTimerCallback(fn func()) {
	l.mu.Lock()
	if l.running != nil {
		l.returned = append(l.returned, turn{fn: fn})
		l.mu.Unlock()
		return
	}
	l.running = l.callback
	l.mu.Unlock()
	fn()
	l.mu.Lock()
	next := l.nextLocked()
	l.running = next
	l.noteGrant()
	l.mu.Unlock()
	if next != nil {
		next.grant <- struct{}{}
	}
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
// The caller holds l.mu, which is let go of while a timer callback runs.
func (l *Loop) nextLocked() *Task {
	for {
		if l.left == 0 {
			// The iteration is over: the next one begins with what returned
			// during it, behind the turns already ready.
			l.ready = append(l.ready, l.returned...)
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
		switch {
		case next.fn != nil:
			l.running = l.callback
			l.mu.Unlock()
			next.fn()
			l.mu.Lock()
		case next.observe:
			l.ready = append(l.ready, turn{t: next.t})
		default:
			return next.t
		}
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

// parking is the wait a task is parked in, for whoever ends it: the waker, a
// cancel of the task, the wait's context or its timer. The first to take it off
// the task ends the wait and says how.
type parking struct {
	// ctx ends the wait when it is done. Nil leaves that to the others.
	ctx context.Context
	// timer ends the wait when it fires. Nil never does.
	timer <-chan time.Time
	// withdraw takes back the registration the waker would find, and reports
	// whether it was still there: false means the waker got to it first and
	// the task is on its way to being handed the loop.
	withdraw func() bool
	// forward is set by a wait for other tasks that a cancel passes on to them
	// instead of ending the wait, as asyncio's await task and gather do. It
	// cancels those tasks and reports whether any was still running: the wait
	// then goes on until they have finished.
	forward func() bool
	// onTimer is run by the loop when timer fires, in place of ending the
	// wait, which goes on.
	onTimer func()
	// shielded keeps a cancel from ending the wait, for a wait that has no way
	// to report one. The cancel stays for the task's next wait.
	shielded bool

	// signals is how many cancels and timeouts the task had been sent when
	// the wait began.
	signals int
	// interrupt is closed by the cancel that ends the wait of a task that
	// blocks plainly.
	interrupt chan struct{}
	// over is set once the wait has ended, for a timer callback that comes
	// after it.
	over atomic.Bool
	how  wake
}

// begin registers p as the wait t is about to enter and reports whether a
// cancel the task had not been given yet ends it before it starts, as asyncio
// cancels the future a task with a pending cancel starts to wait on.
func (t *Task) begin(p *parking) (canceledNow bool) {
	t.pmu.Lock()
	p.signals = t.cancels + t.timeouts
	pending := t.mustCancel && !p.shielded
	if pending {
		t.mustCancel = false
	}
	if !pending || p.forward != nil {
		t.parked = p
	}
	t.pmu.Unlock()
	switch {
	case !pending:
		return false
	case p.forward == nil:
		return true
	case !p.forward():
		// The tasks waited for have all finished, so the wait is about to end:
		// the cancel is raised when it does.
		t.setMustCancel()
	}
	return false
}

// end takes p off t once its wait is over and reports whether a cancel that
// arrived too late to end the wait is raised now, as asyncio raises it when
// the task resumes.
func (t *Task) end(p *parking) (canceledNow bool) {
	t.pmu.Lock()
	if t.parked == p {
		t.parked = nil
	}
	pending := t.mustCancel && !p.shielded
	if pending {
		t.mustCancel = false
	}
	t.pmu.Unlock()
	p.over.Store(true)
	return pending
}

// passedOn reports whether p's context ended because t was canceled, or timed
// out, during the wait: the wait passes that on to the tasks it is for rather
// than ending.
func (t *Task) passedOn(p *parking) bool {
	if p.forward == nil {
		return false
	}
	t.pmu.Lock()
	defer t.pmu.Unlock()
	return t.cancels+t.timeouts > p.signals
}

func (t *Task) setMustCancel() {
	t.pmu.Lock()
	t.mustCancel = true
	t.pmu.Unlock()
}

// timerCallback is p's onTimer for the loop to run, unless the wait is over by
// then.
func (p *parking) timerCallback() func() {
	return func() {
		if !p.over.Load() {
			p.onTimer()
		}
	}
}

// park lets go of the loop until another task makes t ready or p's context,
// timer or a cancel of t ends the wait, and reports which did. Either way t
// holds the loop again when it returns.
//
// The caller has registered t wherever its waker will find it, while still
// holding the loop, so a wake cannot be missed.
//
// The ways out make t ready the way asyncio would. A waker makes it ready at
// once, as the callback of the future it set does. A fired timer is observed
// where the iteration ends, as asyncio's due timers are. [Task.Cancel] makes
// it ready at once, from the canceling call, as task.cancel() does, whatever
// context the wait was given; a context that ends any other way is noticed
// when it ends.
func (t *Task) park(p *parking) wake {
	if t.begin(p) {
		// The task still gives the loop up for a turn, as one whose wait
		// asyncio cancels as it starts does.
		if p.withdraw() {
			t.l.requeue(t)
		} else {
			t.release()
		}
		<-t.grant
		t.holding = true
		t.end(p)
		return canceled
	}
	t.release()
	t.awaitGrant(p)
	t.holding = true
	if t.end(p) || (p.ctx != nil && p.ctx.Err() != nil && !t.passedOn(p)) {
		// Woken, or timed out, but canceled before it resumed: asyncio raises
		// the cancellation when the task resumes, whatever woke it.
		p.how = canceled
	}
	return p.how
}

// awaitGrant waits for the loop to be handed back to t, parked in p, making t
// ready itself when p's context or timer ends the wait.
func (t *Task) awaitGrant(p *parking) {
	var done <-chan struct{}
	if p.ctx != nil {
		done = p.ctx.Done()
	}
	timer := p.timer
	for granted := false; !granted; {
		select {
		case <-t.grant:
			granted = true
		case <-done:
			done = nil
			if !t.passedOn(p) && t.unpark(p) && p.withdraw() {
				p.how = canceled
				t.l.enqueue(t)
			}
		case <-timer:
			timer = nil
			if p.onTimer != nil {
				t.l.enqueueTimerCallback(p.timerCallback())
			} else if t.unpark(p) && p.withdraw() {
				p.how = timedOut
				t.l.enqueueReturned(t)
			}
		}
	}
}

// block is park for a caller that holds no loop: it blocks plainly until ch is
// closed or p's context, timer or a cancel of t ends the wait. t is nil for a
// caller that is not a task. The caller takes its registration back itself.
func (t *Task) block(p *parking, ch <-chan struct{}) wake {
	cancelable := t != nil && t.cancel != nil
	if cancelable {
		p.interrupt = make(chan struct{})
		if t.begin(p) {
			t.end(p)
			return canceled
		}
	}
	var done <-chan struct{}
	if p.ctx != nil {
		done = p.ctx.Done()
	}
	timer := p.timer
	how, waiting := woken, true
	for waiting {
		select {
		case <-ch:
		case <-done:
			if cancelable && t.passedOn(p) {
				done = nil
				continue
			}
			how = canceled
		case <-p.interrupt:
			how = canceled
		case <-timer:
			if p.onTimer != nil {
				timer = nil
				p.onTimer()
				continue
			}
			how = timedOut
		}
		waiting = false
	}
	if cancelable && t.end(p) {
		how = canceled
	}
	return how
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
