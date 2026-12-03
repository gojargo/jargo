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
	// ready are the tasks waiting for the loop, oldest first, from head on.
	ready []*Task
	head  int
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
	l.ready = append(l.ready, t)
	l.mu.Unlock()
}

// acquire waits for the loop behind the tasks already ready.
func (t *Task) acquire() {
	t.l.enqueue(t)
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
	var next *Task
	if l.head < len(l.ready) {
		next = l.ready[l.head]
		l.ready[l.head] = nil
		l.head++
		if l.head == len(l.ready) {
			l.ready, l.head = l.ready[:0], 0
		}
	}
	l.running = next
	l.noteGrant()
	l.mu.Unlock()
	if next != nil {
		next.grant <- struct{}{}
	}
}

// park lets go of the loop until another task makes t ready, or ctx is done.
// It reports whether t was made ready; either way t holds the loop again when
// it returns.
//
// The caller has registered t wherever its waker will find it, while still
// holding the loop, so a wake cannot be missed. withdraw takes that
// registration back and reports whether it was still there: false means the
// waker got to it first and t is on its way to being handed the loop.
func (t *Task) park(ctx context.Context, withdraw func() bool) bool {
	t.release()
	select {
	case <-t.grant:
		t.holding = true
		return true
	case <-ctx.Done():
		if withdraw() {
			t.acquire()
			return false
		}
		<-t.grant
		t.holding = true
		return true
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
