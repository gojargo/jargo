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

	// cancel ends the context the task's function runs under, and done is
	// closed when that function has returned. Both are nil for the short-lived
	// task of [Loop.Run].
	cancel context.CancelFunc
	done   chan struct{}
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

// Cancel asks the task to stop by ending the context its function runs under.
// It does not wait; see [Manager.CancelTask].
func (t *Task) Cancel() {
	if t != nil && t.cancel != nil {
		t.cancel()
	}
}

// Done is closed when the task's function has returned.
func (t *Task) Done() <-chan struct{} {
	return t.done
}

// Wait blocks until the task has finished or ctx is done, letting the other
// tasks run. It returns ctx's error when ctx ended the wait.
func (t *Task) Wait(ctx context.Context) error {
	var err error
	Await(func() {
		select {
		case <-t.done:
		case <-ctx.Done():
			err = ctx.Err()
		}
	})
	return err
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
	t.release()
	defer t.acquireReturned()
	fn()
}

// Await is [Task.Await] for the task the calling goroutine runs, for code that
// did not keep its task. It just runs fn on a goroutine that is not a task.
func Await(fn func()) {
	Current().Await(fn)
}

// Yield lets every task that is ready run before the caller carries on.
func (t *Task) Yield() {
	if t == nil || !t.holding {
		return
	}
	t.release()
	t.acquire()
}

// Sleep waits for d or until ctx is done, letting the other tasks run. It
// returns ctx's error when ctx ended the wait. A sleep of zero lets every task
// that is ready run and returns.
func Sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		Current().Yield()
		return ctx.Err()
	}
	var err error
	Await(func() {
		timer := time.NewTimer(d)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			err = ctx.Err()
		}
	})
	return err
}

// Gather runs every fn as a task beside the calling one and returns once they
// have all returned, letting the other tasks run meanwhile. On a loop the tasks
// first run in the order they were given.
func Gather(ctx context.Context, fns ...func(ctx context.Context)) {
	cur := Current()
	var wg sync.WaitGroup
	for _, fn := range fns {
		wg.Add(1)
		start(cur.Loop(), &Task{name: "gather"}, func() {
			defer wg.Done()
			fn(ctx)
		})
	}
	cur.Await(wg.Wait)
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
