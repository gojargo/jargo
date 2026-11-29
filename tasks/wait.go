package tasks

import (
	"context"
	"sync"
	"time"
)

// Event is a flag tasks wait on: set, cleared, and waited for until set. The
// zero value is a cleared event.
//
// Setting it makes every waiting task ready, in the order they started
// waiting. It also works with no loop, and for goroutines that are not tasks,
// which simply block.
type Event struct {
	mu  sync.Mutex
	set bool
	// ch is closed when the event is set, for the waiters that block plainly.
	// It is made when the first of them arrives.
	ch chan struct{}
	// waiters are the tasks parked on the event, oldest first.
	waiters []*Task
}

// IsSet reports whether the event is set.
func (e *Event) IsSet() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.set
}

// Set releases every waiter and lets a later wait pass straight through.
func (e *Event) Set() {
	e.mu.Lock()
	if e.set {
		e.mu.Unlock()
		return
	}
	e.set = true
	if e.ch != nil {
		close(e.ch)
	}
	waiters := e.waiters
	e.waiters = nil
	e.mu.Unlock()
	for _, t := range waiters {
		t.l.enqueue(t)
	}
}

// Clear makes a later wait block again.
func (e *Event) Clear() {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.set {
		e.set = false
		e.ch = nil
	}
}

// Wait blocks until the event is set or ctx is done, and reports whether it
// was set. t is the calling task, or nil when the caller is not one; a caller
// that did not keep its task passes [Current].
func (e *Event) Wait(ctx context.Context, t *Task) bool {
	e.mu.Lock()
	if e.set {
		e.mu.Unlock()
		return true
	}
	if t = t.usable(); t != nil {
		e.waiters = append(e.waiters, t)
		e.mu.Unlock()
		return t.park(ctx, func() bool { return e.withdraw(t) })
	}
	if e.ch == nil {
		e.ch = make(chan struct{})
	}
	ch := e.ch
	e.mu.Unlock()
	select {
	case <-ch:
		return true
	case <-ctx.Done():
		return false
	}
}

// withdraw takes t off the waiters and reports whether it was still there.
func (e *Event) withdraw(t *Task) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	for i, w := range e.waiters {
		if w == t {
			e.waiters = append(e.waiters[:i], e.waiters[i+1:]...)
			return true
		}
	}
	return false
}

// WaitFor is [Event.Wait] with a timeout. It reports whether the event was
// set; when it was not, err tells a timeout (nil) from ctx ending the wait
// (the context's error).
func (e *Event) WaitFor(ctx context.Context, t *Task, timeout time.Duration) (set bool, err error) {
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if e.Wait(waitCtx, t) {
		return true, nil
	}
	return false, ctx.Err()
}
