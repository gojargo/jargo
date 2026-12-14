package tasks

import (
	"context"
	"sync"
)

// Mutex is a mutual exclusion lock a task may hold across a wait: asyncio's
// Lock. A task that has to wait for it lets the other tasks of its session run
// meanwhile, where waiting for a [sync.Mutex] would hold the session up, and
// deadlock it when the holder is a task of the same session waiting to run
// again.
//
// It is fair, as asyncio's is. Waiters take the lock in the order they asked
// for it, and unlocking hands it to the first of them: that task is made ready
// at once, and no other caller can take the lock before it has run, the one
// that just unlocked it included.
//
// Use it only for a lock held across something that waits. State touched
// between two waits needs no lock among the tasks of one session, and a
// [sync.Mutex] held briefly is right for state shared with other goroutines.
// It also works for goroutines that are not tasks, which simply block. The zero
// value is unlocked.
type Mutex struct {
	mu     sync.Mutex
	locked bool
	// waiters are those waiting for the lock, oldest first.
	waiters []*lockWaiter
}

// lockWaiter is one caller waiting for a [Mutex].
type lockWaiter struct {
	// t is the waiting task, or ch is closed for a waiter that is not one.
	t  *Task
	ch chan struct{}
	// woken is set once the lock has been handed to this waiter.
	woken bool
}

// Lock locks m, letting the other tasks run while it waits. It has no way to
// report a cancel of the calling task, so it does not take one: the cancel
// ends the task's next wait instead.
func (m *Mutex) Lock() {
	_ = m.acquire(&parking{shielded: true})
}

// Acquire locks m, letting the other tasks run while it waits, unless ctx ends
// or the calling task is canceled first: then it returns an error and m is not
// locked. It is asyncio's Lock.acquire, canceled with its task: a waiter given
// up on leaves the queue, and one the lock had already been handed to passes it
// on to the next.
func (m *Mutex) Acquire(ctx context.Context) error {
	if m.acquire(&parking{ctx: ctx}) {
		return nil
	}
	return canceledErr(ctx)
}

// acquire is Acquire as the wait p, and reports whether m was locked.
func (m *Mutex) acquire(p *parking) bool {
	m.mu.Lock()
	if !m.locked && len(m.waiters) == 0 {
		m.locked = true
		m.mu.Unlock()
		return true
	}
	cur := Current()
	w := &lockWaiter{t: cur.usable()}
	if w.t == nil {
		w.ch = make(chan struct{})
	}
	m.waiters = append(m.waiters, w)
	m.mu.Unlock()

	var how wake
	if w.t != nil {
		p.withdraw = func() bool { return m.withdraw(w) }
		how = w.t.park(p)
	} else if how = cur.block(p, w.ch); how == canceled {
		m.withdraw(w)
	}

	m.mu.Lock()
	m.remove(w)
	if how != canceled {
		m.locked = true
		m.mu.Unlock()
		return true
	}
	// Given up on, woken or not: the lock is passed on if it is free.
	var next *lockWaiter
	if !m.locked {
		next = m.firstLocked()
	}
	m.mu.Unlock()
	next.wake()
	return false
}

// withdraw takes w off the queue unless the lock has been handed to it, and
// reports whether it did.
func (m *Mutex) withdraw(w *lockWaiter) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if w.woken {
		return false
	}
	m.remove(w)
	return true
}

// remove takes w off the queue if it is still on it. The caller holds m.mu.
func (m *Mutex) remove(w *lockWaiter) {
	for i, x := range m.waiters {
		if x == w {
			m.waiters = append(m.waiters[:i], m.waiters[i+1:]...)
			return
		}
	}
}

// firstLocked hands the lock to the waiter at the head of the queue, unless it
// already has been, and returns it to be woken. The caller holds m.mu.
func (m *Mutex) firstLocked() *lockWaiter {
	if len(m.waiters) == 0 || m.waiters[0].woken {
		return nil
	}
	w := m.waiters[0]
	w.woken = true
	return w
}

// wake makes w ready: its task, or its goroutine when it is not one.
func (w *lockWaiter) wake() {
	switch {
	case w == nil:
	case w.t != nil:
		w.t.l.enqueue(w.t)
	default:
		close(w.ch)
	}
}

// Unlock unlocks m and hands it to the task that has waited longest, if any.
// Unlocking a mutex that is not locked panics, as it does for a [sync.Mutex].
func (m *Mutex) Unlock() {
	m.mu.Lock()
	if !m.locked {
		m.mu.Unlock()
		//nolint:forbidigo // the caller's broken invariant, as sync.Mutex treats it
		panic("tasks: unlock of unlocked mutex")
	}
	m.locked = false
	next := m.firstLocked()
	m.mu.Unlock()
	next.wake()
}

// TryLock locks m if it is free and no one waits for it, and reports whether it
// did.
func (m *Mutex) TryLock() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.locked || len(m.waiters) > 0 {
		return false
	}
	m.locked = true
	return true
}
