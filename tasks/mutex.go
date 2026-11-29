package tasks

import "sync"

// Mutex is a mutual exclusion lock a task may hold across a wait. A task that
// has to wait for it lets the other tasks of its session run meanwhile, where
// waiting for a [sync.Mutex] would hold the session up, and deadlock it when
// the holder is a task of the same session waiting to run again.
//
// Use it only for a lock held across something that waits. State touched
// between two waits needs no lock among the tasks of one session, and a
// [sync.Mutex] held briefly is right for state shared with other goroutines.
// The zero value is unlocked.
type Mutex struct {
	mu sync.Mutex
}

// Lock locks m, waiting for it off the loop if it is held.
func (m *Mutex) Lock() {
	if m.mu.TryLock() {
		return
	}
	Await(m.mu.Lock)
}

// Unlock unlocks m.
func (m *Mutex) Unlock() {
	m.mu.Unlock()
}

// TryLock locks m if it is free and reports whether it did.
func (m *Mutex) TryLock() bool {
	return m.mu.TryLock()
}
