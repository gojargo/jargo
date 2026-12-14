package tasks

import "slices"

// Wants reports whether t waits for the loop: ready, or returned from an
// [Await] the loop has not observed yet.
func (l *Loop) Wants(t *Task) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, r := range l.ready[l.head:] {
		if r.t == t {
			return true
		}
	}
	return slices.ContainsFunc(l.returned, func(r turn) bool { return r.t == t })
}
