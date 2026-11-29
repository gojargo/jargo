// Package goid recognizes the calling goroutine, for the few places that must
// tell whether they are being called from a goroutine they started: something
// that waits for that goroutine to end would otherwise wait for itself.
package goid

import "github.com/petermattis/goid"

// Current returns the runtime's number for the calling goroutine. It is only
// used to recognize a goroutine, never to address one. It costs a few
// nanoseconds, so it can be asked for on the frame path.
func Current() uint64 {
	id := goid.Get()
	if id < 0 {
		return 0
	}
	return uint64(id)
}
