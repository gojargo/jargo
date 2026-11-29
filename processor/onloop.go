package processor

import (
	"log/slog"
	"runtime"
	"runtime/debug"
	"sync"

	"github.com/gojargo/jargo/tasks"
)

// offLoop remembers the call sites already reported, so each is reported once.
//
//nolint:gochecknoglobals // a debug-mode diagnostic; it has no owner to hang from
var offLoop sync.Map

// checkOnLoop reports a frame queued at this processor by a goroutine that is
// not a task of the session's loop: a timer callback or a plain goroutine doing
// what should be done from a task. Each call site is reported once. It does
// nothing unless debug mode is on (see [tasks.Debug]).
func (b *Base) checkOnLoop() {
	if !tasks.Debug() {
		return
	}
	loop := b.EventLoop()
	if loop == nil || loop.Running() {
		return
	}
	var pcs [24]uintptr
	n := runtime.Callers(2, pcs[:])
	if _, seen := offLoop.LoadOrStore(pcs, struct{}{}); seen || n == 0 {
		return
	}
	slog.Warn("frame queued from outside the session's loop",
		"processor", b.name, "stack", string(debug.Stack()))
}
