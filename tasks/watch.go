package tasks

import (
	"bytes"
	"context"
	"log/slog"
	"runtime"
	"strconv"
	"time"
)

// watch reports each task that holds the loop for longer than the stall
// timeout, once.
func (l *Loop) watch() {
	timeout := l.cfg.StallTimeout
	ticker := time.NewTicker(max(timeout/2, time.Millisecond))
	defer ticker.Stop()
	var reported uint64
	for {
		select {
		case <-l.stop:
			return
		case <-ticker.C:
		}
		l.mu.Lock()
		running, grants, since := l.running, l.grants, l.since
		l.mu.Unlock()
		if running == nil || grants == reported {
			continue
		}
		held := time.Since(since)
		if held < timeout {
			continue
		}
		reported = grants
		// The stack is taken only for someone who will read it: collecting it
		// stops every goroutine of the process for a moment.
		detailed := l.cfg.OnStall != nil || slog.Default().Enabled(context.Background(), slog.LevelDebug)
		stall := Stall{Task: running.name, Held: held}
		if detailed {
			stall.Stack = stackOf(running.gid.Load())
		}
		if l.cfg.OnStall != nil {
			l.cfg.OnStall(stall)
			continue
		}
		args := []any{"task", stall.Task, "held", stall.Held}
		if detailed {
			args = append(args, "stack", stall.Stack)
		}
		slog.Warn("a task is holding its session up: it blocks without tasks.Await, "+
			"or computes something that belongs off the loop", args...)
	}
}

// stackOf returns the stack of the goroutine with the given id, or of every
// goroutine when that one cannot be found.
func stackOf(gid uint64) string {
	buf := make([]byte, 1<<16)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, 2*len(buf))
	}
	if gid == 0 {
		return string(buf)
	}
	header := []byte("goroutine " + strconv.FormatUint(gid, 10) + " [")
	for block := range bytes.SplitSeq(buf, []byte("\n\n")) {
		if bytes.HasPrefix(block, header) {
			return string(block)
		}
	}
	return string(buf)
}
