package transport

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/tasks"
)

// frameQueue holds the frames a sender has yet to pace out. It is a queue rather
// than a channel because an interruption has to drop what will no longer be
// played while keeping the frames that must still be delivered, and a channel
// cannot express that: it can only be drained wholesale.
//
// Whether a frame is uninterruptible is read from its flag at the moment it is
// asked, since the flag can change after the frame was queued.
type frameQueue struct {
	mu    sync.Mutex
	items []frames.Frame
	// ready is set while there may be a frame to take.
	ready tasks.Event
}

func newFrameQueue() *frameQueue {
	return &frameQueue{}
}

// push adds a frame to the back of the queue and wakes a waiting reader. It
// never blocks.
func (q *frameQueue) push(f frames.Frame) {
	q.mu.Lock()
	q.items = append(q.items, f)
	q.mu.Unlock()
	q.ready.Set()
}

// get takes the frame at the front, waiting up to timeout for one. It reports
// false when there was none in time, and then a nil error for the timeout and
// ctx's error when ctx ended the wait. t is the calling task.
func (q *frameQueue) get(ctx context.Context, t *tasks.Task, timeout time.Duration) (frames.Frame, bool, error) {
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	for {
		if f, ok := q.tryGet(); ok {
			return f, true, nil
		}
		if !q.ready.Wait(waitCtx, t) {
			return nil, false, ctx.Err()
		}
		q.ready.Clear()
	}
}

// tryGet takes the frame at the front, reporting false when the queue is empty.
func (q *frameQueue) tryGet() (frames.Frame, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.items) == 0 {
		return nil, false
	}
	f := q.items[0]
	q.items = q.items[1:]
	return f, true
}

// hasUninterruptible reports whether the queue holds a frame that must survive
// an interruption.
func (q *frameQueue) hasUninterruptible() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	// O(n), but it runs only when an interruption is being handled, so its cost
	// is small next to what follows it.
	return slices.ContainsFunc(q.items, isUninterruptible)
}

// hasAudio reports whether the queue holds any audio still to be played.
func (q *frameQueue) hasAudio() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return slices.ContainsFunc(q.items, func(f frames.Frame) bool {
		_, ok := f.(frames.OutputAudioFrame)
		return ok
	})
}

// reset drops every interruptible frame, keeping the uninterruptible ones in the
// order they were queued so they are still delivered after an interruption.
func (q *frameQueue) reset() {
	q.mu.Lock()
	defer q.mu.Unlock()
	kept := q.items[:0:0]
	for _, f := range q.items {
		if isUninterruptible(f) {
			kept = append(kept, f)
		}
	}
	q.items = kept
}

// isUninterruptible reports whether f must survive an interruption.
func isUninterruptible(f frames.Frame) bool { return !frames.Interruptible(f) }
