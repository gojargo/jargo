package processor

import (
	"context"
	"sync"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/tasks"
)

// item is a frame traveling through a processor's internal queues together
// with the direction it is flowing and the callbacks it was queued with.
type item struct {
	frame     frames.Frame
	dir       Direction
	callbacks []FrameCallback
}

// queue is an unbounded, concurrency-safe frame queue with a single consumer.
//
// It serves both internal queues of a processor. Frames come off it in three
// tiers: the StartFrame first, then the other system frames, then data and
// control frames. Frames of the same tier keep their arrival order.
//
// The StartFrame outranking everything is what lets a processor be handed
// frames before it has started. Nothing drains the queue until the StartFrame
// arrives, so whatever was pushed at the processor meanwhile waits, and the
// StartFrame is still handled first when the queue finally opens.
//
// Producers never block, which keeps neighboring processors from deadlocking
// when they push to each other.
type queue struct {
	mu     sync.Mutex
	start  []item // the StartFrame, ahead of everything
	system []item // the other system frames
	other  []item // data and control frames
	// ready is set while there may be something to take.
	ready tasks.Event
}

func newQueue() *queue {
	return &queue{}
}

// push appends an item, classifying it by tier so it is served in the right
// order. It never blocks.
func (q *queue) push(it item) {
	q.mu.Lock()
	switch {
	case isStartFrame(it.frame):
		q.start = append(q.start, it)
	case isSystemFrame(it.frame):
		q.system = append(q.system, it)
	default:
		q.other = append(q.other, it)
	}
	q.mu.Unlock()

	// Wake a waiting get. The event stays set until the get clears it, so a
	// push made while no one waits is not lost.
	q.ready.Set()
}

// get returns the next item, blocking until one is available or ctx is done. It
// reports ok=false only when ctx is canceled. The tiers are served in order:
// the StartFrame, then the other system frames, then the rest. t is the task
// the consumer runs as, or nil when it is a plain goroutine.
//
// A canceled ctx wins over a waiting item. The consumer is canceled to stop it
// at once, and an item handed out after that would be handled anyway.
func (q *queue) get(ctx context.Context, t *tasks.Task) (item, bool) {
	for {
		if ctx.Err() != nil {
			return item{}, false
		}
		q.mu.Lock()
		switch {
		case len(q.start) > 0:
			it := q.start[0]
			// Each slot is cleared as it is taken, so the backing array does not
			// keep the frame alive after it has been handled.
			q.start[0] = item{}
			q.start = q.start[1:]
			q.mu.Unlock()
			return it, true
		case len(q.system) > 0:
			it := q.system[0]
			q.system[0] = item{}
			q.system = q.system[1:]
			q.mu.Unlock()
			return it, true
		case len(q.other) > 0:
			it := q.other[0]
			q.other[0] = item{}
			q.other = q.other[1:]
			q.mu.Unlock()
			return it, true
		}
		q.mu.Unlock()

		if !q.ready.Wait(ctx, t) {
			return item{}, false
		}
		// Cleared before the queue is looked at again, so whatever is put
		// meanwhile sets it again and is not missed.
		q.ready.Clear()
	}
}

// requeue puts a data or control item back at the head of its tier, for a
// consumer that took it off and was stopped before it could handle it.
func (q *queue) requeue(it item) {
	q.mu.Lock()
	q.other = append([]item{it}, q.other...)
	q.mu.Unlock()

	q.ready.Set()
}

// hasFrame reports whether a queued frame satisfies match. Only the data and
// control frames are considered: a system frame never waits here, it is handled
// on the input goroutine as it arrives.
func (q *queue) hasFrame(match func(frames.Frame) bool) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, it := range q.other {
		if match(it.frame) {
			return true
		}
	}
	return false
}

// reset drops every interruptible data and control frame, keeping the
// uninterruptible ones so they are still delivered after an interruption. Each
// frame's flag is read as it is now. System frames are untouched. It is used
// when an interruption flushes the process queue.
func (q *queue) reset() {
	q.mu.Lock()
	defer q.mu.Unlock()
	kept := q.other[:0:0]
	for _, it := range q.other {
		if !frames.Interruptible(it.frame) {
			kept = append(kept, it)
		}
	}
	q.other = kept
}

// isStartFrame reports whether f is the frame that starts a processor.
func isStartFrame(f frames.Frame) bool {
	_, ok := f.(*frames.StartFrame)
	return ok
}
