package tasks

import (
	"context"
	"sync"
)

// Queue is an unbounded first-in-first-out queue with a single consumer.
// Putting never blocks, so a slow consumer cannot hold up whoever feeds it.
// Use [NewQueue].
type Queue[T any] struct {
	mu    sync.Mutex
	items []T
	// ready is set while there may be an item to take.
	ready Event
}

// NewQueue returns an empty queue.
func NewQueue[T any]() *Queue[T] {
	return &Queue[T]{}
}

// Put appends v and wakes the consumer. It never blocks.
func (q *Queue[T]) Put(v T) {
	q.mu.Lock()
	q.items = append(q.items, v)
	q.mu.Unlock()
	q.ready.Set()
}

// Get returns the next item, waiting for one. It reports false only when ctx
// ended the wait. t is the calling task, or nil when the caller is not one.
func (q *Queue[T]) Get(ctx context.Context, t *Task) (T, bool) {
	for {
		if v, ok := q.GetNowait(); ok {
			return v, true
		}
		if !q.ready.Wait(ctx, t) {
			var zero T
			return zero, false
		}
		q.ready.Clear()
	}
}

// GetNowait returns the next item without waiting, and reports false when the
// queue is empty.
func (q *Queue[T]) GetNowait() (T, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	var zero T
	if len(q.items) == 0 {
		return zero, false
	}
	v := q.items[0]
	// Cleared as it is taken, so the backing array does not keep the item
	// alive after it has been handed out.
	q.items[0] = zero
	q.items = q.items[1:]
	return v, true
}

// Len is the number of items waiting.
func (q *Queue[T]) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.items)
}
