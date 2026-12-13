package transport

import (
	"container/heap"
	"context"
	"math"
	"sync"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
)

// endPTS is the timestamp an EndFrame is queued at on the clock queue, so that
// it comes after every frame still waiting for its time.
const endPTS = time.Duration(math.MaxInt64)

// timedFrame is one frame waiting for its presentation timestamp, with the
// sequence it was queued in so frames sharing a timestamp keep their order.
type timedFrame struct {
	pts   time.Duration
	seq   uint64
	frame frames.Frame
}

// timedHeap orders frames by presentation timestamp, then by arrival.
type timedHeap []timedFrame

func (h timedHeap) Len() int { return len(h) }

func (h timedHeap) Less(i, j int) bool {
	if h[i].pts != h[j].pts {
		return h[i].pts < h[j].pts
	}
	return h[i].seq < h[j].seq
}

func (h timedHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }

//nolint:forcetypeassert // only timedFrame is ever pushed
func (h *timedHeap) Push(x any) { *h = append(*h, x.(timedFrame)) }

func (h *timedHeap) Pop() any {
	old := *h
	n := len(old)
	it := old[n-1]
	*h = old[:n-1]
	return it
}

// clockQueue holds the frames waiting for the pipeline clock to reach the
// presentation timestamp they carry, earliest first. A sender's clock task
// takes them in turn and pushes each downstream when its time comes.
//
// It is the second of the output's two paths. Audio goes out through the audio
// queue, paced by playout, and a frame that has to land at a point inside that
// audio (a word as it is spoken, say) goes here instead: its timestamp is a
// wall-clock instant, so it is delivered when the audio around it is heard
// rather than when it happened to be produced. Sending it down the audio path
// would put it wherever the buffering left it.
//
// The queue outlives the clock task, so an interruption that restarts the task
// keeps the uninterruptible frames still waiting.
type clockQueue struct {
	mu   sync.Mutex
	heap timedHeap
	seq  uint64
	// ready is set while there may be a frame to take.
	ready tasks.Event
}

func newClockQueue() *clockQueue {
	return &clockQueue{}
}

// put queues a frame for delivery at pts, a presentation timestamp on the
// pipeline clock. It never blocks.
func (q *clockQueue) put(pts time.Duration, f frames.Frame) {
	q.mu.Lock()
	heap.Push(&q.heap, timedFrame{pts: pts, seq: q.seq, frame: f})
	q.seq++
	q.mu.Unlock()
	q.ready.Set()
}

// get takes the earliest frame, waiting for one. It reports false only when
// ctx ended the wait. t is the calling task.
func (q *clockQueue) get(ctx context.Context, t *tasks.Task) (timedFrame, bool) {
	for {
		q.mu.Lock()
		if len(q.heap) > 0 {
			it, _ := heap.Pop(&q.heap).(timedFrame)
			q.mu.Unlock()
			return it, true
		}
		q.mu.Unlock()
		if !q.ready.Wait(ctx, t) {
			return timedFrame{}, false
		}
		q.ready.Clear()
	}
}

// reset drops every interruptible frame waiting, keeping the uninterruptible
// ones so they are still delivered after an interruption.
func (q *clockQueue) reset() {
	q.mu.Lock()
	defer q.mu.Unlock()
	kept := q.heap[:0:0]
	for _, it := range q.heap {
		if isUninterruptible(it.frame) {
			kept = append(kept, it)
		}
	}
	heap.Init(&kept)
	q.heap = kept
}

// createClockTask starts the clock task, unless it is running already.
func (s *mediaSender) createClockTask(ctx context.Context) {
	if s.clockTask != nil {
		return
	}
	s.clockTask = s.out.CreateTask(context.WithoutCancel(ctx), "clock", s.clockTaskHandler)
}

// cancelClockTask stops the clock task and waits for it. The frame it was
// waiting to push is dropped with it.
func (s *mediaSender) cancelClockTask(ctx context.Context) {
	if s.clockTask == nil {
		return
	}
	_ = s.out.CancelTask(ctx, s.clockTask, processor.DefaultCancelTaskTimeout)
	s.clockTask = nil
	s.clockFrame = nil
}

// clockTaskHandler writes each frame of the clock queue and pushes it downstream once the
// clock reaches its timestamp. A frame whose timestamp has already passed goes
// at once. An EndFrame ends the task, once everything due before it has gone.
func (s *mediaSender) clockTaskHandler(ctx context.Context) {
	t := tasks.Current()
	for {
		it, ok := s.clockQueue.get(ctx, t)
		if !ok {
			return
		}
		// An EndFrame ends the task here: it is pushed by the output itself.
		if _, end := it.frame.(*frames.EndFrame); end {
			return
		}
		s.clockFrame = it.frame
		if wait := it.pts - s.now(); wait > 0 {
			if tasks.Sleep(ctx, wait) != nil {
				return
			}
		}
		s.writeQueued(ctx, it.frame)
		_ = s.out.PushFrame(ctx, it.frame, processor.Downstream)
		s.clockFrame = nil
	}
}

// now reads the pipeline clock, or zero before the pipeline has one.
func (s *mediaSender) now() time.Duration {
	clk := s.out.Clock()
	if clk == nil {
		return 0
	}
	return clk.Time()
}
