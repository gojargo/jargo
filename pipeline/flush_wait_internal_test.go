package pipeline

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/tasks"
)

// A flush is woken the way a caller waiting on the probe's asyncio.Event is: in
// the turn after the last probe settles it at the sink, behind a task woken
// first in that turn and ahead of the task that settled it, which yields once.
func TestAFlushWakesInTheTurnAfterItsLastProbeReachesTheSink(t *testing.T) {
	loop := tasks.New(tasks.Config{})
	defer loop.Close()
	tm := tasks.NewManager(loop)
	w := NewWorker(New(newPassthrough()), WorkerConfig{TaskManager: tm})
	probe := frames.NewPipelineFlushFrame()

	var mu sync.Mutex
	var order []string
	record := func(what string) {
		mu.Lock()
		order = append(order, what)
		mu.Unlock()
	}
	var wg sync.WaitGroup
	spawn := func(fn func(ctx context.Context, task *tasks.Task)) {
		wg.Add(1)
		tm.CreateTask(t.Context(), "test", func(ctx context.Context) {
			defer wg.Done()
			fn(ctx, tasks.Current())
		})
	}

	loop.Run(func() {
		var x tasks.Event
		spawn(func(ctx context.Context, task *tasks.Task) { x.Wait(ctx, task); record("X") })
		spawn(func(ctx context.Context, _ *tasks.Task) {
			if err := w.FlushWithProbe(ctx, probe); err != nil {
				t.Errorf("FlushWithProbe: %v", err)
			}
			record("W")
		})
		spawn(func(ctx context.Context, task *tasks.Task) {
			task.Yield()
			x.Set()
			if err := w.advanceFlushProbe(ctx, probe.NextLeg(true), true); err != nil {
				t.Errorf("advanceFlushProbe: %v", err)
			}
			record("S")
			task.Yield()
			record("Y")
		})
	})
	wg.Wait()

	mu.Lock()
	defer mu.Unlock()
	if got, want := strings.Join(order, ","), "S,X,W,Y"; got != want {
		t.Errorf("ran in order %q, want asyncio's %q", got, want)
	}
}
