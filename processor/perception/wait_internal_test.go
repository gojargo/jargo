package perception

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gojargo/jargo/tasks"
)

// A wait for a read is asyncio.wait on its task: the waiter is woken in the
// turn after the read finishes, the turn asyncio takes to run the wait's
// completion callback. A task woken by the read in the same turn runs first, and
// so does the next one along its chain.
func TestWaitingForAReadWakesInTheTurnAfterItsCompletionCallback(t *testing.T) {
	loop := tasks.New(tasks.Config{})
	defer loop.Close()
	tm := tasks.NewManager(loop)

	var mu sync.Mutex
	var order []string
	record := func(what string) {
		mu.Lock()
		order = append(order, what)
		mu.Unlock()
	}
	var wg sync.WaitGroup
	spawn := func(fn func(ctx context.Context, task *tasks.Task)) *tasks.Task {
		wg.Add(1)
		return tm.CreateTask(t.Context(), "test", func(ctx context.Context) {
			defer wg.Done()
			fn(ctx, tasks.Current())
		})
	}

	loop.Run(func() {
		var x, y, z tasks.Event
		spawn(func(ctx context.Context, task *tasks.Task) { x.Wait(ctx, task); record("X"); y.Set() })
		spawn(func(ctx context.Context, task *tasks.Task) { y.Wait(ctx, task); record("Y"); z.Set() })
		spawn(func(ctx context.Context, task *tasks.Task) { z.Wait(ctx, task); record("Z") })
		read := spawn(func(_ context.Context, task *tasks.Task) {
			task.Yield()
			x.Set()
			record("T")
		})
		spawn(func(ctx context.Context, _ *tasks.Task) {
			if !waitDone(ctx, read, 10*time.Second) {
				t.Error("waitDone reported the read as not finished")
			}
			record("W")
		})
	})
	wg.Wait()

	mu.Lock()
	defer mu.Unlock()
	if got, want := strings.Join(order, ","), "T,X,Y,W,Z"; got != want {
		t.Errorf("ran in order %q, want asyncio's %q", got, want)
	}
}
