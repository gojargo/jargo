package flows

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/gojargo/jargo/tasks"
)

// An action that waits for the ongoing ones is woken the way a task waiting on
// an asyncio.Event is: in the turn after the last action finishes, behind the
// task woken first in that turn but ahead of the one that task wakes in turn.
func TestWaitingForTheOngoingActionsWakesInTheTurnAfterTheLastFinishes(t *testing.T) {
	loop := tasks.New(tasks.Config{})
	defer loop.Close()
	tm := tasks.NewManager(loop)
	am := &actionManager{}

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
		am.startAction()
		var x, y tasks.Event
		spawn(func(ctx context.Context, task *tasks.Task) { x.Wait(ctx, task); record("X"); y.Set() })
		spawn(func(ctx context.Context, task *tasks.Task) { y.Wait(ctx, task); record("Y") })
		spawn(func(ctx context.Context, _ *tasks.Task) {
			if err := am.waitForOngoing(ctx, actionFunction, ""); err != nil {
				t.Errorf("waitForOngoing: %v", err)
			}
			record("W")
		})
		spawn(func(_ context.Context, task *tasks.Task) {
			task.Yield()
			x.Set()
			am.finishAction()
			record("S")
		})
	})
	wg.Wait()

	mu.Lock()
	defer mu.Unlock()
	if got, want := strings.Join(order, ","), "S,X,W,Y"; got != want {
		t.Errorf("ran in order %q, want asyncio's %q", got, want)
	}
}
