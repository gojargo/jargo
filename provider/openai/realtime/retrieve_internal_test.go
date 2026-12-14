package realtime

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/gojargo/jargo/provider/openai/realtime/protocol"
	"github.com/gojargo/jargo/tasks"
)

// A caller waiting on a conversation item is woken the way one awaiting an
// asyncio future is: in the turn after the item arrives, behind a task woken
// first in that turn and ahead of the task that handed the item over, which
// yields once.
func TestRetrievingAnItemWakesTheCallerInTheTurnAfterItArrives(t *testing.T) {
	loop := tasks.New(tasks.Config{})
	defer loop.Close()
	tm := tasks.NewManager(loop)
	s := New(Config{})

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
			item, err := s.RetrieveConversationItem(ctx, "item")
			if err != nil || item == nil || item.ID != "item" {
				t.Errorf("RetrieveConversationItem = %v, %v, want the item", item, err)
			}
			record("W")
		})
		spawn(func(_ context.Context, task *tasks.Task) {
			task.Yield()
			x.Set()
			s.resolveRetrieval("item", retrieval{item: &protocol.ConversationItem{ID: "item"}})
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
