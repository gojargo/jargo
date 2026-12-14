package realtime

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/gojargo/jargo/tasks"
)

// seeResponse records that the reply ref names has started, as the handler of
// its start does last.
func seeResponse(s *LLMService, ref ResponseRef) {
	s.mu.Lock()
	s.conversation.responses[ref.ResponseID] = &response{ref: ref}
	s.mu.Unlock()
	s.responseSeen.Set()
}

// A reply waiting for its start to be handled is woken the way a task waiting
// on an asyncio.Event is: in the turn after the start is seen, behind a task
// woken first in that turn and ahead of the one that saw it, which yields once.
func TestACreatedReplyWakesInTheTurnAfterItsStartIsSeen(t *testing.T) {
	loop := tasks.New(tasks.Config{})
	defer loop.Close()
	tm := tasks.NewManager(loop)
	s := New(Config{APIKey: "key"})
	ref := ResponseRef{SessionID: "session", ResponseID: "reply"}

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
			if err := s.createdReply(ctx, nil, ref); err != nil {
				t.Errorf("createdReply: %v", err)
			}
			record("W")
		})
		spawn(func(_ context.Context, task *tasks.Task) {
			task.Yield()
			x.Set()
			seeResponse(s, ref)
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
