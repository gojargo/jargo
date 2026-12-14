package jobcontext_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/pipeline/jobcontext"
	"github.com/gojargo/jargo/tasks"
)

// These cover the contract the worker running a group depends on.

func newGroup() *jobcontext.Group {
	return jobcontext.NewGroup("job-1", []string{"w1", "w2"}, true)
}

func TestGroupCollectsResponses(t *testing.T) {
	g := newGroup()
	g.SetResponse("w1", map[string]any{"ok": true})

	got, ok := g.Response("w1")
	if !ok || got["ok"] != true {
		t.Errorf("Response(w1) = %v, %v, want the recorded response", got, ok)
	}
	if _, ok := g.Response("w2"); ok {
		t.Error("Response(w2) reported a response that never arrived")
	}
	if len(g.Responses()) != 1 {
		t.Errorf("Responses() holds %d, want 1", len(g.Responses()))
	}
}

// Responses is a copy: a caller holding it cannot rewrite the group's own.
func TestGroupResponsesIsACopy(t *testing.T) {
	g := newGroup()
	g.SetResponse("w1", map[string]any{"ok": true})

	got := g.Responses()
	delete(got, "w1")

	if _, ok := g.Response("w1"); !ok {
		t.Error("changing the returned map changed the group's own responses")
	}
}

func TestGroupCompletes(t *testing.T) {
	g := newGroup()
	if g.IsDone() {
		t.Fatal("a fresh group reported itself done")
	}

	g.Complete()

	if !g.IsDone() {
		t.Error("the group did not report itself done after completing")
	}
	if err := g.Wait(t.Context()); err != nil {
		t.Errorf("Wait after Complete = %v, want nil", err)
	}
}

func TestGroupFails(t *testing.T) {
	g := newGroup()
	g.Fail("a worker gave up")

	if !g.IsDone() {
		t.Error("the group did not report itself done after failing")
	}
	err := g.Wait(t.Context())
	if !errors.Is(err, jobcontext.ErrGroup) {
		t.Errorf("Wait after Fail = %v, want it to be an ErrGroup", err)
	}
	if err.Error() == jobcontext.ErrGroup.Error() {
		t.Error("the failure did not carry its reason")
	}
}

// A group cut short keeps whatever arrived before it was.
func TestGroupKeepsPartialResponsesOnFailure(t *testing.T) {
	g := newGroup()
	g.SetResponse("w1", map[string]any{"ok": true})
	g.Fail("w2 gave up")

	if _, ok := g.Response("w1"); !ok {
		t.Error("the response that did arrive was lost when the group failed")
	}
}

// Finishing twice keeps the first outcome, so a late failure cannot rewrite a
// group that already completed.
func TestGroupFinishesOnlyOnce(t *testing.T) {
	g := newGroup()
	g.Complete()
	g.Fail("too late")

	if err := g.Wait(t.Context()); err != nil {
		t.Errorf("Wait = %v, want the first outcome to stand", err)
	}
}

// The event channel closes when the group finishes, which is what ends a caller
// ranging over it.
func TestGroupEventsCloseOnCompletion(t *testing.T) {
	g := newGroup()
	g.Report(jobcontext.GroupEvent{Type: jobcontext.EventUpdate, WorkerName: "w1"})
	g.Report(jobcontext.GroupEvent{Type: jobcontext.EventStreamData, WorkerName: "w2"})
	g.Complete()

	var got []jobcontext.GroupEvent
	for e := range g.Events(t.Context()) {
		got = append(got, e)
	}

	if len(got) != 2 {
		t.Fatalf("received %d events, want 2", len(got))
	}
	if got[0].Type != jobcontext.EventUpdate || got[1].WorkerName != "w2" {
		t.Errorf("events arrived as %+v, want them in the order reported", got)
	}
}

func TestGroupEventsCloseOnFailure(t *testing.T) {
	g := newGroup()
	g.Fail("gave up")

	for range g.Events(t.Context()) {
		t.Error("an event arrived for a group that reported none")
	}
}

// Reporting after the group has finished is a no-op rather than a panic on a
// closed channel: a worker may report as the group is being called off.
func TestGroupReportAfterFinishIsIgnored(t *testing.T) {
	g := newGroup()
	g.Complete()
	g.Report(jobcontext.GroupEvent{Type: jobcontext.EventUpdate, WorkerName: "w1"})

	for range g.Events(t.Context()) {
		t.Error("an event reported after the group finished was delivered")
	}
}

// A caller that never reads the events must not hold up the worker doing the
// job, so reporting never blocks.
func TestGroupReportNeverBlocks(t *testing.T) {
	g := newGroup()

	done := make(chan struct{})
	go func() {
		for range 1000 {
			g.Report(jobcontext.GroupEvent{Type: jobcontext.EventUpdate, WorkerName: "w1"})
		}
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("reporting blocked on a caller that was not reading")
	}
	g.Complete()
}

// Wait returns when the caller's context ends, so a caller is never stuck on a
// group that never finishes.
func TestGroupWaitHonorsTheContext(t *testing.T) {
	g := newGroup()

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	if err := g.Wait(ctx); err == nil {
		t.Error("Wait returned nil for a context that had ended, want its error")
	}
	if g.IsDone() {
		t.Error("the group reported itself done because the caller gave up")
	}
}

// A group keeping its events loses none however far behind the caller falls,
// keeps their order, starts with what was buffered before it was asked to, and
// hands over what it kept even after it finished.
func TestAGroupLosesNoEvent(t *testing.T) {
	g := newGroup()
	update := func(n int) jobcontext.GroupEvent {
		return jobcontext.GroupEvent{Type: jobcontext.EventUpdate, Data: map[string]any{"n": n}}
	}
	for n := range 1000 {
		g.Report(update(n))
	}
	g.Complete()

	for want := range 1000 {
		e, ok := g.NextEvent(t.Context())
		if !ok {
			t.Fatalf("ran out after %d events, want 1000", want)
		}
		if got := e.Data["n"]; got != want {
			t.Fatalf("event %d carries %v", want, got)
		}
	}
	if _, ok := g.NextEvent(t.Context()); ok {
		t.Error("an event came after the last one kept")
	}
}

// NextEvent waits for an event, and gives up when the caller's context ends.
func TestNextEventWaitsAndHonorsTheContext(t *testing.T) {
	g := newGroup()

	go func() {
		time.Sleep(20 * time.Millisecond)
		g.Report(jobcontext.GroupEvent{Type: jobcontext.EventUpdate})
	}()
	if _, ok := g.NextEvent(t.Context()); !ok {
		t.Fatal("no event arrived")
	}

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if _, ok := g.NextEvent(ctx); ok {
		t.Error("an event arrived from nowhere")
	}
	g.Complete()
}

// A job may be called off from outside the worker unless the request says
// otherwise, and a group starts out that way.
func TestAJobIsCancellableUnlessTheRequestSaysOtherwise(t *testing.T) {
	if !(jobcontext.Request{}).IsCancellable() {
		t.Error("a request saying nothing is not cancellable")
	}
	off := false
	if (jobcontext.Request{Cancellable: &off}).IsCancellable() {
		t.Error("a request turning it off is cancellable")
	}
	if !newGroup().Cancellable {
		t.Error("a new group is not cancellable")
	}
}

// A task waiting on a group is woken by the task that finishes it, or reports
// to it, ahead of a task made ready after that: it waits as a task waiting on
// an event of the session's does, not as one waiting on the network.
func TestATaskWaitingOnAGroupIsWokenInTurn(t *testing.T) {
	for _, tc := range []struct {
		name string
		wait func(ctx context.Context, g *jobcontext.Group) bool
		wake func(g *jobcontext.Group)
	}{
		{
			name: "Wait",
			wait: func(ctx context.Context, g *jobcontext.Group) bool { return g.Wait(ctx) == nil },
			wake: func(g *jobcontext.Group) { g.Complete() },
		},
		{
			name: "NextEvent",
			wait: func(ctx context.Context, g *jobcontext.Group) bool {
				_, ok := g.NextEvent(ctx)
				return ok
			},
			wake: func(g *jobcontext.Group) { g.Report(jobcontext.GroupEvent{Type: jobcontext.EventUpdate}) },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				loop := tasks.New(tasks.Config{})
				defer loop.Close()
				tm := tasks.NewManager(loop)
				g := newGroup()

				var mu sync.Mutex
				var order []string
				note := func(s string) {
					mu.Lock()
					defer mu.Unlock()
					order = append(order, s)
				}

				tm.CreateTask(t.Context(), "waiter", func(ctx context.Context) {
					if tc.wait(ctx, g) {
						note("waiter")
					}
				})
				synctest.Wait()
				tm.CreateTask(t.Context(), "waker", func(context.Context) {
					tc.wake(g)
					tm.CreateTask(t.Context(), "later", func(context.Context) { note("later") })
				})
				synctest.Wait()

				mu.Lock()
				defer mu.Unlock()
				if want := []string{"waiter", "later"}; !slices.Equal(order, want) {
					t.Errorf("ran %v, want %v", order, want)
				}
			})
		})
	}
}
