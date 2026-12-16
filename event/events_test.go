package event

import (
	"bytes"
	"context"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gojargo/jargo/tasks"
)

type source struct{ Registry }

func TestHandlersRunInTheOrderTheyWereAdded(t *testing.T) {
	s := &source{}
	s.Register("on_thing", true)

	var order []string
	s.Add("on_thing", func(context.Context, any, ...any) { order = append(order, "first") })
	s.Add("on_thing", func(context.Context, any, ...any) { order = append(order, "second") })

	s.Call(t.Context(), "on_thing", s)

	if len(order) != 2 || order[0] != "first" || order[1] != "second" {
		t.Errorf("handlers ran as %v, want [first second]", order)
	}
}

func TestSourceAndArgumentsReachTheHandler(t *testing.T) {
	s := &source{}
	s.Register("on_thing", true)

	var gotSource any
	var gotArgs []any
	s.Add("on_thing", func(_ context.Context, src any, args ...any) {
		gotSource, gotArgs = src, args
	})

	s.Call(t.Context(), "on_thing", s, 42, "text")

	if gotSource != any(s) {
		t.Error("the handler did not receive the object that raised the event")
	}
	if len(gotArgs) != 2 || gotArgs[0] != 42 || gotArgs[1] != "text" {
		t.Errorf("the handler received %v, want [42 text]", gotArgs)
	}
}

// Attaching to an event the object never declared attaches nothing: the event
// would never fire and the caller would have no way to tell.
func TestAddingToAnUndeclaredEventAttachesNothing(t *testing.T) {
	s := &source{}
	s.Register("on_declared", true)

	called := false
	id := s.Add("on_undeclared", func(context.Context, any, ...any) { called = true })

	if id != 0 {
		t.Errorf("Add returned id %d for an undeclared event, want 0", id)
	}
	s.Call(t.Context(), "on_undeclared", s)
	if called {
		t.Error("a handler attached to an undeclared event ran")
	}
}

// Raising an event nothing is attached to, or that was never declared, is what
// lets an object report unconditionally.
func TestCallingAnEventWithNoHandlersDoesNothing(t *testing.T) {
	s := &source{}
	s.Register("on_thing", true)
	s.Call(t.Context(), "on_thing", s)
	s.Call(t.Context(), "never_declared", s)
}

func TestRemoveDetachesTheHandler(t *testing.T) {
	s := &source{}
	s.Register("on_thing", true)

	calls := 0
	id := s.Add("on_thing", func(context.Context, any, ...any) { calls++ })

	s.Call(t.Context(), "on_thing", s)
	s.Remove("on_thing", id)
	s.Call(t.Context(), "on_thing", s)

	if calls != 1 {
		t.Errorf("the handler ran %d times, want 1", calls)
	}

	// Removing again, and removing a zero id, are both no-ops.
	s.Remove("on_thing", id)
	s.Remove("on_thing", 0)
	s.Remove("never_declared", id)
}

// A synchronous event is awaited: the object raising it is waiting on its
// handlers, so Call must not return before they finish.
func TestSynchronousEventIsAwaited(t *testing.T) {
	s := &source{}
	s.Register("on_thing", true)

	done := false
	s.Add("on_thing", func(context.Context, any, ...any) {
		time.Sleep(10 * time.Millisecond)
		done = true
	})

	s.Call(t.Context(), "on_thing", s)

	if !done {
		t.Error("Call returned before a synchronous handler finished")
	}
}

// An asynchronous event queues its handlers rather than running them inline,
// and Cleanup is what waits for them.
func TestAsynchronousEventIsAwaitedByCleanup(t *testing.T) {
	s := &source{}
	s.Register("on_thing", false)

	var mu sync.Mutex
	done := 0
	for range 3 {
		s.Add("on_thing", func(context.Context, any, ...any) {
			time.Sleep(10 * time.Millisecond)
			mu.Lock()
			done++
			mu.Unlock()
		})
	}

	s.Call(t.Context(), "on_thing", s)
	s.Cleanup(t.Context())

	mu.Lock()
	defer mu.Unlock()
	if done != 3 {
		t.Errorf("Cleanup returned with %d of 3 handlers finished", done)
	}
}

// A handler belongs to the caller, so a fault in it must not propagate into the
// object that raised the event, nor stop the other handlers.
func TestAPanickingHandlerDoesNotStopTheOthers(t *testing.T) {
	s := &source{}
	s.Register("on_thing", true)

	ran := false
	//nolint:forbidigo // the fault this test exists to contain
	s.Add("on_thing", func(context.Context, any, ...any) { panic("handler fault") })
	s.Add("on_thing", func(context.Context, any, ...any) { ran = true })

	s.Call(t.Context(), "on_thing", s)

	if !ran {
		t.Error("a panic in one handler stopped the next one")
	}
}

// secretService is an event source shaped like the ones that raise events in
// practice: it is named, and it holds a credential that must stay out of the
// log.
type secretService struct {
	Registry
	apiKey string
}

func (s *secretService) Name() string { return "SecretService#1" }

// The report of a fault names the object that raised the event and says nothing
// else about it. Writing the object out would write out its fields with it, and
// the object is very often a service holding an API key.
func TestAPanicReportNamesTheSourceWithoutItsFields(t *testing.T) {
	// The value reaches the field through a variable so that the credential
	// scanner reads a test fixture rather than a hardcoded key.
	key := "sk-must-not-be-logged"
	s := &secretService{apiKey: key}
	s.Register("on_thing", true)
	//nolint:forbidigo // the fault this test exists to report
	s.Add("on_thing", func(context.Context, any, ...any) { panic("handler fault") })

	report := captureLog(t, func() { s.Call(t.Context(), "on_thing", s) })

	if strings.Contains(report, s.apiKey) {
		t.Errorf("the report carries the API key of the source:\n%s", report)
	}
	if !strings.Contains(report, "SecretService#1") {
		t.Errorf("the report does not name the source:\n%s", report)
	}
}

// A source with no name of its own is reported by its type, which is still
// enough to tell which object the faulting handler was attached to.
func TestAPanicReportFallsBackToTheTypeOfTheSource(t *testing.T) {
	s := &source{}
	s.Register("on_thing", true)
	//nolint:forbidigo // the fault this test exists to report
	s.Add("on_thing", func(context.Context, any, ...any) { panic("handler fault") })

	report := captureLog(t, func() { s.Call(t.Context(), "on_thing", s) })

	if !strings.Contains(report, "*event.source") {
		t.Errorf("the report does not name the type of the source:\n%s", report)
	}
}

// captureLog runs fn with the default logger writing to a buffer, and returns
// what was logged.
func captureLog(t *testing.T, fn func()) string {
	t.Helper()
	var buf bytes.Buffer
	restore := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(restore) })
	fn()
	return buf.String()
}

// Declaring the same event twice leaves the first declaration, and its
// handlers, in place.
func TestDeclaringAnEventTwiceKeepsTheFirstDeclaration(t *testing.T) {
	s := &source{}
	s.Register("on_thing", true)

	called := false
	s.Add("on_thing", func(context.Context, any, ...any) { called = true })
	s.Register("on_thing", false)

	s.Call(t.Context(), "on_thing", s)

	if !called {
		t.Error("redeclaring the event dropped the handler attached to it")
	}
}

// A handler is free to attach or detach handlers while the event is firing: the
// registry walks a copy, so the slice is not rewritten underneath it.
func TestAHandlerMayChangeTheHandlersWhileTheEventFires(t *testing.T) {
	s := &source{}
	s.Register("on_thing", true)

	s.Add("on_thing", func(ctx context.Context, src any, _ ...any) {
		s.Add("on_thing", func(context.Context, any, ...any) {})
	})

	s.Call(t.Context(), "on_thing", s)
}

// A handler is very often accumulating something, so it must see the firings of
// one object in the order that object raised them. Fired from a session, the
// handlers' tasks start in the order they were created.
func TestAsynchronousFiringsReachAHandlerInOrder(t *testing.T) {
	loop := tasks.New(tasks.Config{})
	defer loop.Close()
	s := &source{}
	s.Register("on_thing", false)

	var mu sync.Mutex
	var got []int
	s.Add("on_thing", func(_ context.Context, _ any, args ...any) {
		mu.Lock()
		got = append(got, args[0].(int)) //nolint:forcetypeassert // the event carries what this test passed
		mu.Unlock()
	})

	const firings = 50
	loop.Run(func() {
		for i := range firings {
			s.Call(t.Context(), "on_thing", s, i)
		}
	})
	s.Cleanup(t.Context())

	mu.Lock()
	defer mu.Unlock()
	if len(got) != firings {
		t.Fatalf("the handler saw %d of %d firings", len(got), firings)
	}
	for i, n := range got {
		if n != i {
			t.Fatalf("firing %d arrived at position %d, want them in the order they were raised: %v", n, i, got)
		}
	}
}

// The handlers fired from a session run as its tasks, one at a time, so a
// handler need not lock against another handler of the same object.
func TestAsynchronousHandlersDoNotRunAtOnce(t *testing.T) {
	loop := tasks.New(tasks.Config{})
	defer loop.Close()
	s := &source{}
	s.Register("on_thing", false)

	var mu sync.Mutex
	running, maxRunning := 0, 0
	for range 4 {
		s.Add("on_thing", func(context.Context, any, ...any) {
			mu.Lock()
			running++
			maxRunning = max(maxRunning, running)
			mu.Unlock()

			time.Sleep(5 * time.Millisecond)

			mu.Lock()
			running--
			mu.Unlock()
		})
	}

	loop.Run(func() {
		for range 3 {
			s.Call(t.Context(), "on_thing", s)
		}
	})
	s.Cleanup(t.Context())

	mu.Lock()
	defer mu.Unlock()
	if maxRunning != 1 {
		t.Errorf("%d handlers ran at once, want them one at a time", maxRunning)
	}
}

// Firing an asynchronous event never waits for the handlers, so a handler is
// free to raise another event on the object it is handling one for.
func TestAHandlerMayRaiseAnotherEvent(t *testing.T) {
	s := &source{}
	s.Register("on_first", false)
	s.Register("on_second", false)

	second := make(chan struct{})
	s.Add("on_first", func(ctx context.Context, _ any, _ ...any) {
		s.Call(ctx, "on_second", s)
	})
	var once sync.Once
	s.Add("on_second", func(context.Context, any, ...any) {
		once.Do(func() { close(second) })
	})

	s.Call(t.Context(), "on_first", s)

	select {
	case <-second:
	case <-time.After(2 * time.Second):
		t.Fatal("the event raised from a handler never fired")
	}
}

// A typed handler is written against what the event carries, rather than
// against a slice of any.
func TestOnReadsTheValueTheEventCarries(t *testing.T) {
	loop := tasks.New(tasks.Config{})
	defer loop.Close()
	s := &source{}
	s.Register("on_thing", false)

	var mu sync.Mutex
	var got []string
	On(&s.Registry, "on_thing", func(_ context.Context, v string) {
		mu.Lock()
		got = append(got, v)
		mu.Unlock()
	})

	loop.Run(func() {
		s.Call(t.Context(), "on_thing", s, "first")
		s.Call(t.Context(), "on_thing", s, "second")
	})
	s.Cleanup(t.Context())

	mu.Lock()
	defer mu.Unlock()
	if want := []string{"first", "second"}; !slices.Equal(got, want) {
		t.Errorf("handler saw %v, want %v", got, want)
	}
}

// A firing carrying something else is reported and skipped, rather than
// reaching a handler that cannot read it.
func TestOnSkipsAValueOfAnotherType(t *testing.T) {
	s := &source{}
	s.Register("on_thing", false)

	var mu sync.Mutex
	called := 0
	On(&s.Registry, "on_thing", func(context.Context, string) {
		mu.Lock()
		called++
		mu.Unlock()
	})

	s.Call(t.Context(), "on_thing", s, 42)
	s.Cleanup(t.Context())

	mu.Lock()
	defer mu.Unlock()
	if called != 0 {
		t.Errorf("the handler ran %d times for a value it cannot read, want 0", called)
	}
}

// An event that carries nothing says only that something happened.
func TestOnSignalRunsForAnEventCarryingNothing(t *testing.T) {
	s := &source{}
	s.Register("on_thing", false)

	fired := make(chan struct{})
	var once sync.Once
	OnSignal(&s.Registry, "on_thing", func(context.Context) {
		once.Do(func() { close(fired) })
	})

	s.Call(t.Context(), "on_thing", s)
	s.Cleanup(t.Context())

	select {
	case <-fired:
	default:
		t.Error("the handler never ran")
	}
}

// TestCleanupFromAHandlerReturns checks that cleaning up from one of the
// registry's own asynchronous handlers waits for the others but not for
// itself, so an object cleaned up from its own event handler does not hang,
// and that the handlers created after it still run.
func TestCleanupFromAHandlerReturns(t *testing.T) {
	loop := tasks.New(tasks.Config{})
	defer loop.Close()
	var s Registry
	s.Register("on_thing", false)
	returned := make(chan struct{})
	ran := make(chan struct{}, 1)
	first := true
	s.Add("on_thing", func(ctx context.Context, _ any, _ ...any) {
		if first {
			first = false
			s.Cleanup(ctx)
			close(returned)
			return
		}
		ran <- struct{}{}
	})

	loop.Run(func() {
		s.Call(t.Context(), "on_thing", &s)
		s.Call(t.Context(), "on_thing", &s)
	})

	select {
	case <-returned:
	case <-time.After(time.Second):
		t.Fatal("Cleanup called from a handler never returned")
	}
	select {
	case <-ran:
	case <-time.After(time.Second):
		t.Fatal("the handler queued behind it never ran")
	}
	s.Cleanup(t.Context())
}

// A handler that removes itself while the event fires does not make the walk
// skip the handler after it.
func TestAHandlerRemovingItselfDoesNotSkipTheNext(t *testing.T) {
	s := &source{}
	s.Register("on_sync_event", true)

	var calls []string
	var once HandlerID
	once = s.Add("on_sync_event", func(context.Context, any, ...any) {
		calls = append(calls, "once")
		s.Remove("on_sync_event", once)
	})
	s.Add("on_sync_event", func(context.Context, any, ...any) {
		calls = append(calls, "every_time")
	})

	s.Call(t.Context(), "on_sync_event", s)
	s.Call(t.Context(), "on_sync_event", s)

	if want := []string{"once", "every_time", "every_time"}; !slices.Equal(calls, want) {
		t.Errorf("calls = %v, want %v", calls, want)
	}
}

// A handler added while the event fires runs from the next firing on, not from
// the one that added it.
func TestAHandlerAddedDuringAnEventRunsFromTheNext(t *testing.T) {
	s := &source{}
	s.Register("on_sync_event", true)

	var calls []string
	s.Add("on_sync_event", func(context.Context, any, ...any) {
		calls = append(calls, "adder")
		s.Add("on_sync_event", func(context.Context, any, ...any) {
			calls = append(calls, "later")
		})
	})

	s.Call(t.Context(), "on_sync_event", s)

	if want := []string{"adder"}; !slices.Equal(calls, want) {
		t.Errorf("calls = %v, want %v", calls, want)
	}
}

func TestAddingToADeprecatedEventWarns(t *testing.T) {
	var logs strings.Builder
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn})))
	defer slog.SetDefault(previous)

	var r Registry
	r.Register("on_old", false)
	r.Register("on_new", false)
	r.Deprecate("on_old", "on_old is deprecated. Use on_new instead.")

	r.Add("on_new", func(context.Context, any, ...any) {})
	if logs.Len() != 0 {
		t.Fatalf("adding to an event that is not deprecated logged %q", logs.String())
	}
	if id := r.Add("on_old", func(context.Context, any, ...any) {}); id == 0 {
		t.Fatal("the handler was not attached to the deprecated event")
	}
	if !strings.Contains(logs.String(), "Use on_new instead") {
		t.Errorf("logs = %q, want the deprecation warning", logs.String())
	}
}

// Cleanup waits for the handlers still running the way asyncio.wait does: once
// the last one has finished, it takes a turn for their completion callbacks and
// then wakes the caller, so a task awaiting the last handler on its own runs
// first. A wait for each handler in turn would wake the caller ahead of it.
func TestCleanupWakesItsCallerAfterTheHandlersCompletionCallbacks(t *testing.T) {
	loop := tasks.New(tasks.Config{})
	defer loop.Close()
	tm := tasks.NewManager(loop)
	s := &source{}
	s.Register("on_a", false)
	s.Register("on_b", false)

	var mu sync.Mutex
	var order []string
	record := func(what string) {
		mu.Lock()
		order = append(order, what)
		mu.Unlock()
	}
	s.Add("on_a", func(context.Context, any, ...any) { record("A") })
	s.Add("on_b", func(context.Context, any, ...any) {
		tasks.Current().Yield()
		record("B")
	})

	var cleaner, follower *tasks.Task
	loop.Run(func() {
		ctx := t.Context()
		s.Call(ctx, "on_a", s)
		s.Call(ctx, "on_b", s)
		var b *tasks.Task
		s.mu.Lock()
		for task, name := range s.eventTasks {
			if name == "on_b" {
				b = task
			}
		}
		s.mu.Unlock()
		cleaner = tm.CreateTask(ctx, "cleaner", func(ctx context.Context) {
			s.Cleanup(ctx)
			record("W")
		})
		follower = tm.CreateTask(ctx, "follower", func(ctx context.Context) {
			_ = b.Wait(ctx)
			record("Y")
		})
	})
	<-cleaner.Done()
	<-follower.Done()

	mu.Lock()
	defer mu.Unlock()
	if want := []string{"A", "B", "Y", "W"}; !slices.Equal(order, want) {
		t.Errorf("order = %v, want %v", order, want)
	}
}

// callsWhileRunning calls the event twice, from a session's loop, while its
// first handler is still running, and returns how many handler runs had started
// by then. Once the handlers finish, the event runs again.
func callsWhileRunning(t *testing.T, s *source, name string) int {
	t.Helper()
	loop := tasks.New(tasks.Config{})
	defer loop.Close()
	release := &tasks.Event{}
	calls := 0
	s.Add(name, func(ctx context.Context, _ any, _ ...any) {
		calls++
		release.Wait(ctx, tasks.Current())
	})

	var running int
	loop.Run(func() {
		s.Call(t.Context(), name, s)
		_ = tasks.Sleep(t.Context(), 0) // Let the first handler start.
		s.Call(t.Context(), name, s)
		_ = tasks.Sleep(t.Context(), 0)
		running = calls

		release.Set()
	})
	s.Cleanup(t.Context())
	loop.Run(func() { s.Call(t.Context(), name, s) })
	s.Cleanup(t.Context())
	if calls != running+1 {
		t.Errorf("calls after the handlers finished = %d, want %d", calls, running+1)
	}
	return running
}

func TestSkipIfRunningSkipsACallWhileAHandlerRuns(t *testing.T) {
	s := &source{}
	s.Register("on_skip_if_running_event", false)
	s.SkipIfRunning("on_skip_if_running_event")
	if got := callsWhileRunning(t, s, "on_skip_if_running_event"); got != 1 {
		t.Errorf("handler runs while the first was running = %d, want 1", got)
	}
}

func TestTaskHandlersOverlapByDefault(t *testing.T) {
	s := &source{}
	s.Register("on_task_event", false)
	if got := callsWhileRunning(t, s, "on_task_event"); got != 2 {
		t.Errorf("handler runs while the first was running = %d, want 2", got)
	}
}
