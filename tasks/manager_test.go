package tasks_test

import (
	"context"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gojargo/jargo/tasks"
)

// managers yields a manager with a loop and one without, since a manager has
// to behave the same either way.
func managers() map[string]func() *tasks.Manager {
	return map[string]func() *tasks.Manager{
		"loop":     func() *tasks.Manager { return tasks.NewManager(tasks.New(tasks.Config{})) },
		"parallel": func() *tasks.Manager { return tasks.NewManager(nil) },
	}
}

// A task canceled before it has run at all never runs its function.
func TestCancelBeforeRunNeverRunsTheFunction(t *testing.T) {
	loop := tasks.New(tasks.Config{})
	m := tasks.NewManager(loop)
	var ran atomic.Bool
	var task *tasks.Task
	// Created and canceled in one step of the loop, so the task cannot have
	// started in between.
	loop.Run(func() {
		task = m.CreateTask(t.Context(), "never_runs", func(context.Context) { ran.Store(true) })
		task.Cancel()
	})
	await(t, task.Done(), "the canceled task to finish")
	if ran.Load() {
		t.Fatal("the function of a task canceled before it started ran")
	}
	if n := len(m.CurrentTasks()); n != 0 {
		t.Fatalf("%d tasks still tracked, want 0", n)
	}
}

// A task canceled after it started still runs its own cleanup.
func TestCancelAfterStartReachesTheFunction(t *testing.T) {
	for name, newManager := range managers() {
		t.Run(name, func(t *testing.T) {
			m := newManager()
			started := make(chan struct{})
			var cleanupRan atomic.Bool
			task := m.CreateTask(t.Context(), "long_handler", func(ctx context.Context) {
				close(started)
				if err := tasks.Sleep(ctx, 10*time.Second); err != nil {
					cleanupRan.Store(true)
				}
			})
			await(t, started, "the task to start")
			if err := m.CancelTask(t.Context(), task, 0); err != nil {
				t.Fatalf("CancelTask: %v", err)
			}
			if !cleanupRan.Load() {
				t.Fatal("the cancellation did not reach the function")
			}
		})
	}
}

func TestATaskRunsToCompletion(t *testing.T) {
	for name, newManager := range managers() {
		t.Run(name, func(t *testing.T) {
			m := newManager()
			var result atomic.Int32
			task := m.CreateTask(t.Context(), "returns_value", func(context.Context) { result.Store(42) })
			if err := task.Wait(t.Context()); err != nil {
				t.Fatalf("Wait: %v", err)
			}
			if got := result.Load(); got != 42 {
				t.Fatalf("result = %d, want 42", got)
			}
			if task.Name() != "returns_value" {
				t.Fatalf("name = %q", task.Name())
			}
		})
	}
}

// Tasks that share a name are each tracked separately.
func TestSameNameTasksAreTrackedIndependently(t *testing.T) {
	for name, newManager := range managers() {
		t.Run(name, func(t *testing.T) {
			m := newManager()
			var (
				bothRunning tasks.Event
				release     tasks.Event
				running     atomic.Int32
			)
			handler := func(ctx context.Context) {
				if running.Add(1) == 2 {
					bothRunning.Set()
				}
				release.Wait(ctx, tasks.Current())
			}
			task1 := m.CreateTask(t.Context(), "svc::runFunctionCall", handler)
			task2 := m.CreateTask(t.Context(), "svc::runFunctionCall", handler)
			if !bothRunning.Wait(t.Context(), nil) {
				t.Fatal("the tasks did not both start")
			}

			current := m.CurrentTasks()
			if len(current) != 2 || !slices.Contains(current, task1) || !slices.Contains(current, task2) {
				t.Fatalf("current tasks = %v, want both tasks", current)
			}

			release.Set()
			await(t, task1.Done(), "the first task")
			await(t, task2.Done(), "the second task")
			if n := len(m.CurrentTasks()); n != 0 {
				t.Fatalf("%d tasks still tracked, want 0", n)
			}
		})
	}
}

// CancelTask does not swallow the caller's own cancellation: a caller canceled
// while it waits for a child that is slow to die gives the wait up.
func TestCancelTaskGivesUpWhenItsCallerIsCanceled(t *testing.T) {
	for name, newManager := range managers() {
		t.Run(name, func(t *testing.T) {
			m := newManager()
			childStarted := make(chan struct{})
			releaseChild := make(chan struct{})
			child := m.CreateTask(t.Context(), "slow_dying_child", func(ctx context.Context) {
				close(childStarted)
				tasks.Await(func() { <-ctx.Done() })
				// Cleanup that outlives the cancel: a close handshake, or a send
				// blocked on a dead socket.
				tasks.Await(func() { <-releaseChild })
			})
			await(t, childStarted, "the child to start")

			var resumed atomic.Bool
			waiting := make(chan struct{})
			caller := m.CreateTask(t.Context(), "caller", func(ctx context.Context) {
				close(waiting)
				if err := m.CancelTask(ctx, child, 0); err != nil {
					return
				}
				resumed.Store(true)
			})
			await(t, waiting, "the caller to start")
			time.Sleep(50 * time.Millisecond)

			// The caller is canceled, not the child.
			caller.Cancel()
			await(t, caller.Done(), "the canceled caller to finish")
			if resumed.Load() {
				t.Error("CancelTask swallowed its caller's cancellation: the caller carried on")
			}
			close(releaseChild)
			await(t, child.Done(), "the child")
		})
	}
}

// The child's own cancellation is absorbed: CancelTask returns no error for it.
func TestCancelTaskAbsorbsTheChildsCancellation(t *testing.T) {
	for name, newManager := range managers() {
		t.Run(name, func(t *testing.T) {
			m := newManager()
			task := m.CreateTask(t.Context(), "long_handler", func(ctx context.Context) {
				_ = tasks.Sleep(ctx, 10*time.Second)
			})
			if err := m.CancelTask(t.Context(), task, 0); err != nil {
				t.Fatalf("CancelTask: %v", err)
			}
			select {
			case <-task.Done():
			default:
				t.Fatal("the task had not finished when CancelTask returned")
			}
		})
	}
}

// A caller that is already canceled still gets through the rest of its
// cleanup: canceling a child there is not a fresh cancellation of the caller.
func TestAnAlreadyCanceledCallerFinishesItsCleanup(t *testing.T) {
	for name, newManager := range managers() {
		t.Run(name, func(t *testing.T) {
			m := newManager()
			steps := make(chan string, 2)
			started := make(chan struct{})
			caller := m.CreateTask(t.Context(), "caller", func(ctx context.Context) {
				child := m.CreateTask(context.WithoutCancel(ctx), "child", func(ctx context.Context) {
					tasks.Await(func() { <-ctx.Done() })
				})
				close(started)
				tasks.Await(func() { <-ctx.Done() })
				// From here the caller is canceled and tearing down.
				if err := m.CancelTask(ctx, child, 0); err != nil {
					return
				}
				steps <- "cancel_task returned"
				_ = tasks.Sleep(context.WithoutCancel(ctx), 0)
				steps <- "cleanup finished"
			})
			await(t, started, "the caller to start")
			caller.Cancel()
			await(t, caller.Done(), "the caller")
			close(steps)
			var got []string
			for s := range steps {
				got = append(got, s)
			}
			if want := []string{"cancel_task returned", "cleanup finished"}; !slices.Equal(got, want) {
				t.Fatalf("steps = %v, want %v", got, want)
			}
		})
	}
}

// A task that asks to cancel itself carries on instead of waiting for itself.
func TestCancelingTheRunningTaskIsIgnored(t *testing.T) {
	for name, newManager := range managers() {
		t.Run(name, func(t *testing.T) {
			m := newManager()
			steps := make(chan string, 2)
			var canceled atomic.Bool
			task := m.CreateTask(t.Context(), "self_canceller", func(ctx context.Context) {
				steps <- "before"
				if err := m.CancelTask(ctx, tasks.Current(), 0); err != nil {
					t.Errorf("CancelTask: %v", err)
				}
				canceled.Store(ctx.Err() != nil)
				steps <- "after"
			})
			await(t, task.Done(), "the task")
			close(steps)
			var got []string
			for s := range steps {
				got = append(got, s)
			}
			if want := []string{"before", "after"}; !slices.Equal(got, want) {
				t.Fatalf("steps = %v, want %v", got, want)
			}
			if canceled.Load() {
				t.Fatal("the task was canceled by its own request")
			}
		})
	}
}

func TestCancelTaskGivesUpAfterItsTimeout(t *testing.T) {
	for name, newManager := range managers() {
		t.Run(name, func(t *testing.T) {
			m := newManager()
			release := make(chan struct{})
			started := make(chan struct{})
			task := m.CreateTask(t.Context(), "ignores_cancel", func(context.Context) {
				close(started)
				tasks.Await(func() { <-release })
			})
			await(t, started, "the task to start")
			begin := time.Now()
			if err := m.CancelTask(t.Context(), task, 30*time.Millisecond); err != nil {
				t.Fatalf("CancelTask: %v", err)
			}
			if waited := time.Since(begin); waited > 2*time.Second {
				t.Fatalf("CancelTask waited %v for a task that ignores its cancel", waited)
			}
			close(release)
			await(t, task.Done(), "the task")
		})
	}
}

func TestAPanicEndsTheTaskNotTheProcess(t *testing.T) {
	for name, newManager := range managers() {
		t.Run(name, func(t *testing.T) {
			m := newManager()
			task := m.CreateTask(t.Context(), "panics", func(context.Context) {
				panic("boom") //nolint:forbidigo // the failure under test
			})
			await(t, task.Done(), "the panicking task")
			if n := len(m.CurrentTasks()); n != 0 {
				t.Fatalf("%d tasks still tracked, want 0", n)
			}
		})
	}
}

func TestGatherWaitsForEveryFunction(t *testing.T) {
	for name, newManager := range managers() {
		t.Run(name, func(t *testing.T) {
			m := newManager()
			var order []string
			task := m.CreateTask(t.Context(), "gatherer", func(ctx context.Context) {
				var fns []func(context.Context)
				for _, name := range []string{"a", "b", "c"} {
					fns = append(fns, func(ctx context.Context) {
						_ = tasks.Sleep(ctx, time.Millisecond)
						if m.EventLoop() != nil {
							order = append(order, name)
						}
					})
				}
				tasks.Gather(ctx, fns...)
				if m.EventLoop() != nil && len(order) != 3 {
					t.Errorf("gathered %v, want all three", order)
				}
			})
			await(t, task.Done(), "the gathering task")
		})
	}
}

func TestAQueueHandsItemsOverInOrder(t *testing.T) {
	for name, newManager := range managers() {
		t.Run(name, func(t *testing.T) {
			m := newManager()
			q := tasks.NewQueue[int]()
			got := make(chan int, 3)
			task := m.CreateTask(t.Context(), "consumer", func(ctx context.Context) {
				self := tasks.Current()
				for range 3 {
					v, ok := q.Get(ctx, self)
					if !ok {
						return
					}
					got <- v
				}
			})
			if _, ok := q.GetNowait(); ok {
				t.Fatal("an empty queue handed out an item")
			}
			for i := 1; i <= 3; i++ {
				q.Put(i)
			}
			await(t, task.Done(), "the consumer")
			close(got)
			var items []int
			for v := range got {
				items = append(items, v)
			}
			if !slices.Equal(items, []int{1, 2, 3}) {
				t.Fatalf("items = %v, want [1 2 3]", items)
			}
			if q.Len() != 0 {
				t.Fatalf("len = %d, want 0", q.Len())
			}
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			if _, ok := q.Get(ctx, nil); ok {
				t.Fatal("a wait on a done context handed out an item")
			}
		})
	}
}

// A task runs in the context it was created with, values included.
func TestATaskRunsInTheContextItWasCreatedWith(t *testing.T) {
	type marker struct{}
	for name, newManager := range managers() {
		t.Run(name, func(t *testing.T) {
			mgr := newManager()
			seenBy := func(ctx context.Context) any {
				seen := make(chan any, 1)
				task := mgr.CreateTask(ctx, "read", func(ctx context.Context) { seen <- ctx.Value(marker{}) })
				if err := task.Wait(t.Context()); err != nil {
					t.Fatalf("Wait: %v", err)
				}
				return <-seen
			}

			if got := seenBy(context.WithValue(t.Context(), marker{}, "set")); got != "set" {
				t.Errorf("value seen by the task = %v, want the one in its context", got)
			}
			if got := seenBy(t.Context()); got != nil {
				t.Errorf("value seen by a task created without it = %v, want none", got)
			}
		})
	}
}

func TestWaitForTellsATimeoutFromASetEvent(t *testing.T) {
	for name, newManager := range managers() {
		t.Run(name, func(t *testing.T) {
			mgr := newManager()
			var ev tasks.Event
			type result struct {
				set bool
				err error
			}
			results := make(chan result, 3)
			ctx, cancel := context.WithCancel(t.Context())
			waiter := mgr.CreateTask(ctx, "waiter", func(ctx context.Context) {
				task := tasks.Current()
				set, err := ev.WaitFor(ctx, task, 20*time.Millisecond)
				results <- result{set, err}
				ev.Set()
				set, err = ev.WaitFor(ctx, task, time.Minute)
				results <- result{set, err}
				ev.Clear()
				cancel()
				set, err = ev.WaitFor(ctx, task, time.Minute)
				results <- result{set, err}
			})
			if err := waiter.Wait(t.Context()); err != nil {
				t.Fatalf("Wait: %v", err)
			}

			if r := <-results; r.set || r.err != nil {
				t.Errorf("a wait that timed out = %+v, want unset and no error", r)
			}
			if r := <-results; !r.set || r.err != nil {
				t.Errorf("a wait on a set event = %+v, want set", r)
			}
			if r := <-results; r.set || r.err == nil {
				t.Errorf("a wait ended by its context = %+v, want the context's error", r)
			}
		})
	}
}
