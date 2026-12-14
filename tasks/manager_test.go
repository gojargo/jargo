package tasks_test

import (
	"context"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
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
// while it waits in CancelTask has to die.
//
// Canceling a task that waits for a child cancels the child as well, which is
// what ends a cleanup that outlives a single cancel. The child having finished
// by the time the caller has is checked here on top of the scenario.
func TestCancelTaskDoesNotSwallowItsCallersCancellation(t *testing.T) {
	for name, newManager := range managers() {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := newManager()
				defer m.EventLoop().Close()
				var childStarted, releaseChildCleanup tasks.Event
				child := m.CreateTask(t.Context(), "slow_dying_child", func(ctx context.Context) {
					cur := tasks.Current()
					childStarted.Set()
					var never tasks.Event
					never.Wait(ctx, cur)
					// Cleanup that outlives a single cancel: a close handshake,
					// or a send blocked on a dead socket.
					releaseChildCleanup.Wait(context.WithoutCancel(ctx), cur)
				})
				childStarted.Wait(t.Context(), nil)

				var resumed atomic.Bool
				caller := m.CreateTask(t.Context(), "caller", func(ctx context.Context) {
					if err := m.CancelTask(ctx, child, 0); err != nil {
						return
					}
					resumed.Store(true)
				})
				// The caller is suspended in CancelTask.
				synctest.Wait()
				// The caller is canceled, not the child.
				caller.Cancel()
				synctest.Wait()

				if !finished(caller) {
					t.Error("CancelTask swallowed its caller's cancellation: the caller is still waiting")
				}
				if resumed.Load() {
					t.Error("CancelTask swallowed its caller's cancellation: the caller carried on")
				}
				if !finished(child) {
					t.Error("the cancel of the caller did not reach the child it was waiting for")
				}
				releaseChildCleanup.Set()
				await(t, child.Done(), "the child")
				await(t, caller.Done(), "the caller")
			})
		})
	}
}

// finished reports whether task has finished.
func finished(task *tasks.Task) bool {
	select {
	case <-task.Done():
		return true
	default:
		return false
	}
}

// warnings collects what is logged at warning level for the rest of the test.
func warnings(t *testing.T) func() []string {
	t.Helper()
	h := &warningHandler{}
	prev := slog.Default()
	slog.SetDefault(slog.New(h))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return func() []string {
		h.mu.Lock()
		defer h.mu.Unlock()
		return slices.Clone(h.msgs)
	}
}

type warningHandler struct {
	mu   sync.Mutex
	msgs []string
}

func (h *warningHandler) Enabled(_ context.Context, l slog.Level) bool { return l >= slog.LevelWarn }
func (h *warningHandler) WithAttrs([]slog.Attr) slog.Handler           { return h }
func (h *warningHandler) WithGroup(string) slog.Handler                { return h }
func (h *warningHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.msgs = append(h.msgs, r.Message)
	return nil
}

// A task still running when the timeout of CancelTask elapses is canceled a
// second time, which ends a cleanup the first cancel left it in, and CancelTask
// returns once it has finished.
func TestCancelTaskCancelsAgainWhenItsTimeoutElapses(t *testing.T) {
	for name, newManager := range managers() {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				logged := warnings(t)
				m := newManager()
				defer m.EventLoop().Close()
				var started tasks.Event
				var cancels atomic.Int32
				child := m.CreateTask(t.Context(), "stuck_in_cleanup", func(ctx context.Context) {
					cur := tasks.Current()
					started.Set()
					var never tasks.Event
					never.Wait(ctx, cur)
					cancels.Add(1)
					if !never.Wait(context.WithoutCancel(ctx), cur) {
						cancels.Add(1)
					}
				})
				started.Wait(t.Context(), nil)

				var childFinished atomic.Bool
				caller := m.CreateTask(t.Context(), "caller", func(ctx context.Context) {
					if err := m.CancelTask(ctx, child, 50*time.Millisecond); err != nil {
						t.Errorf("CancelTask: %v", err)
					}
					childFinished.Store(finished(child))
				})
				await(t, caller.Done(), "the caller")
				if !childFinished.Load() {
					t.Error("CancelTask returned before the task had finished")
				}
				if n := cancels.Load(); n != 2 {
					t.Errorf("the task was canceled %d times, want 2", n)
				}
				if got, want := logged(), []string{"timed out waiting for task to cancel"}; !slices.Equal(got, want) {
					t.Errorf("logged %q, want %q", got, want)
				}
			})
		})
	}
}

// WaitCanceled sends no cancel of its own: a task canceled once and waited for
// with it is left to finish its cleanup.
func TestWaitCanceledSendsNoSecondCancel(t *testing.T) {
	for name, newManager := range managers() {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := newManager()
				defer m.EventLoop().Close()
				var started, cleanup tasks.Event
				var cleanedUp atomic.Bool
				child := m.CreateTask(t.Context(), "cleans_up", func(ctx context.Context) {
					cur := tasks.Current()
					started.Set()
					var never tasks.Event
					never.Wait(ctx, cur)
					cleanedUp.Store(cleanup.Wait(context.WithoutCancel(ctx), cur))
				})
				started.Wait(t.Context(), nil)

				child.Cancel()
				caller := m.CreateTask(t.Context(), "caller", func(ctx context.Context) {
					if err := m.WaitCanceled(ctx, child, 0); err != nil {
						t.Errorf("WaitCanceled: %v", err)
					}
				})
				synctest.Wait()
				if finished(child) || finished(caller) {
					t.Fatal("the task did not stay in its cleanup")
				}
				cleanup.Set()
				await(t, caller.Done(), "the caller")
				if !cleanedUp.Load() {
					t.Error("the cleanup of the task was cut short by a second cancel")
				}
			})
		})
	}
}

// CancelTask goes on waiting, past its timeout, for a task that carries on
// through every cancel.
func TestCancelTaskWaitsForATaskThatSwallowsEveryCancel(t *testing.T) {
	for name, newManager := range managers() {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := newManager()
				defer m.EventLoop().Close()
				var started, release tasks.Event
				var swallowed atomic.Int32
				child := m.CreateTask(t.Context(), "swallows_cancels", func(ctx context.Context) {
					cur := tasks.Current()
					started.Set()
					for !release.Wait(context.WithoutCancel(ctx), cur) {
						swallowed.Add(1)
					}
				})
				started.Wait(t.Context(), nil)

				caller := m.CreateTask(t.Context(), "caller", func(ctx context.Context) {
					if err := m.CancelTask(ctx, child, 50*time.Millisecond); err != nil {
						t.Errorf("CancelTask: %v", err)
					}
				})
				time.Sleep(300 * time.Millisecond)
				synctest.Wait()
				if finished(caller) {
					t.Error("CancelTask returned while the task was still running")
				}
				if n := swallowed.Load(); n != 2 {
					t.Errorf("the task was canceled %d times, want 2", n)
				}
				release.Set()
				await(t, caller.Done(), "the caller")
				if !finished(child) {
					t.Error("CancelTask returned before the task had finished")
				}
			})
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
