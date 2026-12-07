package tasks_test

import (
	"context"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/tasks"
)

const waitFor = 5 * time.Second

// await fails the test if done is not closed in time.
func await(t *testing.T, done <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(waitFor):
		t.Fatalf("timed out waiting for %s", what)
	}
}

// log is what the tasks of a test record, in the order they ran. It is not
// synchronized on purpose: only the loop keeps the tasks apart, so the race
// detector fails the test if the loop ever lets two run at once.
type log struct{ entries []string }

func (l *log) add(s string) { l.entries = append(l.entries, s) }

func TestOnlyOneTaskRunsAtATime(t *testing.T) {
	loop := tasks.New(tasks.Config{})
	mgr := tasks.NewManager(loop)
	const count, rounds = 8, 200
	var (
		inside  atomic.Int32
		overlap atomic.Bool
		counter int
		wg      sync.WaitGroup
	)
	for range count {
		wg.Add(1)
		spawn(mgr, func(task *tasks.Task) {
			defer wg.Done()
			for range rounds {
				if inside.Add(1) != 1 {
					overlap.Store(true)
				}
				counter++
				inside.Add(-1)
				task.Yield()
			}
		})
	}
	wg.Wait()
	if overlap.Load() {
		t.Fatal("two tasks ran at the same time")
	}
	loop.Run(func() {
		if counter != count*rounds {
			t.Fatalf("counter = %d, want %d", counter, count*rounds)
		}
	})
}

func TestTasksFirstRunInTheOrderTheyWereStarted(t *testing.T) {
	loop := tasks.New(tasks.Config{})
	mgr := tasks.NewManager(loop)
	var (
		rec log
		wg  sync.WaitGroup
	)
	names := []string{"a", "b", "c", "d", "e", "f"}
	loop.Run(func() {
		for _, name := range names {
			wg.Add(1)
			spawn(mgr, func(*tasks.Task) {
				defer wg.Done()
				rec.add(name)
			})
		}
	})
	wg.Wait()
	loop.Run(func() {
		if !slices.Equal(rec.entries, names) {
			t.Fatalf("ran in order %v, want %v", rec.entries, names)
		}
	})
}

// A task that wakes another and carries on without blocking finishes what it
// is doing before the other runs, however little is left. This is the property
// the processors rely on.
func TestATaskIsNotOvertakenByTheTaskItWakes(t *testing.T) {
	for range 200 {
		loop := tasks.New(tasks.Config{})
		mgr := tasks.NewManager(loop)
		var (
			rec    log
			wake   tasks.Event
			parked tasks.Event
			wg     sync.WaitGroup
		)
		ctx := t.Context()
		wg.Add(2)
		spawn(mgr, func(task *tasks.Task) {
			defer wg.Done()
			parked.Set()
			wake.Wait(ctx, task)
			rec.add("woken")
		})
		spawn(mgr, func(task *tasks.Task) {
			defer wg.Done()
			parked.Wait(ctx, task)
			task.Yield()
			wake.Set()
			rec.add("waker")
		})
		wg.Wait()
		loop.Run(func() {
			if !slices.Equal(rec.entries, []string{"waker", "woken"}) {
				t.Fatalf("order = %v, want the waker to finish first", rec.entries)
			}
		})
	}
}

func TestTasksWokenOneAfterTheOtherRunInThatOrder(t *testing.T) {
	for range 100 {
		loop := tasks.New(tasks.Config{})
		mgr := tasks.NewManager(loop)
		const n = 6
		var (
			rec     log
			wakes   [n]tasks.Event
			waiting atomic.Int32
			wg      sync.WaitGroup
		)
		ctx := t.Context()
		for i := range n {
			wg.Add(1)
			spawn(mgr, func(task *tasks.Task) {
				defer wg.Done()
				waiting.Add(1)
				wakes[i].Wait(ctx, task)
				rec.add(string(rune('a' + i)))
			})
		}
		wg.Add(1)
		spawn(mgr, func(task *tasks.Task) {
			defer wg.Done()
			for waiting.Load() != n {
				task.Yield()
			}
			// Woken from the last to the first, so the order they run in can
			// only come from the order of the wakes.
			for i := n - 1; i >= 0; i-- {
				wakes[i].Set()
			}
		})
		wg.Wait()
		loop.Run(func() {
			if got := strings.Join(rec.entries, ""); got != "fedcba" {
				t.Fatalf("ran in order %q, want %q", got, "fedcba")
			}
		})
	}
}

// A task whose Await returns gets the loop back as asyncio gives it back to a
// task whose socket read or timer completed: observed where the iteration it
// returned in ends, and run a turn after that. The tasks another task woke
// meanwhile keep their place ahead of it. asyncio runs this as C, D, A, E for
// both a socket read and a timer.
func TestAnAwaitThatReturnsGetsTheLoopBackAfterTheIteration(t *testing.T) {
	for _, tc := range []struct {
		name string
		wait func(ctx context.Context, release <-chan struct{})
	}{
		{"read", func(_ context.Context, release <-chan struct{}) { tasks.Await(func() { <-release }) }},
		{"timer", func(ctx context.Context, _ <-chan struct{}) { _ = tasks.Sleep(ctx, time.Millisecond) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			loop := tasks.New(tasks.Config{})
			mgr := tasks.NewManager(loop)
			var (
				rec        log
				e1, e2, e3 tasks.Event
				wg         sync.WaitGroup
			)
			ctx := t.Context()
			chain := func(name string, wait, then *tasks.Event) {
				wg.Add(1)
				spawn(mgr, func(task *tasks.Task) {
					defer wg.Done()
					wait.Wait(ctx, task)
					rec.add(name)
					if then != nil {
						then.Set()
					}
				})
			}
			chain("C", &e1, &e2)
			chain("D", &e2, &e3)
			chain("E", &e3, nil)
			release := make(chan struct{})
			wg.Add(2)
			a := spawn(mgr, func(*tasks.Task) {
				defer wg.Done()
				tc.wait(ctx, release)
				rec.add("A")
			})
			spawn(mgr, func(*tasks.Task) {
				defer wg.Done()
				close(release)
				// Still holding the loop, until A's wait has returned, so it
				// returns before C is woken.
				for !loop.Wants(a) {
					runtime.Gosched()
				}
				e1.Set()
			})
			wg.Wait()
			loop.Run(func() {
				if got := strings.Join(rec.entries, ","); got != "C,D,A,E" {
					t.Fatalf("ran in order %q, want %q", got, "C,D,A,E")
				}
			})
		})
	}
}

func TestAnEventWakesItsWaitersInTheOrderTheyArrived(t *testing.T) {
	loop := tasks.New(tasks.Config{})
	mgr := tasks.NewManager(loop)
	var (
		rec     log
		ev      tasks.Event
		waiting int
		wg      sync.WaitGroup
	)
	ctx := t.Context()
	names := []string{"a", "b", "c", "d"}
	for _, name := range names {
		wg.Add(1)
		spawn(mgr, func(task *tasks.Task) {
			defer wg.Done()
			waiting++
			if !ev.Wait(ctx, task) {
				t.Error("wait ended without the event being set")
			}
			rec.add(name)
		})
	}
	wg.Add(1)
	spawn(mgr, func(task *tasks.Task) {
		defer wg.Done()
		for waiting != len(names) {
			task.Yield()
		}
		ev.Set()
		rec.add("setter")
	})
	wg.Wait()
	loop.Run(func() {
		want := append([]string{"setter"}, names...)
		if !slices.Equal(rec.entries, want) {
			t.Fatalf("order = %v, want %v", rec.entries, want)
		}
	})
	if !ev.IsSet() {
		t.Fatal("the event is not set")
	}
	ev.Clear()
	if ev.IsSet() {
		t.Fatal("the event is still set after Clear")
	}
}

func TestAwaitLetsTheOtherTasksRun(t *testing.T) {
	loop := tasks.New(tasks.Config{})
	mgr := tasks.NewManager(loop)
	release := make(chan struct{})
	ran := make(chan struct{})
	done := make(chan struct{})
	spawn(mgr, func(task *tasks.Task) {
		defer close(done)
		task.Await(func() { <-release })
	})
	spawn(mgr, func(*tasks.Task) { close(ran) })
	await(t, ran, "the second task to run while the first is blocked")
	close(release)
	await(t, done, "the blocked task to finish")
}

func TestAwaitFindsTheTaskOfTheCallingGoroutine(t *testing.T) {
	loop := tasks.New(tasks.Config{})
	mgr := tasks.NewManager(loop)
	release := make(chan struct{})
	ran := make(chan struct{})
	done := make(chan struct{})
	spawn(mgr, func(task *tasks.Task) {
		defer close(done)
		if got := tasks.Current(); got != task {
			t.Errorf("Current() = %p, want the running task %p", got, task)
		}
		tasks.Await(func() { <-release })
		if err := tasks.Sleep(t.Context(), time.Millisecond); err != nil {
			t.Errorf("Sleep: %v", err)
		}
	})
	spawn(mgr, func(*tasks.Task) { close(ran) })
	await(t, ran, "the second task to run while the first is blocked")
	close(release)
	await(t, done, "the blocked task to finish")
	if tasks.Current() != nil {
		t.Fatal("Current() is not nil on a goroutine that is not a task")
	}
}

func TestACanceledWaitTakesTheLoopBack(t *testing.T) {
	loop := tasks.New(tasks.Config{})
	mgr := tasks.NewManager(loop)
	ctx, cancel := context.WithCancel(t.Context())
	var (
		ev      tasks.Event
		wake    tasks.Event
		counter int
		wg      sync.WaitGroup
	)
	wg.Add(2)
	spawn(mgr, func(task *tasks.Task) {
		defer wg.Done()
		if ev.Wait(ctx, task) {
			t.Error("the event wait reported set")
		}
		counter++
	})
	spawn(mgr, func(task *tasks.Task) {
		defer wg.Done()
		if wake.Wait(ctx, task) {
			t.Error("the second wait reported set")
		}
		counter++
	})
	loop.Run(cancel)
	wg.Wait()
	loop.Run(func() {
		if counter != 2 {
			t.Fatalf("counter = %d, want 2", counter)
		}
	})
	// The canceled waiters are gone: a later set or signal has nobody to wake
	// and must not hand the loop to a task that has ended.
	ev.Set()
	wake.Set()
	loop.Run(func() {})
}

func TestAnEventStaysSetUntilCleared(t *testing.T) {
	loop := tasks.New(tasks.Config{})
	mgr := tasks.NewManager(loop)
	var wake tasks.Event
	wake.Set()
	wake.Set()
	done := make(chan struct{})
	spawn(mgr, func(task *tasks.Task) {
		defer close(done)
		if !wake.Wait(t.Context(), task) {
			t.Error("a wait on a set event did not pass")
		}
		wake.Clear()
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		defer cancel()
		if wake.Wait(ctx, task) {
			t.Error("a wait on a cleared event passed")
		}
	})
	await(t, done, "the task")
}

func TestRunIsOneStepAmongTheTasks(t *testing.T) {
	loop := tasks.New(tasks.Config{})
	mgr := tasks.NewManager(loop)
	var (
		counter int
		wg      sync.WaitGroup
	)
	for range 4 {
		wg.Add(1)
		spawn(mgr, func(task *tasks.Task) {
			defer wg.Done()
			for range 100 {
				counter++
				task.Yield()
			}
		})
	}
	for range 4 {
		wg.Go(func() {
			for range 100 {
				loop.Run(func() { counter++ })
			}
		})
	}
	wg.Wait()
	loop.Run(func() {
		// Run nests: from inside the loop it just runs.
		loop.Run(func() { counter++ })
		if counter != 801 {
			t.Fatalf("counter = %d, want 801", counter)
		}
	})
}

func TestRunFromATaskOfAnotherLoopLetsGoOfItsOwn(t *testing.T) {
	a, b := tasks.New(tasks.Config{}), tasks.New(tasks.Config{})
	onA := tasks.NewManager(a)
	ranOnA := make(chan struct{})
	done := make(chan struct{})
	gate := make(chan struct{})
	spawn(onA, func(*tasks.Task) {
		defer close(done)
		b.Run(func() {
			// While this task is inside b, a is free for its other tasks.
			spawn(onA, func(*tasks.Task) { close(ranOnA) })
			tasks.Await(func() { <-gate })
		})
	})
	await(t, ranOnA, "a task of the first loop to run")
	close(gate)
	await(t, done, "the calling task")
}

func TestAStallIsReportedWithTheStackOfTheTask(t *testing.T) {
	stalls := make(chan tasks.Stall, 1)
	loop := tasks.New(tasks.Config{
		StallTimeout: 20 * time.Millisecond,
		OnStall: func(s tasks.Stall) {
			select {
			case stalls <- s:
			default:
			}
		},
	})
	defer loop.Close()
	mgr := tasks.NewManager(loop)
	release := make(chan struct{})
	done := make(chan struct{})
	spawn(mgr, func(*tasks.Task) {
		defer close(done)
		blockWithoutLettingGo(release)
	})
	select {
	case s := <-stalls:
		if s.Held < 20*time.Millisecond {
			t.Errorf("held = %v, want at least the timeout", s.Held)
		}
		if !strings.Contains(s.Stack, "blockWithoutLettingGo") {
			t.Errorf("the stack does not show where the task is blocked:\n%s", s.Stack)
		}
	case <-time.After(waitFor):
		t.Fatal("the stall was not reported")
	}
	close(release)
	await(t, done, "the stalled task")
}

//go:noinline
func blockWithoutLettingGo(release <-chan struct{}) { <-release }

func TestATaskThatLetsGoIsNotAStall(t *testing.T) {
	var stalled atomic.Bool
	loop := tasks.New(tasks.Config{
		StallTimeout: 10 * time.Millisecond,
		OnStall:      func(tasks.Stall) { stalled.Store(true) },
	})
	defer loop.Close()
	mgr := tasks.NewManager(loop)
	done := make(chan struct{})
	spawn(mgr, func(task *tasks.Task) {
		defer close(done)
		task.Await(func() { time.Sleep(60 * time.Millisecond) })
	})
	await(t, done, "the task")
	if stalled.Load() {
		t.Fatal("a task waiting with Await was reported as a stall")
	}
}

func TestWithoutALoopEverythingBlocksPlainly(t *testing.T) {
	var loop *tasks.Loop
	mgr := tasks.NewManager(nil)
	var (
		ev   tasks.Event
		wake tasks.Event
	)
	done := make(chan struct{})
	spawn(mgr, func(task *tasks.Task) {
		defer close(done)
		if task == nil {
			t.Error("a task without a loop is not found by Current")
			return
		}
		if task.Loop() != nil {
			t.Error("a task without a loop has one")
		}
		task.Yield()
		task.Await(func() {})
		if !ev.Wait(t.Context(), task) || !wake.Wait(t.Context(), task) {
			t.Error("a wait ended without its wake")
		}
	})
	ev.Set()
	wake.Set()
	await(t, done, "the goroutine")
	ran := false
	loop.Run(func() { ran = true })
	if !ran {
		t.Fatal("Run on a nil loop did not run the function")
	}
	loop.Close()

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	var unset tasks.Event
	if unset.Wait(ctx, nil) {
		t.Fatal("a wait on a done context reported a wake")
	}
}

// spawn starts fn as a task of m and hands it the task it runs as.
func spawn(m *tasks.Manager, fn func(task *tasks.Task)) *tasks.Task {
	return m.CreateTask(context.Background(), "test", func(context.Context) { fn(tasks.Current()) })
}

// A loop no task ever takes runs nothing in the background, so one built and
// never used (a worker that never runs) leaks nothing even unclosed. The bubble
// fails the test if a goroutine is still running when it returns.
func TestALoopNoTaskTakesStartsNoWatchdog(t *testing.T) {
	synctest.Test(t, func(*testing.T) {
		tasks.New(tasks.Config{})
	})
}

// The watchdog a task started stops when the loop is closed.
func TestClosingALoopStopsItsWatchdog(t *testing.T) {
	synctest.Test(t, func(*testing.T) {
		loop := tasks.New(tasks.Config{})
		m := tasks.NewManager(loop)
		task := spawn(m, func(*tasks.Task) {})
		<-task.Done()
		loop.Close()
	})
}
