package tasks_test

import (
	"context"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/tasks"
)

// The orders these tests pin are asyncio's, taken from running the same
// scenario with asyncio on Python 3.12 and 3.14. Each wait under test is raced
// against a chain of tasks woken one by another (X wakes Y, Y wakes Z), so the
// turn in which the waiter is made ready shows in where it lands in the chain.

// orderTest is the loop, the record and the bookkeeping of one scenario.
type orderTest struct {
	t    *testing.T
	ctx  context.Context
	loop *tasks.Loop
	mgr  *tasks.Manager
	rec  log
	wg   sync.WaitGroup
}

func newOrderTest(t *testing.T) *orderTest {
	t.Helper()
	loop := tasks.New(tasks.Config{})
	t.Cleanup(loop.Close)
	return &orderTest{t: t, ctx: t.Context(), loop: loop, mgr: tasks.NewManager(loop)}
}

// spawn starts fn as a task, handing it its context and its task.
func (o *orderTest) spawn(fn func(ctx context.Context, task *tasks.Task)) *tasks.Task {
	o.wg.Add(1)
	return o.mgr.CreateTask(o.ctx, "test", func(ctx context.Context) {
		defer o.wg.Done()
		fn(ctx, tasks.Current())
	})
}

// chain starts one task per name, each waiting on its event and waking the
// next one's, and returns the first event.
func (o *orderTest) chain(names ...string) *tasks.Event {
	evs := make([]tasks.Event, len(names))
	for i, name := range names {
		o.spawn(func(ctx context.Context, task *tasks.Task) {
			evs[i].Wait(ctx, task)
			o.rec.add(name)
			if i+1 < len(evs) {
				evs[i+1].Set()
			}
		})
	}
	return &evs[0]
}

// build runs fn, which starts the scenario's tasks, as one step on the loop, so
// none of them runs before all are created, as in the asyncio scenario.
func (o *orderTest) build(fn func()) { o.loop.Run(fn) }

// want waits for every task and fails the test unless they ran in order want.
func (o *orderTest) want(want string) {
	o.t.Helper()
	done := make(chan struct{})
	go func() {
		o.wg.Wait()
		close(done)
	}()
	await(o.t, done, "the tasks")
	o.loop.Run(func() {
		if got := strings.Join(o.rec.entries, ","); got != want {
			o.t.Fatalf("ran in order %q, want asyncio's %q", got, want)
		}
	})
}

// asyncio: await t
func TestAWaitForATaskIsWokenInTheTurnAfterItFinishes(t *testing.T) {
	o := newOrderTest(t)
	o.build(func() {
		start := o.chain("X", "Y")
		finisher := o.spawn(func(_ context.Context, task *tasks.Task) {
			task.Yield()
			start.Set()
			o.rec.add("T")
		})
		o.spawn(func(ctx context.Context, _ *tasks.Task) {
			if err := finisher.Wait(ctx); err != nil {
				t.Errorf("Wait: %v", err)
			}
			o.rec.add("W")
		})
	})
	o.want("T,X,W,Y")
}

// asyncio: await asyncio.gather(t_fn())
func TestGatherWakesItsCallerAfterItsCompletionCallback(t *testing.T) {
	o := newOrderTest(t)
	o.build(func() {
		start := o.chain("X", "Y", "Z")
		o.spawn(func(ctx context.Context, _ *tasks.Task) {
			tasks.Gather(ctx, func(context.Context) {
				tasks.Current().Yield()
				start.Set()
				o.rec.add("T")
			})
			o.rec.add("W")
		})
	})
	o.want("T,X,Y,W,Z")
}

// asyncio: await asyncio.wait({t}, timeout=10)
func TestWaitWakesItsCallerAfterItsCompletionCallback(t *testing.T) {
	o := newOrderTest(t)
	o.build(func() {
		start := o.chain("X", "Y", "Z")
		finisher := o.spawn(func(_ context.Context, task *tasks.Task) {
			task.Yield()
			start.Set()
			o.rec.add("T")
		})
		o.spawn(func(ctx context.Context, _ *tasks.Task) {
			if !tasks.Wait(ctx, 10*time.Second, finisher) {
				t.Error("Wait reported the task as not finished")
			}
			o.rec.add("W")
		})
	})
	o.want("T,X,Y,W,Z")
}

// asyncio: waiting on a task that has already finished still takes the turn of
// its completion callback, scheduled when the wait adds it, and wakes the
// caller in the turn after.
func TestWaitOnAFinishedTaskStillTakesItsCallbackTurn(t *testing.T) {
	o := newOrderTest(t)
	o.build(func() {
		finished := o.spawn(func(context.Context, *tasks.Task) { o.rec.add("T") })
		o.spawn(func(_ context.Context, task *tasks.Task) {
			task.Yield() // T runs and finishes.
			o.spawn(func(ctx context.Context, _ *tasks.Task) {
				o.rec.add("W waits")
				if !tasks.Wait(ctx, 0, finished) {
					t.Error("Wait reported the task as not finished")
				}
				o.rec.add("W")
			})
			o.spawn(func(_ context.Context, task *tasks.Task) {
				o.rec.add("X")
				task.Yield()
				o.rec.add("Y")
				task.Yield()
				o.rec.add("Z")
			})
		})
	})
	o.want("T,W waits,X,Y,W,Z")
}

// asyncio: wait_for(t, timeout) on a task wakes as await t does, in the turn
// after it finishes.
func TestAWaitForATaskWithATimeoutIsWokenInTheTurnAfterItFinishes(t *testing.T) {
	o := newOrderTest(t)
	o.build(func() {
		start := o.chain("X", "Y")
		finisher := o.spawn(func(_ context.Context, task *tasks.Task) {
			task.Yield()
			start.Set()
			o.rec.add("T")
		})
		o.spawn(func(ctx context.Context, _ *tasks.Task) {
			if finished, err := finisher.WaitFor(ctx, 10*time.Second); !finished || err != nil {
				t.Errorf("WaitFor = %v, %v", finished, err)
			}
			o.rec.add("W")
		})
	})
	o.want("T,X,W,Y")
}

// asyncio: a task canceled after the event it waits on is set, but before it
// has resumed, is canceled: the cancel wins over the wake it has not taken yet.
func TestACancelLandingBeforeAWokenTaskResumesWins(t *testing.T) {
	o := newOrderTest(t)
	o.build(func() {
		var ev tasks.Event
		waiter := o.spawn(func(ctx context.Context, task *tasks.Task) {
			if ev.Wait(ctx, task) {
				o.rec.add("W woken")
			} else {
				o.rec.add("W canceled")
			}
		})
		o.spawn(func(_ context.Context, task *tasks.Task) {
			task.Yield() // W is waiting.
			ev.Set()
			waiter.Cancel()
			o.rec.add("S set and canceled")
		})
	})
	o.want("S set and canceled,W canceled")
}

// asyncio: a task that still holds an asyncio.Lock it released waits behind
// the tasks already waiting for it.
func TestAMutexIsTakenInTheOrderItWasAskedFor(t *testing.T) {
	o := newOrderTest(t)
	o.build(func() {
		var mu tasks.Mutex
		o.spawn(func(_ context.Context, task *tasks.Task) {
			mu.Lock()
			task.Yield()
			task.Yield()
			mu.Unlock()
			mu.Lock()
			o.rec.add("A")
			mu.Unlock()
		})
		for _, name := range []string{"B", "C"} {
			o.spawn(func(_ context.Context, task *tasks.Task) {
				task.Yield()
				mu.Lock()
				o.rec.add(name)
				mu.Unlock()
			})
		}
	})
	o.want("B,C,A")
}

// asyncio: lock.release() makes the first waiter ready at once.
func TestUnlockingAMutexWakesItsWaiterInTheNextTurn(t *testing.T) {
	o := newOrderTest(t)
	o.build(func() {
		start := o.chain("X", "Y")
		var mu tasks.Mutex
		o.spawn(func(_ context.Context, task *tasks.Task) {
			mu.Lock()
			task.Yield()
			task.Yield()
			start.Set()
			mu.Unlock()
			o.rec.add("A")
		})
		o.spawn(func(_ context.Context, task *tasks.Task) {
			task.Yield()
			mu.Lock()
			o.rec.add("B")
			mu.Unlock()
		})
	})
	o.want("A,X,B,Y")
}

// asyncio: await asyncio.wait_for(ev.wait(), timeout=10)
func TestWaitForAnEventIsWokenInTheTurnAfterTheSet(t *testing.T) {
	o := newOrderTest(t)
	o.build(func() {
		start := o.chain("X", "Y")
		var ev tasks.Event
		o.spawn(func(ctx context.Context, task *tasks.Task) {
			if set, err := ev.WaitFor(ctx, task, 10*time.Second); !set || err != nil {
				t.Errorf("WaitFor = %v, %v", set, err)
			}
			o.rec.add("W")
		})
		o.spawn(func(_ context.Context, task *tasks.Task) {
			task.Yield()
			start.Set()
			ev.Set()
			o.rec.add("S")
		})
	})
	o.want("S,X,W,Y")
}

// asyncio: a wait_for whose timeout is due while another task holds the loop
// is observed where the iteration ends, like any due timer, and its task then
// takes one more turn to wake.
func TestATimeoutIsObservedWhereTheIterationEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := newOrderTest(t)
		o.build(func() {
			start := o.chain("X", "Y", "Z")
			var ev tasks.Event
			o.spawn(func(ctx context.Context, task *tasks.Task) {
				if set, err := ev.WaitFor(ctx, task, time.Millisecond); set || err != nil {
					t.Errorf("WaitFor = %v, %v, want a timeout", set, err)
				}
				o.rec.add("W timeout")
			})
			o.spawn(func(_ context.Context, task *tasks.Task) {
				task.Yield()
				// Holding the loop while the timeout comes due.
				time.Sleep(10 * time.Millisecond)
				start.Set()
				o.rec.add("K")
			})
		})
		o.want("K,X,Y,W timeout,Z")
	})
}

// asyncio: t.cancel() makes the task ready at once, and the canceling task's
// wait_for(t) is woken in the turn after the task has finished.
func TestCancelingATaskWakesItAndThenItsCanceler(t *testing.T) {
	o := newOrderTest(t)
	o.build(func() {
		start := o.chain("X", "Y", "Z")
		victim := o.spawn(func(ctx context.Context, task *tasks.Task) {
			var never tasks.Event
			never.Wait(ctx, task)
			o.rec.add("T")
			start.Set()
		})
		o.spawn(func(ctx context.Context, task *tasks.Task) {
			task.Yield()
			victim.Cancel()
			o.rec.add("C cancels")
			if err := o.mgr.CancelTask(ctx, victim, 10*time.Second); err != nil {
				t.Errorf("CancelTask: %v", err)
			}
			o.rec.add("C")
		})
	})
	o.want("C cancels,T,X,C,Y,Z")
}

// asyncio: a task canceled while it waits for a Lock leaves the queue, and one
// canceled after the lock was handed to it passes the lock on.
func TestACanceledMutexWaiterPassesTheLockOn(t *testing.T) {
	for _, tc := range []struct {
		name         string
		afterRelease bool
		want         string
	}{
		{"while queued", false, "A cancels B,A releases,B canceled,C"},
		{"after release", true, "A releases,A cancels B,B canceled,C"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := newOrderTest(t)
			var mu tasks.Mutex
			o.build(func() {
				var b *tasks.Task
				o.spawn(func(_ context.Context, task *tasks.Task) {
					mu.Lock()
					task.Yield()
					task.Yield()
					if !tc.afterRelease {
						b.Cancel()
						o.rec.add("A cancels B")
					}
					mu.Unlock()
					o.rec.add("A releases")
					if tc.afterRelease {
						b.Cancel()
						o.rec.add("A cancels B")
					}
				})
				other := func(name string) *tasks.Task {
					return o.spawn(func(ctx context.Context, task *tasks.Task) {
						task.Yield()
						if mu.Acquire(ctx) != nil {
							o.rec.add(name + " canceled")
							return
						}
						o.rec.add(name)
						mu.Unlock()
					})
				}
				b = other("B")
				other("C")
			})
			o.want(tc.want)
		})
	}
}
