package tasks_test

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/tasks"
)

// The orders these tests pin are asyncio's, taken from running the same
// scenario with asyncio on Python 3.12 and 3.14. Python 3.11 wakes the caller
// of wait_for a turn later, and is not what is pinned here. Each wait under test is raced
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

// stuck starts a task T that takes a first cancel and then waits in its cleanup
// on an event nobody sets. A second cancel ends that, and sets onSecond if
// there is one.
func (o *orderTest) stuck(onSecond *tasks.Event) *tasks.Task {
	return o.spawn(func(ctx context.Context, task *tasks.Task) {
		_ = tasks.Sleep(ctx, time.Hour)
		o.rec.add("T cancel 1")
		var never tasks.Event
		if !never.Wait(context.WithoutCancel(ctx), task) {
			o.rec.add("T cancel 2")
			if onSecond != nil {
				onSecond.Set()
			}
		}
	})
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

// asyncio: t.cancel() sent a second time ends the wait the task is in by then,
// and makes it ready at once, as the first did.
func TestASecondCancelEndsTheWaitOfATaskInItsCleanup(t *testing.T) {
	o := newOrderTest(t)
	o.build(func() {
		start := o.chain("X", "Y", "Z")
		victim := o.stuck(nil)
		o.spawn(func(_ context.Context, task *tasks.Task) {
			task.Yield()
			victim.Cancel()
			o.rec.add("K cancel 1")
			task.Yield()
			victim.Cancel()
			o.rec.add("K cancel 2")
			start.Set()
		})
	})
	o.want("K cancel 1,T cancel 1,K cancel 2,T cancel 2,X,Y,Z")
}

// asyncio: a task canceled while it waits in cancel_task is not woken. The
// cancel goes to the task it waits for, and it is woken in the turn after that
// task has finished, with or without a timeout.
func TestACancelOfTheCancelerGoesToTheTaskItWaitsFor(t *testing.T) {
	for _, timeout := range []time.Duration{0, 5 * time.Second} {
		t.Run(timeout.String(), func(t *testing.T) {
			o := newOrderTest(t)
			o.build(func() {
				start := o.chain("X", "Y", "Z", "Q")
				victim := o.stuck(start)
				canceler := o.spawn(func(ctx context.Context, task *tasks.Task) {
					task.Yield()
					o.rec.add("C cancels T")
					if err := o.mgr.CancelTask(ctx, victim, timeout); err == nil {
						o.rec.add("C carried on")
						return
					}
					o.rec.add("C canceled")
				})
				o.spawn(func(_ context.Context, task *tasks.Task) {
					for range 4 {
						task.Yield()
					}
					canceler.Cancel()
					o.rec.add("K cancels C")
				})
			})
			o.want("C cancels T,T cancel 1,K cancels C,T cancel 2,X,C canceled,Y,Z,Q")
		})
	}
}

// asyncio: the timeout of cancel_task, due while another task holds the loop,
// is observed where the iteration ends, and its callback cancels the task
// again: that task runs in the turn after, and the canceler in the turn after
// it has finished.
func TestTheTimeoutOfCancelTaskCancelsTheTaskAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := newOrderTest(t)
		o.build(func() {
			start := o.chain("X", "Y", "Z", "Q")
			victim := o.stuck(nil)
			o.spawn(func(ctx context.Context, _ *tasks.Task) {
				o.rec.add("C cancels T")
				if err := o.mgr.CancelTask(ctx, victim, 10*time.Millisecond); err != nil {
					t.Errorf("CancelTask: %v", err)
				}
				o.rec.add("C returned")
			})
			o.spawn(func(_ context.Context, task *tasks.Task) {
				task.Yield()
				task.Yield()
				// Holding the loop while the timeout comes due.
				time.Sleep(30 * time.Millisecond)
				start.Set()
				o.rec.add("H")
			})
		})
		o.want("C cancels T,T cancel 1,H,X,Y,T cancel 2,Z,C returned,Q")
	})
}

// asyncio: a second cancel that lands after the event the task waits on in its
// cleanup is set, but before the task has resumed, wins over that wake.
func TestASecondCancelWinsOverAWakeNotYetTaken(t *testing.T) {
	o := newOrderTest(t)
	o.build(func() {
		var ev tasks.Event
		victim := o.spawn(func(ctx context.Context, task *tasks.Task) {
			_ = tasks.Sleep(ctx, time.Hour)
			o.rec.add("T cancel 1")
			if ev.Wait(context.WithoutCancel(ctx), task) {
				o.rec.add("T cleanup done")
			} else {
				o.rec.add("T cancel 2")
			}
		})
		o.spawn(func(_ context.Context, task *tasks.Task) {
			task.Yield()
			victim.Cancel()
			task.Yield()
			ev.Set()
			victim.Cancel()
			o.rec.add("K set and cancel 2")
		})
	})
	o.want("T cancel 1,K set and cancel 2,T cancel 2")
}

// asyncio: a task canceled while it runs gets the cancel in its next wait that
// suspends it, and not in one that does not.
func TestACancelOfARunningTaskEndsItsNextWait(t *testing.T) {
	o := newOrderTest(t)
	o.build(func() {
		o.spawn(func(ctx context.Context, task *tasks.Task) {
			detached := context.WithoutCancel(ctx)
			task.Cancel()
			o.rec.add("T canceled itself")
			var set, never tasks.Event
			set.Set()
			if set.Wait(detached, task) {
				o.rec.add("T passed a set event")
			}
			if !never.Wait(detached, task) {
				o.rec.add("T canceled at the wait")
			}
		})
	})
	o.want("T canceled itself,T passed a set event,T canceled at the wait")
}

// asyncio: a task canceled while it awaits another is not woken. The cancel
// goes to the task it awaits, and it is woken in the turn after that task has
// finished.
func TestACancelOfAWaiterGoesToTheTaskItWaitsFor(t *testing.T) {
	o := newOrderTest(t)
	o.build(func() {
		start := o.chain("X", "Y", "Z")
		awaited := o.spawn(func(ctx context.Context, task *tasks.Task) {
			var never tasks.Event
			never.Wait(ctx, task)
			o.rec.add("T canceled")
			start.Set()
		})
		waiter := o.spawn(func(ctx context.Context, _ *tasks.Task) {
			if awaited.Wait(ctx) == nil {
				o.rec.add("W carried on")
				return
			}
			o.rec.add("W canceled")
		})
		o.spawn(func(_ context.Context, task *tasks.Task) {
			task.Yield()
			waiter.Cancel()
			o.rec.add("K cancels W")
		})
	})
	o.want("K cancels W,T canceled,X,W canceled,Y,Z")
}

// asyncio: wait_for(t, timeout) cancels the task when the timeout elapses and
// goes on waiting for it. The timeout's callback runs where the iteration
// ends, the task in the turn after, and the waiter in the turn after the task
// has finished.
func TestTheTimeoutOfAWaitForATaskCancelsIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := newOrderTest(t)
		o.build(func() {
			start := o.chain("X", "Y", "Z", "Q")
			awaited := o.spawn(func(ctx context.Context, task *tasks.Task) {
				var never tasks.Event
				never.Wait(ctx, task)
				o.rec.add("T canceled")
			})
			o.spawn(func(ctx context.Context, _ *tasks.Task) {
				finished, err := awaited.WaitFor(ctx, 10*time.Millisecond)
				if finished || err != nil {
					t.Errorf("WaitFor = %v, %v, want a timeout", finished, err)
				}
				select {
				case <-awaited.Done():
					o.rec.add("W timeout, T done")
				default:
					o.rec.add("W timeout, T running")
				}
			})
			o.spawn(func(_ context.Context, task *tasks.Task) {
				task.Yield()
				task.Yield()
				// Holding the loop while the timeout comes due.
				time.Sleep(30 * time.Millisecond)
				start.Set()
				o.rec.add("H")
			})
		})
		o.want("H,X,Y,T canceled,Z,W timeout, T done,Q")
	})
}

// asyncio: wait_for(coroutine, timeout) runs the coroutine in the caller's
// task. Its timeout is observed where the iteration ends and ends the wait the
// coroutine is in, so the caller runs in the turn after. A wait for another
// task passes the timeout on to that task as a cancel and ends once it has
// finished.
func TestTheTimeoutOfAWaitForEndsTheWaitItsFunctionIsIn(t *testing.T) {
	for _, tc := range []struct {
		name, want string
		onTask     bool
	}{
		{"on an event", "ready runs,H,X,Y,ready canceled,W timeout,Z,Q", false},
		{"on a task", "ready runs,H,X,Y,T canceled,Z,ready canceled,W timeout,Q", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				o := newOrderTest(t)
				o.build(func() {
					start := o.chain("X", "Y", "Z", "Q")
					var never tasks.Event
					var awaited *tasks.Task
					if tc.onTask {
						awaited = o.spawn(func(ctx context.Context, task *tasks.Task) {
							never.Wait(ctx, task)
							o.rec.add("T canceled")
						})
					}
					o.spawn(func(ctx context.Context, task *tasks.Task) {
						timedOut := tasks.WaitFor(ctx, 10*time.Millisecond, func(ctx context.Context) {
							o.rec.add("ready runs")
							if awaited != nil {
								_ = awaited.Wait(ctx)
							} else {
								never.Wait(ctx, task)
							}
							o.rec.add("ready canceled")
						})
						if !timedOut {
							t.Error("WaitFor reported no timeout")
						}
						o.rec.add("W timeout")
					})
					o.spawn(func(_ context.Context, task *tasks.Task) {
						task.Yield()
						task.Yield()
						// Holding the loop while the timeout comes due.
						time.Sleep(30 * time.Millisecond)
						start.Set()
						o.rec.add("H")
					})
				})
				o.want(tc.want)
			})
		})
	}
}

// A WaitFor whose function returns in time reports no timeout, with or without
// a loop.
func TestAWaitForThatReturnsInTimeDoesNotTimeOut(t *testing.T) {
	for name, newManager := range managers() {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := newManager()
				defer m.EventLoop().Close()
				var inTime, late atomic.Bool
				task := m.CreateTask(t.Context(), "waits", func(ctx context.Context) {
					inTime.Store(!tasks.WaitFor(ctx, time.Second, func(ctx context.Context) {
						_ = tasks.Sleep(ctx, time.Millisecond)
					}))
					late.Store(tasks.WaitFor(ctx, time.Second, func(ctx context.Context) {
						_ = tasks.Sleep(ctx, time.Hour)
					}))
				})
				await(t, task.Done(), "the task")
				if !inTime.Load() {
					t.Error("a function that returned in time was reported as timed out")
				}
				if !late.Load() {
					t.Error("a function that outlasted the timeout was not reported")
				}
			})
		})
	}
}
