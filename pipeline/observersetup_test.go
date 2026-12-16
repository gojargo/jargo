package pipeline_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
)

var errNoSink = errors.New("no sink")

// settingUpObserver is set up by the worker it watches. Its setup waits for
// release, or for its context to end, and then fails with err when that is set.
type settingUpObserver struct {
	release tasks.Event
	err     error

	mu       sync.Mutex
	calls    int
	tm       *tasks.Manager
	setUp    bool
	canceled bool
	// beforeSetUp counts the pushes it heard of before it was set up.
	beforeSetUp int
	pushes      int
}

func newSettingUpObserver(hold bool) *settingUpObserver {
	o := &settingUpObserver{}
	if !hold {
		o.release.Set()
	}
	return o
}

func (o *settingUpObserver) Setup(ctx context.Context, tm *tasks.Manager) error {
	o.mu.Lock()
	o.calls++
	o.tm = tm
	o.mu.Unlock()
	if !o.release.Wait(ctx, tasks.Current()) {
		o.mu.Lock()
		o.canceled = true
		o.mu.Unlock()
		return ctx.Err()
	}
	if o.err != nil {
		return o.err
	}
	o.mu.Lock()
	o.setUp = true
	o.mu.Unlock()
	return nil
}

func (o *settingUpObserver) OnPushFrame(processor.FramePushed) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.pushes++
	if !o.setUp {
		o.beforeSetUp++
	}
}

// The observers a worker starts with are set up once, with a task manager,
// before anything is reported to them.
func TestObserversAreSetUpBeforeThePipelineReportsToThem(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := newSettingUpObserver(false)
		w := pipeline.NewWorker(pipeline.New(newStartRecorder(time.Now(), 0)), pipeline.WorkerConfig{
			Params:    pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
			Observers: []processor.Observer{o},
		})
		done := runTask(t, w)
		w.QueueFrame(frames.NewEndFrame())
		waitDoneWithin(t, done, 5*time.Second)

		o.mu.Lock()
		defer o.mu.Unlock()
		if o.calls != 1 {
			t.Errorf("the observer was set up %d times, want once", o.calls)
		}
		if o.tm == nil {
			t.Error("the observer was set up without a task manager")
		}
		if o.pushes == 0 {
			t.Fatal("the observer heard of no push")
		}
		if o.beforeSetUp != 0 {
			t.Errorf("the observer heard of %d pushes before it was set up, want none", o.beforeSetUp)
		}
	})
}

// An observer that blocks while setting up keeps the pipeline from starting:
// the setup timeout gives up on it, and the run ends without the StartFrame
// reaching any processor.
func TestAnObserverBlockingItsSetupTimesTheSetupOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := newSettingUpObserver(true)
		defer o.release.Set()
		recorder := newStartRecorder(time.Now(), 0)
		w := pipeline.NewWorker(pipeline.New(recorder), pipeline.WorkerConfig{
			Params:       pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
			Observers:    []processor.Observer{o},
			SetupTimeout: 100 * time.Millisecond,
		})
		var timeouts atomic.Int64
		event.OnSignal(&w.Registry, pipeline.EventSetupTimeout, func(context.Context) {
			timeouts.Add(1)
		})

		waitDoneWithin(t, runTask(t, w), 5*time.Second)

		if got := timeouts.Load(); got != 1 {
			t.Errorf("the setup timeout was reported %d times, want once", got)
		}
		if _, ok := recorder.startedAt(); ok {
			t.Error("the pipeline started though an observer never finished setting up")
		}
		o.mu.Lock()
		canceled := o.canceled
		o.mu.Unlock()
		if !canceled {
			t.Error("the observer's setup was not told to stop")
		}
		if !w.HasFinished() {
			t.Error("HasFinished() = false, want true")
		}
		mustBeStopped(t, w)
	})
}

// An observer the worker starts with that fails to set up ends the run with its
// error, before the pipeline starts.
func TestAnObserverFailingItsSetupEndsTheRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := newSettingUpObserver(false)
		o.err = errNoSink
		recorder := newStartRecorder(time.Now(), 0)
		w := pipeline.NewWorker(pipeline.New(recorder), pipeline.WorkerConfig{
			Params:    pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
			Observers: []processor.Observer{o},
		})

		var err error
		select {
		case err = <-runTask(t, w):
		case <-time.After(5 * time.Second):
			t.Fatal("the run did not end")
		}
		if !errors.Is(err, errNoSink) {
			t.Errorf("Run() = %v, want the observer's error", err)
		}
		if _, ok := recorder.startedAt(); ok {
			t.Error("the pipeline started though an observer failed to set up")
		}
		if !w.HasFinished() {
			t.Error("HasFinished() = false after the run returned, want true")
		}
	})
}

// orderedSetupObserver blocks in its setup until it is told to stop, racing
// that against tasks woken one by another, and records the order they ran in.
type orderedSetupObserver struct {
	*settingUpObserver
	order []string
	wg    sync.WaitGroup
}

func (o *orderedSetupObserver) Setup(ctx context.Context, tm *tasks.Manager) error {
	names := []string{"X", "Y", "Z"}
	evs := make([]tasks.Event, len(names))
	spawn := func(fn func(ctx context.Context, task *tasks.Task)) {
		o.wg.Add(1)
		tm.CreateTask(context.WithoutCancel(ctx), "test", func(ctx context.Context) {
			defer o.wg.Done()
			fn(ctx, tasks.Current())
		})
	}
	for i, name := range names {
		spawn(func(ctx context.Context, task *tasks.Task) {
			evs[i].Wait(ctx, task)
			o.order = append(o.order, name)
			if i+1 < len(evs) {
				evs[i+1].Set()
			}
		})
	}
	spawn(func(_ context.Context, task *tasks.Task) {
		task.Yield()
		task.Yield()
		// Holding the loop while the setup timeout comes due.
		time.Sleep(30 * time.Millisecond)
		evs[0].Set()
		o.order = append(o.order, "H")
	})
	var never tasks.Event
	never.Wait(ctx, tasks.Current())
	o.order = append(o.order, "setup stopped")
	return ctx.Err()
}

// The setup timeout is one of the loop's: due while another task holds the
// loop, it is observed where the iteration ends, and the setup it stops runs in
// the turn after, behind the tasks made ready before it.
func TestTheSetupTimeoutIsObservedWhereTheIterationEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := &orderedSetupObserver{settingUpObserver: newSettingUpObserver(true)}
		w := pipeline.NewWorker(pipeline.New(newStartRecorder(time.Now(), 0)), pipeline.WorkerConfig{
			Params:       pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
			Observers:    []processor.Observer{o},
			SetupTimeout: 10 * time.Millisecond,
		})
		waitDoneWithin(t, runTask(t, w), 5*time.Second)
		o.wg.Wait()
		if got, want := strings.Join(o.order, ","), "H,X,Y,setup stopped,Z"; got != want {
			t.Errorf("ran in order %q, want %q", got, want)
		}
	})
}
