package pipeline_test

import (
	"context"
	"errors"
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
