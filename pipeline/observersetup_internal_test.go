package pipeline

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
)

var errSetupFailed = errors.New("setup failed")

// setupRecordingObserver records its setups, and whether it was set up when
// each frame reached it.
type setupRecordingObserver struct {
	failSetup bool
	// finishSetup holds a setup until it is closed.
	finishSetup chan struct{}
	// setupStarted gets a value as each setup begins.
	setupStarted chan struct{}
	// pushes gets a value as each push is delivered.
	pushes chan struct{}

	mu              sync.Mutex
	setupCalls      int
	isSetUp         bool
	setUpWhenPushed []bool
	tm              *tasks.Manager
}

func newSetupRecordingObserver(holdSetup, failSetup bool) *setupRecordingObserver {
	o := &setupRecordingObserver{
		failSetup:    failSetup,
		finishSetup:  make(chan struct{}),
		setupStarted: make(chan struct{}, 8),
		pushes:       make(chan struct{}, 8),
	}
	if !holdSetup {
		close(o.finishSetup)
	}
	return o
}

func (o *setupRecordingObserver) Setup(ctx context.Context, tm *tasks.Manager) error {
	o.mu.Lock()
	o.setupCalls++
	o.tm = tm
	o.mu.Unlock()
	o.setupStarted <- struct{}{}
	select {
	case <-o.finishSetup:
	case <-ctx.Done():
		return ctx.Err()
	}
	if o.failSetup {
		return errSetupFailed
	}
	o.mu.Lock()
	o.isSetUp = true
	o.mu.Unlock()
	return nil
}

func (o *setupRecordingObserver) OnPushFrame(processor.FramePushed) {
	o.mu.Lock()
	o.setUpWhenPushed = append(o.setUpWhenPushed, o.isSetUp)
	o.mu.Unlock()
	o.pushes <- struct{}{}
}

func (o *setupRecordingObserver) state() (calls int, setUp bool, whenPushed []bool, tm *tasks.Manager) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.setupCalls, o.isSetUp, append([]bool(nil), o.setUpWhenPushed...), o.tm
}

// startedProxy is a proxy started and set up with no observers, the way a
// worker leaves it before any observer is added at run time.
func startedProxy(t *testing.T) (*observerProxy, *tasks.Manager) {
	t.Helper()
	tm := tasks.NewManager(nil)
	p := newObserverProxy(nil)
	p.start(tm)
	if err := p.setupObservers(t.Context()); err != nil {
		t.Fatalf("setupObservers() = %v", err)
	}
	t.Cleanup(p.stop)
	return p, tm
}

func pushText(p *observerProxy) {
	p.OnPushFrame(processor.FramePushed{Frame: frames.NewTextFrame("hello"), Direction: processor.Downstream})
}

func receive(t *testing.T, ch chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

// TestAnObserverIsSetUpBeforeItsEvents checks an observer added at run time is
// set up on its own task, with the worker's task manager, before any report
// reaches it.
func TestAnObserverIsSetUpBeforeItsEvents(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, tm := startedProxy(t)
		o := newSetupRecordingObserver(true, false)
		p.add(o)
		pushText(p)
		receive(t, o.setupStarted, "the setup to begin")
		if _, _, pushed, _ := o.state(); len(pushed) != 0 {
			t.Fatalf("the observer was told about %d pushes while setting up, want none", len(pushed))
		}

		close(o.finishSetup)
		receive(t, o.pushes, "the push")
		_, _, pushed, gotTM := o.state()
		if len(pushed) != 1 || !pushed[0] {
			t.Errorf("set up when pushed = %v, want [true]", pushed)
		}
		if gotTM != tm {
			t.Error("the observer was not set up with the worker's task manager")
		}
	})
}

// TestAnObserverThatFailsSetupKeepsReceivingFrames checks a failed setup is
// logged and the observer gets its reports all the same.
func TestAnObserverThatFailsSetupKeepsReceivingFrames(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, _ := startedProxy(t)
		o := newSetupRecordingObserver(false, true)
		p.add(o)
		pushText(p)
		receive(t, o.pushes, "the push")
		if _, _, pushed, _ := o.state(); len(pushed) != 1 || pushed[0] {
			t.Errorf("set up when pushed = %v, want [false]", pushed)
		}
	})
}

// TestRemovingAnObserverCancelsItsSetup checks removing an observer while it
// sets up stops the setup, and leaves no task behind.
func TestRemovingAnObserverCancelsItsSetup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, tm := startedProxy(t)
		o := newSetupRecordingObserver(true, false)
		p.add(o)
		receive(t, o.setupStarted, "the setup to begin")
		p.remove(o)

		if _, setUp, _, _ := o.state(); setUp {
			t.Error("the removed observer finished setting up")
		}
		if n := len(tm.CurrentTasks()); n != 0 {
			t.Errorf("%d tasks left behind, want none", n)
		}
	})
}

// TestAnObserverAddedTwiceIsSetUpOnce checks adding an observer that is already
// there changes nothing: one task, one setup, each report once.
func TestAnObserverAddedTwiceIsSetUpOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, tm := startedProxy(t)
		o := newSetupRecordingObserver(false, false)
		p.add(o)
		p.add(o)
		pushText(p)
		receive(t, o.pushes, "the push")

		calls, _, pushed, _ := o.state()
		if calls != 1 {
			t.Errorf("set up %d times, want once", calls)
		}
		if len(pushed) != 1 || !pushed[0] {
			t.Errorf("set up when pushed = %v, want [true]", pushed)
		}
		if n := len(tm.CurrentTasks()); n != 1 {
			t.Errorf("%d tasks, want 1", n)
		}
	})
}

// TestAnObserverAddedAgainAfterRemovalIsSetUpAgain checks removing an observer
// forgets it, so adding it back sets it up again.
func TestAnObserverAddedAgainAfterRemovalIsSetUpAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, _ := startedProxy(t)
		o := newSetupRecordingObserver(false, false)
		p.add(o)
		receive(t, o.setupStarted, "the first setup")
		p.remove(o)
		p.add(o)
		pushText(p)
		receive(t, o.pushes, "the push")

		calls, _, pushed, _ := o.state()
		if calls != 2 {
			t.Errorf("set up %d times, want twice", calls)
		}
		if len(pushed) != 1 || !pushed[0] {
			t.Errorf("set up when pushed = %v, want [true]", pushed)
		}
	})
}

// TestAnObserverListedTwiceIsSetUpOnce checks an observer the proxy is built
// with twice is managed and set up once, and the caller's list is left as it
// was.
func TestAnObserverListedTwiceIsSetUpOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := newSetupRecordingObserver(false, false)
		listed := []processor.Observer{o, o}
		tm := tasks.NewManager(nil)
		p := newObserverProxy(listed)
		p.start(tm)
		t.Cleanup(p.stop)
		if err := p.setupObservers(t.Context()); err != nil {
			t.Fatalf("setupObservers() = %v", err)
		}
		p.add(newSetupRecordingObserver(false, false))

		if calls, _, _, _ := o.state(); calls != 1 {
			t.Errorf("set up %d times, want once", calls)
		}
		if n := len(tm.CurrentTasks()); n != 2 {
			t.Errorf("%d tasks, want 2", n)
		}
		if len(listed) != 2 || listed[0] != o || listed[1] != o {
			t.Error("the list the proxy was built with was changed")
		}
	})
}
