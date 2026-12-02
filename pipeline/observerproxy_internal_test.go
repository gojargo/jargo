package pipeline

import (
	"runtime"
	"testing"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
)

// countingObserver counts the pushes it is told about.
type countingObserver struct{ pushes chan struct{} }

func (o *countingObserver) OnPushFrame(processor.FramePushed) { o.pushes <- struct{}{} }

// TestAFrameIsForgottenOnceThePipelineLetsGoOfIt checks the proxy tracks the
// frames in flight, not every frame ever pushed.
func TestAFrameIsForgottenOnceThePipelineLetsGoOfIt(t *testing.T) {
	o := &countingObserver{pushes: make(chan struct{}, 16)}
	p := newObserverProxy([]processor.Observer{o})
	p.start(nil)
	t.Cleanup(p.stop)

	push := func(f frames.Frame) {
		p.OnPushFrame(processor.FramePushed{Frame: f, Direction: processor.Downstream})
	}
	for range 10 {
		push(frames.NewTextFrame("hello"))
	}
	if n := p.pushedFrames(); n != 10 {
		t.Fatalf("tracking %d frames, want 10", n)
	}

	// The observer holds on to the last push it handled, so end with a frame
	// the test keeps and wait for every push to be handed over.
	kept := frames.NewTextFrame("kept")
	push(kept)
	for range 11 {
		<-o.pushes
	}

	deadline := time.Now().Add(5 * time.Second)
	for p.pushedFrames() > 1 && time.Now().Before(deadline) {
		runtime.GC()
		time.Sleep(10 * time.Millisecond)
	}
	if n := p.pushedFrames(); n != 1 {
		t.Fatalf("tracking %d frames after they were let go, want only the one kept", n)
	}
	runtime.KeepAlive(kept)
}

// firstPushObserver reports whether each push it is told about is the frame's
// first.
type firstPushObserver struct{ pushes chan bool }

func (o *firstPushObserver) OnPushFrame(d processor.FramePushed) { o.pushes <- d.FirstPush }

// TestTheFirstObserverCanBeAddedAfterStart checks a proxy started with no
// observers delivers to one added later, the frame's first push marked as
// such.
func TestTheFirstObserverCanBeAddedAfterStart(t *testing.T) {
	p := newObserverProxy(nil)
	p.start(nil)
	t.Cleanup(p.stop)
	o := &firstPushObserver{pushes: make(chan bool, 1)}
	p.add(o)

	p.OnPushFrame(processor.FramePushed{Frame: frames.NewTextFrame("hello"), Direction: processor.Downstream})

	select {
	case first := <-o.pushes:
		if !first {
			t.Error("the push was not marked as the frame's first")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the observer added after the start was never told about the push")
	}
}

// selfRemovingObserver removes itself from the proxy on the first text frame it
// is told about, and counts every push it hears.
type selfRemovingObserver struct {
	p       *observerProxy
	removed chan struct{}
	pushes  chan struct{}
}

func (o *selfRemovingObserver) OnPushFrame(d processor.FramePushed) {
	o.pushes <- struct{}{}
	if _, ok := d.Frame.(*frames.TextFrame); ok {
		o.p.remove(o)
		close(o.removed)
	}
}

// TestAnObserverCanBeRemovedFromItsOwnCallback checks an observer removing
// itself from one of its own callbacks does not wait for itself, and hears
// nothing more once the callback has returned.
func TestAnObserverCanBeRemovedFromItsOwnCallback(t *testing.T) {
	o := &selfRemovingObserver{removed: make(chan struct{}), pushes: make(chan struct{}, 16)}
	p := newObserverProxy([]processor.Observer{o})
	o.p = p
	p.start(nil)
	defer p.stop()

	p.OnPushFrame(processor.FramePushed{Frame: frames.NewTextFrame("hi")})
	select {
	case <-o.removed:
	case <-time.After(time.Second):
		t.Fatal("an observer removing itself from its own callback deadlocked")
	}
	<-o.pushes

	p.OnPushFrame(processor.FramePushed{Frame: frames.NewTextFrame("after")})
	select {
	case <-o.pushes:
		t.Error("a removed observer was still told about a frame")
	case <-time.After(100 * time.Millisecond):
	}
}

// pushOnce pushes one new frame through the proxy.
func pushOnce(p *observerProxy) {
	p.OnPushFrame(processor.FramePushed{Frame: frames.NewTextFrame("hello"), Direction: processor.Downstream})
}

// TestAnObserverAddedTwiceIsManagedOnce checks adding an observer that is
// already there changes nothing: it gets one task, and each report once.
func TestAnObserverAddedTwiceIsManagedOnce(t *testing.T) {
	p := newObserverProxy(nil)
	p.start(nil)
	o := &countingObserver{pushes: make(chan struct{}, 16)}
	p.add(o)
	p.add(o)

	if n := len(p.observers); n != 1 {
		t.Errorf("managing %d observers, want 1", n)
	}
	pushOnce(p)
	p.stop()
	if n := len(o.pushes); n != 1 {
		t.Errorf("the observer was told about one push %d times, want once", n)
	}
}

// TestAnObserverListedTwiceIsManagedOnce checks an observer the proxy is built
// with twice is managed once, and the caller's list is left as it was.
func TestAnObserverListedTwiceIsManagedOnce(t *testing.T) {
	o := &countingObserver{pushes: make(chan struct{}, 16)}
	listed := []processor.Observer{o, o}
	p := newObserverProxy(listed)
	p.start(nil)
	t.Cleanup(p.stop)
	p.add(&countingObserver{pushes: make(chan struct{}, 16)})

	if n := len(p.observers); n != 2 {
		t.Errorf("managing %d observers, want 2", n)
	}
	if len(listed) != 2 || listed[0] != o || listed[1] != o {
		t.Error("the list the proxy was built with was changed")
	}
}

// TestAnObserverAddedAgainAfterRemovalIsToldAgain checks removing an observer
// forgets it, so adding it back takes effect.
func TestAnObserverAddedAgainAfterRemovalIsToldAgain(t *testing.T) {
	p := newObserverProxy(nil)
	p.start(nil)
	o := &countingObserver{pushes: make(chan struct{}, 16)}
	p.add(o)
	p.remove(o)
	p.add(o)

	pushOnce(p)
	p.stop()
	if n := len(o.pushes); n != 1 {
		t.Errorf("the observer added back was told about one push %d times, want once", n)
	}
}
