package processor_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/clock"
	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
)

// callbackCall is what a FrameCallback was handed, and how many frames had
// reached the processor after the one it was queued to at that point.
type callbackCall struct {
	p          processor.Processor
	f          frames.Frame
	dir        processor.Direction
	downstream int
}

// startedChain links up, mid and down, and starts them.
func startedChain(t *testing.T, mid processor.Processor) (up, down *capture) {
	t.Helper()
	up, down = newCapture(), newCapture()
	ctx := context.Background()
	linkChain(t, ctx, processor.Setup{Clock: clock.NewSystem()}, up, mid, down)
	if err := mid.QueueFrame(ctx, frames.NewStartFrame(), processor.Downstream); err != nil {
		t.Fatal(err)
	}
	mustReceive[*frames.StartFrame](t, down.got, "StartFrame")
	return up, down
}

// TestQueueFrameCallsBackOnceProcessed checks a callback queued with a frame is
// called with the processor, the frame and its direction, after ProcessFrame
// has handled the frame, for a frame processed in order and for a system frame
// alike.
func TestQueueFrameCallsBackOnceProcessed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mid := newEcho()
		_, down := startedChain(t, mid)

		calls := make(chan callbackCall, 2)
		record := func(_ context.Context, p processor.Processor, f frames.Frame, dir processor.Direction) error {
			calls <- callbackCall{p: p, f: f, dir: dir, downstream: len(down.got)}
			return nil
		}

		ctx := context.Background()
		for _, f := range []frames.Frame{frames.NewTextFrame("hello"), frames.NewUserStartedSpeakingFrame()} {
			if err := mid.QueueFrame(ctx, f, processor.Downstream, record); err != nil {
				t.Fatal(err)
			}
			select {
			case c := <-calls:
				if c.p != processor.Processor(mid) || c.f != f || c.dir != processor.Downstream {
					t.Errorf("%s: called back with (%v, %v, %v), want the processor, the frame and downstream",
						f.Name(), c.p, c.f, c.dir)
				}
				if c.downstream != 1 {
					t.Errorf("%s: called back before ProcessFrame pushed the frame on", f.Name())
				}
			case <-time.After(time.Second):
				t.Fatalf("%s: the callback was never called", f.Name())
			}
			<-down.got
		}
	})
}

// TestQueueFrameCallbackErrorIsReported checks an error from a callback is
// reported like one from ProcessFrame: an ErrorFrame pushed upstream, whose
// cause is not attributed to the processor.
func TestQueueFrameCallbackErrorIsReported(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mid := newEcho()
		up, _ := startedChain(t, mid)

		fail := func(context.Context, processor.Processor, frames.Frame, processor.Direction) error {
			return errCallback
		}
		if err := mid.QueueFrame(context.Background(), frames.NewTextFrame("hello"), processor.Downstream, fail); err != nil {
			t.Fatal(err)
		}

		ef := mustReceive[*frames.ErrorFrame](t, up.got, "ErrorFrame")
		if !errors.Is(ef.Err, errCallback) {
			t.Errorf("Err = %v, want the callback's error", ef.Err)
		}
		if ef.Category != errclass.Unknown {
			t.Errorf("Category = %q, want %q", ef.Category, errclass.Unknown)
		}
		if !mid.Usable() {
			t.Error("a callback's error cost the processor its usability")
		}
	})
}

var (
	errCallback   = errors.New("callback failed")
	errProcessing = errors.New("processing failed")
)

// TestQueueFrameSkipsTheCallbackWhenProcessingFails checks a frame that
// ProcessFrame failed on does not have its callback called.
func TestQueueFrameSkipsTheCallbackWhenProcessingFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mid := &failing{err: errProcessing}
		mid.Base = processor.New("Failing", mid)
		up, _ := startedChain(t, mid)

		called := make(chan struct{}, 1)
		record := func(context.Context, processor.Processor, frames.Frame, processor.Direction) error {
			called <- struct{}{}
			return nil
		}
		text := frames.NewTextFrame("hello")
		if err := mid.QueueFrame(context.Background(), text, processor.Downstream, record); err != nil {
			t.Fatal(err)
		}

		ef := mustReceive[*frames.ErrorFrame](t, up.got, "ErrorFrame")
		if !errors.Is(ef.Err, errProcessing) {
			t.Errorf("Err = %v, want the processing error", ef.Err)
		}
		select {
		case <-called:
			t.Error("the callback was called for a frame whose processing failed")
		default:
		}
	})
}

// TestCancelFrameInProgressSkipsItsCallback checks the frame canceled while in
// progress does not have its callback called, and the frame queued behind it
// still does.
func TestCancelFrameInProgressSkipsItsCallback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newCancelInProgressProcessor()
		ctx := t.Context()
		linkChain(t, ctx, processor.Setup{Clock: clock.NewSystem()}, p, newSink("Down"))
		queue(t, ctx, p, frames.NewStartFrame())

		calledBack := make(chan string, 2)
		record := func(_ context.Context, _ processor.Processor, f frames.Frame, _ processor.Direction) error {
			if tf, ok := f.(*frames.TextFrame); ok {
				calledBack <- tf.Text
			}
			return nil
		}
		inProgress := frames.NewTextFrame("in progress")
		if err := p.QueueFrame(ctx, inProgress, processor.Downstream, record); err != nil {
			t.Fatal(err)
		}
		time.Sleep(100 * time.Millisecond)
		if err := p.QueueFrame(ctx, frames.NewTextFrame("queued"), processor.Downstream, record); err != nil {
			t.Fatal(err)
		}
		queue(t, ctx, p, newCancelInProgressFrame(inProgress))

		select {
		case text := <-calledBack:
			if text != "queued" {
				t.Errorf("called back for %q, want only the frame queued behind the canceled one", text)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("the queued frame's callback was never called")
		}
		select {
		case text := <-calledBack:
			t.Errorf("called back for %q as well", text)
		case <-time.After(100 * time.Millisecond):
		}
	})
}
