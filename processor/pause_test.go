package processor_test

import (
	"context"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/clock"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
)

// pausePair links an echo to a capture, sets both up and starts them, returning
// the pair and a cleanup.
func pausePair(t *testing.T) (*echo, *capture, func()) {
	t.Helper()

	e := newEcho()
	c := newCapture()
	e.Link(c)

	ctx := context.Background()
	setup := processor.Setup{Clock: clock.NewSystem()}
	if err := e.Setup(ctx, setup); err != nil {
		t.Fatal(err)
	}
	if err := c.Setup(ctx, setup); err != nil {
		t.Fatal(err)
	}

	_ = e.QueueFrame(ctx, frames.NewStartFrame(), processor.Downstream)
	mustReceive[*frames.StartFrame](t, c.got, "StartFrame")

	return e, c, func() {
		_ = e.Cleanup(ctx)
		_ = c.Cleanup(ctx)
	}
}

// silentFor reports whether nothing arrives on got for d.
func silentFor(got chan frames.Frame, d time.Duration) bool {
	select {
	case <-got:
		return false
	case <-time.After(d):
		return true
	}
}

func TestPauseProcessingFramesHoldsDataFrames(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, c, done := pausePair(t)
		defer done()

		ctx := context.Background()
		e.PauseProcessingFrames()
		_ = e.QueueFrame(ctx, frames.NewTextFrame("held"), processor.Downstream)

		if !silentFor(c.got, 200*time.Millisecond) {
			t.Fatal("frame was handled while processing was paused")
		}

		e.ResumeProcessingFrames()
		got := mustReceive[*frames.TextFrame](t, c.got, "TextFrame")
		if got.Text != "held" {
			t.Errorf("Text = %q, want held", got.Text)
		}
	})
}

func TestPauseProcessingFramesKeepsOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, c, done := pausePair(t)
		defer done()

		ctx := context.Background()
		e.PauseProcessingFrames()
		for _, text := range []string{"one", "two", "three"} {
			_ = e.QueueFrame(ctx, frames.NewTextFrame(text), processor.Downstream)
		}
		if !silentFor(c.got, 100*time.Millisecond) {
			t.Fatal("frame was handled while processing was paused")
		}

		e.ResumeProcessingFrames()
		for _, want := range []string{"one", "two", "three"} {
			got := mustReceive[*frames.TextFrame](t, c.got, "TextFrame")
			if got.Text != want {
				t.Fatalf("Text = %q, want %q", got.Text, want)
			}
		}
	})
}

func TestPauseProcessingFramesLetsSystemFramesThrough(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, c, done := pausePair(t)
		defer done()

		ctx := context.Background()
		e.PauseProcessingFrames()
		_ = e.QueueFrame(ctx, frames.NewTextFrame("held"), processor.Downstream)
		_ = e.QueueFrame(ctx, frames.NewUserStartedSpeakingFrame(), processor.Downstream)

		// Pausing data and control frames must not hold system frames back.
		mustReceive[*frames.UserStartedSpeakingFrame](t, c.got, "UserStartedSpeakingFrame")

		e.ResumeProcessingFrames()
		mustReceive[*frames.TextFrame](t, c.got, "TextFrame")
	})
}

func TestPauseProcessingSystemFramesHoldsEverything(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, c, done := pausePair(t)
		defer done()

		ctx := context.Background()
		e.PauseProcessingSystemFrames()
		_ = e.QueueFrame(ctx, frames.NewUserStartedSpeakingFrame(), processor.Downstream)

		if !silentFor(c.got, 200*time.Millisecond) {
			t.Fatal("system frame was handled while system-frame processing was paused")
		}

		e.ResumeProcessingSystemFrames()
		mustReceive[*frames.UserStartedSpeakingFrame](t, c.got, "UserStartedSpeakingFrame")
	})
}

func TestPauseIsOneShot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, c, done := pausePair(t)
		defer done()

		ctx := context.Background()
		e.PauseProcessingFrames()
		_ = e.QueueFrame(ctx, frames.NewTextFrame("first"), processor.Downstream)
		e.ResumeProcessingFrames()
		mustReceive[*frames.TextFrame](t, c.got, "TextFrame")

		// One resume releases the processor for good, until it is paused again.
		_ = e.QueueFrame(ctx, frames.NewTextFrame("second"), processor.Downstream)
		got := mustReceive[*frames.TextFrame](t, c.got, "TextFrame")
		if got.Text != "second" {
			t.Errorf("Text = %q, want second", got.Text)
		}
	})
}

func TestPauseFramesAddressTheirProcessor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, c, done := pausePair(t)
		defer done()

		ctx := context.Background()
		_ = e.QueueFrame(ctx, frames.NewFrameProcessorPauseFrame(e), processor.Downstream)
		mustReceive[*frames.FrameProcessorPauseFrame](t, c.got, "FrameProcessorPauseFrame")

		_ = e.QueueFrame(ctx, frames.NewTextFrame("held"), processor.Downstream)
		if !silentFor(c.got, 200*time.Millisecond) {
			t.Fatal("frame was handled after a pause frame addressed to this processor")
		}

		_ = e.QueueFrame(ctx, frames.NewFrameProcessorResumeUrgentFrame(e), processor.Downstream)
		mustReceive[*frames.FrameProcessorResumeUrgentFrame](t, c.got, "FrameProcessorResumeUrgentFrame")
		mustReceive[*frames.TextFrame](t, c.got, "TextFrame")
	})
}

// The in-order resume reaches a paused processor too. It is a system frame, so
// it bypasses the queue the pause is holding rather than waiting behind it.
func TestResumeFrameReleasesAPausedProcessor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, c, done := pausePair(t)
		defer done()

		ctx := context.Background()
		_ = e.QueueFrame(ctx, frames.NewFrameProcessorPauseFrame(e), processor.Downstream)
		mustReceive[*frames.FrameProcessorPauseFrame](t, c.got, "FrameProcessorPauseFrame")

		_ = e.QueueFrame(ctx, frames.NewTextFrame("held"), processor.Downstream)
		if !silentFor(c.got, 200*time.Millisecond) {
			t.Fatal("frame was handled after a pause frame addressed to this processor")
		}

		_ = e.QueueFrame(ctx, frames.NewFrameProcessorResumeFrame(e), processor.Downstream)
		mustReceive[*frames.FrameProcessorResumeFrame](t, c.got, "FrameProcessorResumeFrame")
		if got := mustReceive[*frames.TextFrame](t, c.got, "TextFrame"); got.Text != "held" {
			t.Errorf("Text = %q, want held", got.Text)
		}
	})
}

func TestPauseFrameIgnoredWhenAddressedElsewhere(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, c, done := pausePair(t)
		defer done()

		ctx := context.Background()
		other := newEcho()
		_ = e.QueueFrame(ctx, frames.NewFrameProcessorPauseFrame(other), processor.Downstream)
		mustReceive[*frames.FrameProcessorPauseFrame](t, c.got, "FrameProcessorPauseFrame")

		_ = e.QueueFrame(ctx, frames.NewTextFrame("through"), processor.Downstream)
		got := mustReceive[*frames.TextFrame](t, c.got, "TextFrame")
		if got.Text != "through" {
			t.Errorf("Text = %q, want through", got.Text)
		}
	})
}

func TestCleanupReleasesAPausedProcessor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, _, done := pausePair(t)

		ctx := context.Background()
		e.PauseProcessingFrames()
		e.PauseProcessingSystemFrames()
		_ = e.QueueFrame(ctx, frames.NewTextFrame("held"), processor.Downstream)

		// Cleanup must not hang on the goroutines the pause is holding.
		finished := make(chan struct{})
		go func() {
			done()
			close(finished)
		}()
		select {
		case <-finished:
		case <-time.After(3 * time.Second):
			t.Fatal("Cleanup blocked on a paused processor")
		}
	})
}

// A resume reaches the rest of the pipeline before the frames it let through.
// The frame carrying the resume and the frames it releases travel on different
// goroutines, so without ordering the released ones can overtake the resume that
// released them, and a processor downstream sees a paused branch's backlog
// arrive before it is told the branch was resumed.
func TestResumeFramePrecedesTheFramesItReleases(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, c, done := pausePair(t)
		defer done()

		ctx := context.Background()
		_ = e.QueueFrame(ctx, frames.NewFrameProcessorPauseFrame(e), processor.Downstream)
		mustReceive[*frames.FrameProcessorPauseFrame](t, c.got, "FrameProcessorPauseFrame")

		for _, text := range []string{"one", "two", "three"} {
			_ = e.QueueFrame(ctx, frames.NewTextFrame(text), processor.Downstream)
		}
		if !silentFor(c.got, 200*time.Millisecond) {
			t.Fatal("a frame was handled while the processor was paused")
		}

		_ = e.QueueFrame(ctx, frames.NewFrameProcessorResumeUrgentFrame(e), processor.Downstream)

		// The resume comes out first, then everything it was holding, in order.
		mustReceive[*frames.FrameProcessorResumeUrgentFrame](t, c.got, "FrameProcessorResumeUrgentFrame")
		for _, want := range []string{"one", "two", "three"} {
			got := mustReceive[*frames.TextFrame](t, c.got, "TextFrame")
			if got.Text != want {
				t.Fatalf("Text = %q, want %q: the held frames must keep their order", got.Text, want)
			}
		}
	})
}

// TestPauseUntilReadyHoldsFramesAndReleasesThem covers a processor that cannot
// act until a condition holds: the frames wait and are delivered in order once
// it does, rather than being dropped.
func TestPauseUntilReadyHoldsFramesAndReleasesThem(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEcho()
		up, down := linkAndStart(t, e)
		_ = up

		var ready tasks.Event
		e.PauseProcessingAllFramesUntil(func(ctx context.Context) {
			ready.Wait(ctx, tasks.Current())
		}, 5*time.Second)

		ctx := context.Background()
		for _, text := range []string{"one", "two"} {
			if err := e.QueueFrame(ctx, frames.NewTextFrame(text), processor.Downstream); err != nil {
				t.Fatal(err)
			}
		}

		if got := drain(down); len(got) != 0 {
			t.Fatalf("frames %v got through while the processor was holding them", got)
		}

		ready.Set()

		var got []string
		deadline := time.After(3 * time.Second)
		for len(got) < 2 {
			select {
			case f := <-down.got:
				if tf, ok := f.(*frames.TextFrame); ok {
					got = append(got, tf.Text)
				}
			case <-deadline:
				t.Fatalf("held frames = %v, want both released", got)
			}
		}
		if got[0] != "one" || got[1] != "two" {
			t.Errorf("held frames = %v, want them in the order they were queued", got)
		}
	})
}

// TestPauseUntilReadyGivesUp covers the timeout: a processor left holding
// frames could not handle the ones that shut it down, so the hold is always
// lifted.
func TestPauseUntilReadyGivesUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEcho()
		_, down := linkAndStart(t, e)

		// A condition that never holds.
		e.PauseProcessingAllFramesUntil(neverReady, 100*time.Millisecond)

		if err := e.QueueFrame(context.Background(), frames.NewTextFrame("one"), processor.Downstream); err != nil {
			t.Fatal(err)
		}

		deadline := time.After(3 * time.Second)
		for {
			select {
			case f := <-down.got:
				if tf, ok := f.(*frames.TextFrame); ok {
					if tf.Text != "one" {
						t.Errorf("got %q, want the held frame released when the wait gave up", tf.Text)
					}
					return
				}
			case <-deadline:
				t.Fatal("the hold was never lifted")
			}
		}
	})
}

// TestPauseUntilReadyIsLiftedAtCleanup covers the hold not outliving the
// processor.
func TestPauseUntilReadyIsLiftedAtCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEcho()
		_, _ = linkAndStart(t, e)

		e.PauseProcessingAllFramesUntil(neverReady, time.Hour)

		done := make(chan error, 1)
		go func() { done <- e.Cleanup(context.Background()) }()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("cleanup blocked on a hold that was never lifted")
		}
	})
}

// TestPauseUntilReadyHoldsBothQueues covers the data frames already routed to
// the process queue being held too. The two queues pause independently, so
// frames that have moved on keep draining unless both are held.
func TestPauseUntilReadyHoldsBothQueues(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEcho()
		_, down := linkAndStart(t, e)

		e.PauseProcessingAllFramesUntil(neverReady, 5*time.Second)

		ctx := context.Background()
		// A system frame and a data frame: one is held on each queue.
		if err := e.QueueFrame(ctx, frames.NewUserStartedSpeakingFrame(), processor.Downstream); err != nil {
			t.Fatal(err)
		}
		if err := e.QueueFrame(ctx, frames.NewTextFrame("held"), processor.Downstream); err != nil {
			t.Fatal(err)
		}

		if got := drain(down); len(got) != 0 {
			t.Errorf("frames %v got through while both queues were held", got)
		}
	})
}

// TestPauseUntilReadyIsANoOpInDirectMode covers a processor that bypasses the
// queues the hold acts on: there is nothing to hold, so the call says so.
func TestPauseUntilReadyIsANoOpInDirectMode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEchoDirect()
		_, down := linkAndStart(t, e)

		e.PauseProcessingAllFramesUntil(neverReady, 5*time.Second)

		if err := e.QueueFrame(context.Background(), frames.NewTextFrame("through"), processor.Downstream); err != nil {
			t.Fatal(err)
		}
		deadline := time.After(2 * time.Second)
		for {
			select {
			case f := <-down.got:
				if tf, ok := f.(*frames.TextFrame); ok && tf.Text == "through" {
					return
				}
			case <-deadline:
				t.Fatal("a direct-mode processor held frames it has no queue for")
			}
		}
	})
}

// neverReady is a condition that never holds: it waits, on the loop, until ctx
// ends.
func neverReady(ctx context.Context) {
	var never tasks.Event
	never.Wait(ctx, tasks.Current())
}

// The condition is waited for on the processor's watcher task, under the
// timeout, rather than off the loop: whatever it waits for wakes it in the
// loop's next turn, as it would any other task of the session.
func TestPauseUntilReadyWaitsOnTheWatcherTask(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEcho()
		_, _ = linkAndStart(t, e)

		ran := make(chan string, 1)
		e.PauseProcessingAllFramesUntil(func(ctx context.Context) {
			ran <- tasks.Current().Name()
		}, 5*time.Second)

		if name := <-ran; !strings.HasSuffix(name, "pause_watcher") {
			t.Errorf("ready ran on task %q, want the processor's pause watcher", name)
		}
	})
}

// The timeout of the hold is one of the loop's: due while another task holds
// the loop, it is observed where the iteration ends, and the watcher runs in
// the turn after, behind the tasks made ready before it.
func TestPauseUntilReadyTimesOutWhereTheIterationEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		loop := tasks.New(tasks.Config{})
		defer loop.Close()
		manager := tasks.NewManager(loop)
		e := newEcho()
		if err := e.Setup(t.Context(), processor.Setup{Clock: clock.NewSystem(), TaskManager: manager}); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = e.Cleanup(context.Background()) }()

		var order []string
		var wg sync.WaitGroup
		spawn := func(fn func(ctx context.Context, task *tasks.Task)) {
			wg.Add(1)
			manager.CreateTask(t.Context(), "test", func(ctx context.Context) {
				defer wg.Done()
				fn(ctx, tasks.Current())
			})
		}
		loop.Run(func() {
			// X wakes Y, Y wakes Z: where the watcher lands among them is the
			// turn it was made ready in.
			names := []string{"X", "Y", "Z"}
			evs := make([]tasks.Event, len(names))
			for i, name := range names {
				spawn(func(ctx context.Context, task *tasks.Task) {
					evs[i].Wait(ctx, task)
					order = append(order, name)
					if i+1 < len(evs) {
						evs[i+1].Set()
					}
				})
			}
			wg.Add(1)
			e.PauseProcessingAllFramesUntil(func(ctx context.Context) {
				defer wg.Done()
				neverReady(ctx)
				order = append(order, "watcher")
			}, 10*time.Millisecond)
			spawn(func(_ context.Context, task *tasks.Task) {
				task.Yield()
				task.Yield()
				// Holding the loop while the timeout comes due.
				time.Sleep(30 * time.Millisecond)
				evs[0].Set()
				order = append(order, "H")
			})
		})
		wg.Wait()
		loop.Run(func() {
			if got, want := strings.Join(order, ","), "H,X,Y,watcher,Z"; got != want {
				t.Errorf("ran in order %q, want %q", got, want)
			}
		})
	})
}
