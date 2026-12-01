package processor_test

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/gojargo/jargo/clock"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/notify"
)

// linkAndStart puts p between two recorders and starts all three. Both sides
// carry a recorder because a frame goes to whichever neighbor lies in its
// direction.
func linkAndStart(t *testing.T, p processor.Processor) (up, down *capture) {
	t.Helper()
	up, down = newCapture(), newCapture()
	up.Link(p)
	p.Link(down)

	ctx := context.Background()
	setup := processor.Setup{Clock: clock.NewSystem()}
	for _, each := range []processor.Processor{up, p, down} {
		if err := each.Setup(ctx, setup); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = each.Cleanup(context.Background()) })
	}
	// A processor drops frames until it has been started, so the run has to
	// begin before anything else is sent through it.
	if err := p.QueueFrame(ctx, frames.NewStartFrame(), processor.Downstream); err != nil {
		t.Fatal(err)
	}
	// Wait for the StartFrame to reach the far side rather than draining
	// whatever has arrived by now. It travels on the processor's own goroutine,
	// so a drain here routinely runs before it lands, and the frame then
	// surfaces in the middle of whichever test follows.
	mustReceive[*frames.StartFrame](t, down.got, "StartFrame")
	return up, down
}

// drain returns every frame a recorder holds.
func drain(c *capture) []frames.Frame {
	var got []frames.Frame
	for {
		select {
		case f := <-c.got:
			got = append(got, f)
		default:
			return got
		}
	}
}

func TestIdentityFilterForwardsEverything(t *testing.T) {
	down, _ := runTest(t, []processor.Processor{processor.NewIdentityFilter("Identity")},
		[]frames.Frame{frames.NewUserStartedSpeakingFrame(), frames.NewUserStoppedSpeakingFrame()}, runOptions{})
	expectTypes(t, "down", down, &frames.UserStartedSpeakingFrame{}, &frames.UserStoppedSpeakingFrame{})
}

func TestFrameFilterPassesTheTypeItWasBuiltFor(t *testing.T) {
	f := processor.NewFrameFilter("Filter", processor.FrameIs[*frames.TextFrame]())
	down, _ := runTest(t, []processor.Processor{f}, []frames.Frame{frames.NewTextFrame("Hello jargo!")}, runOptions{})
	expectTypes(t, "down", down, &frames.TextFrame{})
}

func TestFrameFilterDropsOtherTypes(t *testing.T) {
	f := processor.NewFrameFilter("Filter", processor.FrameIs[*frames.TextFrame]())
	down, _ := runTest(t, []processor.Processor{f}, []frames.Frame{frames.NewLLMFullResponseStartFrame()}, runOptions{})
	expectTypes(t, "down", down)
}

func TestFrameFilterPassesTheEndFrame(t *testing.T) {
	f := processor.NewFrameFilter("Filter", processor.FrameIs[*frames.EndFrame]())
	down, _ := runTest(t, []processor.Processor{f}, []frames.Frame{frames.NewEndFrame()}, runOptions{noEndFrame: true})
	expectTypes(t, "down", down, &frames.EndFrame{})
}

func TestFrameFilterPassesSystemFrames(t *testing.T) {
	f := processor.NewFrameFilter("Filter")
	down, _ := runTest(t, []processor.Processor{f}, []frames.Frame{frames.NewUserStartedSpeakingFrame()}, runOptions{})
	expectTypes(t, "down", down, &frames.UserStartedSpeakingFrame{})
}

func TestNullFilterDropsOrdinaryFrames(t *testing.T) {
	down, _ := runTest(t, []processor.Processor{processor.NewNullFilter("Null")},
		[]frames.Frame{frames.NewTextFrame("hello")}, runOptions{})
	expectTypes(t, "down", down)
}

// It still passes what the pipeline needs to keep working.
func TestNullFilterPassesTheFramesThePipelineNeeds(t *testing.T) {
	down, _ := runTest(t, []processor.Processor{processor.NewNullFilter("Null")},
		[]frames.Frame{frames.NewUserStartedSpeakingFrame(), frames.NewEndFrame()}, runOptions{noEndFrame: true})
	expectTypes(t, "down", down, &frames.UserStartedSpeakingFrame{}, &frames.EndFrame{})
}

// A wake notifier signals when a frame it watches satisfies its predicate, and
// forwards the frame either way.
func TestWakeNotifierSignalsOnAMatch(t *testing.T) {
	n := notify.NewEventNotifier()
	f := processor.NewWakeNotifierFilter("Wake", n,
		func(frames.Frame) bool { return true },
		processor.FrameIs[*frames.TextFrame]())
	down, _ := runTest(t, []processor.Processor{f}, []frames.Frame{frames.NewTextFrame("hello")}, runOptions{})

	expectTypes(t, "down", down, &frames.TextFrame{})
	if !n.Wait(context.Background()) {
		t.Fatal("the notifier was not signaled")
	}
}

// A predicate that says no leaves the notifier alone, and the frame still goes
// on: what the filter decides is whether to signal, not whether to forward.
func TestWakeNotifierStaysQuietWhenThePredicateSaysNo(t *testing.T) {
	n := notify.NewEventNotifier()
	f := processor.NewWakeNotifierFilter("Wake", n,
		func(frames.Frame) bool { return false },
		processor.FrameIs[*frames.TextFrame]())
	down, _ := runTest(t, []processor.Processor{f}, []frames.Frame{frames.NewTextFrame("hello")}, runOptions{})

	expectTypes(t, "down", down, &frames.TextFrame{})
	quick, cancel := context.WithCancel(context.Background())
	cancel()
	if n.Wait(quick) {
		t.Fatal("the notifier was signaled for a frame the predicate rejected")
	}
}

// A frame of a type the filter does not watch never reaches the predicate.
func TestWakeNotifierIgnoresUnwatchedTypes(t *testing.T) {
	n := notify.NewEventNotifier()
	var asked atomic.Bool
	f := processor.NewWakeNotifierFilter("Wake", n,
		func(frames.Frame) bool { asked.Store(true); return true },
		processor.FrameIs[*frames.TextFrame]())
	down, _ := runTest(t, []processor.Processor{f}, []frames.Frame{frames.NewUserStartedSpeakingFrame()}, runOptions{})

	if asked.Load() {
		t.Fatal("the predicate was asked about a type the filter does not watch")
	}
	expectTypes(t, "down", down, &frames.UserStartedSpeakingFrame{})
}

// A frame broadcast as an instance goes both ways as two copies, paired.
func TestBroadcastFrameInstance(t *testing.T) {
	src := frames.NewTextFrame("hello")
	b := newBroadcaster(src)
	down, up := runTest(t, []processor.Processor{b}, []frames.Frame{frames.NewUserStartedSpeakingFrame()}, runOptions{})

	var d, u *frames.TextFrame
	for _, f := range down {
		if tf, ok := f.(*frames.TextFrame); ok {
			d = tf
		}
	}
	for _, f := range up {
		if tf, ok := f.(*frames.TextFrame); ok {
			u = tf
		}
	}
	if d == nil || u == nil || d.Text != "hello" || u.Text != "hello" {
		t.Fatalf("down %v, up %v: want the text both ways", d, u)
	}
	if d == src || u == src || d.ID() == u.ID() {
		t.Error("the halves are not two copies of their own")
	}
	if id, _ := d.BroadcastSiblingID(); id != u.ID() {
		t.Error("the halves are not paired")
	}
}

// broadcaster broadcasts its frame when the user starts speaking.
type broadcaster struct {
	*processor.Base
	f frames.Frame
}

func newBroadcaster(f frames.Frame) *broadcaster {
	b := &broadcaster{f: f}
	b.Base = processor.New("Broadcaster", b)
	return b
}

func (b *broadcaster) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := b.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	if _, ok := f.(*frames.UserStartedSpeakingFrame); ok {
		if err := b.BroadcastFrameInstance(ctx, b.f); err != nil {
			return err
		}
	}
	return b.PushFrame(ctx, f, dir)
}
