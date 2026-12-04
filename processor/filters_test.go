package processor_test

import (
	"context"
	"reflect"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/gojargo/jargo/clock"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline/pipelinetest"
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
	synctest.Test(t, func(t *testing.T) {
		pipelinetest.RunTest(t, processor.NewIdentityFilter("Identity"), pipelinetest.Options{
			FramesToSend:       []frames.Frame{frames.NewUserStartedSpeakingFrame(), frames.NewUserStoppedSpeakingFrame()},
			ExpectedDownFrames: []frames.Frame{&frames.UserStartedSpeakingFrame{}, &frames.UserStoppedSpeakingFrame{}},
		})
	})
}

func TestFrameFilterPassesTheTypeItWasBuiltFor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := processor.NewFrameFilter("Filter", processor.FrameIs[*frames.TextFrame]())
		pipelinetest.RunTest(t, f, pipelinetest.Options{
			FramesToSend:       []frames.Frame{frames.NewTextFrame("Hello jargo!")},
			ExpectedDownFrames: []frames.Frame{&frames.TextFrame{}},
		})
	})
}

func TestFrameFilterDropsOtherTypes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := processor.NewFrameFilter("Filter", processor.FrameIs[*frames.TextFrame]())
		pipelinetest.RunTest(t, f, pipelinetest.Options{
			FramesToSend:       []frames.Frame{frames.NewLLMFullResponseStartFrame()},
			ExpectedDownFrames: []frames.Frame{},
		})
	})
}

func TestFrameFilterPassesTheEndFrame(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := processor.NewFrameFilter("Filter", processor.FrameIs[*frames.EndFrame]())
		pipelinetest.RunTest(t, f, pipelinetest.Options{
			FramesToSend:       []frames.Frame{frames.NewEndFrame()},
			SendEndFrame:       new(false),
			ExpectedDownFrames: []frames.Frame{&frames.EndFrame{}},
		})
	})
}

func TestFrameFilterPassesSystemFrames(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := processor.NewFrameFilter("Filter")
		pipelinetest.RunTest(t, f, pipelinetest.Options{
			FramesToSend:       []frames.Frame{frames.NewUserStartedSpeakingFrame()},
			ExpectedDownFrames: []frames.Frame{&frames.UserStartedSpeakingFrame{}},
		})
	})
}

func TestNullFilterDropsOrdinaryFrames(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pipelinetest.RunTest(t, processor.NewNullFilter("Null"), pipelinetest.Options{
			FramesToSend:       []frames.Frame{frames.NewTextFrame("hello")},
			ExpectedDownFrames: []frames.Frame{},
		})
	})
}

// It still passes what the pipeline needs to keep working.
func TestNullFilterPassesTheFramesThePipelineNeeds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pipelinetest.RunTest(t, processor.NewNullFilter("Null"), pipelinetest.Options{
			FramesToSend:       []frames.Frame{frames.NewUserStartedSpeakingFrame(), frames.NewEndFrame()},
			SendEndFrame:       new(false),
			ExpectedDownFrames: []frames.Frame{&frames.UserStartedSpeakingFrame{}, &frames.EndFrame{}},
		})
	})
}

// A wake notifier signals when a frame it watches satisfies its predicate, and
// forwards the frame either way.
func TestWakeNotifierSignalsOnAMatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := notify.NewEventNotifier()
		f := processor.NewWakeNotifierFilter("Wake", n,
			func(frames.Frame) bool { return true },
			processor.FrameIs[*frames.TextFrame]())
		pipelinetest.RunTest(t, f, pipelinetest.Options{
			FramesToSend:       []frames.Frame{frames.NewTextFrame("hello")},
			ExpectedDownFrames: []frames.Frame{&frames.TextFrame{}},
		})
		if !n.Wait(context.Background()) {
			t.Fatal("the notifier was not signaled")
		}
	})
}

// A predicate that says no leaves the notifier alone, and the frame still goes
// on: what the filter decides is whether to signal, not whether to forward.
func TestWakeNotifierStaysQuietWhenThePredicateSaysNo(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := notify.NewEventNotifier()
		f := processor.NewWakeNotifierFilter("Wake", n,
			func(frames.Frame) bool { return false },
			processor.FrameIs[*frames.TextFrame]())
		pipelinetest.RunTest(t, f, pipelinetest.Options{
			FramesToSend:       []frames.Frame{frames.NewTextFrame("hello")},
			ExpectedDownFrames: []frames.Frame{&frames.TextFrame{}},
		})
		quick, cancel := context.WithCancel(context.Background())
		cancel()
		if n.Wait(quick) {
			t.Fatal("the notifier was signaled for a frame the predicate rejected")
		}
	})
}

// A frame of a type the filter does not watch never reaches the predicate.
func TestWakeNotifierIgnoresUnwatchedTypes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := notify.NewEventNotifier()
		var asked atomic.Bool
		f := processor.NewWakeNotifierFilter("Wake", n,
			func(frames.Frame) bool { asked.Store(true); return true },
			processor.FrameIs[*frames.TextFrame]())
		pipelinetest.RunTest(t, f, pipelinetest.Options{
			FramesToSend:       []frames.Frame{frames.NewUserStartedSpeakingFrame()},
			ExpectedDownFrames: []frames.Frame{&frames.UserStartedSpeakingFrame{}},
		})

		if asked.Load() {
			t.Fatal("the predicate was asked about a type the filter does not watch")
		}
	})
}

// broadcastTestFrame carries a field of each kind a copy has to deal with: plain
// values, and a slice the copies share with the original.
type broadcastTestFrame struct {
	frames.BaseDataFrame
	Text  string
	Value int
	Items []string
}

func newBroadcastTestFrame(text string, value int, items []string) *broadcastTestFrame {
	return &broadcastTestFrame{
		BaseDataFrame: frames.NewBaseDataFrame("BroadcastTestFrame"),
		Text:          text, Value: value, Items: items,
	}
}

// instanceBroadcaster gives each broadcastTestFrame a timestamp and metadata,
// then broadcasts it as an instance in place of pushing it.
type instanceBroadcaster struct {
	*processor.Base
	original *broadcastTestFrame
}

func newInstanceBroadcaster() *instanceBroadcaster {
	b := &instanceBroadcaster{}
	b.Base = processor.New("InstanceBroadcaster", b)
	return b
}

func (b *instanceBroadcaster) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := b.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	if tf, ok := f.(*broadcastTestFrame); ok {
		tf.SetPTS(12345)
		tf.Metadata()["key"] = "value"
		tf.Metadata()["nested"] = map[string]any{"a": 1}
		b.original = tf
		return b.BroadcastFrameInstance(ctx, tf)
	}
	return b.PushFrame(ctx, f, dir)
}

// A frame broadcast as an instance goes both ways as two shallow copies: each
// with an id and name of its own, every other field copied, and what a field
// refers to shared with the original.
func TestBroadcastFrameInstance(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newInstanceBroadcaster()
		down, up := pipelinetest.RunTest(t, b, pipelinetest.Options{
			FramesToSend:       []frames.Frame{newBroadcastTestFrame("test", 99, []string{"x", "y", "z"})},
			ExpectedDownFrames: []frames.Frame{&broadcastTestFrame{}},
			ExpectedUpFrames:   []frames.Frame{&broadcastTestFrame{}},
		})
		if t.Failed() {
			return
		}
		orig := b.original
		d, _ := down[0].(*broadcastTestFrame)
		u, _ := up[0].(*broadcastTestFrame)

		if d.ID() == orig.ID() || u.ID() == orig.ID() || d.ID() == u.ID() {
			t.Error("the copies do not have ids of their own")
		}
		if d.Name() == orig.Name() || u.Name() == orig.Name() {
			t.Error("the copies do not have names of their own")
		}
		if id, _ := d.BroadcastSiblingID(); id != u.ID() {
			t.Error("the copies are not paired")
		}

		wantMetadata := map[string]any{"key": "value", "nested": map[string]any{"a": 1}}
		for _, c := range []*broadcastTestFrame{d, u} {
			if c.Text != "test" || c.Value != 99 || !slices.Equal(c.Items, []string{"x", "y", "z"}) {
				t.Errorf("%s: fields = %q %d %v, want test 99 [x y z]", c.Name(), c.Text, c.Value, c.Items)
			}
			if pts, ok := c.PTS(); !ok || pts != 12345 {
				t.Errorf("%s: pts = %d (set %t), want 12345", c.Name(), pts, ok)
			}
			if !reflect.DeepEqual(c.Metadata(), wantMetadata) {
				t.Errorf("%s: metadata = %v, want %v", c.Name(), c.Metadata(), wantMetadata)
			}
			if len(c.Items) == 0 || &c.Items[0] != &orig.Items[0] {
				t.Errorf("%s: items are not shared with the original", c.Name())
			}
			if reflect.ValueOf(c.Metadata()).Pointer() != reflect.ValueOf(orig.Metadata()).Pointer() {
				t.Errorf("%s: metadata is not shared with the original", c.Name())
			}
		}
	})
}
