package frames_test

import (
	"fmt"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/tasks"
)

// Sample concrete frames, defined the way downstream code will: embed a
// category base and call its constructor with the type name.

type sampleTextFrame struct {
	frames.BaseDataFrame
	Text string
}

func newSampleTextFrame(text string) *sampleTextFrame {
	return &sampleTextFrame{
		BaseDataFrame: frames.NewBaseDataFrame("sampleTextFrame"),
		Text:          text,
	}
}

type sampleStartFrame struct {
	frames.BaseSystemFrame
}

func newSampleStartFrame() *sampleStartFrame {
	return &sampleStartFrame{BaseSystemFrame: frames.NewBaseSystemFrame("sampleStartFrame")}
}

// sampleEndFrame is a control frame that is also uninterruptible.
type sampleEndFrame struct {
	frames.BaseControlFrame
	frames.UninterruptibleMixin
}

func newSampleEndFrame() *sampleEndFrame {
	return &sampleEndFrame{BaseControlFrame: frames.NewBaseControlFrame("sampleEndFrame")}
}

// Compile-time checks that the samples satisfy the expected interfaces.
var (
	_ frames.Frame           = (*sampleTextFrame)(nil)
	_ frames.DataFrame       = (*sampleTextFrame)(nil)
	_ frames.SystemFrame     = (*sampleStartFrame)(nil)
	_ frames.ControlFrame    = (*sampleEndFrame)(nil)
	_ frames.Uninterruptible = (*sampleEndFrame)(nil)
)

func TestIDsAreUniqueAndIncreasing(t *testing.T) {
	const n = 1000
	seen := make(map[uint64]bool, n)
	var prev uint64
	for i := range n {
		f := newSampleTextFrame("x")
		id := f.ID()
		if seen[id] {
			t.Fatalf("duplicate id %d", id)
		}
		if i > 0 && id <= prev {
			t.Fatalf("id not increasing: %d after %d", id, prev)
		}
		seen[id] = true
		prev = id
	}
}

// TestNameFormat checks a frame is named after its type and its number among
// the frames of that type, counted from 0 for each type on its own.
func TestNameFormat(t *testing.T) {
	const typeName, other = "TestNameFormatFrame", "TestNameFormatOtherFrame"
	for i := range 2 {
		bf := frames.NewBaseDataFrame(typeName)
		if want := fmt.Sprintf("%s#%d", typeName, i); bf.Name() != want {
			t.Errorf("Name() = %q, want %q", bf.Name(), want)
		}
	}
	if bf := frames.NewBaseDataFrame(other); bf.Name() != other+"#0" {
		t.Errorf("Name() = %q, want %q", bf.Name(), other+"#0")
	}
}

func TestStringEqualsName(t *testing.T) {
	f := newSampleTextFrame("hi")
	if f.String() != f.Name() {
		t.Errorf("String() = %q, want Name() %q", f.String(), f.Name())
	}
}

func TestCategoriesAreExclusive(t *testing.T) {
	var data frames.Frame = newSampleTextFrame("x")
	if _, ok := data.(frames.DataFrame); !ok {
		t.Error("text frame should be a DataFrame")
	}
	if _, ok := data.(frames.SystemFrame); ok {
		t.Error("text frame should not be a SystemFrame")
	}
	if _, ok := data.(frames.ControlFrame); ok {
		t.Error("text frame should not be a ControlFrame")
	}

	var sys frames.Frame = newSampleStartFrame()
	if _, ok := sys.(frames.SystemFrame); !ok {
		t.Error("start frame should be a SystemFrame")
	}
	if _, ok := sys.(frames.DataFrame); ok {
		t.Error("start frame should not be a DataFrame")
	}
}

func TestUninterruptibleMarker(t *testing.T) {
	var end frames.Frame = newSampleEndFrame()
	if _, ok := end.(frames.ControlFrame); !ok {
		t.Error("end frame should be a ControlFrame")
	}
	if _, ok := end.(frames.Uninterruptible); !ok {
		t.Error("end frame should be Uninterruptible")
	}
	// A plain data frame must not be Uninterruptible.
	var data frames.Frame = newSampleTextFrame("x")
	if _, ok := data.(frames.Uninterruptible); ok {
		t.Error("text frame should not be Uninterruptible")
	}
}

func TestPTSOptional(t *testing.T) {
	f := newSampleTextFrame("x")
	if _, ok := f.PTS(); ok {
		t.Error("PTS should be unset on a new frame")
	}
	f.SetPTS(1_500)
	if pts, ok := f.PTS(); !ok || pts != 1_500 {
		t.Errorf("PTS() = (%d, %v), want (1500, true)", pts, ok)
	}
}

func TestBroadcastSiblingOptional(t *testing.T) {
	f := newSampleTextFrame("x")
	if _, ok := f.BroadcastSiblingID(); ok {
		t.Error("broadcast sibling id should be unset on a new frame")
	}
	f.SetBroadcastSiblingID(42)
	if id, ok := f.BroadcastSiblingID(); !ok || id != 42 {
		t.Errorf("BroadcastSiblingID() = (%d, %v), want (42, true)", id, ok)
	}
}

func TestMetadataMutable(t *testing.T) {
	f := newSampleTextFrame("x")
	if f.Metadata() == nil {
		t.Fatal("metadata map should be initialized")
	}
	f.Metadata()["k"] = "v"
	if got := f.Metadata()["k"]; got != "v" {
		t.Errorf("metadata[k] = %v, want v", got)
	}
}

func TestTransportSourceDest(t *testing.T) {
	f := newSampleTextFrame("x")
	f.SetTransportSource("mic")
	f.SetTransportDestination("speaker")
	if f.TransportSource() != "mic" || f.TransportDestination() != "speaker" {
		t.Errorf("transport src/dest = %q/%q, want mic/speaker",
			f.TransportSource(), f.TransportDestination())
	}
}

// TestPipelineFlushLegsShareTheFlush checks every leg of a flush carries the
// event its initiator waits on, so setting it from the last probe releases the
// wait, and that a fresh probe has none until a worker gives it one.
func TestPipelineFlushLegsShareTheFlush(t *testing.T) {
	probe := frames.NewPipelineFlushFrame()
	if probe.Event != nil {
		t.Fatal("a fresh probe carries an event, want none until a worker starts the flush")
	}
	probe.Event = &tasks.Event{}
	probe.Origin = "origin"

	up := probe.NextLeg(false)
	back := up.NextLeg(true)
	if up.Event != probe.Event || back.Event != probe.Event {
		t.Fatal("a leg of the flush does not carry its event")
	}
	if back.FlushID != probe.FlushID || back.Origin != probe.Origin || !back.Returning {
		t.Errorf("last leg = %v, want the flush's id and origin, returning", back)
	}
	back.Event.Set()
	if !probe.Event.IsSet() {
		t.Error("setting the last leg's event did not release the flush")
	}
}

// The interruptible flag on frames: its defaults and how a frame overrides them.

func TestInterruptibleDefaultsFollowTheType(t *testing.T) {
	if !frames.Interruptible(frames.NewTextFrame("hi")) {
		t.Error("a text frame should be interruptible by default")
	}
	if frames.Interruptible(frames.NewEndFrame()) {
		t.Error("an EndFrame should be uninterruptible by default")
	}
	if frames.Interruptible(frames.NewFunctionCallResultFrame("1", "f", nil, "")) {
		t.Error("a FunctionCallResultFrame should be uninterruptible by default")
	}
}

func TestInterruptibleMayBeSetEitherWay(t *testing.T) {
	text := frames.NewTextFrame("hi")
	text.SetInterruptible(false)
	if frames.Interruptible(text) {
		t.Error("a text frame set uninterruptible is still interruptible")
	}
	end := frames.NewEndFrame()
	end.SetInterruptible(true)
	if !frames.Interruptible(end) {
		t.Error("an EndFrame set interruptible is still uninterruptible")
	}
}

func TestATypeDeclaresItsDefaultWithTheMixin(t *testing.T) {
	if frames.Interruptible(newSampleEndFrame()) {
		t.Error("a frame type embedding UninterruptibleMixin should be uninterruptible by default")
	}
	if !frames.Interruptible(newSampleTextFrame("x")) {
		t.Error("a frame type without the mixin should be interruptible by default")
	}
}

func TestCopyIsANewFrameWithTheSameFields(t *testing.T) {
	src := frames.NewTextFrame("hello")
	src.SetPTS(42)
	cp, ok := frames.Copy(src).(*frames.TextFrame)
	if !ok {
		t.Fatalf("copy is a %T, want a *TextFrame", frames.Copy(src))
	}
	if cp == src || cp.ID() == src.ID() || cp.Name() == src.Name() {
		t.Error("the copy shares the original's identity")
	}
	if pts, _ := cp.PTS(); cp.Text != "hello" || pts != 42 {
		t.Errorf("copy = %q at %d, want the original's text and time", cp.Text, pts)
	}
}

// TestWorkerFramesSplitByCategory checks the graceful worker requests are
// WorkerFrames and the immediate ones WorkerSystemFrames, never both.
func TestWorkerFramesSplitByCategory(t *testing.T) {
	for _, f := range []frames.Frame{frames.NewEndWorkerFrame(), frames.NewStopWorkerFrame()} {
		if _, ok := f.(frames.WorkerFrame); !ok {
			t.Errorf("%s is not a WorkerFrame", f.Name())
		}
		if _, ok := f.(frames.WorkerSystemFrame); ok {
			t.Errorf("%s is a WorkerSystemFrame", f.Name())
		}
	}
	for _, f := range []frames.Frame{frames.NewCancelWorkerFrame(), frames.NewInterruptionWorkerFrame()} {
		if _, ok := f.(frames.WorkerSystemFrame); !ok {
			t.Errorf("%s is not a WorkerSystemFrame", f.Name())
		}
		if _, ok := f.(frames.WorkerFrame); ok {
			t.Errorf("%s is a WorkerFrame", f.Name())
		}
	}
}
