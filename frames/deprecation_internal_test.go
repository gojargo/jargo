package frames

import (
	"bytes"
	"log/slog"
	"runtime"
	"strconv"
	"strings"
	"testing"
)

// captureDeprecations records the warnings logged from here on, and forgets
// the sites already warned about so a test sees its own.
func captureDeprecations(t *testing.T) *bytes.Buffer {
	t.Helper()
	warnedSites.Clear()
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return &buf
}

func warnDeprecatedHere() { warnDeprecated("frames: `Example` is deprecated and will be removed.") }

func TestADeprecationWarnsOncePerCallSite(t *testing.T) {
	logs := captureDeprecations(t)
	for range 10 {
		warnDeprecatedHere()
	}
	if n := strings.Count(logs.String(), "`Example` is deprecated"); n != 1 {
		t.Fatalf("warnings = %d, want 1:\n%s", n, logs.String())
	}
}

func TestADeprecationWarnsForEveryCallSite(t *testing.T) {
	logs := captureDeprecations(t)
	warnDeprecatedHere()
	warnDeprecatedHere() // Same deprecation, second call site.
	if n := strings.Count(logs.String(), "`Example` is deprecated"); n != 2 {
		t.Fatalf("warnings = %d, want 2:\n%s", n, logs.String())
	}
}

func TestADeprecationNamesTheCallingLine(t *testing.T) {
	logs := captureDeprecations(t)
	warnDeprecatedHere()
	_, file, line, _ := runtime.Caller(0)
	if want := file + ":" + strconv.Itoa(line-1); !strings.Contains(logs.String(), want) {
		t.Fatalf("the warning does not name the calling line:\n%s", logs.String())
	}
}

func TestTaskFrameAliasesWarn(t *testing.T) {
	for _, tc := range []struct {
		name  string
		build func() Frame
	}{
		{"EndTaskFrame", func() Frame { return NewEndTaskFrame() }},
		{"StopTaskFrame", func() Frame { return NewStopTaskFrame() }},
		{"CancelTaskFrame", func() Frame { return NewCancelTaskFrame() }},
		{"InterruptionTaskFrame", func() Frame { return NewInterruptionTaskFrame() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs := captureDeprecations(t)
			tc.build()
			if !strings.Contains(logs.String(), "`"+tc.name+"` is deprecated") {
				t.Fatalf("no deprecation warning for %s:\n%s", tc.name, logs.String())
			}
		})
	}
}

// A frame built under a task frame's name is the worker frame, so the pipeline
// worker acts on it, and keeps the name it was built under.
func TestTaskFrameAliasesAreTheWorkerFrames(t *testing.T) {
	captureDeprecations(t)
	for _, f := range []Frame{NewEndTaskFrame(), NewStopTaskFrame(), NewCancelTaskFrame(), NewInterruptionTaskFrame()} {
		var want string
		switch f.(type) {
		case *EndWorkerFrame:
			want = "EndTaskFrame#"
		case *StopWorkerFrame:
			want = "StopTaskFrame#"
		case *CancelWorkerFrame:
			want = "CancelTaskFrame#"
		case *InterruptionWorkerFrame:
			want = "InterruptionTaskFrame#"
		default:
			t.Fatalf("%T is not a worker frame", f)
		}
		if !strings.HasPrefix(f.Name(), want) {
			t.Errorf("Name() = %q, want the %q prefix", f.Name(), want)
		}
		_, isTask := f.(TaskFrame)
		_, isTaskSystem := f.(TaskSystemFrame)
		if !isTask && !isTaskSystem {
			t.Errorf("%s is neither a TaskFrame nor a TaskSystemFrame", f.Name())
		}
	}
	if Interruptible(NewEndTaskFrame()) || Interruptible(NewStopTaskFrame()) {
		t.Error("the graceful task frames are interruptible; the worker frames are not")
	}
	if _, ok := Frame(NewCancelTaskFrame()).(TaskSystemFrame); !ok {
		t.Error("CancelTaskFrame is not a TaskSystemFrame")
	}
	if _, ok := Frame(NewInterruptionTaskFrame()).(TaskSystemFrame); !ok {
		t.Error("InterruptionTaskFrame is not a TaskSystemFrame")
	}
	if _, ok := Frame(NewEndTaskFrame()).(TaskSystemFrame); ok {
		t.Error("EndTaskFrame is a TaskSystemFrame, though it is a control frame")
	}
}

func TestEagerEndOfTurnCancelFrameWarns(t *testing.T) {
	logs := captureDeprecations(t)
	var f Frame = NewEagerEndOfTurnCancelFrame()
	if !strings.Contains(logs.String(), "`EagerEndOfTurnCancelFrame` is deprecated") {
		t.Fatalf("no deprecation warning:\n%s", logs.String())
	}
	if _, ok := f.(*UserTurnResponseCancelFrame); !ok {
		t.Fatalf("%T is not a UserTurnResponseCancelFrame", f)
	}
}

// markedFrame is a frame type declared uninterruptible through the deprecated
// marker.
type markedFrame struct {
	BaseDataFrame
	UninterruptibleFrame
}

func TestTheUninterruptibleMarkerStillWorksAndWarns(t *testing.T) {
	logs := captureDeprecations(t)
	f := &markedFrame{BaseDataFrame: NewBaseDataFrame("Marked")}
	if Interruptible(f) {
		t.Fatal("a frame of a marked type is interruptible")
	}
	if !strings.Contains(logs.String(), "`UninterruptibleFrame` is deprecated") {
		t.Fatalf("no deprecation warning:\n%s", logs.String())
	}
	if !strings.Contains(logs.String(), "frames.markedFrame") {
		t.Fatalf("the warning does not name the type:\n%s", logs.String())
	}

	// The type is what needs migrating, so it is named once, however many of
	// its frames are decided.
	Interruptible(&markedFrame{BaseDataFrame: NewBaseDataFrame("Marked")})
	if n := strings.Count(logs.String(), "`UninterruptibleFrame` is deprecated"); n != 1 {
		t.Fatalf("warnings = %d, want 1:\n%s", n, logs.String())
	}

	// A frame decides for itself, as with any uninterruptible type.
	f.SetInterruptible(true)
	if !Interruptible(f) {
		t.Fatal("SetInterruptible(true) did not make the frame interruptible")
	}
}
