package stt

import (
	"context"
	"iter"
	"slices"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
)

// yieldingRunner yields the given frames for every segment, calling after,
// when set, once the run resumes past each frame.
type yieldingRunner struct {
	frames []frames.Frame
	after  func(frames.Frame)
}

func (r *yieldingRunner) RunSTT(context.Context, []byte, int) iter.Seq[frames.Frame] {
	return func(yield func(frames.Frame) bool) {
		for _, f := range r.frames {
			if !yield(f) {
				return
			}
			if r.after != nil {
				r.after(f)
			}
		}
	}
}

// segmentPushes records every frame the service pushes, either way, in order.
func segmentPushes(s *SegmentService) func() []frames.Frame {
	var mu sync.Mutex
	var got []frames.Frame
	s.Events().Add(processor.EventBeforePushFrame, func(_ context.Context, _ any, args ...any) {
		mu.Lock()
		defer mu.Unlock()
		got = append(got, pushedFrame(args))
	})
	return func() []frames.Frame {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(got)
	}
}

// A segment's frames keep the order its run yielded them in, an error between
// two transcripts included, and each transcript without a speaker is finalized.
func TestSegmentKeepsFrameOrderAroundOtherFrames(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		first := frames.NewTranscriptionFrame("Hi.", "", "")
		failure := frames.NewErrorFrame("boom")
		second := frames.NewTranscriptionFrame("Hello.", "", "")
		svc := NewSegmentRunner("RunnerSTT", &yieldingRunner{frames: []frames.Frame{first, failure, second}}, 16000)
		pushed := segmentPushes(svc)

		svc.pushSegmentFrames(t.Context(), svc.RunSTT()(t.Context(), make([]byte, 320), 16000))

		got := pushed()
		if len(got) != 3 || got[0] != frames.Frame(first) || got[2] != frames.Frame(second) {
			t.Fatalf("pushed %v, want the first transcript, the error, then the second", got)
		}
		if ef, ok := got[1].(*frames.ErrorFrame); !ok || ef.Error != "boom" {
			t.Fatalf("pushed %v between the transcripts, want the error", got[1])
		}
		if !first.Finalized || !second.Finalized {
			t.Errorf("finalized %v and %v, want both", first.Finalized, second.Finalized)
		}
	})
}

// A transcript with no speaker has nothing to wait for: it is pushed before the
// run goes on.
func TestSegmentPushesAnUnlabelledTranscriptWithoutWaiting(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		transcript := frames.NewTranscriptionFrame("Hello.", "", "")
		runner := &yieldingRunner{frames: []frames.Frame{transcript}}
		svc := NewSegmentRunner("RunnerSTT", runner, 16000)
		pushed := segmentPushes(svc)
		var beforeResume []frames.Frame
		runner.after = func(frames.Frame) { beforeResume = pushed() }

		svc.pushSegmentFrames(t.Context(), svc.RunSTT()(t.Context(), make([]byte, 320), 16000))

		if len(beforeResume) != 1 || beforeResume[0] != frames.Frame(transcript) {
			t.Fatalf("pushed %v before the run resumed, want the transcript", beforeResume)
		}
		if !transcript.Finalized {
			t.Error("the transcript was not finalized")
		}
	})
}
