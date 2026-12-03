package stt

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/tasks"
)

// loopTranscriber records whether it transcribed on its session's loop. Its
// AwaitsIO is what it is built with.
type loopTranscriber struct {
	awaits bool
	loop   func() *tasks.Loop
	onLoop chan bool
}

func (l *loopTranscriber) AwaitsIO() bool { return l.awaits }

func (l *loopTranscriber) Transcribe(context.Context, []byte, int) (string, error) {
	l.onLoop <- l.loop().Running()
	return "hello", nil
}

// transcribeOnce runs tr in a segment service over one segment and reports
// whether it transcribed on the session's loop.
func transcribeOnce(t *testing.T, tr *loopTranscriber) bool {
	t.Helper()
	svc := NewSegment("TestSTT", tr, 16000)
	tr.loop = svc.EventLoop
	tr.onLoop = make(chan bool, 1)
	got := make(chan struct{}, 1)
	task, stop := runWatched(t, pipeline.New(svc), func(_ context.Context, f frames.Frame) {
		if _, ok := f.(*frames.TranscriptionFrame); ok {
			select {
			case got <- struct{}{}:
			default:
			}
		}
	})
	defer stop()

	task.QueueFrame(frames.NewVADUserStartedSpeakingFrame(0, time.Time{}))
	task.QueueFrame(frames.NewInputAudioRawFrame(make([]byte, 320), 16000, 1))
	task.QueueFrame(frames.NewVADUserStoppedSpeakingFrame(0, time.Time{}))

	select {
	case <-got:
	case <-time.After(3 * time.Second):
		t.Fatal("no transcript")
	}
	return <-tr.onLoop
}

// TestSegmentProviderThatAwaitsRunsOnTheLoop checks a segment provider whose
// waits let go of the loop on their own, and says so, transcribes on its
// session's loop, and one that does not is run off it.
func TestSegmentProviderThatAwaitsRunsOnTheLoop(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		if !transcribeOnce(t, &loopTranscriber{awaits: true}) {
			t.Error("a provider that awaits its I/O transcribed off the session's loop")
		}
		if transcribeOnce(t, &loopTranscriber{}) {
			t.Error("a provider that blocks transcribed on the session's loop")
		}
	})
}
