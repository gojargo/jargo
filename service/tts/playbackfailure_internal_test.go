package tts

import (
	"context"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/frames"
)

// brokenError is an error report that cannot be read, which ends the playback
// task when it comes to it.
type brokenError struct {
	*frames.ErrorFrame
	missing *frames.ErrorFrame
}

// ErrorInfo panics, reading a frame that is not there.
func (e brokenError) ErrorInfo() *frames.ErrorFrame {
	return &frames.ErrorFrame{Error: e.missing.Error}
}

// brokenSynth appends a report that ends the playback task.
type brokenSynth struct{ host AudioContextHost }

func (s *brokenSynth) SetAudioContextHost(h AudioContextHost) { s.host = h }

func (*brokenSynth) SampleRate() int { return alignSampleRate }

func (s *brokenSynth) RunTTS(_ context.Context, _, contextID string, _ func(frames.Frame) error) error {
	s.host.AppendToAudioContext(contextID, brokenError{ErrorFrame: frames.NewErrorFrame("broken")})
	return nil
}

// TestTheEndIsNotHeldByAPlaybackTaskThatFailed checks the pipeline still ends
// when the task playing the audio contexts has ended on a failure: an EndFrame
// waits for that task to finish, and it has.
func TestTheEndIsNotHeldByAPlaybackTaskThatFailed(t *testing.T) {
	for name, send := range map[string][]frames.Frame{
		"failed before the end arrives": {frames.NewTTSSpeakFrame("Hello."), sleepFor(100 * time.Millisecond)},
		"fails while the end waits":     {frames.NewTTSSpeakFrame("Hello.")},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				down := runBase(t, newTestBase("BrokenTTS", &brokenSynth{}), send...)
				if !slices.ContainsFunc(down, func(f frames.Frame) bool { _, ok := f.(*frames.EndFrame); return ok }) {
					t.Error("the EndFrame did not reach the end of the pipeline")
				}
			})
		})
	}
}
