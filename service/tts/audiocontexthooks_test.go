package tts_test

// A failing audio context hook cannot stop TTS playback. Services implement
// OnAudioContextCompleted and OnAudioContextInterrupted to message the provider,
// so the hooks can fail while the connection is down.

import (
	"context"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline/pipelinetest"
	"github.com/gojargo/jargo/service/tts"
	"github.com/gojargo/jargo/tasks"
)

const hookSampleRate = 16000

// failingHookSynth returns its audio inline, and its audio context hooks panic,
// like a closed socket.
type failingHookSynth struct {
	delay      time.Duration
	utterances byte
}

func (s *failingHookSynth) SampleRate() int { return hookSampleRate }

func (s *failingHookSynth) OnAudioContextCompleted(context.Context, string) {
	panic("websocket not connected") //nolint:forbidigo // the failure under test
}

func (s *failingHookSynth) OnAudioContextInterrupted(context.Context, string) {
	panic("websocket not connected") //nolint:forbidigo // the failure under test
}

func (s *failingHookSynth) RunTTS(ctx context.Context, _, contextID string, yield func(frames.Frame) error) error {
	s.utterances++
	// Each utterance's audio is tagged with its position, so tests can tell
	// which ones played.
	audio := frames.NewTTSAudioRawFrame(
		slices.Repeat([]byte{s.utterances, 0}, 160), hookSampleRate, 1)
	audio.ContextID = contextID
	if err := yield(audio); err != nil {
		return err
	}
	if s.delay > 0 {
		_ = tasks.Sleep(ctx, s.delay)
	}
	return nil
}

func newFailingHookTTS(delay time.Duration) *tts.Base {
	return tts.New("FailingHookTTS", &failingHookSynth{delay: delay},
		tts.WithPushStartFrame(true),
		tts.WithPushStopFrames(true),
		tts.WithPushTextFrames(false),
	)
}

func utterancesHeard(fs []frames.Frame) []byte {
	var heard []byte
	for _, f := range fs {
		if a, ok := f.(*frames.TTSAudioRawFrame); ok && !slices.Contains(heard, a.Audio[0]) {
			heard = append(heard, a.Audio[0])
		}
	}
	slices.Sort(heard)
	return heard
}

func TestFailingCompletedHookKeepsPlaybackRunning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		down, _ := pipelinetest.RunTest(t, newFailingHookTTS(0), pipelinetest.Options{
			FramesToSend: []frames.Frame{frames.NewTTSSpeakFrame("One."), frames.NewTTSSpeakFrame("Two.")},
		})

		if got := utterancesHeard(down); !slices.Equal(got, []byte{1, 2}) {
			t.Fatalf("utterances heard %v, want [1 2]", got)
		}
	})
}

func TestFailingInterruptedHookKeepsPlaybackRunning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		down, _ := pipelinetest.RunTest(t, newFailingHookTTS(200*time.Millisecond), pipelinetest.Options{
			FramesToSend: []frames.Frame{
				frames.NewTTSSpeakFrame("One."),
				pipelinetest.NewSleepFrame(50 * time.Millisecond),
				frames.NewInterruptionFrame(),
				frames.NewTTSSpeakFrame("Two."),
				pipelinetest.NewSleepFrame(300 * time.Millisecond),
			},
		})

		if got := utterancesHeard(down); !slices.Contains(got, 2) {
			t.Fatalf("utterances heard %v, want the second", got)
		}
	})
}
