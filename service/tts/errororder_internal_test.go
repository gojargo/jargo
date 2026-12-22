package tts

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/workers"
)

// errSecondSentence is what failingSynth fails its second sentence with.
var errSecondSentence = errors.New("refused")

// failingSynth speaks its first text over a second, and refuses the next.
type failingSynth struct {
	host  AudioContextHost
	calls int
}

func (s *failingSynth) SetAudioContextHost(h AudioContextHost) { s.host = h }

func (*failingSynth) SampleRate() int { return alignSampleRate }

func (s *failingSynth) RunTTS(_ context.Context, _, contextID string, _ func(frames.Frame) error) error {
	s.calls++
	if s.calls > 1 {
		return errSecondSentence
	}
	go func() {
		time.Sleep(time.Second)
		s.host.AppendToAudioContext(contextID, frames.NewTTSAudioRawFrame(make([]byte, 480), alignSampleRate, 1))
		s.host.RemoveAudioContext(contextID)
	}()
	return nil
}

// TestAFailedSynthesisIsReportedInTurn checks the error a provider returns is
// reported when the speech ahead of it has gone out, not while that speech is
// still on its way.
func TestAFailedSynthesisIsReportedInTurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		task := pipeline.NewWorker(pipeline.New(newTestBase("FailingTTS", &failingSynth{})), pipeline.WorkerConfig{
			ReachedDownstreamFilter: pipeline.AnyFrame,
			ReachedUpstreamFilter:   pipeline.AnyFrame,
		})
		var mu sync.Mutex
		var seen []string
		note := func(what string) {
			mu.Lock()
			defer mu.Unlock()
			seen = append(seen, what)
		}
		event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
			if _, ok := f.(*frames.TTSAudioRawFrame); ok {
				note("audio")
			}
		})
		event.On(&task.Registry, pipeline.EventFrameReachedUpstream, func(_ context.Context, f frames.Frame) {
			if ef, ok := f.(*frames.ErrorFrame); ok && errors.Is(ef.Err, errSecondSentence) {
				note("error")
			}
		})
		done := make(chan error, 1)
		go func() { done <- task.Run(t.Context(), workers.Params{}) }()
		task.QueueFrame(frames.NewTTSSpeakFrame("First."))
		task.QueueFrame(frames.NewTTSSpeakFrame("Second."))
		time.Sleep(5 * time.Second)
		task.StopWhenDone()
		<-done

		mu.Lock()
		defer mu.Unlock()
		if !slices.Equal(seen, []string{"audio", "error"}) {
			t.Errorf("saw %v, want the first text's audio, then the error", seen)
		}
	})
}
