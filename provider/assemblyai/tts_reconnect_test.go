package assemblyai

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/service/wsservice"
	"github.com/gojargo/jargo/workers"
)

// A session opened after the receive loop ended counts its flushes from 0, so
// its audio is matched to the text that asked for it.
func TestTTSTextIsSpokenAfterTheReceiveLoopEnded(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		reconnect bool
		drops     int
	}{
		"reconnecting off": {false, 1},
		// Three sessions in a row that drop right away make the receive loop
		// give up.
		"gave up reconnecting": {true, 3},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			endpoint, got := fakeTTSServer(t, ttsServerOptions{dropAfterFlush: tc.drops})
			svc, _ := testTTS(endpoint, TTSConfig{Websocket: wsservice.Options{ReconnectOnError: &tc.reconnect}})
			task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{
				ReachedDownstreamFilter: pipeline.AnyFrame,
				ReachedUpstreamFilter:   pipeline.AnyFrame,
			})
			var audio, errs atomic.Int32
			event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
				if _, ok := f.(*frames.TTSAudioRawFrame); ok {
					audio.Add(1)
				}
			})
			event.On(&task.Registry, pipeline.EventFrameReachedUpstream, func(_ context.Context, f frames.Frame) {
				if _, ok := f.(*frames.ErrorFrame); ok {
					errs.Add(1)
				}
			})
			done := make(chan error, 1)
			go func() { done <- task.Run(context.Background(), workers.Params{}) }()
			waitUntil := func(what string, ok func() bool) {
				t.Helper()
				for deadline := time.Now().Add(5 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
					if time.Now().After(deadline) {
						t.Fatalf("timed out waiting for %s", what)
					}
				}
			}

			for drop := 1; drop <= tc.drops; drop++ {
				task.QueueFrame(frames.NewTTSSpeakFrame("Dropped after this."))
				waitUntil("the audio", func() bool { return int(audio.Load()) >= 2*drop })
				if drop < tc.drops {
					waitUntil("a reconnect", func() bool { return got.connectionCount() > drop })
				}
				task.QueueFrame(frames.NewBotStoppedSpeakingFrame())
			}
			waitUntil("the receive loop's error", func() bool { return errs.Load() > 0 })
			svc.SetUsable(t.Context(), true)

			task.QueueFrame(frames.NewTTSSpeakFrame("Spoken again."))
			waitUntil("the last audio", func() bool { return int(audio.Load()) == 2*tc.drops+2 })
			if n := got.connectionCount(); n != tc.drops+1 {
				t.Errorf("connections = %d, want %d", n, tc.drops+1)
			}
			task.StopWhenDone()
			select {
			case <-done:
			case <-time.After(10 * time.Second):
				t.Fatal("the pipeline did not finish")
			}
		})
	}
}
