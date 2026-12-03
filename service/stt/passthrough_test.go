package stt_test

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/service/stt"
	"github.com/gojargo/jargo/workers"
)

// A service passes the audio it transcribes on downstream, unless built not
// to.
func TestAudioPassthrough(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, on := range []bool{true, false} {
			svc := stt.NewStream("STT", &fakeConnector{stream: &fakeStream{}}, 16000, stt.WithAudioPassthrough(on))
			var audio atomic.Int32
			task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{
				ReachedDownstreamFilter: pipeline.AnyFrame,
			})
			event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
				if _, ok := f.(*frames.InputAudioRawFrame); ok {
					audio.Add(1)
				}
			})
			runDone := make(chan error, 1)
			go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()
			task.QueueFrame(frames.NewInputAudioRawFrame(make([]byte, 320), 16000, 1))
			time.Sleep(100 * time.Millisecond)
			task.StopWhenDone()
			<-runDone

			if got := audio.Load() == 1; got != on {
				t.Errorf("passthrough %v: audio reached the end of the pipeline: %v", on, got)
			}
		}
	})
}
