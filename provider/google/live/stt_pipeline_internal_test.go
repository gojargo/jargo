package live

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/workers"
)

func TestTranscriptsReachThePipeline(t *testing.T) {
	t.Parallel()
	f := newFakeLiveSTT(t,
		`{"serverContent":{"interimInputTranscription":{"text":"hel"}}}`,
		`{"serverContent":{"inputTranscription":{"text":"hello","languageCode":"en-US"}}}`,
	)
	svc := NewSTT(STTConfig{APIKey: "key", BaseURL: "ws" + strings.TrimPrefix(f.URL, "http")})
	got := make(chan frames.Frame, 8)
	task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{ReachedDownstreamFilter: pipeline.AnyFrame})
	event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, fr frames.Frame) {
		switch fr.(type) {
		case *frames.TranscriptionFrame, *frames.InterimTranscriptionFrame:
			got <- fr
		}
	})
	done := make(chan error, 1)
	go func() { done <- task.Run(context.Background(), workers.Params{}) }()
	t.Cleanup(func() {
		task.StopWhenDone()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("the pipeline did not finish")
		}
	})
	deadline := time.Now().Add(3 * time.Second)
	for !svc.Connected() {
		if time.Now().After(deadline) {
			t.Fatal("the session never opened")
		}
		time.Sleep(5 * time.Millisecond)
	}
	task.QueueFrame(frames.NewInputAudioRawFrame(make([]byte, 640), 16000, 1))

	var interim *frames.InterimTranscriptionFrame
	var final *frames.TranscriptionFrame
	timeout := time.After(3 * time.Second)
	for final == nil {
		select {
		case fr := <-got:
			switch v := fr.(type) {
			case *frames.InterimTranscriptionFrame:
				interim = v
			case *frames.TranscriptionFrame:
				final = v
			}
		case <-timeout:
			t.Fatal("no transcript arrived")
		}
	}
	if interim == nil || interim.Text != "hel" {
		t.Errorf("interim = %v, want hel", interim)
	}
	if final.Text != "hello" || !final.Finalized || final.Language != "en-US" {
		t.Errorf("final = %q finalized %v language %q", final.Text, final.Finalized, final.Language)
	}
}
