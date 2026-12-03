package live

import (
	"context"
	"testing"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/workers"
)

// These tests cover holding the EndFrame while the model answers.

// runningService runs a service for srv in a pipeline, returning the worker and
// a channel closed when the run ends.
func runningService(t *testing.T, srv *recordingSession) (*LLMService, *pipeline.Worker, <-chan struct{}) {
	t.Helper()
	s := New(Config{APIKey: "k", BaseURL: wsURL(srv)})
	w := pipeline.NewWorker(pipeline.New(s), pipeline.WorkerConfig{})
	started := make(chan struct{})
	event.On(&w.Registry, pipeline.EventPipelineStarted, func(context.Context, *frames.StartFrame) { close(started) })
	done := make(chan struct{})
	go func() {
		_ = w.Run(context.Background(), workers.Params{})
		close(done)
	}()
	t.Cleanup(func() {
		w.Cancel(context.Background(), "")
		<-done
	})
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("the pipeline never started")
	}
	waitFor(t, "the session to be ready", s.ready.Load)
	return s, w, done
}

// An EndFrame arriving while the model answers is held until the answer
// finishes, so the pipeline does not end mid-reply.
// onLoop runs fn as one step of the service's session, as the frames and
// server messages that drive the service in a real session are handled.
func onLoop(s *LLMService, fn func()) { s.EventLoop().Run(fn) }

func TestAnEndFrameWaitsForTheTurnToFinish(t *testing.T) {
	t.Parallel()
	s, w, done := runningService(t, newRecordingSession(t))
	onLoop(s, func() { s.startResponse(t.Context(), true) })

	w.StopWhenDone()
	select {
	case <-done:
		t.Fatal("the pipeline ended while the model was still answering")
	case <-time.After(200 * time.Millisecond):
	}

	onLoop(s, func() { s.handleTurnComplete(t.Context()) })
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("the pipeline did not end once the turn finished")
	}
}

// A held EndFrame is released anyway if the turn never finishes.
func TestAHeldEndFrameIsReleasedAfterTheDeferral(t *testing.T) {
	// The deferral is brought forward rather than waited out.
	defer func(d time.Duration) { endFrameDeferral = d }(endFrameDeferral)
	endFrameDeferral = 50 * time.Millisecond
	s, w, done := runningService(t, newRecordingSession(t))
	onLoop(s, func() { s.startResponse(t.Context(), true) })

	w.StopWhenDone()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("the held EndFrame was never released")
	}
}

// An EndFrame with no answer in progress is processed at once.
func TestAnEndFrameWithNoAnswerInProgressIsNotHeld(t *testing.T) {
	t.Parallel()
	_, w, done := runningService(t, newRecordingSession(t))
	w.StopWhenDone()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("the pipeline did not end")
	}
}
