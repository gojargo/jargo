package pipeline_test

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/workers"
)

// echo forwards every frame it receives downstream.
type echo struct {
	*processor.Base
}

func newEcho() *echo {
	e := &echo{}
	e.Base = processor.New("Echo", e)
	return e
}

func (e *echo) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := e.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	return e.PushFrame(ctx, f, dir)
}

func TestTaskEchoEndToEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pipe := pipeline.New(newEcho())

		var mu sync.Mutex
		var texts []string
		params := pipeline.WorkerConfig{
			Params:                  pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
			ReachedDownstreamFilter: pipeline.AnyFrame,
		}
		task := pipeline.NewWorker(pipe, params)
		event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
			if tf, ok := f.(*frames.TextFrame); ok {
				mu.Lock()
				texts = append(texts, tf.Text)
				mu.Unlock()
			}
		})

		done := make(chan error, 1)
		go func() { done <- task.Run(context.Background(), workers.Params{}) }()

		task.QueueFrame(frames.NewTextFrame("hello"))
		task.StopWhenDone()

		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("task run error: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("task did not finish")
		}

		if !task.HasFinished() {
			t.Error("HasFinished() = false, want true")
		}

		mu.Lock()
		defer mu.Unlock()
		if len(texts) != 1 || texts[0] != "hello" {
			t.Fatalf("frames reaching downstream = %v, want [hello]", texts)
		}
	})
}

func TestTaskCancelStops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		task := pipeline.NewWorker(pipeline.New(newEcho()), pipeline.WorkerConfig{
			Params: pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
		})

		done := make(chan error, 1)
		go func() { done <- task.Run(context.Background(), workers.Params{}) }()

		task.QueueFrame(frames.NewTextFrame("hi"))
		task.Cancel(t.Context(), "")

		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("task run error: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("task did not stop after cancel")
		}
		if !task.HasFinished() {
			t.Error("HasFinished() = false, want true")
		}
	})
}
