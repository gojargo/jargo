package pipeline_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/bus"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/registry"
	"github.com/gojargo/jargo/workers"
)

// Ending and handing over wait for the frames in flight: the worker drains its
// pipeline first, so what it already pushed is not cut off.

// newDrainingWorker builds a worker on an identity pipeline that answers its
// own flush probes, and counts the flushes that settle in it.
func newDrainingWorker(name string) (*pipeline.Worker, *atomic.Int32) {
	answer := true
	w := pipeline.NewWorker(pipeline.New(newEcho()), pipeline.WorkerConfig{
		Params:           pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
		Name:             name,
		IdleTimeout:      -1,
		HandleFlushFrame: &answer,
	})
	var flushed atomic.Int32
	event.On(w.Events(), pipeline.EventPipelineFlushed,
		func(context.Context, *frames.PipelineFlushFrame) { flushed.Add(1) })
	return w, &flushed
}

// runUntil runs the worker under a runner and, once its pipeline is running,
// takes action and then ends it.
func runUntil(t *testing.T, w *pipeline.Worker, action func(ctx context.Context)) {
	t.Helper()
	noSignals := false
	r := workers.NewRunner(workers.RunnerConfig{HandleInterrupt: &noSignals})
	r.AddWorkers(t.Context(), w)

	// Only a running pipeline is drained, so the action waits for the
	// StartFrame to reach the end of it.
	var once sync.Once
	event.On(w.Events(), pipeline.EventPipelineStarted, func(ctx context.Context, _ *frames.StartFrame) {
		once.Do(func() {
			go func() {
				action(context.WithoutCancel(ctx))
				w.StopWhenDone()
			}()
		})
	})

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := r.Run(ctx, workers.RunOptions{}); err != nil {
		t.Fatalf("run: %v", err)
	}
}

func TestEndDrainsARunningPipeline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w, flushed := newDrainingWorker("draining")

		runUntil(t, w, func(ctx context.Context) { w.End(ctx, "done") })

		if n := flushed.Load(); n != 1 {
			t.Errorf("flushes = %d, want the pipeline drained once", n)
		}
	})
}

func TestHandingOverDrainsARunningPipeline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w, flushed := newDrainingWorker("draining")

		runUntil(t, w, func(ctx context.Context) {
			w.ActivateWorker(ctx, "peer", workers.ActivateOptions{DeactivateSelf: true})
		})

		if n := flushed.Load(); n != 1 {
			t.Errorf("flushes = %d, want the pipeline drained once", n)
		}
	})
}

// Activating a peer without standing down hands nothing over, so there is
// nothing in flight to wait for. The first activation of a session would
// otherwise wait on the very worker it is about to wake.
func TestActivatingAPeerWithoutStandingDownSkipsTheDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w, flushed := newDrainingWorker("draining")

		runUntil(t, w, func(ctx context.Context) {
			w.ActivateWorker(ctx, "peer", workers.ActivateOptions{})
		})

		if n := flushed.Load(); n != 0 {
			t.Errorf("flushes = %d, want none", n)
		}
	})
}

// A pipeline that is not running has nothing to bounce the probe back, so
// waiting on one would only time out.
func TestEndSkipsTheDrainWhenNothingIsRunning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w, flushed := newDrainingWorker("never-started")
		msgBus := bus.NewAsyncQueueBus()
		w.Attach(t.Context(), registry.New(runner), msgBus.Bus, nil)

		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		start := time.Now()
		w.End(ctx, "done")

		if elapsed := time.Since(start); elapsed > time.Second {
			t.Errorf("End took %v, want it not to wait on a pipeline that is not running", elapsed)
		}
		if n := flushed.Load(); n != 0 {
			t.Errorf("flushes = %d, want none", n)
		}
	})
}
