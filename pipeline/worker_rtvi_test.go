package pipeline_test

import (
	"testing"
	"testing/synctest"

	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/rtvi"
)

// A client talks to a session over RTVI, so a worker adds the processor and its
// observer unless the pipeline already carries one or the caller turns it off.

func TestWorkerAddsRTVIByDefault(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		w := pipeline.NewWorker(pipeline.New(newEcho()), pipeline.WorkerConfig{
			Params:      pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
			IdleTimeout: -1,
		})
		if w.RTVI() == nil {
			t.Error("the worker added no RTVI processor, want one by default")
		}
	})
}

func TestWorkerRTVICanBeTurnedOff(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		off := false
		w := pipeline.NewWorker(pipeline.New(newEcho()), pipeline.WorkerConfig{
			Params:      pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
			IdleTimeout: -1,
			EnableRTVI:  &off,
		})
		if w.RTVI() != nil {
			t.Error("the worker added an RTVI processor, want none when it is turned off")
		}
	})
}

// RTVI is on by default for the worker that owns the client, and off for a
// bridged one.
func TestWorkerRTVIDefault(t *testing.T) {
	t.Parallel()
	on, off := true, false
	worker := func(bridged []string, enable *bool) *pipeline.Worker {
		return pipeline.NewWorker(pipeline.New(newEcho()), pipeline.WorkerConfig{
			Params:      pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
			IdleTimeout: -1,
			Bridged:     bridged,
			EnableRTVI:  enable,
		})
	}

	t.Run("an unbridged worker has RTVI", func(t *testing.T) {
		if worker(nil, nil).RTVI() == nil {
			t.Error("the worker added no RTVI processor, want one")
		}
	})

	t.Run("a bridged worker has no RTVI", func(t *testing.T) {
		if worker([]string{}, nil).RTVI() != nil {
			t.Error("the bridged worker added an RTVI processor, want none")
		}
	})

	t.Run("an explicit choice wins", func(t *testing.T) {
		if worker([]string{}, &on).RTVI() == nil {
			t.Error("the bridged worker added no RTVI processor, want the one asked for")
		}
		if worker(nil, &off).RTVI() != nil {
			t.Error("the worker added an RTVI processor, want none when it is turned off")
		}
	})
}

func TestWorkerKeepsTheRTVIThePipelineCarries(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		own := rtvi.NewProcessor()
		w := pipeline.NewWorker(pipeline.New(own, newEcho()), pipeline.WorkerConfig{
			Params:      pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
			IdleTimeout: -1,
			Observers:   []processor.Observer{rtvi.NewObserver(own)},
		})
		// Adding a second would put one in the frame path twice.
		if w.RTVI() != own {
			t.Error("the worker replaced the RTVI processor the pipeline already carried")
		}
	})
}

func TestWorkerUsesTheRTVIProcessorItIsGiven(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		own := rtvi.NewProcessor()
		w := pipeline.NewWorker(pipeline.New(newEcho()), pipeline.WorkerConfig{
			Params:        pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
			IdleTimeout:   -1,
			RTVIProcessor: own,
		})
		if w.RTVI() != own {
			t.Error("the worker built its own RTVI processor, want the one it was given")
		}
	})
}

func TestWorkerFindsTheRTVIInsideANestedPipeline(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		own := rtvi.NewProcessor()
		inner := pipeline.New(own, newEcho())
		w := pipeline.NewWorker(pipeline.New(inner), pipeline.WorkerConfig{
			Params:      pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
			IdleTimeout: -1,
			Observers:   []processor.Observer{rtvi.NewObserver(own)},
		})
		if w.RTVI() != own {
			t.Error("the worker did not find the RTVI processor nested in the pipeline")
		}
	})
}
