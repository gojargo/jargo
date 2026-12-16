package pipeline_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/workers"
)

// A worker hands out the resources it was configured with, and nil by default.
func TestWorkerAppResources(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		shared := map[string]string{"db": "orders"}
		w := pipeline.NewWorker(pipeline.New(), pipeline.WorkerConfig{
			Params:       pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
			AppResources: shared,
		})
		if got, ok := w.AppResources().(map[string]string); !ok || got["db"] != "orders" {
			t.Errorf("AppResources = %v, want the configured value", w.AppResources())
		}
		if got := pipeline.NewWorker(pipeline.New(), pipeline.WorkerConfig{
			Params: pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
		}).AppResources(); got != nil {
			t.Errorf("AppResources = %v, want nil by default", got)
		}
	})
}

// resourceReader records what its pipeline shares, once it has started.
type resourceReader struct {
	*processor.Base
	seen chan any
}

func (r *resourceReader) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if _, ok := f.(*frames.StartFrame); ok {
		r.seen <- r.PipelineWorker().AppResources()
	}
	return r.Base.ProcessFrame(ctx, f, dir)
}

// A processor reaches the worker running it, and through it the resources.
func TestProcessorCanReachAppResources(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		shared := &struct{ name string }{"shared"}
		r := &resourceReader{seen: make(chan any, 1)}
		r.Base = processor.New("Reader", r)
		w := pipeline.NewWorker(pipeline.New(r), pipeline.WorkerConfig{
			Params:       pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
			AppResources: shared,
		})
		runDone := make(chan error, 1)
		go func() { runDone <- w.Run(context.Background(), workers.Params{}) }()
		defer func() {
			w.Cancel(context.Background(), "")
			<-runDone
		}()
		select {
		case got := <-r.seen:
			if got != shared {
				t.Errorf("AppResources = %v, want the configured value", got)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("the processor never started")
		}
	})
}
