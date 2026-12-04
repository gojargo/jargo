package processor_test

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/workers"
)

// runOptions tunes runTest.
type runOptions struct {
	// noEndFrame leaves the EndFrame out, for a test whose own frames end the
	// run. The EndFrame runTest sends is not reported; one the test sends is.
	noEndFrame bool
}

// runTest runs procs in a pipeline, sends each frame downstream once it has
// started, ends it, and returns the frames that reached its sink (downstream)
// and its source (upstream), StartFrames left out.
func runTest(
	t *testing.T, procs []processor.Processor, send []frames.Frame, opts runOptions,
) (down, up []frames.Frame) {
	t.Helper()
	var mu sync.Mutex
	noRTVI := false
	task := pipeline.NewWorker(pipeline.New(procs...), pipeline.WorkerConfig{
		EnableRTVI:              &noRTVI,
		ReachedDownstreamFilter: pipeline.AnyFrame,
		ReachedUpstreamFilter:   pipeline.AnyFrame,
	})
	event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
		switch f.(type) {
		case *frames.StartFrame:
			return
		case *frames.EndFrame:
			if !opts.noEndFrame {
				return
			}
		}
		mu.Lock()
		down = append(down, f)
		mu.Unlock()
	})
	event.On(&task.Registry, pipeline.EventFrameReachedUpstream, func(_ context.Context, f frames.Frame) {
		mu.Lock()
		up = append(up, f)
		mu.Unlock()
	})
	// Processors drop frames that arrive before the StartFrame, so the frames
	// are queued once the pipeline has started, all from the loop in one go: a
	// processor then finds them queued together, and a system frame overtakes
	// the frames ahead of it as it does in a running pipeline.
	event.On(&task.Registry, pipeline.EventPipelineStarted, func(context.Context, *frames.StartFrame) {
		task.QueueFrames(send)
		if !opts.noEndFrame {
			task.StopWhenDone()
		}
	})
	done := make(chan error, 1)
	go func() { done <- task.Run(context.Background(), workers.Params{}) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the pipeline did not finish")
	}
	mu.Lock()
	defer mu.Unlock()
	return down, up
}

// typeNames is the Go type of each frame, for comparing what came out with
// what a test expects.
func typeNames(fs []frames.Frame) []string {
	out := make([]string, len(fs))
	for i, f := range fs {
		out[i] = fmt.Sprintf("%T", f)
	}
	return out
}

// expectTypes fails the test unless got holds frames of exactly the types of
// want, in order.
func expectTypes(t *testing.T, what string, got []frames.Frame, want ...frames.Frame) {
	t.Helper()
	if g, w := typeNames(got), typeNames(want); !slices.Equal(g, w) {
		t.Errorf("%s frames = %v, want %v", what, g, w)
	}
}
