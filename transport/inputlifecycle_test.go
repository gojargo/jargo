package transport_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/transport"
	"github.com/gojargo/jargo/workers"
)

var errStopReading = errors.New("stop reading failed")

// lifecycleInput records which of its lifecycle hooks the base called, and
// can fail its stop.
type lifecycleInput struct {
	*transport.BaseInput
	stopErr error

	mu    sync.Mutex
	calls []string
}

func newLifecycleInput(stopErr error) *lifecycleInput {
	in := &lifecycleInput{stopErr: stopErr}
	in.BaseInput = transport.NewBaseInput("LifecycleInput", transport.DefaultParams(), in)
	return in
}

func (in *lifecycleInput) record(call string) {
	in.mu.Lock()
	in.calls = append(in.calls, call)
	in.mu.Unlock()
}

func (in *lifecycleInput) recorded() []string {
	in.mu.Lock()
	defer in.mu.Unlock()
	return append([]string(nil), in.calls...)
}

func (in *lifecycleInput) StartReading(context.Context) error {
	in.record("start")
	return nil
}

func (in *lifecycleInput) StopReading(_ context.Context, f *frames.EndFrame) error {
	if f == nil {
		in.record("stop without its frame")
	} else {
		in.record("stop")
	}
	return in.stopErr
}

func (in *lifecycleInput) CancelReading(_ context.Context, f *frames.CancelFrame) error {
	if f == nil {
		in.record("cancel without its frame")
	} else {
		in.record("cancel")
	}
	return nil
}

// runLifecycle runs in in a pipeline, ends or cancels it, and returns the errors
// the pipeline reported.
func runLifecycle(t *testing.T, in *lifecycleInput, cancel bool) []string {
	t.Helper()
	var (
		mu   sync.Mutex
		errs []string
	)
	task := pipeline.NewWorker(pipeline.New(in), pipeline.WorkerConfig{
		Params:                pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
		ReachedUpstreamFilter: pipeline.AnyFrame,
	})
	event.On(&task.Registry, pipeline.EventFrameReachedUpstream, func(_ context.Context, f frames.Frame) {
		if fr, ok := f.(*frames.ErrorFrame); ok {
			mu.Lock()
			errs = append(errs, fr.Error)
			mu.Unlock()
		}
	})
	runDone := make(chan error, 1)
	go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()
	time.Sleep(100 * time.Millisecond)
	if cancel {
		task.Cancel(context.Background(), "test")
	} else {
		task.StopWhenDone()
	}
	<-runDone
	mu.Lock()
	defer mu.Unlock()
	return errs
}

// An end stops the reading with the EndFrame, and cleanup does not stop it
// again.
func TestBaseInputStopsTheReadingOnAnEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		in := newLifecycleInput(nil)
		runLifecycle(t, in, false)
		if got := strings.Join(in.recorded(), ", "); got != "start, stop" {
			t.Errorf("hooks called: %s; want start, stop", got)
		}
	})
}

// A cancel cancels the reading with the CancelFrame, rather than stopping it.
func TestBaseInputCancelsTheReadingOnACancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		in := newLifecycleInput(nil)
		runLifecycle(t, in, true)
		if got := strings.Join(in.recorded(), ", "); got != "start, cancel" {
			t.Errorf("hooks called: %s; want start, cancel", got)
		}
	})
}

// A stop that fails is reported as an error processing the EndFrame.
func TestBaseInputReportsAFailedStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		in := newLifecycleInput(errStopReading)
		errs := runLifecycle(t, in, false)
		if len(errs) == 0 || !strings.Contains(errs[0], "Error processing frame") {
			t.Errorf("errors = %q, want the failed stop reported", errs)
		}
	})
}
