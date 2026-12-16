package pipeline_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/telemetry/tracing"
)

//nolint:gochecknoglobals // sentinel errors for the tests below
var (
	errFirstSetup    = errors.New("first failed")
	errSecondSetup   = errors.New("second failed")
	errCannotCleanUp = errors.New("cannot clean up")
)

// failingSetup fails while it is set up, the way a service whose connection
// attempt is refused does.
type failingSetup struct {
	*processor.Base
	reason error
}

func newFailingSetup(name string, reason error) *failingSetup {
	f := &failingSetup{reason: reason}
	f.Base = processor.New(name, f)
	return f
}

func (f *failingSetup) Setup(ctx context.Context, s processor.Setup) error {
	if err := f.Base.Setup(ctx, s); err != nil {
		return err
	}
	return f.reason
}

func (f *failingSetup) ProcessFrame(ctx context.Context, fr frames.Frame, dir processor.Direction) error {
	if err := f.Base.ProcessFrame(ctx, fr, dir); err != nil {
		return err
	}
	return f.PushFrame(ctx, fr, dir)
}

// errorWatcher records every error frame that passes it.
type errorWatcher struct {
	*processor.Base
	mu   sync.Mutex
	seen []string
}

func newErrorWatcher() *errorWatcher {
	w := &errorWatcher{}
	w.Base = processor.New("ErrorWatcher", w)
	return w
}

func (w *errorWatcher) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := w.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	if ef, ok := f.(*frames.ErrorFrame); ok {
		w.mu.Lock()
		w.seen = append(w.seen, ef.Error)
		w.mu.Unlock()
	}
	return w.PushFrame(ctx, f, dir)
}

func (w *errorWatcher) errors() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]string(nil), w.seen...)
}

// A processor that fails to set up reports it as an error frame. Services
// connect during setup, so a failure there is as worth reporting as one while
// handling a frame. Each failing processor reports its own, so one failure
// never hides another.
func TestSetupFailuresAreReported(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first := newFailingSetup("First", errFirstSetup)
		second := newFailingSetup("Second", errSecondSetup)
		watcher := newErrorWatcher()

		task := pipeline.NewWorker(pipeline.New(watcher, first, second), pipeline.WorkerConfig{
			Params: pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
		})
		done := runTask(t, task)
		task.QueueFrame(frames.NewEndFrame())
		waitDoneWithin(t, done, 5*time.Second)

		got := watcher.errors()
		if len(got) != 2 {
			t.Fatalf("saw %d error frames, want both setup failures: %q", len(got), got)
		}
		var sawFirst, sawSecond bool
		for _, msg := range got {
			if strings.Contains(msg, "first failed") {
				sawFirst = true
			}
			if strings.Contains(msg, "second failed") {
				sawSecond = true
			}
		}
		if !sawFirst || !sawSecond {
			t.Fatalf("errors = %q, want one naming each failure", got)
		}

		// Setting up is not attempted again, so a processor that failed it can no
		// longer do its job and a switcher can move off it.
		if first.Usable() {
			t.Error("the first processor is still usable after failing to set up")
		}
		if second.Usable() {
			t.Error("the second processor is still usable after failing to set up")
		}
	})
}

// setupBlocker never finishes being set up, the way a service that never
// connects does not.
type setupBlocker struct {
	*processor.Base
	block tasks.Event
}

func newSetupBlocker() *setupBlocker {
	b := &setupBlocker{}
	b.Base = processor.New("SetupBlocker", b)
	return b
}

func (b *setupBlocker) Setup(ctx context.Context, s processor.Setup) error {
	if err := b.Base.Setup(ctx, s); err != nil {
		return err
	}
	if !b.block.Wait(ctx, tasks.Current()) {
		return ctx.Err()
	}
	return nil
}

// cleanupFailer fails to clean up.
type cleanupFailer struct {
	*processor.Base
}

func newCleanupFailer() *cleanupFailer {
	c := &cleanupFailer{}
	c.Base = processor.New("CleanupFailer", c)
	return c
}

func (c *cleanupFailer) Cleanup(ctx context.Context) error {
	_ = c.Base.Cleanup(ctx)
	return errCannotCleanUp
}

// cleanupRecorder records that it was cleaned up.
type cleanupRecorder struct {
	*processor.Base
	mu      sync.Mutex
	cleaned bool
}

func newCleanupRecorder() *cleanupRecorder {
	c := &cleanupRecorder{}
	c.Base = processor.New("CleanupRecorder", c)
	return c
}

func (c *cleanupRecorder) Cleanup(ctx context.Context) error {
	_ = c.Base.Cleanup(ctx)
	c.mu.Lock()
	c.cleaned = true
	c.mu.Unlock()
	return nil
}

func (c *cleanupRecorder) wasCleaned() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cleaned
}

// Processors connect while they are set up, so one that never connects would
// otherwise leave the run waiting on it with nothing to time it out. Nothing
// else tells the application its pipeline never came up.
func TestSetupNeverFinishes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		blocker := newSetupBlocker()

		task := pipeline.NewWorker(pipeline.New(blocker), pipeline.WorkerConfig{
			Params:        pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
			SetupTimeout:  100 * time.Millisecond,
			CancelTimeout: 100 * time.Millisecond,
		})

		var timeouts atomic.Int64
		event.OnSignal(&task.Registry, pipeline.EventSetupTimeout, func(context.Context) {
			timeouts.Add(1)
		})

		done := runTask(t, task)
		waitDoneWithin(t, done, 5*time.Second)

		if !task.HasFinished() {
			t.Error("the run returned without the worker reporting it had finished")
		}
		mustBeStopped(t, task)
		if got := timeouts.Load(); got != 1 {
			t.Errorf("the setup timeout was reported %d times, want once", got)
		}
	})
}

// Setting up is abandoned part way, so processors are cleaned up from states
// they never finished reaching, and a cleanup that fails must not cost the
// others theirs.
func TestSetupTimeoutStillCleansTheRestUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		blocker := newSetupBlocker()
		recorder := newCleanupRecorder()

		task := pipeline.NewWorker(
			pipeline.New(newCleanupFailer(), blocker, recorder),
			pipeline.WorkerConfig{
				Params:        pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
				SetupTimeout:  100 * time.Millisecond,
				CancelTimeout: 100 * time.Millisecond,
			},
		)

		done := runTask(t, task)
		waitDoneWithin(t, done, 5*time.Second)

		if !recorder.wasCleaned() {
			t.Error("a processor was left uncleaned by another's failing cleanup")
		}
	})
}

// startHolder holds the StartFrame and never passes it on, so the frame never
// reaches the end of the pipeline.
type startHolder struct {
	*processor.Base
	block tasks.Event
}

func newStartHolder() *startHolder {
	h := &startHolder{}
	h.Base = processor.New("StartHolder", h)
	return h
}

func (h *startHolder) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := h.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	if _, ok := f.(*frames.StartFrame); ok {
		if !h.block.Wait(ctx, tasks.Current()) {
			return ctx.Err()
		}
	}
	return h.PushFrame(ctx, f, dir)
}

// A processor that blocks while handling the StartFrame leaves the pipeline
// half-started, and the worker would wait on it forever. Nothing else tells the
// application its pipeline never came up.
func TestStartFrameNeverReachesSink(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		holder := newStartHolder()

		task := pipeline.NewWorker(pipeline.New(holder), pipeline.WorkerConfig{
			Params:        pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
			StartTimeout:  100 * time.Millisecond,
			CancelTimeout: 100 * time.Millisecond,
		})

		timedOut := make(chan frames.Frame, 4)
		event.On(&task.Registry, pipeline.EventPipelineTimeout, func(_ context.Context, f frames.Frame) {
			timedOut <- f
		})

		done := runTask(t, task)
		waitDoneWithin(t, done, 5*time.Second)

		if !task.HasFinished() {
			t.Error("the run returned without the worker reporting it had finished")
		}
		mustBeStopped(t, task)
		select {
		case f := <-timedOut:
			if _, ok := f.(*frames.StartFrame); !ok {
				t.Errorf("the timeout reported %T, want the StartFrame", f)
			}
		default:
			t.Fatal("the pipeline never reported that it failed to start")
		}
		if len(timedOut) != 0 {
			t.Errorf("the timeout was reported %d times, want once", len(timedOut)+1)
		}
	})
}

// A flush asked for before the pipeline starts waits behind the StartFrame, and
// gives up once nothing has happened for FlushNoProgressTimeout when the
// pipeline never starts, rather than waiting for a start that is not coming.
func TestFlushBeforeAStartThatNeverComesGivesUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		holder := newStartHolder()

		task := pipeline.NewWorker(pipeline.New(holder), pipeline.WorkerConfig{
			Params:        pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
			StartTimeout:  100 * time.Millisecond,
			CancelTimeout: 100 * time.Millisecond,
		})

		flushed := make(chan error, 1)
		go func() { flushed <- task.Flush(t.Context()) }()

		waitDoneWithin(t, runTask(t, task), 5*time.Second)

		select {
		case err := <-flushed:
			if !errors.Is(err, pipeline.ErrFlushNoProgress) {
				t.Errorf("Flush() = %v, want ErrFlushNoProgress", err)
			}
		case <-time.After(pipeline.FlushNoProgressTimeout + 5*time.Second):
			t.Fatal("the flush still waits on a pipeline that never started")
		}
	})
}

// configSpy records the configuration it was set up with, and the StartFrame it
// was handed.
type configSpy struct {
	*processor.Base
	mu    sync.Mutex
	setup processor.Setup
	start *frames.StartFrame
}

func newConfigSpy() *configSpy {
	c := &configSpy{}
	c.Base = processor.New("ConfigSpy", c)
	return c
}

func (c *configSpy) Setup(ctx context.Context, s processor.Setup) error {
	if err := c.Base.Setup(ctx, s); err != nil {
		return err
	}
	c.mu.Lock()
	c.setup = s
	c.mu.Unlock()
	return nil
}

func (c *configSpy) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := c.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	if sf, ok := f.(*frames.StartFrame); ok {
		c.mu.Lock()
		c.start = sf
		c.mu.Unlock()
	}
	return c.PushFrame(ctx, f, dir)
}

func (c *configSpy) snapshot() (processor.Setup, *frames.StartFrame) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.setup, c.start
}

// A processor reads the pipeline's configuration from its setup, so it knows it
// from the moment it is set up rather than when the StartFrame reaches it. That
// is what lets it connect while it is being set up.
func TestSetupCarriesThePipelineConfiguration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		spy := newConfigSpy()
		noInitial := false
		task := pipeline.NewWorker(pipeline.New(spy), pipeline.WorkerConfig{
			Params: pipeline.Params{
				AudioInSampleRate:       8000,
				AudioOutSampleRate:      48000,
				EnableMetrics:           new(true),
				EnableUsageMetrics:      new(true),
				ReportOnlyInitialTTFB:   true,
				SendInitialEmptyMetrics: &noInitial,
			},
		})

		done := runTask(t, task)
		task.QueueFrame(frames.NewEndFrame())
		waitDoneWithin(t, done, 5*time.Second)

		setup, start := spy.snapshot()
		if setup.AudioInSampleRate != 8000 || setup.AudioOutSampleRate != 48000 {
			t.Errorf("setup rates = %d/%d, want 8000/48000",
				setup.AudioInSampleRate, setup.AudioOutSampleRate)
		}
		if !setup.EnableMetrics || !setup.EnableUsageMetrics || !setup.ReportOnlyInitialTTFB {
			t.Errorf("setup flags = %+v, want all three set", setup)
		}
		if !spy.MetricsEnabled() || !spy.UsageMetricsEnabled() {
			t.Error("the processor does not report metrics enabled, though its setup did")
		}
		if spy.AudioInSampleRate() != 8000 || spy.AudioOutSampleRate() != 48000 {
			t.Errorf("the processor reports rates %d/%d, want 8000/48000",
				spy.AudioInSampleRate(), spy.AudioOutSampleRate())
		}

		// The StartFrame still carries the same configuration, so a processor that
		// reads a field off it gets the configured value rather than the default.
		if start == nil {
			t.Fatal("the processor never saw a StartFrame")
		}
		if start.AudioInSampleRate != 8000 || start.AudioOutSampleRate != 48000 {
			t.Errorf("the StartFrame carries rates %d/%d, want 8000/48000",
				start.AudioInSampleRate, start.AudioOutSampleRate)
		}
		if !start.EnableMetrics || !start.EnableUsageMetrics || !start.ReportOnlyInitialTTFB {
			t.Errorf("the StartFrame carries %+v, want all three set", start)
		}
	})
}

// The StartFrame carries the tracing configuration too, the same the setup
// does, so a processor that reads it off the frame gets the session's tracing.
//
//nolint:staticcheck // the deprecated StartFrame fields under test
func TestTheStartFrameCarriesTheTracingConfiguration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, traced := range []bool{false, true} {
			spy := newConfigSpy()
			task := pipeline.NewWorker(pipeline.New(spy), pipeline.WorkerConfig{
				Params:        pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
				EnableTracing: traced,
			})

			done := runTask(t, task)
			task.QueueFrame(frames.NewEndFrame())
			waitDoneWithin(t, done, 5*time.Second)

			setup, start := spy.snapshot()
			if start == nil {
				t.Fatal("the processor never saw a StartFrame")
			}
			if start.EnableTracing != traced || setup.TracingEnabled != traced {
				t.Errorf("traced %t: the StartFrame says %t and the setup %t",
					traced, start.EnableTracing, setup.TracingEnabled)
			}
			if traced {
				if ctx, ok := start.TracingContext.(*tracing.Context); !ok || ctx != task.Tracing() || ctx != setup.Tracing {
					t.Errorf("the StartFrame carries tracing %v, want the session's %v", start.TracingContext, task.Tracing())
				}
			} else if start.TracingContext != nil {
				t.Errorf("an untraced StartFrame carries tracing %v", start.TracingContext)
			}
		}
	})
}

// mustBeStopped fails unless the worker has stopped as a worker: whoever waits
// on it is released, and the jobs it held are answered. A pipeline that never
// started still stops the worker running it, or a parent ending its children
// would wait on this one for ever.
func mustBeStopped(t *testing.T, w *pipeline.Worker) {
	t.Helper()
	select {
	case <-w.Finished():
	default:
		t.Error("the run returned with the worker still waited on as running")
	}
}
