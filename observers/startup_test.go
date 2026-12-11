package observers_test

import (
	"context"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/observers"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/workers"
)

// slowStart holds the StartFrame for a while before passing it on, standing in
// for a service that connects, authenticates or loads a model as it starts.
type slowStart struct {
	*processor.Base
	delay time.Duration
}

func newSlowStart(delay time.Duration) *slowStart {
	p := &slowStart{delay: delay}
	p.Base = processor.New("SlowStart", p)
	return p
}

func (p *slowStart) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := p.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	if _, ok := f.(*frames.StartFrame); ok {
		_ = tasks.Sleep(ctx, p.delay)
	}
	return p.PushFrame(ctx, f, dir)
}

// slowSetup takes a while to be set up, standing in for a service that connects
// while it is set up rather than while it handles the StartFrame.
type slowSetup struct {
	*processor.Base
	delay time.Duration
}

func newSlowSetup(delay time.Duration) *slowSetup {
	p := &slowSetup{delay: delay}
	p.Base = processor.New("SlowSetup", p)
	return p
}

func (p *slowSetup) Setup(ctx context.Context, s processor.Setup) error {
	if err := p.Base.Setup(ctx, s); err != nil {
		return err
	}
	_ = tasks.Sleep(ctx, p.delay)
	return nil
}

func (p *slowSetup) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := p.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	return p.PushFrame(ctx, f, dir)
}

// fastStart passes everything straight on.
type fastStart struct {
	*processor.Base
}

func newFastStart() *fastStart {
	p := &fastStart{}
	p.Base = processor.New("FastStart", p)
	return p
}

func (p *fastStart) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := p.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	return p.PushFrame(ctx, f, dir)
}

// recorder collects what an observer reported. The reports arrive on the
// observer's own goroutine, and signal so a test can wait for one rather than
// racing the pipeline shutting down.
type recorder[T any] struct {
	mu  sync.Mutex
	got []T
	sig chan struct{}
}

func newRecorder[T any]() *recorder[T] { return &recorder[T]{sig: make(chan struct{}, 8)} }

func (r *recorder[T]) record(v T) {
	r.mu.Lock()
	r.got = append(r.got, v)
	r.mu.Unlock()
	select {
	case r.sig <- struct{}{}:
	default:
	}
}

// on is record as an event handler.
func (r *recorder[T]) on(_ context.Context, v T) { r.record(v) }

func (r *recorder[T]) snapshot() []T {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]T(nil), r.got...)
}

// wait blocks until a report arrives, failing if none does.
func (r *recorder[T]) wait(t *testing.T) {
	t.Helper()
	select {
	case <-r.sig:
	case <-time.After(3 * time.Second):
		t.Fatal("nothing was ever reported")
	}
}

// runPipeline runs a worker over procs with o watching, queues send through it,
// then stops it and waits for the run to finish.
func runPipeline(t *testing.T, o processor.Observer, procs []processor.Processor, send ...frames.Frame) {
	t.Helper()
	w := pipeline.NewWorker(pipeline.New(procs...), pipeline.WorkerConfig{
		Observers:   []processor.Observer{o},
		IdleTimeout: -1,
	})
	done := make(chan error, 1)
	go func() { done <- w.Run(context.Background(), workers.Params{}) }()
	for _, f := range send {
		w.QueueFrame(f)
	}
	w.StopWhenDone()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("worker run error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the worker never finished")
	}
}

// TestStartupTimingReportsWhatEachProcessorCost covers the measurement itself:
// the gap between a processor being handed the StartFrame and passing it on is
// what that processor's own start cost.
func TestStartupTimingReportsWhatEachProcessorCost(t *testing.T) {
	r := newRecorder[observers.StartupTimingReport]()
	o := observers.NewStartupTiming(observers.StartupTimingConfig{})
	event.On(&o.Registry, observers.EventStartupTimingReport, r.on)

	runPipeline(t, o, []processor.Processor{newSlowStart(100 * time.Millisecond)},
		frames.NewTextFrame("hello"))
	r.wait(t)

	got := r.snapshot()
	if len(got) != 1 {
		t.Fatalf("reports = %d, want 1", len(got))
	}
	report := got[0]
	if report.TotalDuration <= 0 {
		t.Errorf("TotalDuration = %s, want more than nothing", report.TotalDuration)
	}
	if report.StartTime.IsZero() {
		t.Error("StartTime is unset, want the wall-clock time the pipeline started")
	}

	var slow []observers.ProcessorStartupTiming
	for _, timing := range report.ProcessorTimings {
		if timing.StartOffset < 0 {
			t.Errorf("%s started %s before the pipeline did", timing.ProcessorName, -timing.StartOffset)
		}
		if strings.HasPrefix(timing.ProcessorName, "SlowStart#") {
			slow = append(slow, timing)
		}
	}
	if len(slow) != 1 {
		t.Fatalf("timings naming the slow processor = %+v, want one", slow)
	}
	if slow[0].Duration < 50*time.Millisecond {
		t.Errorf("the slow processor was measured at %s, want at least 50ms", slow[0].Duration)
	}
}

// TestStartupTimingTrackNarrowsTheReport covers the filter: a caller who only
// cares about the services gets only those, not the plumbing around them.
func TestStartupTimingTrackNarrowsTheReport(t *testing.T) {
	r := newRecorder[observers.StartupTimingReport]()
	o := observers.NewStartupTiming(observers.StartupTimingConfig{
		Track: func(p processor.Processor) bool {
			_, ok := p.(*slowStart)
			return ok
		},
	})
	event.On(&o.Registry, observers.EventStartupTimingReport, r.on)

	runPipeline(t, o, []processor.Processor{newSlowStart(50 * time.Millisecond), newFastStart()},
		frames.NewTextFrame("hello"))
	r.wait(t)

	got := r.snapshot()
	if len(got) != 1 {
		t.Fatalf("reports = %d, want 1", len(got))
	}
	for _, timing := range got[0].ProcessorTimings {
		if !strings.HasPrefix(timing.ProcessorName, "SlowStart#") {
			t.Errorf("report names %s, want only the processors the filter selected", timing.ProcessorName)
		}
	}
}

// TestStartupTimingReportsOnce covers the report being made once for the run.
// Startup happens once, however many frames follow.
func TestStartupTimingReportsOnce(t *testing.T) {
	r := newRecorder[observers.StartupTimingReport]()
	o := observers.NewStartupTiming(observers.StartupTimingConfig{})
	event.On(&o.Registry, observers.EventStartupTimingReport, r.on)

	runPipeline(t, o, []processor.Processor{newFastStart()},
		frames.NewTextFrame("first"), frames.NewTextFrame("second"), frames.NewTextFrame("third"))
	r.wait(t)

	if got := r.snapshot(); len(got) != 1 {
		t.Fatalf("reports = %d, want 1", len(got))
	}
}

// TestStartupTimingLeavesOutThePipelinePlumbing covers the default filter. A
// pipeline hands the StartFrame to the chain it contains, so timing it would
// count that chain twice, and a source starts nothing of its own.
func TestStartupTimingLeavesOutThePipelinePlumbing(t *testing.T) {
	r := newRecorder[observers.StartupTimingReport]()
	o := observers.NewStartupTiming(observers.StartupTimingConfig{})
	event.On(&o.Registry, observers.EventStartupTimingReport, r.on)

	runPipeline(t, o, []processor.Processor{newFastStart()}, frames.NewTextFrame("hello"))
	r.wait(t)

	got := r.snapshot()
	if len(got) != 1 {
		t.Fatalf("reports = %d, want 1", len(got))
	}
	for _, timing := range got[0].ProcessorTimings {
		if strings.HasPrefix(timing.ProcessorName, "Pipeline#") || strings.Contains(timing.ProcessorName, "::Source") {
			t.Errorf("report names %s, want the pipeline plumbing left out", timing.ProcessorName)
		}
	}
}

// TestStartupTimingReportsTheClientConnecting covers the transport half: a
// client connecting is the point at which the call can actually happen.
func TestStartupTimingReportsTheClientConnecting(t *testing.T) {
	r := newRecorder[observers.TransportTimingReport]()
	o := observers.NewStartupTiming(observers.StartupTimingConfig{})
	event.On(&o.Registry, observers.EventTransportTimingReport, r.on)

	runPipeline(t, o, []processor.Processor{newFastStart()},
		frames.NewClientConnectedFrame(), frames.NewTextFrame("hello"))
	r.wait(t)

	got := r.snapshot()
	if len(got) != 1 {
		t.Fatalf("transport reports = %d, want 1", len(got))
	}
	if got[0].StartTime.IsZero() {
		t.Error("StartTime is unset, want the wall-clock time the pipeline started")
	}
	if got[0].ClientConnected <= 0 {
		t.Errorf("ClientConnected = %s, want the time it took to get there", got[0].ClientConnected)
	}
	if got[0].BotConnected != nil {
		t.Errorf("BotConnected = %s, want none: no transport reported the bot joining", *got[0].BotConnected)
	}
}

// TestStartupTimingReportsOnlyTheFirstClient covers a session more than one
// participant joins. The figure describes how long the call took to become
// answerable, which the second arrival says nothing about.
func TestStartupTimingReportsOnlyTheFirstClient(t *testing.T) {
	r := newRecorder[observers.TransportTimingReport]()
	o := observers.NewStartupTiming(observers.StartupTimingConfig{})
	event.On(&o.Registry, observers.EventTransportTimingReport, r.on)

	runPipeline(t, o, []processor.Processor{newFastStart()},
		frames.NewClientConnectedFrame(), frames.NewClientConnectedFrame(), frames.NewTextFrame("hello"))
	r.wait(t)

	if got := r.snapshot(); len(got) != 1 {
		t.Fatalf("transport reports = %d, want 1", len(got))
	}
}

// A client that connects before the StartFrame is still measured. A transport
// connects while it is being set up, so it can report a connection before the
// StartFrame is pushed; timings run from the pipeline starting to set up, so
// there is nothing to wait for.
func TestStartupTimingMeasuresAClientBeforeTheStart(t *testing.T) {
	r := newRecorder[observers.TransportTimingReport]()
	o := observers.NewStartupTiming(observers.StartupTimingConfig{})
	event.On(&o.Registry, observers.EventTransportTimingReport, r.on)

	o.OnPushFrame(processor.FramePushed{
		Frame:     frames.NewClientConnectedFrame(),
		Direction: processor.Downstream,
		Timestamp: 250 * time.Millisecond,
	})
	observers.Settle(o)

	got := r.snapshot()
	if len(got) != 1 {
		t.Fatalf("transport reports = %+v, want one", got)
	}
	if got[0].ClientConnected != 250*time.Millisecond {
		t.Errorf("ClientConnected = %v, want %v", got[0].ClientConnected, 250*time.Millisecond)
	}
}

// TestStartupTimingReportsTheBotConnecting covers an SFU transport, where the
// bot joins the session itself before any client can be heard.
func TestStartupTimingReportsTheBotConnecting(t *testing.T) {
	r := newRecorder[observers.TransportTimingReport]()
	o := observers.NewStartupTiming(observers.StartupTimingConfig{})
	event.On(&o.Registry, observers.EventTransportTimingReport, r.on)

	runPipeline(t, o, []processor.Processor{newFastStart()},
		frames.NewBotConnectedFrame(), frames.NewClientConnectedFrame(), frames.NewTextFrame("hello"))
	r.wait(t)

	got := r.snapshot()
	if len(got) != 1 {
		t.Fatalf("transport reports = %d, want 1", len(got))
	}
	if got[0].BotConnected == nil {
		t.Fatal("BotConnected is unset, want the time the bot took to join")
	}
	if *got[0].BotConnected <= 0 {
		t.Errorf("BotConnected = %s, want the time it took to get there", *got[0].BotConnected)
	}
	if got[0].ClientConnected < *got[0].BotConnected {
		t.Errorf("the client connected at %s, before the bot did at %s",
			got[0].ClientConnected, *got[0].BotConnected)
	}
}

// TestStartupTimingKeepsTheFirstBotConnection covers a transport reporting the
// bot joining more than once. The first is the one that describes the startup.
func TestStartupTimingKeepsTheFirstBotConnection(t *testing.T) {
	r := newRecorder[observers.TransportTimingReport]()
	o := observers.NewStartupTiming(observers.StartupTimingConfig{})
	event.On(&o.Registry, observers.EventTransportTimingReport, r.on)

	runPipeline(t, o, []processor.Processor{newFastStart()},
		frames.NewBotConnectedFrame(), frames.NewBotConnectedFrame(),
		frames.NewClientConnectedFrame(), frames.NewTextFrame("hello"))
	r.wait(t)

	got := r.snapshot()
	if len(got) != 1 {
		t.Fatalf("transport reports = %d, want 1", len(got))
	}
	if got[0].BotConnected == nil {
		t.Fatal("BotConnected is unset, want the time the bot took to join")
	}
}

// A processor that connects while being set up is measured for it. Services
// connect during setup rather than while handling the StartFrame, so a report
// that only measured starting would show a fast startup for a pipeline that
// spent its time connecting.
func TestStartupTimingCountsWhatSetupCost(t *testing.T) {
	r := newRecorder[observers.StartupTimingReport]()
	o := observers.NewStartupTiming(observers.StartupTimingConfig{})
	event.On(&o.Registry, observers.EventStartupTimingReport, r.on)

	runPipeline(t, o, []processor.Processor{newSlowSetup(100 * time.Millisecond)},
		frames.NewTextFrame("hello"))
	r.wait(t)

	got := r.snapshot()
	if len(got) != 1 {
		t.Fatalf("reports = %d, want 1", len(got))
	}

	var slow []observers.ProcessorStartupTiming
	for _, timing := range got[0].ProcessorTimings {
		if strings.HasPrefix(timing.ProcessorName, "SlowSetup#") {
			slow = append(slow, timing)
		}
	}
	if len(slow) != 1 {
		t.Fatalf("timings naming the slow processor = %+v, want one", slow)
	}
	if slow[0].SetupDuration < 50*time.Millisecond {
		t.Errorf("SetupDuration = %s, want at least 50ms", slow[0].SetupDuration)
	}
	// Setting up is what this processor cost, and starting added nothing.
	if slow[0].Duration < slow[0].SetupDuration {
		t.Errorf("Duration %s is less than the setup it contains, %s",
			slow[0].Duration, slow[0].SetupDuration)
	}
}

// Processors are set up concurrently, so their cost does not add up. Summing
// what each cost would report three concurrent 100ms connections as 300ms, so a
// pipeline would read as slower the more it overlapped.
func TestStartupTimingTotalIsTheSpanNotTheSum(t *testing.T) {
	r := newRecorder[observers.StartupTimingReport]()
	o := observers.NewStartupTiming(observers.StartupTimingConfig{})
	event.On(&o.Registry, observers.EventStartupTimingReport, r.on)

	runPipeline(t, o, []processor.Processor{
		newSlowSetup(100 * time.Millisecond),
		newSlowSetup(100 * time.Millisecond),
		newSlowSetup(100 * time.Millisecond),
	}, frames.NewTextFrame("hello"))
	r.wait(t)

	got := r.snapshot()
	if len(got) != 1 {
		t.Fatalf("reports = %d, want 1", len(got))
	}
	report := got[0]

	var summed time.Duration
	for _, timing := range report.ProcessorTimings {
		summed += timing.Duration
	}
	if summed < 250*time.Millisecond {
		t.Fatalf("the per-processor durations add up to %s, want each one measured", summed)
	}
	if report.TotalDuration >= summed {
		t.Errorf("TotalDuration = %s, want less than the %s they add up to: the setups overlapped",
			report.TotalDuration, summed)
	}
}

// TestStartupPhasesAddUpToTheTotal covers the two phases being the whole of
// startup: getting every processor ready, then the StartFrame traveling the
// pipeline, back to back.
func TestStartupPhasesAddUpToTheTotal(t *testing.T) {
	r := newRecorder[observers.StartupTimingReport]()
	o := observers.NewStartupTiming(observers.StartupTimingConfig{})
	event.On(&o.Registry, observers.EventStartupTimingReport, r.on)

	runPipeline(t, o, []processor.Processor{
		newSlowSetup(60 * time.Millisecond),
		newSlowStart(60 * time.Millisecond),
	}, frames.NewTextFrame("hello"))
	r.wait(t)

	got := r.snapshot()
	if len(got) != 1 {
		t.Fatalf("reports = %d, want 1", len(got))
	}
	report := got[0]

	if sum := report.SetupPhase + report.StartPhase; sum != report.TotalDuration {
		t.Errorf("the phases add up to %s, want the total of %s", sum, report.TotalDuration)
	}
	if report.SetupPhase <= 0 || report.StartPhase <= 0 {
		t.Errorf("phases = %s setup / %s start, want both measured",
			report.SetupPhase, report.StartPhase)
	}
}

// TestSlowSetupLandsInTheSetupPhase covers the boundary between the phases: a
// processor that is slow to connect is charged to getting ready, not to the
// StartFrame's journey.
func TestSlowSetupLandsInTheSetupPhase(t *testing.T) {
	r := newRecorder[observers.StartupTimingReport]()
	o := observers.NewStartupTiming(observers.StartupTimingConfig{})
	event.On(&o.Registry, observers.EventStartupTimingReport, r.on)

	runPipeline(t, o, []processor.Processor{newSlowSetup(150 * time.Millisecond)},
		frames.NewTextFrame("hello"))
	r.wait(t)

	got := r.snapshot()
	if len(got) != 1 {
		t.Fatalf("reports = %d, want 1", len(got))
	}
	report := got[0]

	if report.SetupPhase < 100*time.Millisecond {
		t.Errorf("SetupPhase = %s, want at least 100ms: the connection is setup", report.SetupPhase)
	}
	if report.StartPhase > report.SetupPhase {
		t.Errorf("StartPhase = %s, want less than the %s setup took",
			report.StartPhase, report.SetupPhase)
	}
}

// TestSlowStartLandsInTheStartPhase covers the other side: a processor slow on
// the StartFrame is charged to the frame's journey rather than to setup.
func TestSlowStartLandsInTheStartPhase(t *testing.T) {
	r := newRecorder[observers.StartupTimingReport]()
	o := observers.NewStartupTiming(observers.StartupTimingConfig{})
	event.On(&o.Registry, observers.EventStartupTimingReport, r.on)

	runPipeline(t, o, []processor.Processor{newSlowStart(150 * time.Millisecond)},
		frames.NewTextFrame("hello"))
	r.wait(t)

	got := r.snapshot()
	if len(got) != 1 {
		t.Fatalf("reports = %d, want 1", len(got))
	}
	report := got[0]

	if report.StartPhase < 100*time.Millisecond {
		t.Errorf("StartPhase = %s, want at least 100ms: the wait is on the StartFrame", report.StartPhase)
	}
}

// TestProcessorTimingSplitsSetupFromStart covers the per-processor halves
// accounting for the whole of what that processor cost.
func TestProcessorTimingSplitsSetupFromStart(t *testing.T) {
	r := newRecorder[observers.StartupTimingReport]()
	o := observers.NewStartupTiming(observers.StartupTimingConfig{})
	event.On(&o.Registry, observers.EventStartupTimingReport, r.on)

	runPipeline(t, o, []processor.Processor{newSlowStart(80 * time.Millisecond)},
		frames.NewTextFrame("hello"))
	r.wait(t)

	got := r.snapshot()
	if len(got) != 1 {
		t.Fatalf("reports = %d, want 1", len(got))
	}

	var slow []observers.ProcessorStartupTiming
	for _, timing := range got[0].ProcessorTimings {
		if strings.HasPrefix(timing.ProcessorName, "SlowStart#") {
			slow = append(slow, timing)
		}
	}
	if len(slow) != 1 {
		t.Fatalf("timings naming the slow processor = %+v, want one", slow)
	}
	timing := slow[0]
	if timing.StartDuration < 50*time.Millisecond {
		t.Errorf("StartDuration = %s, want at least 50ms", timing.StartDuration)
	}
	if sum := timing.SetupDuration + timing.StartDuration; sum != timing.Duration {
		t.Errorf("the halves add up to %s, want the %s the processor cost", sum, timing.Duration)
	}
}

// walkStartFrame sends a StartFrame through the processors one after another:
// it reaches the first at firstArrival, and each spends each on it.
func walkStartFrame(o *observers.StartupTiming, procs []processor.Processor, firstArrival, each time.Duration) {
	f := frames.NewStartFrame()
	arrival := firstArrival
	for _, p := range procs {
		o.OnProcessFrame(processor.FrameProcessed{
			Processor: p, Frame: f, Direction: processor.Downstream, Timestamp: arrival,
		})
		arrival += each
		o.OnPushFrame(processor.FramePushed{
			Source: p, Destination: p, Frame: f, Direction: processor.Downstream, Timestamp: arrival,
		})
	}
}

// TestStartupPhasesSplitTheSpanWhereSettingUpEnds covers setting up ending
// with the last processor to finish connecting. Three processors connect
// together, so the concurrent phase runs to the last of them and the
// StartFrame's trip through the pipeline is what follows.
func TestStartupPhasesSplitTheSpanWhereSettingUpEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRecorder[observers.StartupTimingReport]()
		o := observers.NewStartupTiming(observers.StartupTimingConfig{})
		event.On(&o.Registry, observers.EventStartupTimingReport, r.on)

		start := time.Now()
		o.OnPipelineSetupStarted(start)
		procs := []processor.Processor{
			processor.NewIdentityFilter(""), processor.NewIdentityFilter(""), processor.NewIdentityFilter(""),
		}
		for _, p := range procs {
			o.OnProcessorSetup(processor.SetupTiming{
				Processor: p, StartedAt: start, FinishedAt: start.Add(500 * time.Millisecond),
			})
		}
		walkStartFrame(o, procs, 500*time.Millisecond, 100*time.Millisecond)

		time.Sleep(900 * time.Millisecond)
		o.OnPipelineStarted()
		observers.Settle(o)

		got := r.snapshot()
		if len(got) != 1 {
			t.Fatalf("reports = %d, want 1", len(got))
		}
		report := got[0]
		if report.TotalDuration != 900*time.Millisecond {
			t.Errorf("TotalDuration = %s, want 900ms", report.TotalDuration)
		}
		if report.SetupPhase != 500*time.Millisecond {
			t.Errorf("SetupPhase = %s, want 500ms", report.SetupPhase)
		}
		// Everything after that is the frame's trip, the 0.3s the processors
		// spent on it and the 0.1s the pipeline spent carrying it between them.
		if report.StartPhase != 400*time.Millisecond {
			t.Errorf("StartPhase = %s, want 400ms", report.StartPhase)
		}

		// The frame reached them one after another, so their offsets step.
		if len(report.ProcessorTimings) != len(procs) {
			t.Fatalf("processor timings = %d, want %d", len(report.ProcessorTimings), len(procs))
		}
		for i, timing := range report.ProcessorTimings {
			if timing.SetupDuration != 500*time.Millisecond {
				t.Errorf("processor %d SetupDuration = %s, want 500ms", i, timing.SetupDuration)
			}
			if timing.StartDuration != 100*time.Millisecond {
				t.Errorf("processor %d StartDuration = %s, want 100ms", i, timing.StartDuration)
			}
			if want := time.Duration(i) * 100 * time.Millisecond; timing.StartOffset != want {
				t.Errorf("processor %d StartOffset = %s, want %s", i, timing.StartOffset, want)
			}
		}
	})
}
