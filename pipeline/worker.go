package pipeline

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gojargo/jargo/bus"
	"github.com/gojargo/jargo/clock"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/expressive"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/observers"
	"github.com/gojargo/jargo/pipeline/capabilities"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/rtvi"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/telemetry/tracing"
	"github.com/gojargo/jargo/workers"
	"go.opentelemetry.io/otel/attribute"
)

// Default sample rates used for the StartFrame when not overridden.
const (
	defaultAudioInSampleRate  = 16000
	defaultAudioOutSampleRate = 24000
)

// Timing defaults for the task's own lifecycle and monitoring.
const (
	// defaultSetupTimeout bounds how long the worker waits for every processor
	// to finish being set up.
	defaultSetupTimeout = 20 * time.Second
	// defaultStartTimeout bounds how long the worker waits for the StartFrame to
	// reach the end of the pipeline.
	defaultStartTimeout = 20 * time.Second
	// defaultCancelTimeout bounds how long the task waits for a CancelFrame to
	// reach the end of the pipeline before giving up on it.
	defaultCancelTimeout = 20 * time.Second
	// defaultHeartbeatPeriod is how often a heartbeat is sent when heartbeats
	// are enabled.
	defaultHeartbeatPeriod = time.Second
	// defaultHeartbeatMonitorTimeout is how long the monitor goes without a
	// heartbeat before reporting the silence.
	defaultHeartbeatMonitorTimeout = 10 * time.Second
	// defaultIdleTimeout is how long the pipeline may go without the frames that
	// count as activity before it is considered idle.
	defaultIdleTimeout = 5 * time.Minute
)

// Params is what the pipeline itself is told when it starts: the values that
// ride on the StartFrame and reach every processor at setup. Anything about the
// worker rather than the pipeline belongs in WorkerConfig.
type Params struct {
	// AudioInSampleRate is the StartFrame input sample rate; default 16000.
	AudioInSampleRate int
	// AudioOutSampleRate is the StartFrame output sample rate; default 24000.
	AudioOutSampleRate int
	// EnableExpressiveConversation is whether the agent takes part in an
	// expressive conversation (alpha). TTS services then read the expression
	// tags an LLM writes into its reply instead of speaking them.
	EnableExpressiveConversation bool
	// ExpressionPolicy is which expression tags the LLMs are offered and when
	// to use them, with expressive conversation on. Nil offers every tag the
	// TTS service performs among the core ones, with no guidance. Part of
	// expressive conversation (alpha).
	ExpressionPolicy *expressive.ExpressionPolicy
	// EnableMetrics enables performance-metrics collection across the pipeline.
	EnableMetrics bool
	// EnableUsageMetrics enables usage-metrics collection (e.g. LLM token usage)
	// across the pipeline.
	EnableUsageMetrics bool
	// StartMetadata is carried on the StartFrame, where every processor sees it
	// at setup. It is for the values a whole session is stamped with, a call id
	// or a tenant say, that a processor or an observer needs and the framework
	// knows nothing about.
	StartMetadata map[string]any
	// ReportOnlyInitialTTFB reports each service's first time-to-first-byte and
	// no more, for a consumer who wants the figure the call opened with rather
	// than one per turn. It only applies when EnableMetrics is set.
	ReportOnlyInitialTTFB bool
	// SendInitialEmptyMetrics sends a zeroed MetricsFrame for every processor
	// that reports metrics once the pipeline is ready, so a consumer knows which
	// processors to expect metrics from before any have been measured; nil
	// defaults to true. It only applies when EnableMetrics is set.
	SendInitialEmptyMetrics *bool
	// EnableHeartbeats sends a heartbeat through the pipeline at a fixed
	// interval and reports when one stops coming out the far end, which is how a
	// caller tells a pipeline that is quiet from one that is stuck.
	EnableHeartbeats bool
	// HeartbeatPeriod is how often a heartbeat is sent; zero defaults to one
	// second. It only applies when EnableHeartbeats is set.
	HeartbeatPeriod time.Duration
	// HeartbeatMonitorTimeout is how long to go without a heartbeat reaching the
	// end of the pipeline before saying so; zero defaults to ten seconds. It only
	// applies when EnableHeartbeats is set.
	HeartbeatMonitorTimeout time.Duration
}

// WorkerConfig configures a Worker: how it drives its pipeline, and how it
// takes part in a session alongside the other workers.
type WorkerConfig struct {
	// Name is what other workers address this one by. Empty names it after its
	// type, which suits a worker taking no part in worker-to-worker messaging.
	Name string
	// TypeName is the kind of worker an unnamed one is named after; empty is
	// PipelineWorker. A worker built on this one gives its own.
	TypeName string
	// Active reports whether the worker starts active; nil defaults to true.
	Active *bool
	// Params is what the pipeline is told when it starts.
	Params Params
	// Clock is the pipeline clock; a system clock is used when nil.
	Clock clock.Clock
	// AppResources is whatever the application wants to share across a session,
	// a database handle or an HTTP client say. It is passed by reference and
	// never read by the framework. A processor reaches it through its setup's
	// PipelineWorker, and a tool handler through FunctionCallParams.AppResources.
	AppResources any
	// CancelTimeout bounds the wait for a CancelFrame to travel the pipeline;
	// zero defaults to 20 seconds. Canceling is what a caller reaches for when
	// something has already gone wrong, so it must not be the thing that hangs:
	// a processor wedged somewhere would otherwise hold the shutdown open for
	// good. Reaching the timeout gives up on the frame and finishes the run. An
	// EndFrame is not bounded this way, since a graceful shutdown is expected to
	// flush whatever is in flight however long that takes.
	CancelTimeout time.Duration
	// SetupTimeout bounds the wait for every processor to finish being set up;
	// zero defaults to 20 seconds. A processor connects while it is set up, so
	// one that never connects would otherwise leave the run waiting on it with
	// nothing to time it out. Reaching the timeout abandons setting up, raises
	// EventSetupTimeout and tears down whatever came up, so Run returns rather
	// than hanging.
	SetupTimeout time.Duration
	// StartTimeout bounds the wait for the StartFrame to reach the end of the
	// pipeline; zero defaults to 20 seconds. A processor that blocks while
	// handling it leaves the pipeline half-started, and nothing pushed in
	// afterwards would be processed, so reaching the timeout raises
	// EventPipelineTimeout and tears the pipeline down.
	StartTimeout time.Duration
	// IdleTimeout is how long the pipeline may go without any of the frames
	// IdleTimeoutFrames selects before it counts as idle; zero defaults to five
	// minutes and a negative value turns idle detection off.
	IdleTimeout time.Duration
	// IdleTimeoutFrames selects the frames that count as the pipeline being
	// busy; nil pairs the VAD-only UserSpeakingFrame with the turn and
	// transcription frames a provider-driven pipeline reports instead. The
	// StartFrame always counts, so the first stretch is measured from the
	// pipeline coming up.
	IdleTimeoutFrames func(frames.Frame) bool
	// CancelOnIdleTimeout cancels the worker once the pipeline has gone idle;
	// nil defaults to true. Setting it false reports the idle pipeline and
	// leaves it running, and goes on reporting each further stretch of quiet.
	CancelOnIdleTimeout *bool
	// CancelRunnerOnIdleTimeout also cancels the runner, and with it every other
	// root worker, when the pipeline goes idle; nil defaults to true. It only
	// applies when CancelOnIdleTimeout is set: opting out of canceling this
	// worker opts out of canceling the rest. Set it false for a worker running
	// beside others that should see itself out without taking them with it.
	CancelRunnerOnIdleTimeout *bool
	// ProcessorUnusablePolicy says what to do when a processor reports an error
	// that leaves it unable to do its job, a service whose API key was rejected
	// being the case in point. The zero value continues, leaving the decision to
	// the EventPipelineError handlers.
	ProcessorUnusablePolicy ProcessorUnusablePolicy
	// ReachedDownstreamFilter selects which frames reaching the end of the
	// pipeline are reported. Nil selects nothing, so a handler without a filter
	// is never called; that is the default because a handler on every frame sits
	// on the path of everything the pipeline does. Use AnyFrame to watch the
	// whole stream anyway.
	ReachedDownstreamFilter func(frames.Frame) bool
	// ReachedUpstreamFilter selects which frames reaching the start of the
	// pipeline are reported. Nil selects nothing. See ReachedDownstreamFilter.
	ReachedUpstreamFilter func(frames.Frame) bool
	// Observers watch every frame reaching either end of the pipeline.
	Observers []processor.Observer
	// EnableTurnTracking follows the conversation's turns; nil defaults to true.
	// It applies whether or not the worker traces, since where the turns fell is
	// worth knowing either way; see Worker.TurnTracking. Tracing hangs off it, so
	// turning it off turns tracing off too: there would be nothing to hang the
	// turn spans from.
	EnableTurnTracking *bool
	// EnableTracing opens a span for the conversation and one for each turn
	// beneath it, and gives the processors the tracing context their own spans
	// hang from, so a session is one trace shaped like the conversation it
	// recorded. It needs a TracerProvider installed (see telemetry/tracing);
	// without one the spans are no-ops.
	EnableTracing bool
	// ConversationID names the traced conversation; empty generates one.
	ConversationID string
	// AdditionalSpanAttributes are set on the conversation span, on top of the
	// ones the worker sets itself. They are where the keys a trace backend reads
	// from the root span belong: a session id, a user id, tags.
	AdditionalSpanAttributes []attribute.KeyValue
	// Bridged puts the pipeline on the bus: what comes out of either end is
	// copied across, and what arrives from another worker is injected back in.
	//
	// Nil leaves the pipeline to itself. An empty but non-nil slice takes frames
	// from every bridge, and naming bridges takes them only from those. A
	// bridged worker is how one worker's pipeline feeds another's.
	Bridged []string
	// ExcludeFrames are frame types that never cross the bus, on top of the
	// lifecycle frames, which never do. It only applies to a bridged worker.
	ExcludeFrames []frames.Frame
	// HandleFlushFrame reports whether this worker answers a flush probe,
	// bouncing it at the sink and completing it there on its return. Nil
	// defaults to whether the pipeline is unbridged, so a worker wired into
	// someone else's topology leaves the probe to travel on and be completed by
	// the pipeline that owns the transport.
	//
	// A bridged worker with no such peer never completes a flush, and every
	// Flush call on it waits out its no-progress timeout.
	HandleFlushFrame *bool
	// EnableRTVI puts an RTVI processor at the head of the pipeline, and its
	// observer alongside the others, so a client is told what the session is
	// doing without the pipeline having to be built for it. Nil, the default,
	// adds it unless the pipeline is bridged: a bridged worker has no client of
	// its own, and its RTVI would report every frame a second time as it
	// crosses the bridge.
	//
	// A pipeline that already contains one keeps its own, and the observer for
	// it must be given in Observers. Set it false for a pipeline with no client
	// on the other end.
	EnableRTVI *bool
	// CheckDanglingTasks warns, when the worker finishes, about the tasks still
	// running on its task manager; nil enables it.
	CheckDanglingTasks *bool
	// TaskManager creates and cancels the session's tasks, and its loop runs
	// them; nil takes the runner's when the worker runs, so the workers of a
	// runner take turns on one loop, and builds one on a loop of the worker's
	// own when it is run with none. A manager given here is the caller's: the
	// worker does not close its loop, and reports the tasks left on it.
	TaskManager *tasks.Manager
	// RTVIProcessor is the processor to add when RTVI is enabled and the
	// pipeline does not already contain one; nil builds a default one.
	RTVIProcessor *rtvi.Processor
	// RTVIObserverParams configures the observer added alongside it, which the
	// processor builds (see rtvi.Processor.CreateObserver).
	RTVIObserverParams *rtvi.ObserverParams
	// Capabilities is what the bot does, for fields the pipeline cannot show.
	// Its known fields replace the ones derived from the pipeline's transports
	// and parameters. See Worker.Capabilities.
	Capabilities capabilities.BotCapabilities
}

// ProcessorUnusablePolicy is what a pipeline worker does when a processor can no
// longer do its job.
//
// An unusable processor keeps failing for as long as the pipeline keeps using
// it, so the pipeline has to decide whether it is still worth running.
type ProcessorUnusablePolicy string

// The policies a worker can take on an unusable processor.
const (
	// UnusableContinue reports the error and keeps running. The application
	// decides what to do, by failing over to another provider for instance. It
	// is the zero value, and so the default.
	UnusableContinue ProcessorUnusablePolicy = ""
	// UnusableEnd ends the pipeline gracefully, letting queued frames drain
	// first.
	UnusableEnd ProcessorUnusablePolicy = "end"
	// UnusableCancel cancels the pipeline immediately, abandoning queued frames.
	UnusableCancel ProcessorUnusablePolicy = "cancel"
)

// The events a pipeline worker raises, on top of the ones every worker raises.
const (
	// EventFrameReachedUpstream fires for a frame reaching the start of the
	// pipeline that ReachedUpstreamFilter selects, carrying that frame.
	EventFrameReachedUpstream = "on_frame_reached_upstream"
	// EventFrameReachedDownstream fires for a frame reaching the end of the
	// pipeline that ReachedDownstreamFilter selects, carrying that frame.
	EventFrameReachedDownstream = "on_frame_reached_downstream"
	// EventHeartbeatTimeout fires when no heartbeat has reached the end of the
	// pipeline within the monitor timeout, and again every interval for as long
	// as the silence lasts. It carries nothing.
	EventHeartbeatTimeout = "on_heartbeat_timeout"
	// EventIdleTimeout fires when the pipeline has gone idle, before it is
	// canceled. It carries nothing.
	EventIdleTimeout = "on_idle_timeout"
	// EventPipelineStarted fires once the StartFrame has traveled the whole
	// pipeline, meaning every processor is up, carrying that frame.
	EventPipelineStarted = "on_pipeline_started"
	// EventPipelineFinished fires once the pipeline has reached a terminal
	// state, carrying the frame that ended it: an EndFrame, a StopFrame or a
	// CancelFrame. It fires for a CancelFrame even when the frame never arrived
	// and the wait timed out, so a caller always hears the run end.
	EventPipelineFinished = "on_pipeline_finished"
	// EventPipelineFlushed fires when a flush has made its whole trip through
	// this worker's pipeline, so every frame queued ahead of it has been
	// processed, carrying the flush's last probe. Its FlushID tells flushes
	// apart; start one with FlushWithProbe to know it beforehand. It fires for a
	// PipelineFlushFrame queued directly too, and, for a probe that crossed in
	// from another worker, on the worker that answered it.
	EventPipelineFlushed = "on_pipeline_flushed"
	// EventPipelineTimeout fires when a frame the worker was waiting on never
	// reached the end of the pipeline: the StartFrame within StartTimeout, or a
	// CancelFrame within CancelTimeout. Handlers receive the worker and that
	// frame. Nothing else tells an application its pipeline never came up.
	EventPipelineTimeout = "on_pipeline_timeout"
	// EventSetupTimeout fires when the processors did not all finish being set
	// up within SetupTimeout. Handlers receive the worker.
	EventSetupTimeout = "on_setup_timeout"
	// EventPipelineError fires for every error frame reaching the start of the
	// pipeline, fatal or not, carrying that frame. A fatal one also cancels the
	// worker, after the handlers have run.
	EventPipelineError = "on_pipeline_error"
)

// Worker runs a pipeline for a single session. It drives the lifecycle: it sends
// the StartFrame, waits for the pipeline to be ready, pushes queued frames, and
// shuts the pipeline down once an EndFrame or CancelFrame has traveled all the
// way through.
type Worker struct {
	*workers.Base

	pipeline *Pipeline
	source   processor.Processor
	sink     processor.Processor
	cfg      WorkerConfig
	params   Params
	clk      clock.Clock
	// loop runs the session's tasks one at a time, or is nil when they run in
	// parallel. taskManager creates and cancels those tasks. Both are settled
	// when the worker runs (see Run), and read through eventLoop and
	// tasksManager by whatever may reach the worker from another goroutine.
	// ownsLoop is whether the worker built the loop, and so closes it;
	// ownsTaskManager whether the manager is its own rather than its runner's,
	// and so whether it reports the tasks left on it.
	loop            *tasks.Loop
	taskManager     *tasks.Manager
	ownsLoop        bool
	ownsTaskManager bool

	pushQueue *frameQueue

	// observers are the caller's, plus the ones the worker registers itself to
	// track and trace turns.
	observers []processor.Observer
	// tracing is the session's tracing state, handed to the processors at setup;
	// nil when the worker is not tracing.
	tracing *tracing.Context
	// turnTrace writes the conversation and turn spans; nil when not tracing.
	turnTrace *observers.TurnTrace
	// turnTracking follows the conversation's turns; nil only when turn tracking
	// has been turned off.
	turnTracking *observers.TurnTracking
	// observerProxy is the single observer the processors are given. It passes
	// each report on to the real observers, off the frame path.
	observerProxy *observerProxy
	// rtvi is the processor a client talks to, this worker's own or the one the
	// pipeline already carried; nil when the worker runs without RTVI.
	rtvi *rtvi.Processor

	// The filters select which frames reaching either end of the pipeline are
	// reported, and start out as the ones WorkerConfig carries.
	reachedMu         sync.Mutex
	reachedDownFilter func(frames.Frame) bool
	reachedUpFilter   func(frames.Frame) bool

	// monitors is the scope the worker's background goroutines run in, heartbeats
	// is the queue the sink hands each arriving heartbeat to for the monitor to
	// time, and idleSig carries the activity the idle observer reports.
	monitors   monitors
	heartbeats *frameQueue
	idleSig    chan struct{}

	// Flushing the pipeline. See the flush section below.
	handleFlush bool
	// framesAtSink counts the frames that have reached the sink. A flush watches
	// it to tell a pipeline that is still working from one that is stuck.
	framesAtSink atomic.Uint64
	flushMu      sync.Mutex
	// foreignProbes are the probes from other workers this pipeline is
	// answering, by flush id, held against the name to report progress back to.
	foreignProbes map[uint64]string
	// flushProgress counts the reports that have come back for this worker's own
	// probes, by flush id.
	flushProgress map[uint64]int
	// flushProgressSent is when progress was last reported, so a busy pipeline
	// says it is alive rather than saying so on every frame.
	flushProgressSent time.Time

	startOnce sync.Once
	startSig  chan struct{}
	// startedSig is closed once the StartFrame has reached the sink, and only
	// then. startSig is closed by a cancel too, to release whatever waits on it.
	startedOnce sync.Once
	startedSig  chan struct{}
	// cancelSig is closed once a cancel has been asked for.
	cancelOnce sync.Once
	cancelSig  chan struct{}
	endOnce    sync.Once
	endSig     chan struct{}

	mu        sync.Mutex
	finished  bool
	canceling bool
	// cancelReason is what the cancellation was asked for, kept so the frame
	// carries it even when the run's context ends before the queue is drained.
	cancelReason string
	// cancelFrame is the CancelFrame already sent into the pipeline, so a run
	// whose context ends while that frame is still traveling waits for it out
	// rather than sending a second.
	cancelFrame *frames.CancelFrame
	// finishOnce reports the pipeline finished once. The cancel path can be
	// reached twice, by the run loop waiting for the frame and by the
	// context-end handling behind it, and a run finishes once.
	finishOnce sync.Once
	// unusable holds the ids of the processors the unusable policy has already
	// been applied to. One that can no longer do its job goes on failing for as
	// long as the pipeline uses it, so the policy answers the first error that
	// says so and not the ones behind it.
	unusable map[uint64]bool
	// runCtx is the context the run is under, kept so a frame queued from
	// outside the pipeline has one to enter with.
	runCtx context.Context
}

// NewWorker wraps pipe in a Worker. pipe is usually a *Pipeline but may be any
// processor.
func NewWorker(pipe processor.Processor, cfg WorkerConfig) *Worker {
	if cfg.Params.AudioInSampleRate == 0 {
		cfg.Params.AudioInSampleRate = defaultAudioInSampleRate
	}
	if cfg.Params.AudioOutSampleRate == 0 {
		cfg.Params.AudioOutSampleRate = defaultAudioOutSampleRate
	}
	if cfg.CancelTimeout == 0 {
		cfg.CancelTimeout = defaultCancelTimeout
	}
	if cfg.SetupTimeout == 0 {
		cfg.SetupTimeout = defaultSetupTimeout
	}
	if cfg.StartTimeout == 0 {
		cfg.StartTimeout = defaultStartTimeout
	}
	if cfg.Params.HeartbeatPeriod == 0 {
		cfg.Params.HeartbeatPeriod = defaultHeartbeatPeriod
	}
	if cfg.Params.HeartbeatMonitorTimeout == 0 {
		cfg.Params.HeartbeatMonitorTimeout = defaultHeartbeatMonitorTimeout
	}
	if cfg.IdleTimeout == 0 {
		cfg.IdleTimeout = defaultIdleTimeout
	}
	if cfg.Params.ExpressionPolicy != nil && !cfg.Params.EnableExpressiveConversation {
		slog.Warn("ExpressionPolicy has no effect without EnableExpressiveConversation", "worker", cfg.Name)
	}
	if cfg.IdleTimeoutFrames == nil {
		cfg.IdleTimeoutFrames = FrameTypes(
			&frames.BotSpeakingFrame{},
			&frames.InterimTranscriptionFrame{},
			&frames.TranscriptionFrame{},
			&frames.UserSpeakingFrame{},
			&frames.UserStartedSpeakingFrame{},
		)
	}
	t := &Worker{
		cfg:               cfg,
		params:            cfg.Params,
		clk:               cfg.Clock,
		pushQueue:         newFrameQueue(),
		heartbeats:        newFrameQueue(),
		idleSig:           make(chan struct{}, 1),
		startSig:          make(chan struct{}),
		startedSig:        make(chan struct{}),
		cancelSig:         make(chan struct{}),
		endSig:            make(chan struct{}),
		handleFlush:       boolOrDefault(cfg.HandleFlushFrame, cfg.Bridged == nil),
		foreignProbes:     map[uint64]string{},
		flushProgress:     map[uint64]int{},
		reachedDownFilter: cfg.ReachedDownstreamFilter,
		reachedUpFilter:   cfg.ReachedUpstreamFilter,
	}
	if cfg.TaskManager != nil {
		t.useTaskManager(cfg.TaskManager)
		t.ownsTaskManager = true
	}
	t.Base = workers.New(workers.Config{
		Name:               cfg.Name,
		TypeName:           cmp.Or(cfg.TypeName, "PipelineWorker"),
		Active:             cfg.Active,
		TaskManager:        cfg.TaskManager,
		CheckDanglingTasks: cfg.CheckDanglingTasks,
	}, t)
	t.registerEvents()

	pipe = t.maybeAddRTVI(pipe, &cfg)
	// Taken again: adding RTVI puts an observer among the caller's, and the
	// copy above was made before that.
	t.cfg = cfg
	t.answerClientReady()

	// A bridged pipeline is wrapped in the two edges before the worker's own
	// source and sink go around it, so what the pipeline produces is teed onto
	// the bus and what arrives from the bus enters the pipeline proper. The
	// edges read the bus when they are set up rather than when they are built,
	// so the worker need only be attached by the time it runs.
	if cfg.Bridged != nil {
		pipe = New(
			bus.NewEdgeProcessor(bus.EdgeConfig{
				Worker:        t,
				Direction:     processor.Upstream,
				Bridges:       cfg.Bridged,
				ExcludeFrames: cfg.ExcludeFrames,
			}),
			pipe,
			bus.NewEdgeProcessor(bus.EdgeConfig{
				Worker:        t,
				Direction:     processor.Downstream,
				Bridges:       cfg.Bridged,
				ExcludeFrames: cfg.ExcludeFrames,
			}),
		)
	}
	if t.clk == nil {
		t.clk = clock.NewSystem()
	}
	t.buildObservers()
	t.observerProxy = newObserverProxy(t.observers)
	// The source observes upstream frames, the sink observes downstream frames.
	// They bracket the user pipeline so the worker can inject and observe frames.
	t.source = processor.NewSource("Worker::Source", t.sourcePush)
	t.sink = processor.NewSink("Worker::Sink", t.sinkPush)
	t.pipeline = build(t.source, t.sink, []processor.Processor{pipe})
	return t
}

// buildObservers assembles the observers the pipeline runs with: the caller's,
// and, when the worker traces, the turn tracing plus the turn tracking and
// latency measurement that feed it.
func (t *Worker) buildObservers() {
	t.observers = append([]processor.Observer(nil), t.cfg.Observers...)
	if t.cfg.IdleTimeout > 0 {
		t.observers = append(t.observers, &idleObserver{
			match: t.cfg.IdleTimeoutFrames,
			sig:   t.idleSig,
		})
	}

	// Turn tracking runs whether or not the task traces: a caller wants to know
	// where the turns fell in an untraced session too. Tracing is what hangs off
	// it, not the other way round, so turning turn tracking off turns tracing off
	// with it: there would be nothing to hang the turn spans from.
	if !boolOrTrue(t.cfg.EnableTurnTracking) {
		return
	}

	t.turnTracking = observers.NewTurnTracking(observers.TurnTrackingConfig{})
	t.observers = append(t.observers, t.turnTracking)

	if t.cfg.EnableTracing {
		// The pipeline's own tracing context, and the latency measurement the
		// turn spans carry.
		t.tracing = tracing.NewContext()
		latency := observers.NewUserBotLatency(observers.LatencyConfig{})
		t.turnTrace = observers.NewTurnTrace(t.turnTracking, latency, observers.TurnTraceConfig{
			Tracing:        t.tracing,
			ConversationID: t.cfg.ConversationID,
			Attributes:     t.cfg.AdditionalSpanAttributes,
		})
		t.observers = append(t.observers, latency, t.turnTrace)
	}
}

// AddObserver registers an observer while the pipeline runs, for something built
// after the task that wants to watch the frames going by. It watches from here
// on; what already happened is not replayed. Adding an observer that is
// already registered, here or through WorkerConfig.Observers, does nothing.
func (t *Worker) AddObserver(o processor.Observer) {
	if o == nil {
		return
	}
	t.observerProxy.add(o)
}

// RemoveObserver stops reporting to an observer registered earlier. It has
// stopped by the time this returns, so whatever the observer holds may be
// released. Removing one that was never registered does nothing.
//
// An observer may remove itself from one of its own callbacks. It cannot wait
// for itself, so it is told nothing more once that callback returns.
func (t *Worker) RemoveObserver(o processor.Observer) {
	if o == nil {
		return
	}
	t.observerProxy.remove(o)
}

// TurnTracking is the observer following the conversation's turns. It is nil
// only when turn tracking has been turned off.
func (t *Worker) TurnTracking() *observers.TurnTracking { return t.turnTracking }

// TurnTracker follows the conversation's turns, for a processor that has to know
// where a turn ended. It is nil when the worker is not tracking turns. It
// implements processor.PipelineWorker.
func (t *Worker) TurnTracker() processor.TurnTracker {
	if t.turnTracking == nil {
		return nil
	}
	return t.turnTracking
}

// TurnTrace is the observer writing the conversation and turn spans. It is nil
// unless the task traces.
func (t *Worker) TurnTrace() *observers.TurnTrace { return t.turnTrace }

// Tracing is the session's tracing state: the conversation span the trace hangs
// from and the turn being spoken. It is nil unless the task traces, and is what
// the processors are given at setup so their spans land under the right turn.
func (t *Worker) Tracing() *tracing.Context { return t.tracing }

// QueueFrame queues a frame to be pushed through the pipeline. The direction is
// optional and defaults to downstream, which enters at the start of the
// pipeline; pass processor.Upstream to enter at the end instead, which is how a
// caller replies to something the pipeline sent it. Only the first direction is
// read.
func (t *Worker) QueueFrame(f frames.Frame, dir ...processor.Direction) {
	if len(dir) > 0 && dir[0] == processor.Upstream {
		// Straight into the sink, the far end of the pipeline, rather than the
		// queue the run loop drains from the near end.
		t.eventLoop().Run(func() { _ = t.sink.QueueFrame(t.runContext(), f, processor.Upstream) })
		return
	}
	t.pushQueue.push(f)
}

// QueueFrames queues several frames, in order. See QueueFrame for the direction.
func (t *Worker) QueueFrames(fs []frames.Frame, dir ...processor.Direction) {
	for _, f := range fs {
		t.QueueFrame(f, dir...)
	}
}

// runContext is the context the run is under, or a background context before it
// has started. A frame entering the pipeline needs one, and the caller of
// QueueFrame has none to give.
func (t *Worker) runContext() context.Context {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.runCtx != nil {
		return t.runCtx
	}
	return context.Background()
}

// SetReachedDownstreamFilter replaces the filter selecting which frames reaching
// the end of the pipeline are reported.
func (t *Worker) SetReachedDownstreamFilter(f func(frames.Frame) bool) {
	t.reachedMu.Lock()
	t.reachedDownFilter = f
	t.reachedMu.Unlock()
}

// SetReachedUpstreamFilter replaces the filter selecting which frames reaching
// the start of the pipeline are reported.
func (t *Worker) SetReachedUpstreamFilter(f func(frames.Frame) bool) {
	t.reachedMu.Lock()
	t.reachedUpFilter = f
	t.reachedMu.Unlock()
}

// AddReachedDownstreamFilter widens the downstream filter to select what f
// selects as well, so two consumers of the same task can each ask for their own
// frames without knowing about each other.
func (t *Worker) AddReachedDownstreamFilter(f func(frames.Frame) bool) {
	t.reachedMu.Lock()
	t.reachedDownFilter = Or(t.reachedDownFilter, f)
	t.reachedMu.Unlock()
}

// AddReachedUpstreamFilter widens the upstream filter to select what f selects
// as well. See AddReachedDownstreamFilter.
func (t *Worker) AddReachedUpstreamFilter(f func(frames.Frame) bool) {
	t.reachedMu.Lock()
	t.reachedUpFilter = Or(t.reachedUpFilter, f)
	t.reachedMu.Unlock()
}

// notifyReachedDownstream reports a frame reaching the end of the pipeline, if
// the filter selects it.
func (t *Worker) notifyReachedDownstream(ctx context.Context, f frames.Frame) {
	t.reachedMu.Lock()
	filter := t.reachedDownFilter
	t.reachedMu.Unlock()

	if selects(filter, f) {
		t.Call(ctx, EventFrameReachedDownstream, t, f)
	}
}

// notifyReachedUpstream reports a frame reaching the start of the pipeline, if
// the filter selects it.
func (t *Worker) notifyReachedUpstream(ctx context.Context, f frames.Frame) {
	t.reachedMu.Lock()
	filter := t.reachedUpFilter
	t.reachedMu.Unlock()

	if selects(filter, f) {
		t.Call(ctx, EventFrameReachedUpstream, t, f)
	}
}

// registerEvents declares the events a pipeline worker raises on top of the
// ones every worker raises, and ties the worker's own lifecycle to the
// pipeline's: it becomes ready once the pipeline is up, and has finished once
// the pipeline has, so whoever is waiting on the worker is told at the moment
// that is true of it.
func (t *Worker) registerEvents() {
	t.Register(EventFrameReachedUpstream, false)
	t.Register(EventFrameReachedDownstream, false)
	t.Register(EventHeartbeatTimeout, false)
	t.Register(EventIdleTimeout, false)
	t.Register(EventPipelineStarted, false)
	t.Register(EventPipelineFinished, false)
	t.Register(EventPipelineFlushed, false)
	t.Register(EventPipelineError, false)
	t.Register(EventPipelineTimeout, false)
	t.Register(EventSetupTimeout, false)

	event.On(&t.Registry, EventPipelineStarted, func(ctx context.Context, _ *frames.StartFrame) {
		if err := t.Self().Start(ctx); err != nil {
			slog.Error("error in event handler", "worker", t.Name(),
				"event", EventPipelineStarted, "error", err)
		}
	})
	event.On(&t.Registry, EventPipelineFinished, func(ctx context.Context, _ frames.Frame) {
		t.Self().Stop(ctx)
	})
}

// OnBusMessage handles the messages a pipeline worker acts on itself, after the
// handling every worker does.
//
// A request to speak becomes a frame in this worker's pipeline. A pipeline with
// no speech in it simply lets the frame through.
//
// The bus delivers from a goroutine of its own, which belongs to no session, so
// the message is handled through this worker's loop, as one step among the
// session's tasks.
func (t *Worker) OnBusMessage(ctx context.Context, m bus.Message) {
	t.eventLoop().Run(func() { t.onBusMessage(ctx, m) })
}

// onBusMessage is OnBusMessage, on the worker's loop.
func (t *Worker) onBusMessage(ctx context.Context, m bus.Message) {
	t.Base.OnBusMessage(ctx, m)

	// The base drops a message addressed elsewhere, but it returns before
	// reaching here, so the same check has to be made again before anything is
	// queued into this worker's pipeline.
	if m.Target() != "" && m.Target() != t.Name() {
		return
	}

	switch msg := m.(type) {
	case *bus.TTSSpeakMessage:
		f := frames.NewTTSSpeakFrame(msg.Text)
		f.AppendToContext = msg.AppendToContext == nil || *msg.AppendToContext
		t.QueueFrame(f)
	case *bus.FlushProgressMessage:
		// A probe of ours is being answered in another pipeline, whose work this
		// worker's own sink cannot see. Counted so the wait stays alive.
		t.flushMu.Lock()
		if _, waiting := t.flushProgress[msg.FlushID]; waiting {
			t.flushProgress[msg.FlushID]++
		}
		t.flushMu.Unlock()
	}
}

// HandleWorkerEnd ends the pipeline once the children have ended.
//
// The end is driven through the pipeline as an EndFrame rather than stopping
// the worker where it stands, so every processor is told in turn and the worker
// is finished only once the frame has drained out the far end.
func (t *Worker) HandleWorkerEnd(ctx context.Context, m *bus.EndWorkerMessage) {
	slog.Debug("pipeline worker received end", "worker", t.Name())
	t.PropagateEndToChildren(ctx, m.Reason)
	end := frames.NewEndFrame()
	end.Reason = m.Reason
	t.QueueFrame(end)
}

// HandleWorkerCancel cancels the pipeline once the children have been told. See
// HandleWorkerEnd.
func (t *Worker) HandleWorkerCancel(ctx context.Context, m *bus.CancelWorkerMessage) {
	slog.Debug("pipeline worker received cancel", "worker", t.Name())
	t.PropagateCancelToChildren(ctx, m.Reason)
	t.Cancel(ctx, m.Reason)
}

// StopWhenDone schedules the pipeline to stop once all queued frames have been
// processed, by queueing an EndFrame.
func (t *Worker) StopWhenDone() { t.QueueFrame(frames.NewEndFrame()) }

// FlushNoProgressTimeout is how long a flush waits with nothing happening before
// it gives up. It bounds the quiet, not the flush: a pipeline that keeps working
// keeps the wait alive however long it takes.
const FlushNoProgressTimeout = 5 * time.Second

// flushProgressPeriod is how often a pipeline answering someone else's flush
// says it is still working. The report says the flush is alive, not how much is
// left, so once a second is enough.
const flushProgressPeriod = time.Second

// ErrFlushNoProgress is returned by Flush when the pipeline went quiet without
// the probe coming back.
var ErrFlushNoProgress = errors.New("pipeline flush gave up with nothing happening")

// Flush waits for the pipeline to drain: it queues a PipelineFlushFrame probe
// down to the sink, then pushes a new probe back up to the source and a third
// down to the sink again, and blocks until that last one arrives. By then every
// frame queued ahead of the flush has been processed, along with anything a
// processor started by pushing upstream. Use it to let the pipeline settle,
// after an interruption say, before injecting new work.
//
// The first probe goes on the worker's queue, behind whatever is already
// waiting there, so a frame handed to QueueFrame just before this call is
// covered too.
//
// It returns ctx.Err() if ctx is done first, and ErrFlushNoProgress if the
// pipeline goes quiet for FlushNoProgressTimeout without the probe coming back.
// Progress is a frame reaching this worker's sink, or a report from the pipeline
// answering the probe once it has crossed into another worker. A pipeline still
// working keeps the wait alive; one that is stuck, or that nobody will answer,
// gives up after that much quiet.
//
// The pipeline raises EventPipelineFlushed as the flush settles.
func (t *Worker) Flush(ctx context.Context) error {
	return t.FlushWithProbe(ctx, nil)
}

// FlushWithProbe is Flush pushing probe, so the caller knows its FlushID before
// the flush starts, to match it in EventPipelineFlushed say. Its Done and
// Origin are set here, because the flush waits on Done and other workers report
// progress to Origin. A nil probe is a new one.
func (t *Worker) FlushWithProbe(ctx context.Context, probe *frames.PipelineFlushFrame) error {
	if probe == nil {
		probe = frames.NewPipelineFlushFrame()
	}
	probe.ResetDone()
	probe.Origin = t.Name()

	t.flushMu.Lock()
	t.flushProgress[probe.FlushID] = 0
	t.flushMu.Unlock()
	defer func() {
		t.flushMu.Lock()
		delete(t.flushProgress, probe.FlushID)
		t.flushMu.Unlock()
	}()

	slog.DebugContext(ctx, "pushing the flush probe downstream", "worker", t.Name(), "probe", probe)
	done := probe.Done
	// Queued, so a flush asked for before the pipeline has started waits
	// behind the StartFrame, and one whose pipeline never starts goes quiet
	// and gives up below.
	t.QueueFrame(probe)

	for {
		atSink, reports := t.framesAtSink.Load(), t.flushReports(probe.FlushID)
		timer := time.NewTimer(FlushNoProgressTimeout)
		var (
			flushed bool
			err     error
		)
		// Waited for off the loop: the probe travels on the session's tasks,
		// which is what this caller would be holding up if it is one of them.
		tasks.Await(func() {
			select {
			case <-done:
				flushed = true
			case <-ctx.Done():
				err = ctx.Err()
			case <-timer.C:
			}
		})
		timer.Stop()
		// A canceled caller learns of it even when the probe arrived at the
		// same moment: the cancellation is what ended its wait.
		if ctxErr := ctx.Err(); ctxErr != nil {
			err = ctxErr
		}
		switch {
		case err != nil:
			return err
		case flushed:
			return nil
		default:
			reported := t.flushReports(probe.FlushID) != reports
			if t.framesAtSink.Load() == atSink && !reported {
				slog.WarnContext(ctx, "pipeline flush gave up with nothing happening",
					"worker", t.Name(), "after", FlushNoProgressTimeout)
				return ErrFlushNoProgress
			}
			if reported {
				slog.DebugContext(ctx, "flush still in flight, whoever holds it is working",
					"worker", t.Name())
			}
		}
	}
}

// flushReports is how many progress reports have come back for one of this
// worker's own probes.
func (t *Worker) flushReports(flushID uint64) int {
	t.flushMu.Lock()
	defer t.flushMu.Unlock()
	return t.flushProgress[flushID]
}

// AppResources implements processor.PipelineWorker: what the application shares
// across the session, as WorkerConfig.AppResources gave it.
func (t *Worker) AppResources() any { return t.cfg.AppResources }

// TrackFlushProbe records a probe from another worker that this pipeline is
// answering, so progress is reported back to whoever is waiting on it.
//
// It is called by whatever brings the probe into this pipeline, since only that
// knows it is really coming in: every worker on the bus sees the frame, but most
// of them have nowhere to put it.
func (t *Worker) TrackFlushProbe(f *frames.PipelineFlushFrame) {
	if !t.handleFlush || f.Origin == "" || f.Origin == t.Name() {
		return
	}
	t.flushMu.Lock()
	t.foreignProbes[f.FlushID] = f.Origin
	t.flushMu.Unlock()
}

// advanceFlushProbe moves a flush along its trip, settling it once it is done.
//
// The flush travels down to the sink, back up to the source, then down again,
// and only the returning probe's arrival at the sink settles it. The extra leg is
// what makes the flush wait for work a processor starts by pushing upstream: an
// LLMContextFrame pushed up after a function call result, say, whose response
// only comes back down afterwards. A flush that stopped at the source would
// return while that response was still being generated. Each leg is pushed as a
// new probe with the same FlushID.
func (t *Worker) advanceFlushProbe(
	ctx context.Context, probe *frames.PipelineFlushFrame, atSink bool,
) error {
	switch {
	case !atSink:
		slog.DebugContext(ctx, "flush probe reached the source, sending it down again",
			"worker", t.Name(), "probe", probe)
		return t.source.PushFrame(ctx, probe.NextLeg(true), processor.Downstream)
	case !probe.Returning:
		slog.DebugContext(ctx, "flush probe reached the sink, bouncing it upstream",
			"worker", t.Name(), "probe", probe)
		return t.sink.PushFrame(ctx, probe.NextLeg(false), processor.Upstream)
	default:
		slog.DebugContext(ctx, "flush probe reached the sink again, the pipeline has drained",
			"worker", t.Name(), "probe", probe)
		t.flushMu.Lock()
		delete(t.foreignProbes, probe.FlushID)
		t.flushMu.Unlock()
		t.Call(ctx, EventPipelineFlushed, t, probe)
		probe.CloseDone()
		return nil
	}
}

// reportFlushProgress tells whoever is waiting on a probe this pipeline holds
// that it is still working. Their own sink sees nothing while this pipeline
// drains, so without this they can only conclude the pipeline has gone quiet.
func (t *Worker) reportFlushProgress(ctx context.Context) {
	t.flushMu.Lock()
	if len(t.foreignProbes) == 0 || time.Since(t.flushProgressSent) < flushProgressPeriod {
		t.flushMu.Unlock()
		return
	}
	t.flushProgressSent = time.Now()
	// Over a copy: sending can suspend, and a probe arriving meanwhile would
	// resize the map under the loop.
	pending := make(map[uint64]string, len(t.foreignProbes))
	maps.Copy(pending, t.foreignProbes)
	t.flushMu.Unlock()

	for flushID, origin := range pending {
		m := &bus.FlushProgressMessage{FlushID: flushID}
		m.From = t.Name()
		m.To = origin
		t.SendBusMessage(ctx, m)
	}
}

// End asks for the session to end gracefully, draining this pipeline first, so
// that whatever the worker has already pushed reaches the end of the pipeline
// rather than being cut off wherever it happened to be.
func (t *Worker) End(ctx context.Context, reason string) {
	t.drainPipeline(ctx)
	t.Base.End(ctx, reason)
}

// ActivateWorker activates another worker by name, draining this pipeline when
// handing over.
//
// Deactivating this worker before its pipeline drains would let the target start
// producing while this worker's output is still in flight, and both would arrive
// interleaved. A worker that stays active is handing nothing over, so it does not
// wait: the first activation of a session would otherwise wait on the very worker
// it is about to wake. One that stays active and wants to drain anyway can call
// Flush before this.
func (t *Worker) ActivateWorker(ctx context.Context, workerName string, opts workers.ActivateOptions) {
	if opts.DeactivateSelf {
		t.drainPipeline(ctx)
	}
	t.Base.ActivateWorker(ctx, workerName, opts)
}

// drainPipeline waits for the frames in flight to be processed, when any can be.
//
// A pipeline that is not running has nobody left to bounce the probe back, so
// waiting on one would only spend the flush's whole no-progress budget. The start
// signal is what says there is a pipeline to drain: it is closed once the
// StartFrame has been all the way through, which is the point from which a probe
// can complete its trip.
func (t *Worker) drainPipeline(ctx context.Context) {
	select {
	case <-t.startSig:
	default:
		return
	}
	if t.HasFinished() {
		return
	}
	if err := t.Flush(ctx); err != nil {
		slog.WarnContext(ctx, "proceeding without draining, whatever is in flight will be cut off",
			"worker", t.Name(), "err", err)
	}
}

// Cancel stops this worker's pipeline immediately by queueing a CancelFrame. It
// does nothing once the worker has finished.
//
// It replaces the plain worker's cancel, which asks every worker in the session
// to stop: a pipeline worker stops by driving a frame through its own pipeline,
// so that each processor is told in turn. Call Base.Cancel for the session-wide
// one.
func (t *Worker) Cancel(ctx context.Context, reason string) {
	if t.HasFinished() {
		return
	}
	t.cancelWithReason(reason)
}

// unusableSource returns the processor an error names when that processor can no
// longer do its job, and nil otherwise. It is how the two kinds of error are
// told apart: the verdict travels with the error rather than in a flag on it.
func unusableSource(ef *frames.ErrorFrame) processor.Processor {
	p, ok := ef.Source.(processor.Processor)
	if !ok || p.Usable() {
		return nil
	}
	return p
}

// handleUnusableProcessor applies the unusable-processor policy, once per
// processor.
//
// A processor that can no longer do its job keeps failing for as long as the
// pipeline keeps using it, so the policy is applied to the first error that says
// so and not to the ones that follow.
func (t *Worker) handleUnusableProcessor(ctx context.Context, p processor.Processor) {
	t.mu.Lock()
	if t.unusable == nil {
		t.unusable = make(map[uint64]bool)
	}
	if t.unusable[p.ID()] {
		t.mu.Unlock()
		return
	}
	t.unusable[p.ID()] = true
	t.mu.Unlock()

	slog.ErrorContext(ctx, "processor can no longer do its job",
		"worker", t.Name(), "processor", p.Name())

	switch t.cfg.ProcessorUnusablePolicy {
	case UnusableEnd:
		t.StopWhenDone()
	case UnusableCancel:
		t.cancelWithReason(fmt.Sprintf("%s can no longer do its job", p.Name()))
	case UnusableContinue:
	}
}

// callPipelineFinished raises EventPipelineFinished for the frame that ended
// the run, at most once.
//
// A run ends once, but the cancel path can be reached twice: the run loop waits
// for the frame, and the handling of a run whose context ended waits behind it.
// The run loop is also what drains the queue, so the two meet.
func (t *Worker) callPipelineFinished(ctx context.Context, f frames.Frame) {
	t.finishOnce.Do(func() { t.Call(ctx, EventPipelineFinished, t, f) })
}

// cancelWithReason queues a CancelFrame carrying reason, at most once.
func (t *Worker) cancelWithReason(reason string) {
	t.mu.Lock()
	if t.canceling || t.finished {
		t.mu.Unlock()
		return
	}
	t.canceling = true
	t.cancelReason = reason
	t.mu.Unlock()

	// Stop setting up and starting the pipeline if it has not started yet. It
	// is then only cleaned up, and the CancelFrame queued below is never
	// pushed. Only asked for: a processor's Setup may be what is canceling, and
	// waiting for the setup from inside it would never return.
	t.cancelOnce.Do(func() { close(t.cancelSig) })
	// Release whatever waits for the pipeline to start, such as a drain.
	t.startOnce.Do(func() { close(t.startSig) })

	cancel := frames.NewCancelFrame()
	cancel.Reason = reason
	t.QueueFrame(cancel)
}

// isCanceling reports whether a CancelFrame has already been queued.
func (t *Worker) isCanceling() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.canceling
}

// cancelOnContextEnd shuts the pipeline down after the caller's context ended
// the run, and returns the frame that did it.
//
// The run loop has stopped by now, so nothing is draining the task's queue and
// the frame goes straight into the pipeline. Everything else about the shutdown
// is what any other cancellation does: the frame travels the whole pipeline, so
// each processor stops in its turn and gets to close what it had open, and the
// wait for it is bounded so a wedged one cannot hold the run open.
func (t *Worker) cancelOnContextEnd(ctx context.Context) frames.Frame {
	t.mu.Lock()
	sent := t.cancelFrame
	reason := t.cancelReason
	t.canceling = true
	t.mu.Unlock()

	if sent != nil {
		// The run loop already sent one and was still waiting for it when the
		// context ended. Waiting it out here is what the run loop would have
		// done, and a second frame would tell the pipeline something it has
		// already been told.
		_ = t.waitPipelineEnd(ctx, sent)
		return sent
	}

	slog.Debug("the run's context ended, canceling the pipeline")

	cancelFrame := frames.NewCancelFrame()
	cancelFrame.Reason = reason
	if cancelFrame.Reason == "" {
		cancelFrame.Reason = "context canceled"
	}
	var err error
	t.eventLoop().Run(func() { err = t.pipeline.QueueFrame(ctx, cancelFrame, processor.Downstream) })
	if err != nil {
		// The pipeline will not carry the frame, so nothing else is going to
		// report the run over. Say so here rather than leave the caller waiting
		// on an event that cannot come.
		t.callPipelineFinished(ctx, cancelFrame)
		return nil
	}
	_ = t.waitPipelineEnd(ctx, cancelFrame)
	return cancelFrame
}

// startPipeline sets the pipeline up and starts it. It reports whether the
// pipeline started: the StartFrame reached the end of it.
//
// The StartFrame is pushed right away, while the processors are still being
// set up, and each processor holds it until its own setup is done. A slow
// connection (the LLM's, say) therefore no longer delays the processors ahead
// of it: the input transport starts reading audio at once, and speech-to-text
// gets it as soon as its own connection is up. The pipeline still only counts
// as started once every processor is set up and has handled the StartFrame.
//
// Setting up is bounded by the setup timeout, and starting by the start
// timeout counted from when every processor is set up. A setup that times out,
// or a cancel (or ctx, the caller's context, ending) before the pipeline has
// started, abandons it: the processors still being set up are told to stop,
// keep holding the StartFrame, and never start. The pipeline is then only
// cleaned up, and no CancelFrame is pushed into it. A cancel takes effect at
// once, rather than once every processor has finished connecting, which for a
// caller hanging up while a service was still connecting could be the whole of
// the setup timeout.
func (t *Worker) startPipeline(
	ctx, pipeCtx context.Context, setup processor.Setup,
) (bool, error) {
	setupCtx, abandon := context.WithCancel(pipeCtx)
	setupDone := make(chan error, 1)
	t.pipeline.SetupStarted()
	// A task under the pipeline's context rather than the setup's, so it runs
	// even when setting up is abandoned before it starts, and reports back.
	t.taskManager.CreateTask(pipeCtx, t.Name()+"::setup_pipeline", func(context.Context) {
		err := t.pipeline.Setup(setupCtx, setup)
		// Released once set up, unless setting up was abandoned: then the
		// StartFrame stays held, so the pipeline never starts.
		if setupCtx.Err() == nil {
			t.pipeline.SetupFinished()
		}
		setupDone <- err
	})

	// Pushing it can wait too, while the pipeline is still held, so giving up
	// on starting gives up on that as well.
	start := t.newStartFrame()
	startCtx, stopStart := context.WithCancel(pipeCtx)
	defer stopStart()
	t.taskManager.CreateTask(startCtx, t.Name()+"::start", func(ctx context.Context) {
		_ = t.pipeline.QueueFrame(ctx, start, processor.Downstream)
	})

	giveUp := func() (bool, error) {
		abandon()
		// The processors told to stop are given a moment to wind down before
		// the pipeline is cleaned up, so a cleanup does not run against a setup
		// still in progress. One that does not stop in time is left where it
		// is.
		select {
		case <-setupDone:
		case <-time.After(setupWindDownTimeout):
		}
		return false, nil
	}

	setupTimeout := time.NewTimer(t.cfg.SetupTimeout)
	defer setupTimeout.Stop()
	select {
	case err := <-setupDone:
		if err != nil {
			abandon()
			return false, err
		}
		// Not abandoned: the processors keep the context they were set up with
		// for as long as they run.
	case <-setupTimeout.C:
		slog.Error("timed out setting the pipeline up, stopping it "+
			"(a processor blocked while connecting?)", "timeout", t.cfg.SetupTimeout)
		t.Call(pipeCtx, EventSetupTimeout, t)
		return giveUp()
	case <-t.cancelSig:
		if t.hasStarted() {
			return true, <-setupDone
		}
		slog.Debug("pipeline worker canceled while setting up, stopping it", "worker", t.Name())
		return giveUp()
	case <-ctx.Done():
		if t.hasStarted() {
			return true, <-setupDone
		}
		slog.Debug("pipeline worker's context ended while setting up, stopping it", "worker", t.Name())
		return giveUp()
	}

	// Setting up has its own timeout, so the start timeout only counts from the
	// moment every processor is set up.
	return t.waitForStart(ctx, start), nil
}

// waitForStart waits for the StartFrame to reach the end of the pipeline once
// every processor is set up, and reports whether it did.
func (t *Worker) waitForStart(ctx context.Context, start *frames.StartFrame) bool {
	startTimeout := time.NewTimer(t.cfg.StartTimeout)
	defer startTimeout.Stop()
	select {
	case <-t.startedSig:
		return true
	case <-t.cancelSig:
		// The pipeline may have started at the same moment it was canceled.
		if t.hasStarted() {
			return true
		}
		slog.Debug("pipeline worker canceled while starting, stopping it", "worker", t.Name())
		return false
	case <-startTimeout.C:
		// A pipeline that never started cannot process anything pushed into it,
		// so the run gives up here and goes straight to tearing it down.
		slog.Error("timed out waiting for the start frame to reach the end of the pipeline, "+
			"stopping it (being blocked somewhere?)", "timeout", t.cfg.StartTimeout)
		t.Call(ctx, EventPipelineTimeout, t, start)
		return false
	case <-ctx.Done():
		return t.hasStarted()
	}
}

// hasStarted reports whether the StartFrame has reached the end of the
// pipeline.
func (t *Worker) hasStarted() bool {
	select {
	case <-t.startedSig:
		return true
	default:
		return false
	}
}

// newStartFrame builds the StartFrame the pipeline is started with.
func (t *Worker) newStartFrame() *frames.StartFrame {
	start := frames.NewStartFrame()
	start.AudioInSampleRate = t.params.AudioInSampleRate
	start.AudioOutSampleRate = t.params.AudioOutSampleRate
	start.EnableMetrics = t.params.EnableMetrics
	start.EnableUsageMetrics = t.params.EnableUsageMetrics
	start.ReportOnlyInitialTTFB = t.params.ReportOnlyInitialTTFB
	start.EnableTracing = t.cfg.EnableTracing //nolint:staticcheck // kept filled until the field is removed
	if t.tracing != nil {
		start.TracingContext = t.tracing //nolint:staticcheck // kept filled until the field is removed
	}
	if len(t.params.StartMetadata) > 0 {
		maps.Copy(start.Metadata(), t.params.StartMetadata)
	}
	return start
}

// setupWindDownTimeout bounds how long an abandoned setup is given to stop
// before the pipeline is cleaned up.
const setupWindDownTimeout = time.Second

// HasFinished reports whether the task has finished running.
func (t *Worker) HasFinished() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.finished
}

// Run sets up the pipeline and drives it until an EndFrame or CancelFrame
// completes its journey through the pipeline, or ctx is canceled. It then
// cleans up the pipeline. Run blocks until the pipeline has finished.
//
// The pipeline's tasks run on WorkerConfig.TaskManager, or else on the task
// manager in params, which a runner sets to its own so that the workers it
// hosts share one loop. A worker run with neither builds a loop of its own.
func (t *Worker) Run(ctx context.Context, params workers.Params) error {
	t.settleTaskManager(params)
	t.mu.Lock()
	if t.finished {
		t.mu.Unlock()
		return nil
	}
	t.mu.Unlock()

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	// The pipeline is set up detached from the caller's context, so canceling
	// that context does not kill the processors where they stand. Shutting a
	// pipeline down means sending a CancelFrame through it, and a pipeline whose
	// processors have already stopped cannot carry one: the services would never
	// hear that the call ended, and would be left to their own timeouts to close
	// what they had open. The processors are stopped by the cleanup below
	// instead, once the frame has been through them.
	pipeCtx := context.WithoutCancel(ctx)

	t.mu.Lock()
	t.runCtx = pipeCtx
	t.mu.Unlock()

	// The conversation span opens before anything can be traced under it. The
	// turn-trace observer opens it on the StartFrame too, which is the only
	// chance an observer wired up by hand gets, but that report reaches it off
	// the frame path: a service raising its span for the first frame of the
	// conversation can win the race and leave its span rooted in a trace of its
	// own. Opening it here settles the order, and the observer then finds it
	// already open.
	t.turnTrace.StartConversation(t.cfg.ConversationID)

	// The processors are handed one observer, the proxy, which passes each
	// report on to the real ones off the frame path.
	t.observerProxy.start(t.taskManager)

	// Processors connect while they are set up and push frames as they do, so
	// the clock runs from here rather than from the StartFrame, which would
	// leave those frames timestamped zero.
	t.clk.Start()

	// The observers are set up before any processor, so they are ready for the
	// first report, and within the setup timeout: one that blocks keeps the
	// pipeline from starting, and the run gives up on it.
	if ok, err := t.setupObservers(runCtx, pipeCtx); !ok {
		t.endUnstarted(pipeCtx)
		return err
	}
	t.observerProxy.setupStarted(time.Now())

	setup := processor.Setup{
		AudioInSampleRate:            t.params.AudioInSampleRate,
		AudioOutSampleRate:           t.params.AudioOutSampleRate,
		Clock:                        t.clk,
		EnableExpressiveConversation: t.params.EnableExpressiveConversation,
		ExpressionPolicy:             t.params.ExpressionPolicy,
		EnableMetrics:                t.params.EnableMetrics,
		EnableUsageMetrics:           t.params.EnableUsageMetrics,
		Observers:                    []processor.Observer{t.observerProxy},
		ReportOnlyInitialTTFB:        t.params.ReportOnlyInitialTTFB,
		Tracing:                      t.tracing,
		TracingEnabled:               t.cfg.EnableTracing,
		PipelineWorker:               t,
		TaskManager:                  t.taskManager,
	}
	// The monitors are up before the StartFrame goes out: it reaches the end of
	// the pipeline, which starts the heartbeats, from inside startPipeline.
	monCtx := t.monitors.start(runCtx)
	started, err := t.startPipeline(runCtx, pipeCtx, setup)
	if err != nil {
		t.monitors.stop()
		return err
	}
	if !started {
		t.endUnstarted(pipeCtx)
		return nil
	}

	// The run loop is a task like the processors' own, so the frames it pushes
	// into the pipeline take turns with the frames already traveling.
	var (
		endFrame frames.Frame
		runErr   error
	)
	pushTask := t.taskManager.CreateTask(monCtx, t.Name()+"::process_push_queue", func(ctx context.Context) {
		endFrame, runErr = t.runLoop(ctx)
	})
	<-pushTask.Done()
	if endFrame == nil && runErr == nil {
		// The context ended before the loop ran at all.
		runErr = monCtx.Err()
	}

	// The caller's context ended the run rather than a frame doing it, so the
	// pipeline has not been told. Tell it now, on the still-living processors.
	if runErr != nil && ctx.Err() != nil {
		endFrame = t.cancelOnContextEnd(pipeCtx)
	}

	// Stop the monitors before the pipeline is torn down, so none of them is
	// still pushing frames into processors that are shutting down.
	t.monitors.stop()

	// A StopFrame ends the run but leaves the processors up, connections and
	// all, ready for another one. Cleaning up here would shut down the very
	// thing it asked to keep. Every other way of ending tears the pipeline down.
	//
	// Clean up with a fresh context so a canceled runCtx does not abort the
	// goroutine shutdown.
	if _, stopped := endFrame.(*frames.StopFrame); !stopped {
		_ = t.pipeline.Cleanup(context.Background())
		t.closeLoop()
	}

	// The event handlers are waited for before the observers stop, so the
	// handlers for what the pipeline raised on its way down have run by the
	// time the run returns. A caller reading what a handler collected finds it
	// there rather than racing it. Cleaning the worker up then stops it, which
	// a StopFrame does too: the processors stay up, but the worker is done.
	t.Cleanup(context.Background())

	// The observers stop once the pipeline has, so the reports raised as it shut
	// down are delivered rather than lost.
	t.observerProxy.stop()

	// The conversation span closes last, once the processors have stopped and
	// the spans raised beneath it have ended.
	t.turnTrace.EndConversation()

	t.printDanglingTasks()
	t.cancelChildren(pipeCtx)

	t.mu.Lock()
	t.finished = true
	t.mu.Unlock()
	return runErr
}

// setupObservers sets up the observers the worker starts with, bounded by the
// setup timeout, and reports whether they all were. A timeout raises
// EventSetupTimeout. An observer that fails is reported as the error.
func (t *Worker) setupObservers(ctx, pipeCtx context.Context) (bool, error) {
	setupCtx, abandon := context.WithCancel(pipeCtx)
	defer abandon()
	done := make(chan error, 1)
	t.taskManager.CreateTask(pipeCtx, t.Name()+"::setup_observers", func(context.Context) {
		done <- t.observerProxy.setupObservers(setupCtx)
	})

	// An observer told to stop is given a moment to wind down before it is
	// cleaned up, so the cleanup does not run against its setup.
	giveUp := func() (bool, error) {
		abandon()
		select {
		case <-done:
		case <-time.After(setupWindDownTimeout):
		}
		return false, nil
	}

	timeout := time.NewTimer(t.cfg.SetupTimeout)
	defer timeout.Stop()
	select {
	case err := <-done:
		return err == nil, err
	case <-timeout.C:
		slog.Error("timed out setting the pipeline up, stopping it "+
			"(an observer blocked while setting up?)", "timeout", t.cfg.SetupTimeout)
		t.Call(pipeCtx, EventSetupTimeout, t)
		return giveUp()
	case <-ctx.Done():
		slog.Debug("pipeline worker's context ended while setting up, stopping it", "worker", t.Name())
		return giveUp()
	}
}

// endUnstarted tears down a run whose pipeline never started. Nothing was
// pushed past the StartFrame, so there is nothing to drain: whatever came up is
// released, and the processors that had started are stopped by their cleanup.
// The teardown is the same as the one at the end of a run, minus the frame
// path, which never started.
func (t *Worker) endUnstarted(pipeCtx context.Context) {
	t.monitors.stop()
	_ = t.pipeline.Cleanup(context.Background())
	t.closeLoop()
	// Cleaning the worker up stops it, so whoever waits on it is released and
	// the jobs it held are answered, though its pipeline never ran.
	t.Cleanup(context.Background())
	t.observerProxy.stop()
	t.turnTrace.EndConversation()
	t.cancelChildren(pipeCtx)
	t.mu.Lock()
	t.finished = true
	t.mu.Unlock()
}

// useTaskManager makes tm the one the worker runs its tasks on. t.mu must not
// be held.
func (t *Worker) useTaskManager(tm *tasks.Manager) {
	t.mu.Lock()
	t.taskManager = tm
	t.loop = tm.EventLoop()
	t.mu.Unlock()
	t.monitors.tm = tm
}

// settleTaskManager settles the task manager the worker runs on: the one it was
// built with, or else the one in params, or else a new one on a loop of its
// own. The worker's base takes the same one.
func (t *Worker) settleTaskManager(params workers.Params) {
	if t.tasksManager() == nil {
		tm := params.TaskManager
		if tm == nil {
			tm = tasks.NewManager(tasks.New(tasks.Config{}))
			t.ownsLoop = true
			t.ownsTaskManager = true
		}
		t.useTaskManager(tm)
	}
	t.Base.SetupTaskManager(workers.Params{TaskManager: t.tasksManager()})
}

// tasksManager is the task manager the worker runs on, nil before it runs
// when it was built with none.
func (t *Worker) tasksManager() *tasks.Manager {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.taskManager
}

// eventLoop is the loop the worker runs on, nil before it runs when it was
// built with no task manager. A nil loop runs what it is given at once.
func (t *Worker) eventLoop() *tasks.Loop {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.loop
}

// closeLoop closes the session's loop once its pipeline is torn down, when the
// worker built it.
func (t *Worker) closeLoop() {
	if t.ownsLoop {
		t.loop.Close()
	}
}

// printDanglingTasks warns about the tasks still running on the worker's task
// manager once its pipeline has stopped: work something started and never
// ended.
func (t *Worker) printDanglingTasks() {
	if t.cfg.CheckDanglingTasks != nil && !*t.cfg.CheckDanglingTasks || !t.ownsTaskManager {
		return
	}
	var names []string
	for _, task := range t.taskManager.CurrentTasks() {
		names = append(names, task.Name())
	}
	if len(names) > 0 {
		slog.Warn("dangling tasks detected", "worker", t.Name(), "tasks", names)
	}
}

// cancelChildren cancels the children once this worker's pipeline is over.
//
// A pipeline that ends on its own (an EndFrame it queued itself, an idle
// timeout, a fatal error) is never told to end over the bus, so nothing has
// passed the end on to its children. A child that has already finished takes no
// notice.
func (t *Worker) cancelChildren(ctx context.Context) {
	t.PropagateCancelToChildren(ctx, t.Name()+" finished")
}

// runLoop pushes queued frames into the started pipeline until a
// pipeline-ending frame has traveled through. It returns
// that frame, so the caller can tell a StopFrame from the ways of ending that
// shut the processors down, and nil when the context ended the run instead.
func (t *Worker) runLoop(ctx context.Context) (frames.Frame, error) {
	// Setting up is not idle time: the idle timeout only counts once the
	// pipeline has started.
	if t.cfg.IdleTimeout > 0 {
		t.monitors.spawn(t.idleMonitorLoop)
	}

	if t.params.EnableMetrics && boolOrTrue(t.params.SendInitialEmptyMetrics) {
		if err := t.pipeline.QueueFrame(ctx, t.initialMetricsFrame(), processor.Downstream); err != nil {
			return nil, err
		}
	}

	self := tasks.Current()
	for {
		f, ok := t.pushQueue.get(ctx, self)
		if !ok {
			return nil, ctx.Err()
		}
		if err := t.pipeline.QueueFrame(ctx, f, processor.Downstream); err != nil {
			return nil, err
		}
		if isPipelineEnd(f) {
			return f, t.waitPipelineEnd(ctx, f)
		}
	}
}

// waitPipelineEnd blocks until f has traveled all the way through the pipeline.
//
// The wait for a CancelFrame is bounded by CancelTimeout, and the finished
// handler runs whether or not the frame arrived: canceling is the path taken
// when something is already wrong, so it has to complete even when a processor
// is wedged and the frame never comes back. An EndFrame is waited out in full,
// since a graceful shutdown is meant to flush what is in flight.
func (t *Worker) waitPipelineEnd(ctx context.Context, f frames.Frame) error {
	if _, isCancel := f.(*frames.CancelFrame); !isCancel {
		var err error
		tasks.Await(func() {
			select {
			case <-t.endSig:
			case <-ctx.Done():
				err = ctx.Err()
			}
		})
		return err
	}

	// The caller has just put this frame into the pipeline, so a run whose
	// context ends while it is still traveling knows not to send another.
	if cf, ok := f.(*frames.CancelFrame); ok {
		t.mu.Lock()
		t.cancelFrame = cf
		t.mu.Unlock()
	}

	// The sink does not report a CancelFrame as finished, so that this runs
	// exactly once either way: here, on arrival or on timeout.
	defer t.callPipelineFinished(ctx, f)

	timedOut := false
	tasks.Await(func() {
		timeout := time.NewTimer(t.cfg.CancelTimeout)
		defer timeout.Stop()
		select {
		case <-t.endSig:
		case <-timeout.C:
			timedOut = true
		case <-ctx.Done():
		}
	})
	if timedOut {
		slog.Warn("timed out waiting for the cancel frame to reach the end of the pipeline",
			"timeout", t.cfg.CancelTimeout)
		t.Call(ctx, EventPipelineTimeout, t, f)
		return nil
	}
	select {
	case <-t.endSig:
		return nil
	default:
		return ctx.Err()
	}
}

// initialMetricsFrame builds one MetricsFrame carrying a zeroed time to first
// byte and processing time for every processor in the pipeline that reports
// metrics, so a consumer knows the full set before any have been measured.
func (t *Worker) initialMetricsFrame() *frames.MetricsFrame {
	var data []frames.MetricsData
	for _, p := range t.pipeline.ProcessorsWithMetrics() {
		base := frames.BaseMetricsData{Processor: p.Name()}
		data = append(data,
			frames.TTFBMetricsData{BaseMetricsData: base},
			frames.ProcessingMetricsData{BaseMetricsData: base},
		)
	}
	return frames.NewMetricsFrame(data...)
}

// boolOrDefault returns *p, or def when p is nil, for an optional flag whose
// default is worked out rather than fixed.
func boolOrDefault(p *bool, def bool) bool {
	if p == nil {
		return def
	}
	return *p
}

// boolOrTrue returns *p, or true when p is nil, which is the default every
// optional flag in the configuration takes.
func boolOrTrue(p *bool) bool {
	if p == nil {
		return true
	}
	return *p
}

// sinkPush observes frames reaching the end of the pipeline and signals the
// lifecycle events the run loop waits on.
func (t *Worker) sinkPush(ctx context.Context, f frames.Frame, _ processor.Direction) error {
	// Reported first, so a caller watching the end of the pipeline sees every
	// frame that gets here, including the ones handled and consumed below.
	t.notifyReachedDownstream(ctx, f)

	// Heartbeats do not count: they arrive whether or not the pipeline is doing
	// anything, so counting them would make it always look busy.
	if _, heartbeat := f.(*frames.HeartbeatFrame); !heartbeat {
		t.framesAtSink.Add(1)
		t.reportFlushProgress(ctx)
	}

	if probe, ok := f.(*frames.PipelineFlushFrame); ok {
		if !t.handleFlush {
			// Someone else's topology owns this probe. Forwarding it is the
			// sink's default, and there is nothing beyond the sink, so it stops
			// here having been teed onto the bus by the edge behind it.
			return nil
		}
		return t.advanceFlushProbe(ctx, probe, true)
	}

	// A worker frame pushed downstream (the documented default, so frames queued
	// ahead of it are processed first) has now reached the end. Send a fresh
	// instance back upstream so it arrives at the source, which converts it into
	// the pipeline-wide frame.
	if back := workerFrameEcho(f); back != nil {
		return t.sink.PushFrame(ctx, back, processor.Upstream)
	}

	switch fr := f.(type) {
	case *frames.StartFrame:
		// The observers hear of it before it is marked started: that releases
		// the frames queued behind the StartFrame, and an observer must hear of
		// the start ahead of them.
		t.observerProxy.pipelineStarted()
		// Started before the handlers hear of it, so a handler that cancels on
		// the news finds a started pipeline, which a CancelFrame then stops.
		t.startedOnce.Do(func() { close(t.startedSig) })
		t.Call(ctx, EventPipelineStarted, t, fr)
		t.startHeartbeats()
		t.startOnce.Do(func() { close(t.startSig) })
	case *frames.HeartbeatFrame:
		// Hand it to the monitor, which times how long it took to get here.
		t.heartbeats.push(fr)
	case *frames.EndFrame, *frames.StopFrame:
		t.callPipelineFinished(ctx, f)
		t.endOnce.Do(func() { close(t.endSig) })
	case *frames.CancelFrame:
		// The finished handler is not called here. A CancelFrame may never
		// arrive, so the run loop reports it instead, on arrival or on timeout.
		t.endOnce.Do(func() { close(t.endSig) })
	}
	return nil
}

// sourcePush observes frames reaching the start of the pipeline and converts the
// worker frames a processor pushed upstream into the corresponding pipeline-wide
// frame. A fatal error cancels the pipeline.
func (t *Worker) sourcePush(ctx context.Context, f frames.Frame, _ processor.Direction) error {
	// Reported first, so a caller watching the start of the pipeline sees every
	// frame that gets here, including the ones handled and consumed below.
	t.notifyReachedUpstream(ctx, f)

	if probe, ok := f.(*frames.PipelineFlushFrame); ok {
		if !t.handleFlush {
			return nil
		}
		return t.advanceFlushProbe(ctx, probe, false)
	}

	switch fr := f.(type) {
	case *frames.EndWorkerFrame:
		// End gracefully: queue an EndFrame so frames already queued flush before
		// the pipeline stops.
		end := frames.NewEndFrame()
		end.Reason = fr.Reason
		t.QueueFrame(end)
	case *frames.CancelWorkerFrame:
		// Stop right away, without flushing.
		t.cancelWithReason(fr.Reason)
	case *frames.StopWorkerFrame:
		// Stop once queued frames are flushed, leaving processors running.
		t.QueueFrame(frames.NewStopFrame())
	case *frames.InterruptionWorkerFrame:
		// Queue straight into the pipeline rather than the push queue, which may
		// be blocked waiting for a pipeline-ending frame to finish traversing.
		if err := t.pipeline.QueueFrame(ctx, frames.NewInterruptionFrame(), processor.Downstream); err != nil {
			return err
		}
	case frames.ErrorReport:
		// Matched by interface, so a frame reporting an unrecoverable failure by
		// type is caught alongside a plain error frame carrying the flag.
		ef := fr.ErrorInfo()
		t.Call(ctx, EventPipelineError, t, ef)
		switch {
		case ef.Fatal:
			slog.Error("fatal error reached the start of the pipeline, canceling", "err", ef.Error)
			t.cancelWithReason("fatal error: " + ef.Error)
		case unusableSource(ef) != nil:
			t.handleUnusableProcessor(ctx, unusableSource(ef))
		default:
			slog.Warn("error reached the start of the pipeline", "err", ef.Error)
		}
	}
	return nil
}

// workerFrameEcho returns a fresh worker frame to send back upstream when one
// reaches the sink, or nil if f is not a worker frame. A new instance is built
// rather than the original being reused so the two directions never share a
// frame; the reason, where there is one, is carried across.
func workerFrameEcho(f frames.Frame) frames.Frame {
	switch fr := f.(type) {
	case *frames.EndWorkerFrame:
		back := frames.NewEndWorkerFrame()
		back.Reason = fr.Reason
		return back
	case *frames.StopWorkerFrame:
		return frames.NewStopWorkerFrame()
	case *frames.CancelWorkerFrame:
		back := frames.NewCancelWorkerFrame()
		back.Reason = fr.Reason
		return back
	case *frames.InterruptionWorkerFrame:
		return frames.NewInterruptionWorkerFrame()
	}
	return nil
}

func isPipelineEnd(f frames.Frame) bool {
	switch f.(type) {
	case *frames.EndFrame, *frames.CancelFrame, *frames.StopFrame:
		return true
	}
	return false
}

// frameQueue is an unbounded, concurrency-safe FIFO of frames with a single
// consumer, used for frames the user queues for the task to push.
type frameQueue struct {
	mu    sync.Mutex
	items []frames.Frame
	// ready is set while there may be something to take.
	ready tasks.Event
}

func newFrameQueue() *frameQueue {
	return &frameQueue{}
}

func (q *frameQueue) push(f frames.Frame) {
	q.mu.Lock()
	q.items = append(q.items, f)
	q.mu.Unlock()
	q.ready.Set()
}

// tryGet pops the next frame without blocking, reporting false when the queue is
// empty.
func (q *frameQueue) tryGet() (frames.Frame, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.items) == 0 {
		return nil, false
	}
	f := q.items[0]
	// Cleared as it is taken, so the backing array does not keep the frame
	// alive after it has been handed out.
	q.items[0] = nil
	q.items = q.items[1:]
	return f, true
}

// get pops the next frame, waiting for one. It reports false when ctx ended
// the wait. t is the task the consumer runs as, or nil for a plain goroutine.
func (q *frameQueue) get(ctx context.Context, t *tasks.Task) (frames.Frame, bool) {
	for {
		q.mu.Lock()
		if len(q.items) > 0 {
			f := q.items[0]
			q.items[0] = nil
			q.items = q.items[1:]
			q.mu.Unlock()
			return f, true
		}
		q.mu.Unlock()

		if !q.ready.Wait(ctx, t) {
			return nil, false
		}
		// Cleared before the queue is looked at again, so whatever is put
		// meanwhile sets it again and is not missed.
		q.ready.Clear()
	}
}

// A pipeline worker is a worker, so a runner can drive it and it can be asked
// to finish what it is doing.
var (
	_ workers.Worker            = (*Worker)(nil)
	_ workers.StoppableWhenDone = (*Worker)(nil)
)

// Bridged reports whether this worker's pipeline is on the bus, which is
// announced when the worker becomes ready so the others know it can be fed.
func (t *Worker) Bridged() bool { return t.cfg.Bridged != nil }

// maybeAddRTVI puts an RTVI processor at the head of the pipeline, and its
// observer alongside the others, unless the pipeline already carries one.
//
// A client talks to the session over RTVI, so a pipeline usually wants one and
// gets it without having to be built for it. A pipeline that already contains
// one keeps it: adding a second would put it in the frame path twice.
func (t *Worker) maybeAddRTVI(pipe processor.Processor, cfg *WorkerConfig) processor.Processor {
	existing := findRTVI(pipe)
	hasObserver := slices.ContainsFunc(cfg.Observers, rtvi.IsObserver)

	switch {
	case existing != nil && !hasObserver:
		// The two go together: the processor sends to the client and the
		// observer is what feeds it.
		slog.Error("the pipeline has an RTVI processor but no RTVI observer was given; add both")
		return pipe
	case existing == nil && hasObserver:
		slog.Error("an RTVI observer was given but the pipeline has no RTVI processor; add both")
		return pipe
	case existing != nil && hasObserver:
		slog.Warn("the pipeline already has an RTVI processor and observer, keeping them; " +
			"a worker adds both itself, so they need not be added by hand")
		t.rtvi = existing
		return pipe
	case !boolOrDefault(cfg.EnableRTVI, cfg.Bridged == nil):
		return pipe
	}

	t.rtvi = cfg.RTVIProcessor
	if t.rtvi == nil {
		t.rtvi = rtvi.NewProcessor()
	}
	params := rtvi.DefaultObserverParams()
	if cfg.RTVIObserverParams != nil {
		params = *cfg.RTVIObserverParams
	}
	observer := t.rtvi.CreateObserver(params)
	cfg.Observers = append(append([]processor.Observer(nil), cfg.Observers...), observer)

	return New(t.rtvi, pipe)
}

// answerClientReady has the RTVI processor answer the client being ready with
// the bot being ready.
func (t *Worker) answerClientReady() {
	if t.rtvi == nil {
		return
	}
	event.OnSignal(t.rtvi.Events(), rtvi.EventClientReady, func(ctx context.Context) {
		if err := t.rtvi.SetBotReady(ctx, nil); err != nil {
			slog.Warn("sending the bot-ready failed", "err", err)
		}
	})
}

// Capabilities is what the bot does in this session.
//
// It is derived from the media the pipeline's transports send and receive and
// from Params.EnableMetrics, with WorkerConfig.Capabilities applied on top. A
// field no transport reports is nil (unknown). RTVI sends this to the client in
// bot-ready.
func (t *Worker) Capabilities() capabilities.BotCapabilities {
	derived := capabilities.BotCapabilities{Metrics: new(t.params.EnableMetrics)}
	walkProcessors(t.pipeline, func(p processor.Processor) {
		if r, ok := p.(capabilityReporter); ok {
			derived = derived.Combine(r.Capabilities())
		}
	})
	return derived.Override(t.cfg.Capabilities)
}

// capabilityReporter is a processor that knows part of what the bot does: a
// transport, which knows the media it sends or receives.
type capabilityReporter interface {
	Capabilities() capabilities.BotCapabilities
}

// walkProcessors calls fn for p and every processor inside it, nested ones
// included.
func walkProcessors(p processor.Processor, fn func(processor.Processor)) {
	fn(p)
	for _, child := range p.Processors() {
		walkProcessors(child, fn)
	}
}

// RTVI is the processor a client talks to, whether this worker added it or the
// pipeline already carried one. It is nil when the worker runs without RTVI.
func (t *Worker) RTVI() *rtvi.Processor { return t.rtvi }

// findRTVI looks for an RTVI processor anywhere in a pipeline, including inside
// a nested one.
func findRTVI(p processor.Processor) *rtvi.Processor {
	if r, ok := p.(*rtvi.Processor); ok {
		return r
	}
	for _, child := range p.Processors() {
		if r := findRTVI(child); r != nil {
			return r
		}
	}
	return nil
}

// WorkerRunner implements processor.WorkerRunnerHost.
func (t *Worker) WorkerRunner() any {
	if r := t.Runner(); r != nil {
		return r
	}
	return nil
}
