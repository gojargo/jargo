package turns

import (
	"context"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
)

// strategyEnv is the shared environment the controller hands each strategy: the
// single mutex that serializes ALL turn state (controller + every strategy), the
// session context, and the callbacks a strategy uses to signal decisions and
// push frames. Every callback and every Report* method runs with mu held (the
// controller's Process and all timer callbacks acquire mu first), so strategies
// need no locking of their own. A strategy may wait while holding mu, so it is
// a lock the session's other tasks wait for without holding the session up.
type strategyEnv struct {
	mu *tasks.Mutex
	// later runs fn after d as a task of the session and returns what calls
	// it off, and createTask starts fn as one straight away. Both are nil for
	// a strategy the controller never attached.
	later      func(name string, d time.Duration, fn func()) (stop func())
	createTask func(name string, fn func(ctx context.Context))
	// unlocked runs fn with mu let go of, when the controller holds it for the
	// caller. Nil for a strategy the controller never attached.
	unlocked func(fn func())

	// Each decision callback carries the strategy that made it, so whatever the
	// controller reports the decision to can say which strategy decided. A turn
	// opened by a wake phrase and one opened by voice activity are the same
	// event otherwise, and they are not the same thing.
	started          func(s StartStrategy, params UserTurnStartedParams)
	resetAggregation func(s StartStrategy)
	// inferenceTriggered carries the speculation the inference answers, or nil
	// on an ordinary one against a turn that has ended.
	inferenceTriggered  func(s StopStrategy, speculation *UserTurnSpeculation)
	speculationCanceled func(s StopStrategy)
	stopped             func(s StopStrategy, params UserTurnStoppedParams)
	push                func(f frames.Frame, dir processor.Direction)
	broadcast           func(build func() frames.Frame)
}

// locked runs fn with the shared mutex held. A strategy the controller never
// attached has no mutex to take, and nothing to signal through either, so fn
// simply runs.
func (e strategyEnv) locked(fn func()) {
	if e.mu == nil {
		fn()
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	fn()
}

// after schedules fn to run after d with the shared mutex held, returning a
// cancel func. cancel must be called with the mutex held (from Process or
// another timer callback); calling it after the timer has fired is a no-op.
//
// A strategy the controller never attached has nothing to signal, so nothing is
// scheduled and the cancel is a no-op.
func (e strategyEnv) after(d time.Duration, fn func()) (cancel func()) {
	if e.mu == nil {
		return func() {}
	}
	stopped := false
	mu := e.mu
	stop := e.runLater("timeout", d, func() {
		mu.Lock()
		defer mu.Unlock()
		if stopped {
			return
		}
		fn()
	})
	return func() {
		stopped = true
		stop()
	}
}

// runLater runs fn after d, as a task of the session when the strategy is
// attached to a controller, and returns what calls it off. It takes no lock:
// fn takes whichever it needs.
func (e strategyEnv) runLater(name string, d time.Duration, fn func()) (stop func()) {
	if e.later == nil {
		timer := time.AfterFunc(d, fn)
		return func() { timer.Stop() }
	}
	return e.later(name, d, fn)
}

// run starts fn in the background, as a task of the session when the strategy
// is attached to a controller.
func (e strategyEnv) run(ctx context.Context, name string, fn func(ctx context.Context)) {
	if e.createTask == nil {
		go fn(ctx)
		return
	}
	e.createTask(name, func(context.Context) { fn(ctx) })
}

// awaitTasks runs fn, which waits for tasks of the session that may take mu
// themselves. The controller cleans the strategies up with mu held, so a wait
// there lets go of it meanwhile, as any wait lets the session's other tasks
// run.
func (e strategyEnv) awaitTasks(fn func()) {
	if e.unlocked == nil {
		fn()
		return
	}
	e.unlocked(fn)
}

// boolOr returns *p, or configured when p is nil. A nil override is what "leave
// the strategy's own setting alone" is written as.
func boolOr(p *bool, configured bool) bool {
	if p == nil {
		return configured
	}
	return *p
}

// StartStrategy decides when the user's turn begins. Concrete strategies embed
// StartStrategyBase and implement Process.
type StartStrategy interface {
	// Process examines one frame; returning Stop short-circuits the start chain
	// for that frame. It runs with the shared mutex held. An error ends the
	// frame's handling: the start strategies after this one and every stop
	// strategy do not see the frame, and the processor driving the strategies
	// reports the error.
	Process(f frames.Frame) (ProcessFrameResult, error)
	// TurnStarted readies per-turn state when a turn begins.
	TurnStarted()
	// TurnStopped clears per-turn state when a turn ends.
	TurnStopped()
	// Setup hands the strategy the pipeline's configuration, which it knows
	// before any frame arrives.
	Setup(s processor.Setup) error
	// Cleanup releases resources (timers).
	Cleanup()
	// ResolvesProposedTurnStartFrames reports whether this strategy resolves
	// proposals into turn starts.
	ResolvesProposedTurnStartFrames() bool
	// RequiresVAD reports whether this strategy needs voice activity detection
	// to work.
	RequiresVAD() bool
	attach(self StartStrategy, env strategyEnv)
}

// StartStrategyBase is embedded by every start strategy. It carries the
// open-turn flags and the trigger helpers.
type StartStrategyBase struct {
	// EnableInterruptions broadcasts an InterruptionFrame on turn start. Nil
	// leaves it on, so a strategy that embeds the base interrupts the bot unless
	// it says otherwise.
	EnableInterruptions *bool
	// EnableUserSpeakingFrames broadcasts a UserStartedSpeakingFrame on turn
	// start. Nil leaves it on.
	EnableUserSpeakingFrames *bool
	env                      strategyEnv
	// self is the concrete strategy this base belongs to, so a decision the base
	// signals is attributed to the strategy that made it rather than to the base.
	self   StartStrategy
	events event.Registry
}

func (b *StartStrategyBase) attach(self StartStrategy, env strategyEnv) {
	b.self, b.env = self, env
}

// TurnStarted is the default no-op.
func (b *StartStrategyBase) TurnStarted() {}

// TurnStopped is the default no-op.
func (b *StartStrategyBase) TurnStopped() {}

// Setup is the default no-op.
func (b *StartStrategyBase) Setup(processor.Setup) error { return nil }

// Events is where the strategy reports what it does, for the strategies that
// declare events of their own, such as WakePhraseStart.
func (b *StartStrategyBase) Events() *event.Registry { return &b.events }

// Cleanup is the default no-op. It does not wait for the handlers of the
// strategy's events: one still running is left to finish on its own.
func (b *StartStrategyBase) Cleanup() {}

// Push sends a frame through the user aggregator, in dir.
func (b *StartStrategyBase) Push(f frames.Frame, dir processor.Direction) {
	if b.env.push != nil {
		b.env.push(f, dir)
	}
}

// BroadcastFrame builds one frame per direction and sends them both ways
// through the user aggregator. It takes a constructor so the two directions never share an
// instance.
func (b *StartStrategyBase) BroadcastFrame(build func() frames.Frame) {
	if b.env.broadcast != nil {
		b.env.broadcast(build)
	}
}

// ResolvesProposedTurnStartFrames reports whether this strategy resolves
// proposals into turn starts.
//
// A ProposedUserStartedSpeakingFrame is a request for a decision, so a strategy
// that acts on one consumes it: the frame stops traveling, and no resolver
// further along decides the same turn a second time. Override to true in a
// strategy that handles that frame.
func (b *StartStrategyBase) ResolvesProposedTurnStartFrames() bool { return false }

// RequiresVAD reports whether this strategy needs voice activity detection to
// work.
//
// The user aggregator runs a default VAD analyzer while an active strategy needs
// one and none was given. Override to true in a strategy that decides from
// VADUserStartedSpeakingFrame or VADUserStoppedSpeakingFrame.
func (b *StartStrategyBase) RequiresVAD() bool { return false }

// StartedOverrides overrides, for one turn, the flags the strategy was built
// with. A nil field keeps the configured value.
type StartedOverrides struct {
	// EnableInterruptions overrides whether an interruption is broadcast for
	// this turn. Set it false when something else in the pipeline has already
	// broadcast one.
	EnableInterruptions *bool
	// EnableUserSpeakingFrames overrides whether a UserStartedSpeakingFrame is
	// emitted for this turn. Set it false when something else in the pipeline
	// has already emitted it.
	EnableUserSpeakingFrames *bool
}

// ReportStarted reports that the user started, with the flags the strategy was
// built with.
//
// A strategy calls it when it decides the user's turn has started. The
// controller starts the turn on the first decision, or once every start
// strategy has decided in a StrategyModeAll list.
func (b *StartStrategyBase) ReportStarted() {
	b.ReportStartedOverriding(StartedOverrides{})
}

// ReportStartedOverriding reports that the user started, overriding the
// strategy's configured flags for this turn.
func (b *StartStrategyBase) ReportStartedOverriding(o StartedOverrides) {
	if b.env.started == nil {
		return
	}
	b.env.started(b.self, UserTurnStartedParams{
		EnableInterruptions:      boolOr(o.EnableInterruptions, boolOr(b.EnableInterruptions, true)),
		EnableUserSpeakingFrames: boolOr(o.EnableUserSpeakingFrames, boolOr(b.EnableUserSpeakingFrames, true)),
	})
}

// TriggerResetAggregation asks the user aggregator to drop the in-progress
// aggregation (e.g. pre-wake-phrase speech).
func (b *StartStrategyBase) TriggerResetAggregation() {
	if b.env.resetAggregation != nil {
		b.env.resetAggregation(b.self)
	}
}

// StopStrategy decides when the user's turn ends. Concrete strategies embed
// StopStrategyBase and implement Process.
type StopStrategy interface {
	// Process examines one frame; returning Stop short-circuits the stop chain.
	// Stop strategies usually return Continue and report a decision through
	// ReportStopped. It runs with the shared mutex held. An error ends the
	// frame's handling: the strategies after this one do not see the frame, and
	// the processor driving the strategies reports the error.
	Process(f frames.Frame) (ProcessFrameResult, error)
	// TurnStarted readies per-turn state when a turn begins.
	TurnStarted()
	// TurnStopped clears per-turn state, including any buffered speech, when a
	// turn ends.
	TurnStopped()
	// Setup hands the strategy the pipeline's configuration, which it knows
	// before any frame arrives.
	Setup(s processor.Setup) error
	// Cleanup releases resources (timers).
	Cleanup()
	// ResolvesProposedTurnStopFrames reports whether this strategy resolves
	// proposals into turn stops.
	ResolvesProposedTurnStopFrames() bool
	// RequiresVAD reports whether this strategy needs voice activity detection
	// to work.
	RequiresVAD() bool
	// WaitsForInference reports whether this strategy waits for the turn's
	// inference before deciding.
	WaitsForInference() bool
	// DecisionScheduled reports whether this strategy has a decision of its own
	// scheduled, which the stop timeout then waits for.
	DecisionScheduled() bool
	attach(self StopStrategy, env strategyEnv)
}

// TranscriptWaiter is an optional interface a stop strategy implements when it
// can be told whether to hold a turn open until a transcript arrives.
//
// A pipeline driven by a speech-to-speech service takes transcripts off the
// critical path: the service is answering the audio, so waiting on a transcript
// only delays the turn. The user aggregator flips this on the strategies that
// expose it when such a service announces itself.
type TranscriptWaiter interface {
	StopStrategy
	// WaitForTranscript reports whether the turn is held open for a transcript.
	WaitForTranscript() bool
	// SetWaitForTranscript changes it for the turns that follow.
	SetWaitForTranscript(wait bool)
}

// StopStrategyBase is embedded by every stop strategy.
type StopStrategyBase struct {
	// EnableUserSpeakingFrames broadcasts a UserStoppedSpeakingFrame on turn
	// stop. Nil leaves it on, so a strategy that embeds the base reports the
	// user stopping unless it says otherwise.
	EnableUserSpeakingFrames *bool
	env                      strategyEnv
	// self is the concrete strategy this base belongs to. See StartStrategyBase.
	self StopStrategy
}

func (b *StopStrategyBase) attach(self StopStrategy, env strategyEnv) {
	b.self, b.env = self, env.reportingThrough(self)
}

// TurnStarted is the default no-op.
func (b *StopStrategyBase) TurnStarted() {}

// TurnStopped is the default no-op.
func (b *StopStrategyBase) TurnStopped() {}

// Setup is the default no-op.
func (b *StopStrategyBase) Setup(processor.Setup) error { return nil }

// Cleanup is the default no-op.
func (b *StopStrategyBase) Cleanup() {}

// ResolvesProposedTurnStopFrames reports whether this strategy resolves
// proposals into turn stops.
//
// A ProposedUserStoppedSpeakingFrame is a request for a decision, so a strategy
// that acts on one consumes it: the frame stops traveling, and no resolver
// further along decides the same turn a second time. Override to true in a
// strategy that handles that frame, including one that holds the proposal for a
// while before deciding.
func (b *StopStrategyBase) ResolvesProposedTurnStopFrames() bool { return false }

// RequiresVAD reports whether this strategy needs voice activity detection to
// work.
//
// The user aggregator runs a default VAD analyzer while an active strategy needs
// one and none was given. Override to true in a strategy that decides from
// VADUserStartedSpeakingFrame or VADUserStoppedSpeakingFrame.
func (b *StopStrategyBase) RequiresVAD() bool { return false }

// WaitsForInference reports whether this strategy waits for the turn's
// inference before deciding.
//
// In a StrategyModeAll list, the turn's inference runs once every other stop
// strategy has decided, and this strategy then decides on it. Override to true
// in a strategy that decides from the turn's answer, such as one reading the
// LLM's turn-completion marker.
func (b *StopStrategyBase) WaitsForInference() bool { return false }

// DecisionScheduled reports whether this strategy has a decision of its own
// scheduled.
//
// While a stop strategy has one, the controller's stop timeout waits for it
// instead of ending the turn. Override to return true only while the strategy
// is sure to decide soon on its own, as when a timer of its own will fire, so
// a turn whose decision never comes still times out.
func (b *StopStrategyBase) DecisionScheduled() bool { return false }

// StoppedOverrides overrides, for one turn, the flags the strategy was built
// with. A nil field keeps the configured value.
type StoppedOverrides struct {
	// EnableUserSpeakingFrames overrides whether a UserStoppedSpeakingFrame is
	// emitted for this turn. Set it false when something else in the pipeline
	// has already emitted it.
	EnableUserSpeakingFrames *bool
	// ConfirmsSpeculation reports that this turn end confirms a speculative
	// reply that has already been generated, so the model must not run again.
	ConfirmsSpeculation bool
}

// ReportStopped reports that the user is done, with the flags the strategy was
// built with.
//
// A strategy calls it when it decides the user's turn has ended. The
// controller combines the stop strategies' decisions into the turn end, and
// runs the turn's inference itself once they have decided.
func (b *StopStrategyBase) ReportStopped() {
	b.ReportStoppedOverriding(StoppedOverrides{})
}

// ReportStoppedOverriding reports that the user is done, overriding the
// strategy's configured flags for this turn.
func (b *StopStrategyBase) ReportStoppedOverriding(o StoppedOverrides) {
	if b.env.stopped == nil {
		return
	}
	b.env.stopped(b.self, UserTurnStoppedParams{
		EnableUserSpeakingFrames: boolOr(o.EnableUserSpeakingFrames, boolOr(b.EnableUserSpeakingFrames, true)),
		ConfirmsSpeculation:      o.ConfirmsSpeculation,
	})
}

// StartSpeculation starts a speculative inference against a provisional
// conversation carrying the turn text the speculation names, for a turn that
// has not ended yet. The reply it produces is held until the turn is confirmed.
//
// The controller runs a turn's inference itself once the stop strategies have
// decided, so a strategy only calls this to answer ahead of that, as an eager
// end of turn does.
func (b *StopStrategyBase) StartSpeculation(s UserTurnSpeculation) {
	if b.env.inferenceTriggered != nil {
		b.env.inferenceTriggered(b.self, &s)
	}
}

// CancelSpeculation withdraws the speculation this strategy has in flight,
// whatever voided it: the service withdrawing its prediction, a committed
// transcript that does not match, or a turn that never resolved the speculation
// at all.
//
// It is broadcast the same way the turn end is. A withdrawal that took the
// queued path would reach a downstream gate after the turn end that follows it,
// and the gate would release the reply the withdrawal was meant to discard.
func (b *StopStrategyBase) CancelSpeculation() {
	if b.env.speculationCanceled != nil {
		b.env.speculationCanceled(b.self)
	}
}

// Push sends a frame to the neighbor in dir.
func (b *StopStrategyBase) Push(f frames.Frame, dir processor.Direction) {
	if b.env.push != nil {
		b.env.push(f, dir)
	}
}

// BroadcastFrame builds one frame per direction and sends them both ways. It
// takes a constructor so the two directions never share an instance.
func (b *StopStrategyBase) BroadcastFrame(build func() frames.Frame) {
	if b.env.broadcast != nil {
		b.env.broadcast(build)
	}
}

// After runs fn once d has passed, as a task of the session and with the turn
// state locked, as every Process call is. It returns what calls it off: call it
// with the turn state locked too, from Process, TurnStarted, TurnStopped,
// Cleanup or another function After runs. Calling it after fn has run does
// nothing.
//
// It is how a strategy decides on its own a while after a frame, as a silence
// timeout does, or holds a decision back, as a StopReportInterceptor does. A
// strategy the controller never attached has no session to run fn in, so fn
// never runs.
func (b *StopStrategyBase) After(d time.Duration, fn func()) (cancel func()) {
	return b.env.after(d, fn)
}

// StopReportInterceptor is an optional interface for a stop strategy built on
// another one. Every turn end the strategy underneath reports reaches
// InterceptStopped before the controller, which decides what becomes of it: it
// may hand it on at once, change it, hold it for a while, or drop it.
//
// A strategy embeds the one it builds on and implements InterceptStopped.
// report hands a decision on as the strategy underneath would have. Call it
// with the turn state locked: from InterceptStopped itself, or later from a
// function scheduled with After. A strategy that holds a report back cancels
// what it scheduled when the user speaks again, so the held report does not
// end the turn the user resumed.
//
// A strategy that embeds another interceptor and implements InterceptStopped
// again takes the reports first, and hands them on to the one it embeds by
// calling its InterceptStopped with report.
type StopReportInterceptor interface {
	StopStrategy
	// InterceptStopped takes the turn end the strategy underneath reported,
	// and calls report, now or later, with the decision to hand on.
	InterceptStopped(params UserTurnStoppedParams, report func(UserTurnStoppedParams))
}

// reportingThrough returns the environment with the turn ends reported in it
// handed to self first, when self intercepts them.
func (e strategyEnv) reportingThrough(self StopStrategy) strategyEnv {
	interceptor, ok := self.(StopReportInterceptor)
	if !ok || e.stopped == nil {
		return e
	}
	stopped := e.stopped
	e.stopped = func(s StopStrategy, params UserTurnStoppedParams) {
		interceptor.InterceptStopped(params, func(p UserTurnStoppedParams) { stopped(s, p) })
	}
	return e
}
