package turns

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
)

// The events a UserTurnProcessor raises around each turn it decides.
const (
	// EventUserTurnStarted fires when a user turn starts, carrying the
	// StartStrategy that decided it began.
	//
	//	events.On(p.Events(), turns.EventUserTurnStarted,
	//	    func(ctx context.Context, s turns.StartStrategy) { … })
	EventUserTurnStarted = "on_user_turn_started"
	// EventUserTurnInferenceTriggered fires when there is enough signal to start
	// LLM inference, carrying the StopStrategy that decided. It fires together
	// with EventUserTurnStopped for most strategies, and alone when the turn's
	// end waits for a decision on the inference, or for an eager end of turn to
	// be confirmed.
	EventUserTurnInferenceTriggered = "on_user_turn_inference_triggered"
	// EventUserTurnStopped fires when a user turn is semantically final,
	// carrying the StopStrategy that decided. It is nil when nothing decided:
	// the turn was closed because no strategy did.
	EventUserTurnStopped = "on_user_turn_stopped"
	// EventUserTurnResumed fires when the user starts speaking again in an open
	// turn, after they stopped or after the turn's inference was triggered. It
	// carries the UserTurnResumedParams, which say whether the turn interrupts
	// the bot and whether that inference was triggered.
	//
	//	events.On(p.Events(), turns.EventUserTurnResumed,
	//	    func(ctx context.Context, params turns.UserTurnResumedParams) { … })
	EventUserTurnResumed = "on_user_turn_resumed"
	// EventUserTurnStopTimeout fires when the stop timeout ends a user turn its
	// stop strategies did not end. It carries no argument.
	EventUserTurnStopTimeout = "on_user_turn_stop_timeout"
	// EventUserTurnIdle fires when the user has been idle, with no background
	// work in progress, for the configured timeout. A UserTurnIdleFrame is
	// broadcast with it. It carries no argument.
	EventUserTurnIdle = "on_user_turn_idle"
	// EventUserWaiting fires when the user has waited quietly on background
	// work for the configured timeout. A UserWaitingFrame is broadcast with it.
	// It carries no argument.
	EventUserWaiting = "on_user_waiting"
)

// UserTurnProcessor manages the user-turn lifecycle as a processor of its own.
//
// It drives a UserTurnController, which runs the configured start and stop
// strategies, and a UserIdleController. What reaches the pipeline (the user
// speaking frames, the interruption) depends on which strategy decided and what
// it asked for.
//
// Use it where the turn decision has to be made once and shared: several
// aggregators fanning off one turn, or a pipeline that wants the decision at a
// particular point rather than inside the aggregator. Where one aggregator owns
// the turn, configure the strategies on it instead with
// aggregators.WithTurns, which keeps the decision on the same frames as the
// aggregation.
type UserTurnProcessor struct {
	*processor.Base
	turn *UserTurnController
	idle *UserIdleController
}

// NewUserTurnProcessor builds a turn processor from the given configuration.
func NewUserTurnProcessor(cfg Config) *UserTurnProcessor {
	p := &UserTurnProcessor{}
	p.Base = processor.New("UserTurnProcessor", p)
	for _, name := range []string{
		EventUserTurnStarted, EventUserTurnInferenceTriggered, EventUserTurnStopped,
		EventUserTurnResumed, EventUserTurnStopTimeout, EventUserTurnIdle, EventUserWaiting,
	} {
		// Asynchronous: a handler may do anything, and the turn must not wait on
		// whatever is listening to it.
		p.Events().Register(name, false)
	}

	p.turn = NewUserTurnControllerWithParams(cfg.Strategies, cfg.StrategiesParams, cfg.StopTimeout)
	onIdle := func(ctx context.Context, c *UserIdleController) error {
		quiet := c.QuietSecs()
		_ = p.BroadcastFrame(ctx, func() frames.Frame { return frames.NewUserTurnIdleFrame(quiet) })
		p.Events().Call(ctx, EventUserTurnIdle, p)
		if cfg.OnIdle == nil {
			return nil
		}
		return cfg.OnIdle(ctx, c)
	}
	onWaiting := func(ctx context.Context, c *UserIdleController) error {
		quiet := c.QuietSecs()
		_ = p.BroadcastFrame(ctx, func() frames.Frame { return frames.NewUserWaitingFrame(quiet) })
		p.Events().Call(ctx, EventUserWaiting, p)
		if cfg.OnWaiting == nil {
			return nil
		}
		return cfg.OnWaiting(ctx, c)
	}
	p.idle = NewUserIdleController(IdleConfig{
		Timeout: cfg.IdleTimeout, Callback: onIdle,
		WaitingTimeout: cfg.WaitingTimeout, WaitingCallback: onWaiting,
		OnClientConnected: cfg.IdleOnClientConnected,
	})
	p.turn.SetHooks(ControllerHooks{
		Started:             p.onTurnStarted,
		Stopped:             p.onTurnStopped,
		InferenceTriggered:  p.onInferenceTriggered,
		SpeculationCanceled: p.onSpeculationCanceled,
		Resumed:             p.onTurnResumed,
		StopTimeout:         p.onStopTimeout,
		Push: func(ctx context.Context, f frames.Frame, dir processor.Direction) {
			_ = p.PushFrame(ctx, f, dir)
		},
		Broadcast: func(ctx context.Context, build func() frames.Frame) {
			_ = p.BroadcastFrame(ctx, build)
		},
	})
	return p
}

// Controller is the turn controller this processor drives, so a caller can read
// the strategies in force or replace them.
func (p *UserTurnProcessor) Controller() *UserTurnController { return p.turn }

// Setup wires the controllers.
func (p *UserTurnProcessor) Setup(ctx context.Context, s processor.Setup) error {
	if err := p.Base.Setup(ctx, s); err != nil {
		return err
	}
	p.idle.Setup(ctx, p)
	return p.turn.Setup(ctx, s)
}

// Cleanup releases what the controllers hold. It is the one call that happens
// exactly once, which is why releasing a shared strategy belongs here rather
// than at the end of the session: an ordinary session ends and is then torn
// down, and a controller releasing what it took twice hands it back once more
// than it took it.
func (p *UserTurnProcessor) Cleanup(ctx context.Context) error {
	p.turn.Cleanup()
	p.idle.Cleanup()
	return p.Base.Cleanup(ctx)
}

// ProcessFrame gives each frame to the controllers and forwards it.
//
// The frame is forwarded before the controllers see it, so the decisions they
// raise are queued behind the frame that caused them rather than ahead of it.
func (p *UserTurnProcessor) ProcessFrame(
	ctx context.Context, f frames.Frame, dir processor.Direction,
) error {
	if err := p.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	if err := p.forward(ctx, f, dir); err != nil {
		return err
	}
	if err := p.turn.Process(f); err != nil {
		return err
	}
	p.idle.Process(f)
	return nil
}

// forward sends the frame on, except a proposal this processor's own strategies
// resolve: a proposal is resolved once, and forwarding one would let a resolver
// further down the pipeline decide the same turn a second time.
func (p *UserTurnProcessor) forward(
	ctx context.Context, f frames.Frame, dir processor.Direction,
) error {
	switch f.(type) {
	case *frames.StartFrame:
		if err := p.PushFrame(ctx, f, dir); err != nil {
			return err
		}
		p.turn.Start()
		return nil
	case *frames.ProposedUserStartedSpeakingFrame:
		if p.turn.ResolvesProposedTurnStartFrames() {
			return nil
		}
	case *frames.ProposedUserStoppedSpeakingFrame:
		if p.turn.ResolvesProposedTurnStopFrames() {
			return nil
		}
	case *frames.EndFrame:
		// The session is over, so the controllers' timers stop here rather than
		// waiting for teardown: left running they report what ending looks like
		// rather than anything real. What the controllers hold may be shared and
		// is released in Cleanup instead, the one call that happens exactly once.
		// The frame is forwarded first so nothing is held up behind them.
		if err := p.PushFrame(ctx, f, dir); err != nil {
			return err
		}
		p.stopControllers()
		return nil
	case *frames.CancelFrame:
		// A cancel tears the pipeline down at once, so the timers stop before the
		// frame goes on and none of them fires in between.
		p.stopControllers()
		return p.PushFrame(ctx, f, dir)
	}
	return p.PushFrame(ctx, f, dir)
}

// stopControllers stops the controllers' timers at the end of the session.
func (p *UserTurnProcessor) stopControllers() {
	p.turn.Stop()
	p.idle.Stop()
}

// Push implements Emitter, so the idle controller's callback can reach the
// pipeline.
func (p *UserTurnProcessor) Push(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	return p.PushFrame(ctx, f, dir)
}

// BroadcastFrame, which Emitter also requires, is promoted from processor.Base.

// onTurnStarted announces the turn the strategies opened.
func (p *UserTurnProcessor) onTurnStarted(
	ctx context.Context, strategy StartStrategy, params UserTurnStartedParams,
) {
	slog.Debug("user started speaking", "processor", p.Name(), "strategy", strategyName(strategy))
	if params.EnableUserSpeakingFrames {
		_ = p.BroadcastFrame(ctx, func() frames.Frame { return frames.NewUserStartedSpeakingFrame() })
	}
	// The idle watchdog tracks the turn whether or not the frame was emitted.
	p.idle.Process(frames.NewUserStartedSpeakingFrame())
	if params.EnableInterruptions {
		_ = p.BroadcastInterruption(ctx)
	}
	p.Events().Call(ctx, EventUserTurnStarted, p, strategy)
}

// onTurnStopped announces the turn the strategies closed.
func (p *UserTurnProcessor) onTurnStopped(
	ctx context.Context, strategy StopStrategy, params UserTurnStoppedParams,
) {
	slog.Debug("user stopped speaking", "processor", p.Name(), "strategy", strategyName(strategy))
	if params.EnableUserSpeakingFrames {
		_ = p.BroadcastFrame(ctx, func() frames.Frame { return frames.NewUserStoppedSpeakingFrame() })
	}
	p.idle.Process(frames.NewUserStoppedSpeakingFrame())
	p.Events().Call(ctx, EventUserTurnStopped, p, strategy)
}

// onInferenceTriggered reports that there is enough to answer on.
func (p *UserTurnProcessor) onInferenceTriggered(
	ctx context.Context, strategy StopStrategy, speculation *UserTurnSpeculation,
) {
	slog.Debug("user turn inference triggered",
		"processor", p.Name(), "strategy", strategyName(strategy),
		"speculative", speculation != nil)
	p.Events().Call(ctx, EventUserTurnInferenceTriggered, p, strategy)
}

// onSpeculationCanceled withdraws a speculative reply, so the gate holding it
// discards it. It is broadcast rather than pushed, so it reaches that gate ahead
// of the turn end that may follow: arriving after, it would find the reply
// already released.
func (p *UserTurnProcessor) onSpeculationCanceled(ctx context.Context) {
	slog.Debug("withdrawing the speculative reply", "processor", p.Name())
	_ = p.BroadcastFrame(ctx, func() frames.Frame { return frames.NewUserTurnResponseCancelFrame() })
}

// onTurnResumed reports the user speaking again in an open turn.
func (p *UserTurnProcessor) onTurnResumed(ctx context.Context, params UserTurnResumedParams) {
	p.Events().Call(ctx, EventUserTurnResumed, p, params)
}

// onStopTimeout reports a turn closed because no strategy closed it.
func (p *UserTurnProcessor) onStopTimeout(ctx context.Context) {
	p.Events().Call(ctx, EventUserTurnStopTimeout, p)
}

// strategyName names a strategy for a log line, and says so when nothing
// decided.
func strategyName(s any) string {
	if s == nil {
		return "none"
	}
	return fmt.Sprintf("%T", s)
}

var _ Emitter = (*UserTurnProcessor)(nil)
