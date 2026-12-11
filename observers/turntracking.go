package observers

import (
	"context"
	"sync"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
)

// The events a TurnTracking observer raises. Attach handlers with its Add:
//
//	tracker.Add(observers.EventTurnEnded, func(ctx context.Context, _ any, args ...any) {
//		turn, _ := args[0].(int)
//		d, _ := args[1].(time.Duration)
//		interrupted, _ := args[2].(bool)
//		…
//	})
//
// Each handler runs as a task of its own (see package event).
const (
	// EventTurnStarted fires when a turn begins, with the 1-based turn number
	// (an int).
	EventTurnStarted = "on_turn_started"
	// EventTurnEnded fires when a turn ends, with the turn number (an int), how
	// long it lasted (a time.Duration) and whether an interruption cut it short
	// (a bool).
	EventTurnEnded = "on_turn_ended"
)

// TurnTrackingConfig configures a TurnTracking observer.
type TurnTrackingConfig struct {
	// TurnEndTimeout is how long after the bot stops speaking a turn ends. Nil
	// uses 2.5s, and zero ends it as soon as the bot stops. The delay lets a turn
	// survive a brief gap between bot utterances (an HTTP TTS boundary, a
	// function call) without splitting into two turns.
	TurnEndTimeout *time.Duration
}

// TurnTracking tracks conversational turns. The first turn starts with the
// pipeline; a turn ends when the bot finishes speaking (after TurnEndTimeout) or
// is interrupted by the user, at which point the next turn starts. It raises
// EventTurnStarted and EventTurnEnded.
//
// A turn is timed on the pipeline clock, from the frame that opened it to the
// frame that closed it. A turn ended by the timeout is therefore measured to the
// moment the bot fell silent, not to the moment the timer fired: the wait exists
// to tell a pause apart from an ending, and it is not part of the turn.
type TurnTracking struct {
	event.Registry

	cfg TurnTrackingConfig

	mu       sync.Mutex
	active   bool
	botTalk  bool
	botSpoke bool
	count    int
	start    time.Duration
	timer    *time.Timer
}

// NewTurnTracking builds a TurnTracking observer.
func NewTurnTracking(cfg TurnTrackingConfig) *TurnTracking {
	if cfg.TurnEndTimeout == nil {
		cfg.TurnEndTimeout = new(defaultTurnEndTimeout)
	}
	o := &TurnTracking{cfg: cfg}
	o.Register(EventTurnStarted, false)
	o.Register(EventTurnEnded, false)
	return o
}

// ObserveEveryPush implements processor.EveryPushObserver: a frame is counted
// once, on its first push.
func (o *TurnTracking) ObserveEveryPush() bool { return false }

// OnPushFrame implements processor.Observer.
func (o *TurnTracking) OnPushFrame(data processor.FramePushed) {
	f, dir := data.Frame, data.Direction
	if skipBroadcastSibling(f, dir) {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	switch f.(type) {
	case *frames.StartFrame:
		if o.count == 0 {
			o.startTurn(data.Timestamp)
		}
	case *frames.UserStartedSpeakingFrame:
		o.userStarted(data.Timestamp)
	case *frames.BotStartedSpeakingFrame:
		o.botTalk = true
		o.botSpoke = true
		o.cancelTimer()
	case *frames.BotStoppedSpeakingFrame:
		if o.botTalk {
			o.botTalk = false
			o.scheduleEnd(data.Timestamp)
		}
	case *frames.EndFrame, *frames.CancelFrame:
		o.cancelTimer()
		if o.active {
			o.endTurn(data.Timestamp, true)
		}
	}
}

// Cleanup cancels the pending turn-end timer, then waits for the event handlers
// still running. It implements processor.CleanupObserver.
//
// The pipeline can be torn down before this observer receives its EndFrame or
// CancelFrame, and the timer would then fire on a finished pipeline, ending a
// turn after the run, while its callback keeps the pipeline in memory.
func (o *TurnTracking) Cleanup(ctx context.Context) error {
	o.mu.Lock()
	o.cancelTimer()
	o.mu.Unlock()
	o.Registry.Cleanup(ctx)
	return nil
}

// userStarted advances the turn state when the user starts speaking, ending the
// current turn (as an interruption while the bot speaks, or normally after it
// has spoken) and beginning a new one.
func (o *TurnTracking) userStarted(at time.Duration) {
	switch {
	case o.botTalk:
		o.cancelTimer()
		o.endTurn(at, true)
		o.botTalk = false
		o.startTurn(at)
	case o.active && o.botSpoke:
		o.cancelTimer()
		o.endTurn(at, false)
		o.startTurn(at)
	case !o.active:
		o.startTurn(at)
	}
}

func (o *TurnTracking) startTurn(at time.Duration) {
	o.active = true
	o.botSpoke = false
	o.count++
	o.start = at
	o.Call(context.Background(), EventTurnStarted, o, o.count)
}

func (o *TurnTracking) endTurn(at time.Duration, interrupted bool) {
	if !o.active {
		return
	}
	d := at - o.start
	o.active = false
	o.Call(context.Background(), EventTurnEnded, o, o.count, d, interrupted)
}

// scheduleEnd arms the turn-end timer for the current turn, to end it as of at,
// the moment the bot fell silent. The turn-number guard makes a late fire a
// no-op if a new turn has since started.
//
// The timer fires on a goroutine of its own, so the turn is ended through the
// loop of the session the observer is told about, as one step among its tasks.
func (o *TurnTracking) scheduleEnd(at time.Duration) {
	o.cancelTimer()
	turn := o.count
	loop := tasks.Current().Loop()
	o.timer = time.AfterFunc(*o.cfg.TurnEndTimeout, func() {
		loop.Run(func() {
			o.mu.Lock()
			defer o.mu.Unlock()
			if o.active && !o.botTalk && o.count == turn {
				o.endTurn(at, false)
				o.timer = nil
			}
		})
	})
}

func (o *TurnTracking) cancelTimer() {
	if o.timer != nil {
		o.timer.Stop()
		o.timer = nil
	}
}

// Compile-time interface checks.
var (
	_ processor.Observer        = (*TurnTracking)(nil)
	_ processor.CleanupObserver = (*TurnTracking)(nil)
)
