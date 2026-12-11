package observers

import (
	"context"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/processor"
)

// Settle waits for the handlers of the events o raised so far to finish, for a
// test that reports frames to an observer by hand and then reads what its
// handlers recorded. An observer raising no events returns at once.
func Settle(o processor.Observer) {
	var r *event.Registry
	switch o := o.(type) {
	case *TurnTracking:
		r = &o.Registry
	case *UserBotLatency:
		r = &o.Registry
	case *StartupTiming:
		r = &o.Registry
	case *BotSpeech:
		r = &o.Registry
	case *Errors:
		r = &o.Registry
	case *FunctionCalls:
		r = &o.Registry
	case *Speaking:
		r = &o.Registry
	case *ServiceMetrics:
		r = &o.Registry
	default:
		return
	}
	r.Cleanup(context.Background())
}

// HandleTurnStarted, HandleTurnEnded and HandleLatencyMeasured run what a
// TurnTrace does on the events of its trackers, for a test driving it directly.
func (o *TurnTrace) HandleTurnStarted(turn int) { o.handleTurnStarted(turn) }

func (o *TurnTrace) HandleTurnEnded(turn int, d time.Duration, interrupted bool) {
	o.handleTurnEnded(turn, d, interrupted)
}

func (o *TurnTrace) HandleLatencyMeasured(d time.Duration) { o.handleLatencyMeasured(d) }
