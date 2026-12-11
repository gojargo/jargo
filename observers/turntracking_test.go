package observers_test

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/observers"
	"github.com/gojargo/jargo/pipeline/pipelinetest"
	"github.com/gojargo/jargo/processor"
)

// turnEnd is one recorded end of a turn.
type turnEnd struct {
	turn        int
	interrupted bool
}

// turnRecorder collects the turn boundaries an observer reports, from whichever
// goroutine reports them: the turn-end timer fires on its own.
type turnRecorder struct {
	o       *observers.TurnTracking
	mu      sync.Mutex
	started []int
	ended   []turnEnd
	endSig  chan struct{}
}

func newTurnRecorder() *turnRecorder {
	return &turnRecorder{endSig: make(chan struct{}, 8)}
}

// track builds a TurnTracking observer with the given turn-end timeout, whose
// events the recorder records.
func (r *turnRecorder) track(timeout time.Duration) *observers.TurnTracking {
	r.o = observers.NewTurnTracking(observers.TurnTrackingConfig{TurnEndTimeout: new(timeout)})
	r.o.Add(observers.EventTurnStarted, func(_ context.Context, _ any, args ...any) {
		r.mu.Lock()
		defer r.mu.Unlock()
		turn, _ := args[0].(int)
		r.started = append(r.started, turn)
	})
	r.o.Add(observers.EventTurnEnded, func(_ context.Context, _ any, args ...any) {
		r.mu.Lock()
		turn, _ := args[0].(int)
		interrupted, _ := args[2].(bool)
		r.ended = append(r.ended, turnEnd{turn, interrupted})
		r.mu.Unlock()
		select {
		case r.endSig <- struct{}{}:
		default:
		}
	})
	return r.o
}

// snapshot is what the recorder holds once the handlers of the events raised so
// far have run.
func (r *turnRecorder) snapshot() ([]int, []turnEnd) {
	observers.Settle(r.o)
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]int(nil), r.started...), append([]turnEnd(nil), r.ended...)
}

// waitForEnd blocks until a turn ends, failing if none does.
func (r *turnRecorder) waitForEnd(t *testing.T) {
	t.Helper()
	select {
	case <-r.endSig:
	case <-time.After(3 * time.Second):
		t.Fatal("the turn never ended")
	}
}

// turnEndTimeoutTest is short enough to wait out in a test.
const turnEndTimeoutTest = 100 * time.Millisecond

// TestTurnTrackingEndsATurnAfterTheBotFinishes covers the ordinary end of a
// turn. The bot falling silent does not end it outright, because the bot may
// simply be between utterances; the turn ends once it has stayed silent for the
// turn-end timeout.
func TestTurnTrackingEndsATurnAfterTheBotFinishes(t *testing.T) {
	r := newTurnRecorder()
	o := r.track(turnEndTimeoutTest)

	push(o, frames.NewStartFrame(), processor.Downstream)
	push(o, frames.NewUserStartedSpeakingFrame(), processor.Downstream)
	push(o, frames.NewBotStartedSpeakingFrame(), processor.Upstream)
	push(o, frames.NewBotStoppedSpeakingFrame(), processor.Upstream)

	// The turn is still open: the bot may have more to say.
	if _, ended := r.snapshot(); len(ended) != 0 {
		t.Fatalf("ended = %+v, want none yet: the bot had only just stopped", ended)
	}

	r.waitForEnd(t)

	_, ended := r.snapshot()
	if len(ended) != 1 {
		t.Fatalf("ended = %+v, want one", ended)
	}
	if ended[0].interrupted {
		t.Error("the turn ended as interrupted, want a normal end: nobody barged in")
	}
}

// TestTurnTrackingRearmsWhileTheBotSpeaksInBursts covers a bot that pauses
// between utterances. Each new utterance cancels the pending end, so a reply
// delivered in pieces is one turn rather than several.
func TestTurnTrackingRearmsWhileTheBotSpeaksInBursts(t *testing.T) {
	r := newTurnRecorder()
	o := r.track(turnEndTimeoutTest)

	push(o, frames.NewStartFrame(), processor.Downstream)
	push(o, frames.NewUserStartedSpeakingFrame(), processor.Downstream)

	for range 3 {
		push(o, frames.NewBotStartedSpeakingFrame(), processor.Upstream)
		push(o, frames.NewBotStoppedSpeakingFrame(), processor.Upstream)
		// Less than the timeout, so the next utterance arrives before the turn
		// would have ended.
		time.Sleep(turnEndTimeoutTest / 4)
	}

	if _, ended := r.snapshot(); len(ended) != 0 {
		t.Fatalf("ended = %+v, want none: the bot kept speaking", ended)
	}

	r.waitForEnd(t)

	started, ended := r.snapshot()
	if len(ended) != 1 || ended[0].turn != 1 {
		t.Errorf("ended = %+v, want turn 1 once: the bursts were counted as separate turns", ended)
	}
	if len(started) != 1 {
		t.Errorf("started = %v, want one turn for the whole reply", started)
	}
}

// TestTurnTrackingCountsSpeechBeforeTheBotAsOneTurn covers a user who speaks
// again before getting an answer. The turn is still waiting on the bot, so the
// second utterance belongs to it rather than opening another.
func TestTurnTrackingCountsSpeechBeforeTheBotAsOneTurn(t *testing.T) {
	r := newTurnRecorder()
	o := r.track(turnEndTimeoutTest)

	push(o, frames.NewStartFrame(), processor.Downstream)
	push(o, frames.NewUserStartedSpeakingFrame(), processor.Downstream)
	push(o, frames.NewUserStartedSpeakingFrame(), processor.Downstream)

	started, ended := r.snapshot()
	if len(started) != 1 || started[0] != 1 {
		t.Errorf("started = %v, want just turn 1: the bot had not answered yet", started)
	}
	if len(ended) != 0 {
		t.Errorf("ended = %+v, want none", ended)
	}
}

// TestTurnTrackingFlushesTheOpenTurnOnShutdown covers the pipeline stopping with
// a turn still running. It is reported as interrupted, so a turn in progress is
// accounted for rather than lost.
func TestTurnTrackingFlushesTheOpenTurnOnShutdown(t *testing.T) {
	r := newTurnRecorder()
	o := r.track(turnEndTimeoutTest)

	push(o, frames.NewStartFrame(), processor.Downstream)
	push(o, frames.NewUserStartedSpeakingFrame(), processor.Downstream)
	push(o, frames.NewCancelFrame(), processor.Downstream)

	_, ended := r.snapshot()
	if len(ended) != 1 {
		t.Fatalf("ended = %+v, want the open turn flushed", ended)
	}
	if !ended[0].interrupted {
		t.Error("the flushed turn was reported as a normal end, want interrupted")
	}
}

// TestTurnTrackingIgnoresShutdownWithNoOpenTurn is the other side of that: with
// nothing running there is nothing to flush, and no turn is invented.
func TestTurnTrackingIgnoresShutdownWithNoOpenTurn(t *testing.T) {
	r := newTurnRecorder()
	o := r.track(turnEndTimeoutTest)

	push(o, frames.NewEndFrame(), processor.Downstream)

	started, ended := r.snapshot()
	if len(started) != 0 || len(ended) != 0 {
		t.Errorf("started = %v, ended = %+v, want neither: no turn was ever open", started, ended)
	}
}

// TestTurnTrackingStartsWithThePipelineAndEndsOnABargeIn covers the two ends of
// the common case: the first turn opens with the pipeline rather than waiting
// for the user, and a user talking over the bot ends that turn as interrupted
// and opens the next.
func TestTurnTrackingStartsWithThePipelineAndEndsOnABargeIn(t *testing.T) {
	r := newTurnRecorder()
	o := r.track(turnEndTimeoutTest)

	push(o, frames.NewStartFrame(), processor.Downstream)
	push(o, frames.NewBotStartedSpeakingFrame(), processor.Upstream)
	push(o, frames.NewUserStartedSpeakingFrame(), processor.Downstream)

	started, ended := r.snapshot()
	if len(started) != 2 || started[0] != 1 || started[1] != 2 {
		t.Fatalf("started turns = %v, want [1 2]", started)
	}
	if len(ended) != 1 || ended[0].turn != 1 || !ended[0].interrupted {
		t.Fatalf("ended = %+v, want turn 1 interrupted", ended)
	}
}

// TestTurnTrackingTimesTurnsOnThePipelineClock covers what a turn's duration
// means: the span between the frames that opened and closed it, taken from the
// pipeline clock rather than from when the observer happened to be told.
func TestTurnTrackingTimesTurnsOnThePipelineClock(t *testing.T) {
	var got time.Duration
	o := observers.NewTurnTracking(observers.TurnTrackingConfig{TurnEndTimeout: new(turnEndTimeoutTest)})
	o.Add(observers.EventTurnEnded, func(_ context.Context, _ any, args ...any) {
		if turn, _ := args[0].(int); turn == 1 {
			got, _ = args[1].(time.Duration)
		}
	})

	pushAt(o, frames.NewStartFrame(), processor.Downstream, time.Second)
	pushAt(o, frames.NewBotStartedSpeakingFrame(), processor.Upstream, 2*time.Second)
	pushAt(o, frames.NewUserStartedSpeakingFrame(), processor.Downstream, 4*time.Second)

	if got != 3*time.Second {
		t.Errorf("turn duration = %s, want 3s: the turn ran from 1s to 4s", got)
	}
}

// TestTurnTrackingEndsATimedOutTurnWhenTheBotFellSilent covers the turn-end
// timeout's effect on the duration. The wait exists to tell a pause between
// utterances apart from the end of the reply; it is not part of the turn, so a
// turn that ends on the timeout is measured to the moment the bot fell silent.
func TestTurnTrackingEndsATimedOutTurnWhenTheBotFellSilent(t *testing.T) {
	r := newTurnRecorder()
	var mu sync.Mutex
	var got time.Duration
	o := r.track(turnEndTimeoutTest)
	o.Add(observers.EventTurnEnded, func(_ context.Context, _ any, args ...any) {
		mu.Lock()
		defer mu.Unlock()
		got, _ = args[1].(time.Duration)
	})

	pushAt(o, frames.NewStartFrame(), processor.Downstream, time.Second)
	pushAt(o, frames.NewBotStartedSpeakingFrame(), processor.Upstream, 2*time.Second)
	pushAt(o, frames.NewBotStoppedSpeakingFrame(), processor.Upstream, 3*time.Second)

	r.waitForEnd(t)
	observers.Settle(o)

	mu.Lock()
	defer mu.Unlock()
	if got != 2*time.Second {
		t.Errorf("turn duration = %s, want 2s: the wait for more speech is not part of the turn", got)
	}
}

// TestTurnTrackingCleanupCancelsThePendingTurnEnd covers a pipeline torn down
// before the observer received its EndFrame or CancelFrame. Cleanup is the last
// chance to cancel the turn-end timer, which would otherwise end a turn after
// the run.
func TestTurnTrackingCleanupCancelsThePendingTurnEnd(t *testing.T) {
	r := newTurnRecorder()
	o := r.track(turnEndTimeoutTest)

	push(o, frames.NewStartFrame(), processor.Downstream)
	push(o, frames.NewBotStartedSpeakingFrame(), processor.Upstream)
	push(o, frames.NewBotStoppedSpeakingFrame(), processor.Upstream)

	if err := o.Cleanup(t.Context()); err != nil {
		t.Fatalf("Cleanup: %v", err)
	}
	time.Sleep(3 * turnEndTimeoutTest)

	if _, ended := r.snapshot(); len(ended) != 0 {
		t.Errorf("ended = %+v, want none after cleanup", ended)
	}
}

// TestTurnTrackingZeroTimeoutEndsTheTurnWhenTheBotStops checks a turn-end
// timeout of zero is a setting of its own: the turn ends as soon as the bot
// stops, rather than after the default wait.
func TestTurnTrackingZeroTimeoutEndsTheTurnWhenTheBotStops(t *testing.T) {
	r := newTurnRecorder()
	o := r.track(0)

	push(o, frames.NewStartFrame(), processor.Downstream)
	push(o, frames.NewUserStartedSpeakingFrame(), processor.Downstream)
	push(o, frames.NewBotStartedSpeakingFrame(), processor.Upstream)
	push(o, frames.NewBotStoppedSpeakingFrame(), processor.Upstream)

	select {
	case <-r.endSig:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("the turn did not end at once: zero waited for the default timeout")
	}
}

// turnEvents records the turn events an observer raises as upstream's tests
// write them.
func turnEvents(o *observers.TurnTracking) *[]string {
	var events []string
	event.On(&o.Registry, observers.EventTurnStarted, func(_ context.Context, turn int) {
		events = append(events, fmt.Sprintf("Turn %d started", turn))
	})
	o.Add(observers.EventTurnEnded, func(_ context.Context, _ any, args ...any) {
		turn, _ := args[0].(int)
		interrupted, _ := args[2].(bool)
		events = append(events, fmt.Sprintf("Turn %d ended (interrupted: %v)", turn, interrupted))
	})
	return &events
}

// TestTurnTrackingNormalConversationFlow covers two complete turns, the second
// starting while the first waits out its turn-end timeout: the user speaking
// inside that window ends the first turn, uninterrupted, and starts the next.
func TestTurnTrackingNormalConversationFlow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := observers.NewTurnTracking(observers.TurnTrackingConfig{TurnEndTimeout: new(200 * time.Millisecond)})
		events := turnEvents(o)

		pipelinetest.RunTest(t, processor.NewIdentityFilter(""), pipelinetest.Options{
			FramesToSend: []frames.Frame{
				// Turn 1
				frames.NewUserStartedSpeakingFrame(),
				frames.NewUserStoppedSpeakingFrame(),
				frames.NewBotStartedSpeakingFrame(),
				frames.NewBotStoppedSpeakingFrame(),
				pipelinetest.NewSleepFrame(50 * time.Millisecond), // < the turn-end timeout
				// Turn 2
				frames.NewUserStartedSpeakingFrame(), // New turn starts
				frames.NewUserStoppedSpeakingFrame(),
				frames.NewBotStartedSpeakingFrame(),
				frames.NewBotStoppedSpeakingFrame(),
				pipelinetest.NewSleepFrame(400 * time.Millisecond), // > the turn-end timeout
			},
			ExpectedDownFrames: []frames.Frame{
				&frames.UserStartedSpeakingFrame{},
				&frames.UserStoppedSpeakingFrame{},
				&frames.BotStartedSpeakingFrame{},
				&frames.BotStoppedSpeakingFrame{},
				&frames.UserStartedSpeakingFrame{},
				&frames.UserStoppedSpeakingFrame{},
				&frames.BotStartedSpeakingFrame{},
				&frames.BotStoppedSpeakingFrame{},
			},
			Observers: []processor.Observer{o},
		})

		want := []string{
			"Turn 1 started",
			"Turn 1 ended (interrupted: false)",
			"Turn 2 started",
			"Turn 2 ended (interrupted: false)",
		}
		if !slices.Equal(*events, want) {
			t.Errorf("events = %q, want %q", *events, want)
		}
	})
}

// TestTurnTrackingEndFrameWithNoActiveTurn covers an EndFrame arriving after
// the turn has already ended on its timeout: it ends nothing more.
func TestTurnTrackingEndFrameWithNoActiveTurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := observers.NewTurnTracking(observers.TurnTrackingConfig{TurnEndTimeout: new(200 * time.Millisecond)})
		events := turnEvents(o)

		pipelinetest.RunTest(t, processor.NewIdentityFilter(""), pipelinetest.Options{
			FramesToSend: []frames.Frame{
				// Complete a turn normally
				frames.NewUserStartedSpeakingFrame(),
				frames.NewUserStoppedSpeakingFrame(),
				frames.NewBotStartedSpeakingFrame(),
				frames.NewBotStoppedSpeakingFrame(),
				pipelinetest.NewSleepFrame(400 * time.Millisecond), // Let turn end naturally due to timeout
				// RunTest sends the EndFrame when no turn is active
			},
			ExpectedDownFrames: []frames.Frame{
				&frames.UserStartedSpeakingFrame{},
				&frames.UserStoppedSpeakingFrame{},
				&frames.BotStartedSpeakingFrame{},
				&frames.BotStoppedSpeakingFrame{},
			},
			Observers:    []processor.Observer{o},
			SendEndFrame: new(true),
		})

		// Only the turn that ended on its timeout: the EndFrame adds no end.
		want := []string{
			"Turn 1 started",
			"Turn 1 ended (interrupted: false)",
		}
		if !slices.Equal(*events, want) {
			t.Errorf("events = %q, want %q", *events, want)
		}
	})
}
