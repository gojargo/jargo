package turns_test

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor/turns"
)

// gracePeriodStop builds on the external strategy and holds every turn end it
// reports for a grace period, which the user resuming calls off.
type gracePeriodStop struct {
	*turns.ExternalStop
	grace   time.Duration
	pending func()
}

func (s *gracePeriodStop) Process(f frames.Frame) (turns.ProcessFrameResult, error) {
	if _, ok := f.(*frames.ProposedUserStartedSpeakingFrame); ok && s.pending != nil {
		cancel := s.pending
		s.pending = nil
		cancel()
	}
	return s.ExternalStop.Process(f)
}

func (s *gracePeriodStop) InterceptStopped(
	params turns.UserTurnStoppedParams, report func(turns.UserTurnStoppedParams),
) {
	if s.pending != nil {
		return
	}
	s.pending = s.After(s.grace, func() {
		s.pending = nil
		report(params)
	})
}

// TestAStrategyBuiltOnAnotherCanDelayTheTurnEnd covers a strategy written
// outside the package that shifts when the turn ends: it holds the end the
// strategy underneath reports, keeps the turn open when the user resumes
// within the grace period, and lets the end through once the user falls
// silent for long enough, with the emission setting the strategy underneath
// decided.
func TestAStrategyBuiltOnAnotherCanDelayTheTurnEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stop := &gracePeriodStop{
			ExternalStop: turns.NewExternalStop(turns.ExternalStopConfig{}),
			grace:        200 * time.Millisecond,
		}
		var _ turns.StopReportInterceptor = stop
		h := newHarness(t, turns.UserTurnStrategies{
			Start: []turns.StartStrategy{turns.NewExternalStart(turns.ExternalStartConfig{})},
			Stop:  []turns.StopStrategy{stop},
		}, turns.UserTurnStrategiesParams{}, 0)
		stops := func() []stopEvent {
			var out []stopEvent
			h.read(func() { out = append(out, h.stops...) })
			return out
		}

		h.send(frames.NewProposedUserStartedSpeakingFrame(),
			frames.NewTranscriptionFrame("Hello!", "", "now"),
			frames.NewProposedUserStoppedSpeakingFrame())
		// The external strategy alone would have ended the turn by now; this one
		// holds it.
		if got := stops(); len(got) != 0 {
			t.Fatalf("turn ended at once: %+v", got)
		}

		// Resuming within the grace period keeps the turn open.
		h.send(frames.NewProposedUserStartedSpeakingFrame())
		time.Sleep(300 * time.Millisecond)
		if got := stops(); len(got) != 0 {
			t.Fatalf("turn ended although the user resumed: %+v", got)
		}

		// Falling silent again lets the delayed end through, still carrying the
		// emission setting the strategy underneath decided.
		h.send(frames.NewProposedUserStoppedSpeakingFrame())
		time.Sleep(300 * time.Millisecond)
		got := stops()
		if len(got) != 1 {
			t.Fatalf("turn ends = %d, want 1", len(got))
		}
		if !got[0].params.EnableUserSpeakingFrames {
			t.Error("the delayed turn end does not emit the user's speaking frames")
		}
		if got[0].strategy != stop {
			t.Errorf("turn end attributed to %T, want the strategy built on top", got[0].strategy)
		}
	})
}

// holdingEagerStop builds on the eager strategy and keeps every turn end it is
// handed.
type holdingEagerStop struct {
	*turns.EagerStop
	held []turns.UserTurnStoppedParams
}

func (s *holdingEagerStop) InterceptStopped(
	params turns.UserTurnStoppedParams, _ func(turns.UserTurnStoppedParams),
) {
	s.held = append(s.held, params)
}

// TestAStrategyBuiltOnTheEagerOneTakesItsReports covers the eager strategy,
// which wraps another one: a strategy built on it is handed the turn ends the
// strategy underneath reports, and one it keeps never ends the turn.
func TestAStrategyBuiltOnTheEagerOneTakesItsReports(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stop := &holdingEagerStop{EagerStop: turns.NewEagerStop(turns.EagerStopConfig{})}
		h := newHarness(t, turns.UserTurnStrategies{
			Start: []turns.StartStrategy{turns.NewExternalStart(turns.ExternalStartConfig{})},
			Stop:  []turns.StopStrategy{stop},
		}, turns.UserTurnStrategiesParams{}, 0)

		h.send(frames.NewProposedUserStartedSpeakingFrame(),
			frames.NewTranscriptionFrame("Hello!", "", "now"),
			frames.NewProposedUserStoppedSpeakingFrame())

		h.read(func() {
			if len(stop.held) != 1 {
				t.Fatalf("reports handed over = %d, want 1", len(stop.held))
			}
			if len(h.stops) != 0 {
				t.Fatalf("a kept report ended the turn: %+v", h.stops)
			}
		})
	})
}

// delayingEagerStop builds on the eager strategy and lets every turn end it is
// handed through after a pause.
type delayingEagerStop struct {
	*turns.EagerStop
	pause time.Duration
}

func (s *delayingEagerStop) InterceptStopped(
	params turns.UserTurnStoppedParams, report func(turns.UserTurnStoppedParams),
) {
	s.After(s.pause, func() { report(params) })
}

// A strategy built on the eager one can hold a turn end back and let it
// through later.
func TestAStrategyBuiltOnTheEagerOneCanDelayTheTurnEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stop := &delayingEagerStop{
			EagerStop: turns.NewEagerStop(turns.EagerStopConfig{}),
			pause:     150 * time.Millisecond,
		}
		h := newHarness(t, turns.UserTurnStrategies{
			Start: []turns.StartStrategy{turns.NewExternalStart(turns.ExternalStartConfig{})},
			Stop:  []turns.StopStrategy{stop},
		}, turns.UserTurnStrategiesParams{}, 0)
		ends := func() (n int) {
			h.read(func() { n = len(h.stops) })
			return n
		}

		h.send(frames.NewProposedUserStartedSpeakingFrame(),
			frames.NewTranscriptionFrame("Hello!", "", "now"),
			frames.NewProposedUserStoppedSpeakingFrame())
		if n := ends(); n != 0 {
			t.Fatalf("turn ends at once = %d, want none while the end is held", n)
		}
		time.Sleep(400 * time.Millisecond)
		if n := ends(); n != 1 {
			t.Fatalf("turn ends = %d, want the held one let through", n)
		}
	})
}
