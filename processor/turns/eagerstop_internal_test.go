package turns

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/tasks"
)

func withdrawals(sp *spy) int {
	sp.mu.Lock()
	defer sp.mu.Unlock()
	return sp.withdrawals
}

// A turn boundary the service did not resolve, a fresh turn starting over a
// live prediction, still withdraws it, or the reply would stay held until its
// timeout. It is withdrawn once: a second boundary has nothing left to
// withdraw.
func TestEagerStopANewTurnWithdrawsASpeculationLeftInFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewEagerStop(EagerStopConfig{})
		sp := attachStop(s)
		cleanupStop(t, sp, s)

		sp.sendStop(s, frames.NewEagerTranscriptionFrame("book a flight", "user", ""))
		sp.mu.Lock()
		s.TurnStarted()
		sp.mu.Unlock()
		if n := withdrawals(sp); n != 1 {
			t.Fatalf("withdrawals = %d after the new turn, want 1", n)
		}

		sp.mu.Lock()
		s.TurnStopped()
		sp.mu.Unlock()
		if n := withdrawals(sp); n != 1 {
			t.Errorf("withdrawals = %d after the second boundary, want still 1", n)
		}
	})
}

// Cleaning up stops the clock on a speculation: no task is left behind, and the
// timeout never withdraws it.
func TestEagerStopCleanupStopsTheSpeculationTimer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tm := tasks.NewManager(nil)
		s := NewEagerStop(EagerStopConfig{SpeculationTimeout: 100 * time.Millisecond})
		sp := newSpy()
		env := sp.env()
		env.later = func(name string, d time.Duration, fn func()) func() {
			return callLater(t.Context(), tm, name, d, fn)
		}
		s.attach(s, env)

		sp.sendStop(s, frames.NewEagerTranscriptionFrame("book a flight", "user", ""))
		sp.mu.Lock()
		s.Cleanup()
		sp.mu.Unlock()

		eventually(t, func() bool { return len(tm.CurrentTasks()) == 0 }, time.Second,
			"the speculation timer outlived the cleanup")
		time.Sleep(200 * time.Millisecond)
		if n := withdrawals(sp); n != 0 {
			t.Errorf("withdrawals = %d, want none after the cleanup", n)
		}
	})
}
