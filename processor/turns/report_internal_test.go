package turns

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/frames"
)

// Strategies report their decisions, and the controller combines them. These
// cover what the external and eager strategies report, and the deprecated
// names the reports had.

// openExternalTurn attaches s to a spy and opens a turn on it.
func openExternalTurn(t *testing.T, s StopStrategy) *spy {
	t.Helper()
	sp := attachStop(s)
	sp.mu.Lock()
	s.TurnStarted()
	sp.mu.Unlock()
	t.Cleanup(func() {
		sp.mu.Lock()
		s.Cleanup()
		sp.mu.Unlock()
	})
	return sp
}

// say is the service hearing the user say text.
func say(sp *spy, s StopStrategy, text string) {
	sp.sendStop(s, frames.NewProposedUserStartedSpeakingFrame())
	sp.sendStop(s, transcript(text))
	sp.sendStop(s, frames.NewProposedUserStoppedSpeakingFrame())
}

func TestExternalStopNoDecisionsWhileNoTurnIsOpen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewExternalStop(ExternalStopConfig{Timeout: 50 * time.Millisecond, WaitForTranscript: new(bool)})
		sp := attachStop(s)
		defer s.Cleanup()

		// Never started a turn: nothing decides.
		time.Sleep(300 * time.Millisecond)
		if sp.stops() != 0 {
			t.Fatalf("stops = %d between turns, want 0", sp.stops())
		}

		// Once a turn opens, the stop signal ends it.
		sp.mu.Lock()
		s.TurnStarted()
		sp.mu.Unlock()
		sp.sendStop(s, frames.NewProposedUserStoppedSpeakingFrame())
		if sp.stops() != 1 {
			t.Fatalf("stops = %d, want 1", sp.stops())
		}
	})
}

func TestExternalStopDecidesOnceWhileTheTurnStaysOpen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewExternalStop(ExternalStopConfig{Timeout: 50 * time.Millisecond})
		sp := openExternalTurn(t, s)

		say(sp, s, "Hello!")
		time.Sleep(300 * time.Millisecond)

		if sp.stops() != 1 {
			t.Fatalf("decisions = %d, want 1", sp.stops())
		}
	})
}

// The VAD hearing a cough clears the controller's decisions, so the strategy
// decides again after it.
func TestExternalStopSpeechTheServiceDidNotHearLetsItDecideAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewExternalStop(ExternalStopConfig{Timeout: 50 * time.Millisecond})
		sp := openExternalTurn(t, s)
		say(sp, s, "Hello!")

		sp.sendStop(s, frames.NewVADUserStartedSpeakingFrame(0, time.Now()))
		sp.sendStop(s, frames.NewVADUserStoppedSpeakingFrame(0, time.Now()))

		if sp.stops() != 2 {
			t.Fatalf("decisions = %d, want 2", sp.stops())
		}
	})
}

func TestExternalStopSpeechTheServiceHeardWaitsForItsStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewExternalStop(ExternalStopConfig{Timeout: 50 * time.Millisecond})
		sp := openExternalTurn(t, s)
		say(sp, s, "Hello!")

		sp.sendStop(s, frames.NewProposedUserStartedSpeakingFrame())
		sp.sendStop(s, frames.NewVADUserStartedSpeakingFrame(0, time.Now()))
		sp.sendStop(s, frames.NewVADUserStoppedSpeakingFrame(0, time.Now()))
		if sp.stops() != 1 {
			t.Fatalf("decisions = %d, want 1 until the service hears the user stop", sp.stops())
		}

		sp.sendStop(s, frames.NewProposedUserStoppedSpeakingFrame())
		if sp.stops() != 2 {
			t.Fatalf("decisions = %d, want 2", sp.stops())
		}
	})
}

func TestExternalStopNewTextAfterTheDecisionGetsADecisionOfItsOwn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewExternalStop(ExternalStopConfig{Timeout: 50 * time.Millisecond})
		sp := openExternalTurn(t, s)
		say(sp, s, "Book a flight")

		sp.sendStop(s, transcript(" to Boston"))
		time.Sleep(150 * time.Millisecond)

		if sp.stops() != 2 {
			t.Fatalf("decisions = %d, want 2", sp.stops())
		}
	})
}

func TestExternalStopATranscriptionInPiecesAfterTheStopGetsOneDecision(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewExternalStop(ExternalStopConfig{Timeout: 100 * time.Millisecond})
		sp := openExternalTurn(t, s)
		sp.sendStop(s, frames.NewProposedUserStartedSpeakingFrame())
		sp.sendStop(s, frames.NewProposedUserStoppedSpeakingFrame())

		sp.sendStop(s, transcript("Book a flight"))
		time.Sleep(50 * time.Millisecond)
		sp.sendStop(s, transcript(" to Boston"))
		if sp.stops() != 0 {
			t.Fatalf("decisions = %d before the text settled, want 0", sp.stops())
		}

		time.Sleep(200 * time.Millisecond)
		if sp.stops() != 1 {
			t.Fatalf("decisions = %d, want 1", sp.stops())
		}
	})
}

// Speech after a confirmation voids the turn's answer, and the confirmation
// with it.
func TestEagerStopADecisionAfterSpeechConfirmsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewEagerStop(EagerStopConfig{})
		sp := openExternalTurn(t, s)

		sp.sendStop(s, frames.NewProposedUserStartedSpeakingFrame())
		sp.sendStop(s, frames.NewEagerTranscriptionFrame("Book a flight", "user", ""))
		sp.sendStop(s, transcript("Book a flight"))
		sp.sendStop(s, frames.NewProposedUserStoppedSpeakingFrame())

		sp.sendStop(s, frames.NewVADUserStartedSpeakingFrame(0, time.Now()))
		sp.sendStop(s, frames.NewVADUserStoppedSpeakingFrame(0, time.Now()))

		sp.mu.Lock()
		defer sp.mu.Unlock()
		var confirms []bool
		for _, p := range sp.stopped {
			confirms = append(confirms, p.ConfirmsSpeculation)
		}
		if len(confirms) != 2 || !confirms[0] || confirms[1] {
			t.Fatalf("confirmations = %v, want [true false]", confirms)
		}
	})
}

// finalTranscript is the last transcript of a speech, as an STT service that
// detects the end of the turn itself marks it.
func finalTranscript(text string) *frames.TranscriptionFrame {
	f := transcript(text)
	f.Finalized = true
	return f
}

// A finalized transcript is the last text of the speech, so a stop signal
// already in hand ends the turn on it rather than after the transcript timer.
func TestExternalStopAFinalizedTranscriptAfterTheStopSignalEndsTheTurnAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewExternalStop(ExternalStopConfig{Timeout: 10 * time.Second})
		sp := openExternalTurn(t, s)

		sp.sendStop(s, frames.NewProposedUserStartedSpeakingFrame())
		sp.sendStop(s, frames.NewProposedUserStoppedSpeakingFrame())
		if n := sp.stops(); n != 0 {
			t.Fatalf("decisions before the transcript = %d, want 0", n)
		}
		sp.sendStop(s, finalTranscript("Hello!"))
		if n := sp.stops(); n != 1 {
			t.Fatalf("decisions after a finalized transcript = %d, want 1 at once", n)
		}
	})
}

// While the user still speaks, a finalized transcript waits for the stop.
func TestExternalStopAFinalizedTranscriptWhileTheUserSpeaksWaitsForTheStopSignal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewExternalStop(ExternalStopConfig{Timeout: 10 * time.Second})
		sp := openExternalTurn(t, s)

		sp.sendStop(s, frames.NewProposedUserStartedSpeakingFrame())
		sp.sendStop(s, finalTranscript("Hello!"))
		if n := sp.stops(); n != 0 {
			t.Fatalf("decisions while speaking = %d, want 0", n)
		}
		sp.sendStop(s, frames.NewProposedUserStoppedSpeakingFrame())
		if n := sp.stops(); n != 1 {
			t.Fatalf("decisions = %d, want 1", n)
		}
	})
}

// The text came first and its finalization after, with no text of its own.
func TestExternalStopAFinalizedFrameAfterTheTextEndsTheTurnAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewExternalStop(ExternalStopConfig{Timeout: 10 * time.Second})
		sp := openExternalTurn(t, s)

		sp.sendStop(s, frames.NewProposedUserStartedSpeakingFrame())
		sp.sendStop(s, frames.NewProposedUserStoppedSpeakingFrame())
		sp.sendStop(s, transcript("Hello!"))
		if n := sp.stops(); n != 0 {
			t.Fatalf("decisions before the finalization = %d, want 0", n)
		}

		sp.sendStop(s, frames.NewTranscriptionFinalizedFrame("", ""))
		if n := sp.stops(); n != 1 {
			t.Fatalf("decisions after the finalization = %d, want 1 at once", n)
		}

		// It brings no new text, so it is not worth a second decision.
		sp.sendStop(s, frames.NewTranscriptionFinalizedFrame("", ""))
		if n := sp.stops(); n != 1 {
			t.Fatalf("decisions after a second finalization = %d, want still 1", n)
		}
	})
}
