package tts

// Which context a provider's unlabeled audio belongs to: the one playing, or
// the turn's when none is.

import (
	"testing"
	"testing/synctest"
)

// TestTheActiveContextIsTheOnePlaying checks the context playing is the active
// one, even with a newer one open behind it.
func TestTheActiveContextIsTheOnePlaying(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBase("ActiveTTS", &chunkSynth{})
		b.setTurnContextID("turn")
		b.CreateAudioContext("a")
		b.CreateAudioContext("b")
		b.setPlayingContextID("a")

		if got := b.ActiveAudioContextID(); got != "a" {
			t.Errorf("active context = %q, want the one playing", got)
		}
	})
}

// TestTheTurnContextIsActiveWhenNoneIsPlaying checks the turn's context stands
// in between contexts and at the start of a turn, before playback has taken a
// context up.
func TestTheTurnContextIsActiveWhenNoneIsPlaying(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBase("ActiveTTS", &chunkSynth{})
		b.setTurnContextID("turn")
		b.CreateAudioContext("turn")

		if got := b.ActiveAudioContextID(); got != "turn" {
			t.Errorf("active context = %q, want the turn's", got)
		}
	})
}

// TestNoContextIsActiveWithoutATurnOrPlayback checks there is no active context
// when nothing plays and no turn is open.
func TestNoContextIsActiveWithoutATurnOrPlayback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBase("ActiveTTS", &chunkSynth{})
		b.CreateAudioContext("a")

		if got := b.ActiveAudioContextID(); got != "" {
			t.Errorf("active context = %q, want none", got)
		}
	})
}

// TestRenewTurnContextMovesOnlyTheTurnOnTheContextEnded checks a turn spoken on
// the context a provider ended moves to a new one, and that any other turn, or
// none, is left as it is.
func TestRenewTurnContextMovesOnlyTheTurnOnTheContextEnded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBase("ActiveTTS", &chunkSynth{})

		b.RenewTurnContext("ended")
		if got := b.TurnContextID(); got != "" {
			t.Fatalf("turn context = %q with no turn, want none", got)
		}

		b.setTurnContextID("turn")
		b.RenewTurnContext("other")
		if got := b.TurnContextID(); got != "turn" {
			t.Fatalf("turn context = %q after another context ended, want it kept", got)
		}

		b.RenewTurnContext("turn")
		if got := b.TurnContextID(); got == "turn" || got == "" {
			t.Fatalf("turn context = %q after its context ended, want a new one", got)
		}
	})
}
