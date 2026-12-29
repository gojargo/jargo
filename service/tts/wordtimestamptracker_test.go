package tts_test

import (
	"slices"
	"testing"
	"time"

	"github.com/gojargo/jargo/service/tts"
)

func trackedWord(word string, timestamp float64) tts.WordTimestamp {
	return tts.WordTimestamp{Word: word, Timestamp: timestamp, ContextID: "ctx"}
}

// A word's PTS is the start time plus its time in the audio.
func TestWordsAreTimedFromWhenTimingStarts(t *testing.T) {
	var tracker tts.WordTimestampTracker
	if tracker.Started() {
		t.Fatal("started before Start")
	}
	tracker.Start(10 * time.Second)
	if !tracker.Started() {
		t.Fatal("not started after Start")
	}
	if got, want := tracker.PTS(0.5), 10*time.Second+time.Second/2; got != want {
		t.Fatalf("PTS = %v, want %v", got, want)
	}
}

// Words of the next context come after the last word still to play.
func TestTimingStartsAfterTheLastWordIfItIsLater(t *testing.T) {
	var tracker tts.WordTimestampTracker
	tracker.LastPTS = 12 * time.Second
	tracker.Start(10 * time.Second)
	if got := tracker.PTS(0); got != 12*time.Second {
		t.Fatalf("PTS = %v, want 12s", got)
	}
}

// Words reported before timing starts come back in order, only the first time.
func TestStartHandsBackCachedWordsOnce(t *testing.T) {
	var tracker tts.WordTimestampTracker
	first, second := trackedWord("Hello", 0.0), trackedWord("there", 0.4)
	tracker.Cache(first)
	tracker.Cache(second)
	if got := tracker.Start(10 * time.Second); !slices.Equal(got, []tts.WordTimestamp{first, second}) {
		t.Fatalf("Start = %+v, want the two cached words in order", got)
	}
	if got := tracker.Start(20 * time.Second); len(got) != 0 {
		t.Fatalf("second Start = %+v, want none", got)
	}
	if got := tracker.PTS(0); got != 10*time.Second {
		t.Fatalf("PTS = %v, want 10s", got)
	}
}

// After a reset, timing starts again and earlier cached words are gone.
func TestResetStopsTimingAndDropsCachedWords(t *testing.T) {
	var tracker tts.WordTimestampTracker
	tracker.Start(10 * time.Second)
	tracker.Cache(trackedWord("stale", 0.0))
	tracker.Reset()
	if tracker.Started() {
		t.Fatal("still started after Reset")
	}
	if got := tracker.Start(20 * time.Second); len(got) != 0 {
		t.Fatalf("Start = %+v, want none", got)
	}
	if got := tracker.PTS(0); got != 20*time.Second {
		t.Fatalf("PTS = %v, want 20s", got)
	}
}

// A reply that times no words has no last word, even after an earlier reply's.
func TestReplyLastPTSCountsOnlyTheReplysOwnWords(t *testing.T) {
	var tracker tts.WordTimestampTracker
	tracker.StartReply()
	if _, ok := tracker.ReplyLastPTS(); ok {
		t.Fatal("a reply with no words has a last word")
	}
	tracker.LastPTS = 2 * time.Second
	if got, ok := tracker.ReplyLastPTS(); !ok || got != 2*time.Second {
		t.Fatalf("ReplyLastPTS = %v, %v, want 2s", got, ok)
	}
	tracker.StartReply()
	if _, ok := tracker.ReplyLastPTS(); ok {
		t.Fatal("the next reply has the earlier reply's last word")
	}
}

// The next context's words start after the last word's end, not its start.
func TestTimingStartsWhereTheWordsBeforeEnd(t *testing.T) {
	var tracker tts.WordTimestampTracker
	tracker.Start(10 * time.Second)
	tracker.LastPTS = tracker.PTS(1.0)
	tracker.EndWord(1.5)
	tracker.Reset()
	tracker.Start(10*time.Second + time.Second/5)
	if got, want := tracker.PTS(0), 11*time.Second+time.Second/2; got != want {
		t.Fatalf("PTS = %v, want %v", got, want)
	}
}

// A context that starts after the words before it ended is timed from now.
func TestTimingStartsNowOnceTheWordsBeforeHaveEnded(t *testing.T) {
	var tracker tts.WordTimestampTracker
	tracker.Start(10 * time.Second)
	tracker.EndWord(1.5)
	tracker.Reset()
	if got := tracker.Baseline(20 * time.Second); got != 20*time.Second {
		t.Fatalf("Baseline = %v, want 20s", got)
	}
}
