package tts

import (
	"time"

	"github.com/gojargo/jargo/internal/timeutil"
)

// WordTimestamp is a word a TTS provider reported, and when it is spoken.
type WordTimestamp struct {
	// Word is the word.
	Word string
	// Timestamp is where the word starts, in seconds from the start of its
	// audio.
	Timestamp float64
	// ContextID is the audio context the word belongs to.
	ContextID string
	// IncludesInterFrameSpaces is whether the word carries its own spacing.
	IncludesInterFrameSpaces bool
	// End is where the word ends, in seconds from the start of its audio, or
	// zero when the provider does not report it.
	End float64
}

// WordTimestampTracker turns word times reported from the start of their audio
// into presentation times.
//
// Timing starts when a context's audio starts playing, or where the words
// before it end if that is later. A context's audio is pushed as soon as it
// arrives, often while the one before it is still playing, so it is the
// previous words that say when it is heard. Words reported before timing starts
// are cached and handed back by Start.
//
// A tracker is not safe for concurrent use.
type WordTimestampTracker struct {
	baseline      time.Duration
	started       bool
	cached        []WordTimestamp
	replyStartPTS time.Duration

	// LastPTS is the presentation time of the last word frame.
	LastPTS time.Duration
	// UninterruptibleLastPTS is the presentation time of the last
	// uninterruptible word frame.
	UninterruptibleLastPTS time.Duration
	// LastEndPTS is where the words timed so far end, as far as the provider
	// reports word ends.
	LastEndPTS time.Duration
}

// Started reports whether words are being timed.
func (t *WordTimestampTracker) Started() bool { return t.started }

// ReplyLastPTS is the presentation time of the reply's last word. It reports
// false if the reply timed no words.
func (t *WordTimestampTracker) ReplyLastPTS() (time.Duration, bool) {
	return t.LastPTS, t.LastPTS != t.replyStartPTS
}

// StartReply notes where a reply's words start, for ReplyLastPTS.
func (t *WordTimestampTracker) StartReply() { t.replyStartPTS = t.LastPTS }

// Baseline is the presentation time the next context's words are timed from:
// the later of now and where the words before it end.
func (t *WordTimestampTracker) Baseline(now time.Duration) time.Duration {
	return max(t.LastPTS, t.LastEndPTS, now)
}

// Start starts timing words, if not started yet, and returns the words cached
// until now, to time in order.
func (t *WordTimestampTracker) Start(now time.Duration) []WordTimestamp {
	if t.started {
		return nil
	}
	t.baseline, t.started = t.Baseline(now), true
	cached := t.cached
	t.cached = nil
	return cached
}

// Cache holds a word until timing starts.
func (t *WordTimestampTracker) Cache(word WordTimestamp) { t.cached = append(t.cached, word) }

// PTS is the presentation time of a word that starts timestamp seconds into
// its audio. Timing must have started.
func (t *WordTimestampTracker) PTS(timestamp float64) time.Duration {
	return t.baseline + timeutil.SecondsToDuration(timestamp)
}

// EndWord notes where a timed word ends, in seconds from the start of its
// audio.
func (t *WordTimestampTracker) EndWord(end float64) {
	t.LastEndPTS = max(t.LastEndPTS, t.PTS(end))
}

// Reset stops timing words and drops the cached ones.
func (t *WordTimestampTracker) Reset() {
	t.baseline, t.started = 0, false
	t.cached = nil
}
