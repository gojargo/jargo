package turns

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/frames"
)

// aggregationTimeout is the speech timeout the speech-timeout tests run with.
const aggregationTimeout = 100 * time.Millisecond

// The steps a speech-timeout scenario is written in, besides the frames it
// sends: the turn starting or stopping, a frame that ends the turn at once, and
// checking how many turn ends were reported after waiting.
type (
	turnStarts    struct{}
	turnStops     struct{}
	endingTheTurn struct{ f frames.Frame }
	stopsAfter    int
	stopsAfterIn  struct {
		wait  time.Duration
		stops int
	}
)

// Shorthands for the frames of a scenario, named by the letters the scenarios
// are written in: S and E for the VAD hearing the user start and end, I for an
// interim transcription and T for a transcription.
func vadS() frames.Frame { return frames.NewVADUserStartedSpeakingFrame(0, time.Now()) }
func vadE() frames.Frame { return frames.NewVADUserStoppedSpeakingFrame(0, time.Now()) }
func txI(text string) frames.Frame {
	return frames.NewInterimTranscriptionFrame(text, "cat", "")
}

func txT(text string) frames.Frame { return frames.NewTranscriptionFrame(text, "cat", "") }

func txFinal(text string) frames.Frame {
	f := frames.NewTranscriptionFrame(text, "cat", "")
	f.Finalized = true
	return f
}

// quietWarnings sends the warnings a test provokes on purpose to a buffer, and
// returns it.
func quietWarnings(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return &buf
}

// runSpeechTimeout drives a speech-timeout stop strategy through steps. Between
// two checks, no frame may end the turn.
func runSpeechTimeout(t *testing.T, sttTimeout time.Duration, steps ...any) {
	t.Helper()
	quietWarnings(t)
	s := NewSpeechTimeoutStop(SpeechTimeoutConfig{UserSpeechTimeout: aggregationTimeout})
	sp := attachStop(s)
	cleanupStop(t, sp, s)
	sp.sendStop(s, frames.NewSTTMetadataFrame("stt", sttTimeout))

	want := 0
	for i, step := range steps {
		switch st := step.(type) {
		case frames.Frame:
			sp.sendStop(s, st)
			if got := sp.stops(); got != want {
				t.Fatalf("step %d (%T): stops = %d, want %d", i, st, got, want)
			}
		case turnStarts:
			sp.mu.Lock()
			s.TurnStarted()
			sp.mu.Unlock()
		case turnStops:
			sp.mu.Lock()
			s.TurnStopped()
			sp.mu.Unlock()
		case endingTheTurn:
			sp.sendStop(s, st.f)
			want++
			if got := sp.stops(); got != want {
				t.Fatalf("step %d (%T): stops = %d, want %d", i, st.f, got, want)
			}
		case stopsAfter:
			want = int(st)
			time.Sleep(aggregationTimeout + 100*time.Millisecond)
			if got := sp.stops(); got != want {
				t.Fatalf("step %d: stops = %d after the speech timeout, want %d", i, got, want)
			}
		case stopsAfterIn:
			want = st.stops
			time.Sleep(st.wait)
			if got := sp.stops(); got != want {
				t.Fatalf("step %d: stops = %d after %v, want %d", i, got, st.wait, want)
			}
		default:
			t.Fatalf("step %d: unknown step %T", i, step)
		}
	}
}

// The turn ends a speech timeout after the VAD stops, whatever order the
// transcriptions come in around the speech.
func TestSpeechTimeoutScenarios(t *testing.T) {
	cases := []struct {
		name  string
		steps []any
	}{
		{"S T E", []any{vadS(), txT("Hello!"), vadE(), stopsAfter(1)}},
		{"S I T E", []any{vadS(), txI("Hello!"), txT("Hello!"), vadE(), stopsAfter(1)}},
		{"S T1 I E S T2 E", []any{
			vadS(), txT("Hello!"), txI("Hello!"), vadE(),
			vadS(), txT("How are you?"), vadE(), stopsAfter(1),
		}},
		{"S I E T", []any{vadS(), txI("How"), vadE(), txT("Hello!"), stopsAfter(1)}},
		{"S I E I T", []any{
			vadS(), txI("How"), vadE(), txI("are you?"), txT("How are you?"), stopsAfter(1),
		}},
		{"S E T", []any{vadS(), vadE(), txT("How are you?"), stopsAfter(1)}},
		{"S E I T", []any{vadS(), vadE(), txI("How"), txT("How are you?"), stopsAfter(1)}},
		{"S T1 E then S T2 E", []any{
			vadS(), txT("Hello!"), vadE(), stopsAfter(1),
			turnStarts{},
			vadS(), txT("How are you?"), vadE(), stopsAfter(2),
		}},
		{"S E T1 T2", []any{vadS(), vadE(), txT("Hello!"), txT("How are you?"), stopsAfter(1)}},
		{"S I E T1 I T2", []any{
			vadS(), txI("Hello!"), vadE(), txT("Hello!"), txI("How"), txT("How are you?"), stopsAfter(1),
		}},
		// Without the VAD, inactivity is measured from the transcription.
		{"T", []any{txT("Hello!"), stopsAfter(1)}},
		{"I T", []any{txI("Hello!"), txT("Hello!"), stopsAfter(1)}},
		// The speech timeout ran out with no transcription, so the turn ends as
		// soon as one arrives, finalized or not.
		{"S I E delay I T finalized", []any{
			vadS(), txI("Hello!"), vadE(), stopsAfter(0), txI("How"), endingTheTurn{txFinal("How are you?")},
		}},
		{"S I E delay T", []any{
			vadS(), txI("Hello!"), vadE(), stopsAfter(0), endingTheTurn{txT("Hello!")},
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) { synctest.Test(t, func(t *testing.T) { runSpeechTimeout(t, 0, c.steps...) }) })
	}
}

// A finalized transcription cancels the STT wait. The speech timeout still runs
// as the floor, so the turn ends at the speech timeout rather than the STT wait.
func TestSpeechTimeoutFinalizedTranscriptShortCircuitsTheSTTWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		runSpeechTimeout(t, 4*aggregationTimeout,
			vadS(), vadE(), txFinal("Hello!"), stopsAfter(1))
	})
}

// A transcription that is not finalized leaves the STT wait to run its course.
func TestSpeechTimeoutNonFinalizedTranscriptWaitsTheWholeSTTWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const sttTimeout = 4 * aggregationTimeout
		runSpeechTimeout(t, sttTimeout,
			vadS(), vadE(), txT("Hello!"), stopsAfter(0),
			stopsAfterIn{wait: sttTimeout - aggregationTimeout + 100*time.Millisecond, stops: 1})
	})
}

// Without the VAD there is no stop for the STT wait to count from, so only the
// speech timeout applies.
func TestSpeechTimeoutWithoutTheVADUsesOnlyTheSpeechTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		runSpeechTimeout(t, 4*aggregationTimeout, txT("Hello!"), stopsAfter(1))
	})
}

// A turn that starts while the VAD hears the user keeps that, so a segment the
// STT finalizes mid-utterance does not end the turn.
func TestSpeechTimeoutATurnStartingMidUtteranceKeepsTheUserSpeaking(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		runSpeechTimeout(t, 0, vadS(), turnStarts{}, txFinal("So I was thinking"), stopsAfter(0))
	})
}

// The turn callbacks clear a transcription that arrived late, between turns,
// so it does not end the next turn early.
func TestSpeechTimeoutTurnCallbacksClearALateTranscription(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		runSpeechTimeout(t, 0,
			vadS(), txT("Hello!"), vadE(), stopsAfter(1),
			turnStops{}, txT("Hello!"), turnStarts{},
			vadS(), txT("How are you?"), vadE(), stopsAfter(2))
	})
}

// speechTimeoutWarnings runs a strategy told the STT p99 through VAD stops of
// stopSecs, and returns the warnings it logged.
func speechTimeoutWarnings(t *testing.T, sttTimeout time.Duration, steps ...frames.Frame) []string {
	t.Helper()
	logs := quietWarnings(t)
	s := NewSpeechTimeoutStop(SpeechTimeoutConfig{UserSpeechTimeout: aggregationTimeout})
	sp := attachStop(s)
	cleanupStop(t, sp, s)
	sp.sendStop(s, frames.NewSTTMetadataFrame("stt", sttTimeout))
	for _, f := range steps {
		sp.sendStop(s, f)
	}
	var warnings []string
	for line := range strings.Lines(logs.String()) {
		if strings.Contains(line, "level=WARN") {
			warnings = append(warnings, line)
		}
	}
	return warnings
}

func vadStoppedAfter(stopSecs float64) frames.Frame {
	return frames.NewVADUserStoppedSpeakingFrame(stopSecs, time.Now())
}

func TestSpeechTimeoutWarnsOnAStopWindowOtherThanTheDefault(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := speechTimeoutWarnings(t, time.Second, vadS(), vadStoppedAfter(0.5))
		if len(w) != 1 || !strings.Contains(w[0], "not the one the STT latencies were measured with") {
			t.Fatalf("warnings = %q, want one about the stop window", w)
		}
	})
}

func TestSpeechTimeoutWarnsOnAStopWindowCoveringTheSTTWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := speechTimeoutWarnings(t, 350*time.Millisecond, vadS(), vadStoppedAfter(0.5))
		if len(w) != 2 || !strings.Contains(w[1], "leaving no transcript wait") {
			t.Fatalf("warnings = %q, want the stop window and the STT wait it covers", w)
		}
	})
}

func TestSpeechTimeoutWarnsOnlyOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := speechTimeoutWarnings(t, time.Second,
			vadS(), vadStoppedAfter(0.5), vadS(), vadStoppedAfter(0.5))
		if len(w) != 1 {
			t.Fatalf("warnings = %q, want one", w)
		}
	})
}

func TestSpeechTimeoutWarnsAgainOnNewSTTMetadata(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := speechTimeoutWarnings(t, time.Second,
			vadS(), vadStoppedAfter(0.5),
			frames.NewSTTMetadataFrame("stt", time.Second), vadS(), vadStoppedAfter(0.5))
		if len(w) != 2 {
			t.Fatalf("warnings = %q, want two", w)
		}
	})
}

func TestSpeechTimeoutDoesNotWarnOnTheDefaultStopWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := speechTimeoutWarnings(t, 350*time.Millisecond, vadS(), vadStoppedAfter(0.2))
		if len(w) != 0 {
			t.Fatalf("warnings = %q, want none", w)
		}
	})
}
