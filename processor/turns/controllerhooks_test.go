package turns_test

import (
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor/turns"
)

const speechTimeout = 200 * time.Millisecond

// turnLog records the turn callbacks a strategy is given, shared with the test.
type turnLog struct {
	mu    sync.Mutex
	calls []string
}

func (l *turnLog) add(s string) {
	l.mu.Lock()
	l.calls = append(l.calls, s)
	l.mu.Unlock()
}

func (l *turnLog) get() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.calls)
}

// spyStart is a VAD start strategy that records the turn callbacks it is given.
type spyStart struct {
	*turns.VADStart
	log *turnLog
}

func (s *spyStart) TurnStarted() { s.log.add("start started") }
func (s *spyStart) TurnStopped() { s.log.add("start stopped") }

// spyStop is a speech timeout stop strategy that records the turn callbacks it
// is given.
type spyStop struct {
	*turns.SpeechTimeoutStop
	log *turnLog
}

func (s *spyStop) TurnStarted() {
	s.SpeechTimeoutStop.TurnStarted()
	s.log.add("stop started")
}

func (s *spyStop) TurnStopped() {
	s.SpeechTimeoutStop.TurnStopped()
	s.log.add("stop stopped")
}

// neverStop is a stop strategy that never decides, so only the stop timeout
// ends its turns, and that records the turns it is told have stopped.
type neverStop struct {
	turns.StopStrategyBase
	log *turnLog
}

func (s *neverStop) Process(frames.Frame) turns.ProcessFrameResult { return turns.Continue }
func (s *neverStop) TurnStopped()                                  { s.log.add("stop stopped") }

func transcription(text string) frames.Frame {
	return frames.NewTranscriptionFrame(text, "", "now")
}

// The default stop strategy asks for the inference and ends the turn, in that
// order.
func TestTheInferenceIsTriggeredAlongsideTheStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, turns.UserTurnStrategies{
			Start: []turns.StartStrategy{turns.NewVADStart()},
			Stop: []turns.StopStrategy{turns.NewSpeechTimeoutStop(turns.SpeechTimeoutConfig{
				UserSpeechTimeout: speechTimeout,
			})},
		}, turns.UserTurnStrategiesParams{}, time.Second)

		h.send(vadStarted(), transcription("Hello!"), vadStopped())
		time.Sleep(speechTimeout + 100*time.Millisecond)

		h.read(func() {
			if !slices.Equal(h.events, []string{"inference_triggered", "stopped"}) {
				t.Errorf("events = %v, want [inference_triggered stopped]", h.events)
			}
		})
	})
}

// A turn that never gets a transcription is ended by the stop timeout, which is
// reported. The stop strategy waits for a transcript, as the default chain
// does, without needing the default's model.
func TestTheStopTimeoutEndsATurnWithNoTranscription(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, turns.UserTurnStrategies{
			Start: []turns.StartStrategy{turns.NewVADStart()},
			Stop: []turns.StopStrategy{turns.NewSpeechTimeoutStop(turns.SpeechTimeoutConfig{
				UserSpeechTimeout: speechTimeout,
			})},
		}, turns.UserTurnStrategiesParams{}, shortStopTimeout)

		h.send(vadStarted())
		h.read(func() {
			if len(h.starts) != 1 || len(h.stops) != 0 || h.timeouts != 0 {
				t.Fatalf("after speech started: %d starts, %d stops, %d timeouts, want 1, 0, 0",
					len(h.starts), len(h.stops), h.timeouts)
			}
		})
		h.send(vadStopped())
		h.read(func() {
			if len(h.stops) != 0 {
				t.Fatalf("the turn stopped as soon as the speech did")
			}
		})

		time.Sleep(shortStopTimeout + 100*time.Millisecond)
		h.read(func() {
			if len(h.stops) != 1 || h.timeouts != 1 {
				t.Errorf("after the timeout: %d stops, %d timeouts, want 1 and 1", len(h.stops), h.timeouts)
			}
		})
	})
}

// With turns decided elsewhere, the stop timeout does not end a turn while the
// user is still speaking, and does once they stop.
func TestTheStopTimeoutWaitsWhileTheUserSpeaksWithExternalStrategies(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, turns.ExternalStrategies(turns.ExternalStrategiesConfig{}),
			turns.UserTurnStrategiesParams{}, shortStopTimeout)

		h.send(frames.NewUserStartedSpeakingFrame())
		time.Sleep(shortStopTimeout + 100*time.Millisecond)
		h.read(func() {
			if len(h.starts) != 1 || len(h.stops) != 0 || h.timeouts != 0 {
				t.Fatalf("while speaking: %d starts, %d stops, %d timeouts, want 1, 0, 0",
					len(h.starts), len(h.stops), h.timeouts)
			}
		})

		h.send(frames.NewUserStoppedSpeakingFrame())
		time.Sleep(shortStopTimeout + 100*time.Millisecond)
		h.read(func() {
			if len(h.stops) != 1 || h.timeouts != 1 {
				t.Errorf("after speaking: %d stops, %d timeouts, want 1 and 1", len(h.stops), h.timeouts)
			}
		})
	})
}

// A turn starting is told to the start strategies and to the stop strategies,
// in that order.
func TestATurnStartingIsToldToTheStartAndStopStrategies(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := &turnLog{}
		h := newHarness(t, turns.UserTurnStrategies{
			Start: []turns.StartStrategy{&spyStart{VADStart: turns.NewVADStart(), log: log}},
			Stop: []turns.StopStrategy{&spyStop{SpeechTimeoutStop: turns.NewSpeechTimeoutStop(
				turns.SpeechTimeoutConfig{UserSpeechTimeout: speechTimeout}), log: log}},
		}, turns.UserTurnStrategiesParams{}, time.Second)

		if got := log.get(); len(got) != 0 {
			t.Fatalf("callbacks before any speech: %v", got)
		}
		h.send(vadStarted())
		if got := log.get(); !slices.Equal(got, []string{"start started", "stop started"}) {
			t.Errorf("callbacks = %v, want [start started stop started]", got)
		}
	})
}

// A stop strategy that ends the turn is told the turn stopped, once, and is not
// told so when the turn starts.
func TestAStopStrategyIsToldWhenItEndsTheTurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := &turnLog{}
		h := newHarness(t, turns.UserTurnStrategies{
			Start: []turns.StartStrategy{turns.NewVADStart()},
			Stop: []turns.StopStrategy{&spyStop{SpeechTimeoutStop: turns.NewSpeechTimeoutStop(
				turns.SpeechTimeoutConfig{UserSpeechTimeout: speechTimeout}), log: log}},
		}, turns.UserTurnStrategiesParams{}, time.Second)

		h.send(vadStarted())
		if n := countOf(log.get(), "stop stopped"); n != 0 {
			t.Fatalf("told the turn stopped %d times when it started", n)
		}
		h.send(transcription("Hello!"), vadStopped())
		time.Sleep(speechTimeout + 100*time.Millisecond)
		if n := countOf(log.get(), "stop stopped"); n != 1 {
			t.Errorf("told the turn stopped %d times, want once", n)
		}
	})
}

// A stop strategy is told the turn stopped when the stop timeout ends it too.
func TestAStopStrategyIsToldWhenTheTimeoutEndsTheTurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := &turnLog{}
		h := newHarness(t, turns.UserTurnStrategies{
			Start: []turns.StartStrategy{turns.NewVADStart()},
			Stop:  []turns.StopStrategy{&neverStop{log: log}},
		}, turns.UserTurnStrategiesParams{}, shortStopTimeout)

		h.send(vadStarted(), vadStopped())
		if n := countOf(log.get(), "stop stopped"); n != 0 {
			t.Fatalf("told the turn stopped %d times before the timeout", n)
		}
		time.Sleep(shortStopTimeout + 100*time.Millisecond)
		if n := countOf(log.get(), "stop stopped"); n != 1 {
			t.Errorf("told the turn stopped %d times, want once", n)
		}
	})
}

// countOf counts the entries of calls equal to want.
func countOf(calls []string, want string) int {
	n := 0
	for _, c := range calls {
		if c == want {
			n++
		}
	}
	return n
}
