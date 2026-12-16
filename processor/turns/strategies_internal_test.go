package turns

// Unit tests for the individual start, stop and mute strategies.
//
// These are in-package because a strategy only signals through the unexported
// strategyEnv the controller attaches; driving them from turns_test would mean
// standing up a whole pipeline to observe a switch statement. The pipeline-level
// behavior is covered by turns_test.go; this file covers the decision logic.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/audio/turn"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/onnxrt"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/tasks"
)

// spy records everything a strategy signals through its environment.
type spy struct {
	mu tasks.Mutex

	started     []UserTurnStartedParams
	startedBy   []StartStrategy
	stopped     []UserTurnStoppedParams
	stoppedBy   []StopStrategy
	resets      int
	inferences  int
	withdrawals int
	pushed      []processor.Direction
	pushedFrame []frames.Frame
	broadcast   []frames.Frame
}

func newSpy() *spy { return &spy{} }

func (s *spy) env() strategyEnv {
	return strategyEnv{
		mu: &s.mu,
		started: func(str StartStrategy, p UserTurnStartedParams) {
			s.started = append(s.started, p)
			s.startedBy = append(s.startedBy, str)
		},
		stopped: func(str StopStrategy, p UserTurnStoppedParams) {
			s.stopped = append(s.stopped, p)
			s.stoppedBy = append(s.stoppedBy, str)
		},
		resetAggregation:    func(StartStrategy) { s.resets++ },
		inferenceTriggered:  func(StopStrategy, *UserTurnSpeculation) { s.inferences++ },
		speculationCanceled: func(StopStrategy) { s.withdrawals++ },
		push: func(f frames.Frame, d processor.Direction) {
			s.pushed = append(s.pushed, d)
			s.pushedFrame = append(s.pushedFrame, f)
		},
		broadcast: func(build func() frames.Frame) { s.broadcast = append(s.broadcast, build()) },
	}
}

// send drives one frame through a start strategy the way the controller does:
// under the shared mutex. It is for a frame the strategy does not fail: an
// error panics.
func (s *spy) send(str StartStrategy, f frames.Frame) ProcessFrameResult {
	s.mu.Lock()
	defer s.mu.Unlock()
	result, err := str.Process(f)
	if err != nil {
		panic(fmt.Sprintf("start strategy failed a frame: %v", err)) //nolint:forbidigo // no testing.T to fail
	}
	return result
}

// sendStop is send for stop strategies, for a frame the strategy does not
// fail: an error panics.
func (s *spy) sendStop(str StopStrategy, f frames.Frame) {
	if err := s.sendStopErr(str, f); err != nil {
		panic(fmt.Sprintf("stop strategy failed a frame: %v", err)) //nolint:forbidigo // no testing.T to fail
	}
}

// processFrame hands a frame to the controller, for a frame no strategy fails:
// an error panics.
func processFrame(c *UserTurnController, f frames.Frame) {
	if err := c.Process(f); err != nil {
		panic(fmt.Sprintf("a strategy failed a frame: %v", err)) //nolint:forbidigo // no testing.T to fail
	}
}

// sendStopErr is sendStop for a frame the strategy may fail, returning the
// error.
func (s *spy) sendStopErr(str StopStrategy, f frames.Frame) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := str.Process(f)
	return err
}

// starts returns how many turn-starts have been signaled so far.
func (s *spy) starts() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.started)
}

// stops returns how many turn-ends have been signaled so far.
func (s *spy) stops() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.stopped)
}

// attachStart wires a start strategy to a fresh spy and sets it up, as the
// controller does.
func attachStart(str StartStrategy) *spy {
	s := newSpy()
	str.attach(str, s.env())
	_ = str.Setup(processor.Setup{})
	return s
}

// attachStop wires a stop strategy to a fresh spy.
func attachStop(str StopStrategy) *spy {
	s := newSpy()
	str.attach(str, s.env())
	return s
}

func transcript(text string) *frames.TranscriptionFrame {
	return frames.NewTranscriptionFrame(text, "user", "")
}

func interim(text string) *frames.InterimTranscriptionFrame {
	return frames.NewInterimTranscriptionFrame(text, "user", "")
}

// eventually polls cond until it holds or the deadline passes. Strategies arm
// real timers, so the wake-phrase and external-stop timeouts have to be awaited
// rather than asserted synchronously.
func eventually(t *testing.T, cond func() bool, within time.Duration, msg string) {
	t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("condition never held: %s", msg)
}

func TestVADStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewVADStart()
		spy := attachStart(s)

		if got := spy.send(s, transcript("hello")); got != Continue {
			t.Errorf("Process(transcript) = %v, want Continue", got)
		}
		if spy.starts() != 0 {
			t.Error("a transcript must not open a VAD-gated turn")
		}

		if got := spy.send(s, frames.NewVADUserStartedSpeakingFrame(0, time.Now())); got != Continue {
			t.Errorf("Process(vad start) = %v, want Continue", got)
		}
		if spy.starts() != 1 {
			t.Fatalf("starts = %d, want 1", spy.starts())
		}
		got := spy.started[0]
		if !got.EnableInterruptions || !got.EnableUserSpeakingFrames {
			t.Errorf("params = %+v, want both enabled", got)
		}
	})
}

func TestTranscriptionStart(t *testing.T) {
	tests := []struct {
		name       string
		useInterim *bool
		frame      frames.Frame
		wantStart  bool
	}{
		{"final transcript", nil, transcript("hi"), true},
		{"interim by default", nil, interim("hi"), true},
		{"interim disabled", new(false), interim("hi"), false},
		{"interim enabled", new(true), interim("hi"), true},
		{"unrelated frame", nil, frames.NewBotSpeakingFrame(), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := NewTranscriptionStart(TranscriptionStartConfig{UseInterim: tt.useInterim})
				spy := attachStart(s)

				got := spy.send(s, tt.frame)
				if started := spy.starts() == 1; started != tt.wantStart {
					t.Errorf("started = %v, want %v", started, tt.wantStart)
				}
				// Every strategy sees every frame, so a start no longer stops the
				// chain.
				if got != Continue {
					t.Errorf("Process = %v, want Continue", got)
				}
			})
		})
	}
}

// TestMinWordsStartThreshold covers the barge-in gate: one word is enough while
// the bot is silent, but MinWords are required to interrupt it.
func TestMinWordsStartThreshold(t *testing.T) {
	tests := []struct {
		name        string
		botSpeaking bool
		text        string
		wantStart   bool
	}{
		{"bot silent, one word", false, "hey", true},
		{"bot silent, empty", false, "", false},
		{"bot speaking, too few", true, "uh huh", false},
		{"bot speaking, enough", true, "wait stop for a second", true},
		{"bot speaking, exactly enough", true, "one two three", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := NewMinWordsStart(MinWordsStartConfig{MinWords: 3})
				spy := attachStart(s)

				if tt.botSpeaking {
					spy.send(s, frames.NewBotStartedSpeakingFrame())
				}
				got := spy.send(s, transcript(tt.text))

				if started := spy.starts() == 1; started != tt.wantStart {
					t.Errorf("started = %v, want %v", started, tt.wantStart)
				}
				if tt.wantStart {
					if got != Continue {
						t.Errorf("Process = %v, want Continue", got)
					}
				} else {
					if got != Continue {
						t.Errorf("Process = %v, want Continue", got)
					}
					// Speech below the bar is dropped so it can't pollute the context.
					if spy.resets != 1 {
						t.Errorf("resetAggregation calls = %d, want 1", spy.resets)
					}
				}
			})
		})
	}
}

// TestMinWordsStartBotStopsSpeaking checks the threshold drops back to one word
// once the bot falls silent.
func TestMinWordsStartBotStopsSpeaking(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewMinWordsStart(MinWordsStartConfig{MinWords: 5})
		spy := attachStart(s)

		spy.send(s, frames.NewBotStartedSpeakingFrame())
		spy.send(s, transcript("no"))
		if spy.starts() != 0 {
			t.Fatal("one word must not interrupt a speaking bot with MinWords=5")
		}

		spy.send(s, frames.NewBotStoppedSpeakingFrame())
		spy.send(s, transcript("no"))
		if spy.starts() != 1 {
			t.Errorf("starts = %d, want 1 once the bot is silent", spy.starts())
		}
	})
}

// TestMinWordsStartTurnStartedClearsBotSpeaking checks the threshold drops to one
// word as soon as a turn opens, rather than waiting for the bot-stopped frame the
// interruption will produce.
func TestMinWordsStartTurnStartedClearsBotSpeaking(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewMinWordsStart(MinWordsStartConfig{MinWords: 3})
		spy := attachStart(s)

		spy.send(s, frames.NewBotStartedSpeakingFrame())
		spy.send(s, transcript("three words now"))
		if spy.starts() != 1 {
			t.Fatalf("starts = %d, want 1 once three words interrupt the bot", spy.starts())
		}
		s.TurnStarted()

		// No BotStoppedSpeakingFrame yet. The flag must already be clear.
		spy.send(s, transcript("yes"))
		if spy.starts() != 2 {
			t.Errorf("starts = %d, want 2: one word should suffice after a turn opened", spy.starts())
		}
	})
}

// Each Chinese or Japanese character is a word, those languages having no spaces
// between words.
func TestMinWordsStartBotSpeakingCJKCountsEachCharacter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewMinWordsStart(MinWordsStartConfig{MinWords: 3})
		spy := attachStart(s)

		spy.send(s, frames.NewBotStartedSpeakingFrame())
		spy.send(s, transcript("你好"))
		if spy.starts() != 0 {
			t.Fatal("two characters interrupted the bot with MinWords=3")
		}

		spy.send(s, transcript("等一下，这辆车的价格是多少？"))
		if spy.starts() != 1 {
			t.Fatalf("starts = %d, want 1", spy.starts())
		}

		s.TurnStarted()
		spy.send(s, frames.NewBotStartedSpeakingFrame())
		spy.send(s, transcript("こんにちは"))
		if spy.starts() != 2 {
			t.Errorf("starts = %d, want 2", spy.starts())
		}
	})
}

func TestMinWordsStartInterim(t *testing.T) {
	t.Run("counted by default", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s := NewMinWordsStart(MinWordsStartConfig{MinWords: 2})
			spy := attachStart(s)
			if got := spy.send(s, interim("hello")); got != Continue {
				t.Errorf("Process(interim) = %v, want Continue", got)
			}
			if spy.starts() != 1 {
				t.Error("interim transcript should open the turn by default")
			}
		})
	})

	t.Run("ignored when disabled", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s := NewMinWordsStart(MinWordsStartConfig{MinWords: 2, UseInterim: new(false)})
			spy := attachStart(s)
			if got := spy.send(s, interim("hello")); got != Continue {
				t.Errorf("Process(interim) = %v, want Continue", got)
			}
			if spy.starts() != 0 || spy.resets != 0 {
				t.Error("a disabled interim must be ignored entirely, not reset")
			}
		})
	})
}

// TestWakePhraseStartGates is the core wake-phrase contract: asleep it blocks the
// rest of the start chain, the phrase wakes it, and it stays awake afterwards.
func TestWakePhraseStartGates(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewWakePhraseStart(WakePhraseStartConfig{Phrases: []string{"hey jargo"}, Timeout: time.Minute})
		spy := attachStart(s)
		defer s.Cleanup()

		if got := spy.send(s, transcript("what is the weather")); got != Stop {
			t.Errorf("asleep: Process = %v, want Stop (blocks the chain)", got)
		}
		if spy.starts() != 0 {
			t.Fatal("non-wake speech must not open a turn")
		}
		if spy.resets != 1 {
			t.Errorf("pre-wake speech should be dropped: resets = %d, want 1", spy.resets)
		}

		if got := spy.send(s, transcript("ok Hey   Jargo please")); got != Stop {
			t.Errorf("waking: Process = %v, want Stop", got)
		}
		if spy.starts() != 1 {
			t.Fatalf("the wake phrase should open a turn: starts = %d", spy.starts())
		}

		// Awake, the strategy lets the rest of the chain see the frames, and starts
		// turns itself: a final transcript is the user speaking.
		if got := spy.send(s, transcript("and the traffic")); got != Continue {
			t.Errorf("awake: Process = %v, want Continue", got)
		}
		if got := spy.send(s, frames.NewUserSpeakingFrame()); got != Continue {
			t.Errorf("awake: Process(user speaking) = %v, want Continue", got)
		}
		if spy.starts() != 2 {
			t.Errorf("awake, a transcript should report the user started: starts = %d", spy.starts())
		}
	})
}

// TestWakePhraseStartMatchesAcrossTranscripts checks the accumulator: a phrase
// split over two transcripts still matches.
func TestWakePhraseStartMatchesAcrossTranscripts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewWakePhraseStart(WakePhraseStartConfig{Phrases: []string{"hey jargo"}, Timeout: time.Minute})
		spy := attachStart(s)
		defer s.Cleanup()

		spy.send(s, transcript("hey"))
		if spy.starts() != 0 {
			t.Fatal("half a phrase must not wake the session")
		}
		spy.send(s, transcript("jargo are you there"))
		if spy.starts() != 1 {
			t.Errorf("phrase split across transcripts should match: starts = %d", spy.starts())
		}
	})
}

// TestWakePhraseStartAccumCap checks the accumulator stays bounded and that a
// phrase still matches once older speech has been trimmed away.
func TestWakePhraseStartAccumCap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewWakePhraseStart(WakePhraseStartConfig{Phrases: []string{"hey jargo"}, Timeout: time.Minute})
		spy := attachStart(s)
		defer s.Cleanup()

		for range 20 {
			spy.send(s, transcript("filler words that will overflow the accumulator"))
		}
		if len(s.accum) > wakeAccumLimit {
			t.Errorf("accum grew to %d bytes, want <= %d", len(s.accum), wakeAccumLimit)
		}
		if spy.starts() != 0 {
			t.Fatal("filler must not wake the session")
		}
		spy.send(s, transcript("hey jargo"))
		if spy.starts() != 1 {
			t.Error("wake phrase should still match after the accumulator was trimmed")
		}
	})
}

func TestWakePhraseStartSingleActivation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewWakePhraseStart(WakePhraseStartConfig{
			Phrases:          []string{"hey jargo"},
			Timeout:          500 * time.Millisecond,
			SingleActivation: true,
		})
		spy := attachStart(s)
		defer s.Cleanup()

		spy.send(s, transcript("hey jargo"))
		if spy.starts() != 1 {
			t.Fatal("wake phrase should open the first turn")
		}

		// The controller calls TurnStarted once the turn opens. Single activation
		// stays awake through it: the keepalive window opened when the phrase was
		// detected is what puts the strategy back to sleep, and cutting it short
		// here would block the very turn the phrase just opened.
		spy.mu.Lock()
		s.TurnStarted()
		spy.mu.Unlock()

		if got := spy.send(s, frames.NewVADUserStartedSpeakingFrame(0.2, time.Now())); got != Continue {
			t.Errorf("after the turn opened: Process(vad) = %v, want Continue (still awake)", got)
		}
		if got := spy.send(s, transcript("what is the weather")); got != Continue {
			t.Errorf("after the turn opened: Process(transcript) = %v, want Continue (still awake)", got)
		}
	})
}

// TestWakePhraseStartSingleActivationKeepaliveSleeps checks the other half of
// single activation: the keepalive window is not extended by activity, so the
// strategy sleeps again and the phrase is required for the next turn.
func TestWakePhraseStartSingleActivationKeepaliveSleeps(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewWakePhraseStart(WakePhraseStartConfig{
			Phrases:          []string{"hey jargo"},
			Timeout:          20 * time.Millisecond,
			SingleActivation: true,
		})
		spy := attachStart(s)
		defer s.Cleanup()

		spy.send(s, transcript("hey jargo"))
		eventually(t, func() bool {
			spy.mu.Lock()
			defer spy.mu.Unlock()
			return !s.awake
		}, time.Second, "the keepalive window never closed")

		if got := spy.send(s, transcript("what is the weather")); got != Stop {
			t.Errorf("asleep again: Process = %v, want Stop", got)
		}
		if spy.starts() != 1 {
			t.Errorf("the phrase must be required again: starts = %d", spy.starts())
		}

		if got := spy.send(s, transcript("hey jargo")); got != Stop {
			t.Errorf("waking again: Process = %v, want Stop", got)
		}
		if spy.starts() != 2 {
			t.Errorf("the phrase should wake it again: starts = %d", spy.starts())
		}
	})
}

// TestWakePhraseStartStripsPunctuation checks transcription output like
// "Hey, Jargo!" still matches the phrase "hey jargo".
func TestWakePhraseStartStripsPunctuation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewWakePhraseStart(WakePhraseStartConfig{Phrases: []string{"hey jargo"}, Timeout: time.Minute})
		spy := attachStart(s)
		defer s.Cleanup()

		if got := spy.send(s, transcript("Hey, Jargo!")); got != Stop {
			t.Errorf("Process = %v, want Stop", got)
		}
		if spy.starts() != 1 {
			t.Errorf("a punctuated wake phrase should wake the strategy: starts = %d", spy.starts())
		}
	})
}

// TestWakePhraseTimeoutEvent checks going back to sleep is reported.
func TestWakePhraseTimeoutEvent(t *testing.T) {
	s := NewWakePhraseStart(WakePhraseStartConfig{Phrases: []string{"hey jargo"}, Timeout: 20 * time.Millisecond})
	timedOut := make(chan struct{}, 1)
	event.OnSignal(s.Events(), EventWakePhraseTimeout, func(context.Context) {
		select {
		case timedOut <- struct{}{}:
		default:
		}
	})
	spy := attachStart(s)
	defer s.Cleanup()

	spy.send(s, transcript("hey jargo"))

	select {
	case <-timedOut:
	case <-time.After(time.Second):
		t.Error("going back to sleep was never reported")
	}
}

// TestWakePhraseStartTimeout checks the inactivity timer puts the session back
// to sleep.
func TestWakePhraseStartTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewWakePhraseStart(WakePhraseStartConfig{Phrases: []string{"hey jargo"}, Timeout: 20 * time.Millisecond})
		spy := attachStart(s)
		defer s.Cleanup()

		spy.send(s, transcript("hey jargo"))
		if spy.starts() != 1 {
			t.Fatal("wake phrase should wake the session")
		}

		eventually(t, func() bool {
			spy.mu.Lock()
			defer spy.mu.Unlock()
			return !s.awake
		}, 2*time.Second, "session should fall asleep after the inactivity timeout")

		if got := spy.send(s, transcript("still there")); got != Stop {
			t.Errorf("after timeout: Process = %v, want Stop", got)
		}
	})
}

// TestWakePhraseStartDefaultTimeout pins the documented 10s default.
func TestWakePhraseStartDefaultTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewWakePhraseStart(WakePhraseStartConfig{Phrases: []string{"hey"}})
		if s.timeout != wakePhraseDefaultTimeout {
			t.Errorf("timeout = %v, want %v", s.timeout, wakePhraseDefaultTimeout)
		}
	})
}

func TestCompileWakePatterns(t *testing.T) {
	tests := []struct {
		name     string
		phrases  []string
		text     string
		want     bool
		wantPats int
	}{
		{"case insensitive", []string{"hey jargo"}, "HEY JARGO", true, 1},
		{"flexible whitespace", []string{"hey jargo"}, "hey    jargo", true, 1},
		{"word boundary", []string{"hey jargo"}, "theyjargo", false, 1},
		{"regex metacharacters are literal", []string{"a.b"}, "axb", false, 1},
		// The phrase is stripped of punctuation as the transcript is, so the
		// two meet without it.
		{"a punctuated phrase matches", []string{"a.b"}, "a.b", true, 1},
		{"an apostrophe", []string{"let's talk"}, "Let's talk.", true, 1},
		{"a hyphen", []string{"hey wall-e"}, "Hey Wall-E", true, 1},
		{"a comma in both", []string{"hey, jargo"}, "Hey, Jargo!", true, 1},
		{"a comma in the phrase alone", []string{"hey, jargo"}, "hey jargo", true, 1},
		{"a phrase that is all punctuation is skipped", []string{"!!!", "Hey, Jargo!"}, "hey jargo", true, 1},
		// Combining marks are not word characters, and are stripped from both.
		{"combining marks", []string{"नमस्ते रोबोट"}, "नमस्ते रोबोट, आज मौसम कैसा है?", true, 1},
		// A no-break space is whitespace, kept between the words.
		{"a no-break space", []string{"hey jargo"}, "hey\u00a0jargo", true, 1},
		{"punctuation in the transcript is stripped", []string{"hey jargo"}, "Hey, Jargo!", true, 1},
		{"blank phrases are skipped", []string{"", "   "}, "anything", false, 0},
		{"any phrase matches", []string{"hey jargo", "ok jargo"}, "ok jargo", true, 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				kept, pats := compileWakePatterns(tt.phrases)
				if len(pats) != tt.wantPats || len(kept) != tt.wantPats {
					t.Fatalf("compiled %d patterns, want %d", len(pats), tt.wantPats)
				}
				s := &WakePhraseStart{phrases: kept, patterns: pats}
				if got := s.checkWakePhrase(tt.text); got != tt.want {
					t.Errorf("checkWakePhrase(%q) = %v, want %v", tt.text, got, tt.want)
				}
			})
		})
	}
}

// TestCompileWakePatternsDoesNotMutateInput guards the caller's slice: the
// compiler quotes words in place while building each pattern.
func TestCompileWakePatternsDoesNotMutateInput(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		phrases := []string{"a.b c"}
		compileWakePatterns(phrases)
		_ = phrases
		if phrases[0] != "a.b c" {
			t.Errorf("caller's phrase was mutated to %q", phrases[0])
		}
	})
}

// TestExternalStart covers the adopt case: another processor already decided the
// turn and announced it, so no interruption or speaking frames are re-emitted.
func TestExternalStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewExternalStart(ExternalStartConfig{})
		spy := attachStart(s)

		if got := spy.send(s, frames.NewVADUserStartedSpeakingFrame(0, time.Now())); got != Continue {
			t.Errorf("Process(vad) = %v, want Continue", got)
		}
		if spy.starts() != 0 {
			t.Error("ExternalStart must ignore VAD")
		}

		if got := spy.send(s, frames.NewUserStartedSpeakingFrame()); got != Continue {
			t.Errorf("Process(user started) = %v, want Continue", got)
		}
		if spy.starts() != 1 {
			t.Fatalf("starts = %d, want 1", spy.starts())
		}
		if p := spy.started[0]; p.EnableInterruptions || p.EnableUserSpeakingFrames {
			t.Errorf("params = %+v, want both disabled (the external processor emits them)", p)
		}
	})
}

// TestExternalStartResolvesAProposal covers the decide case: the service asked
// for a decision rather than announcing one, so this strategy makes it and
// emits the turn frame and the interruption itself.
func TestExternalStartResolvesAProposal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewExternalStart(ExternalStartConfig{})
		spy := attachStart(s)

		if got := spy.send(s, frames.NewProposedUserStartedSpeakingFrame()); got != Continue {
			t.Errorf("Process(proposal) = %v, want Continue", got)
		}
		if spy.starts() != 1 {
			t.Fatalf("a proposal did not start the turn: starts = %d", spy.starts())
		}
		if p := spy.started[0]; !p.EnableInterruptions || !p.EnableUserSpeakingFrames {
			t.Errorf("params = %+v, want both enabled (this strategy decided)", p)
		}
		if !s.ResolvesProposedTurnStartFrames() {
			t.Error("a strategy that acts on a proposal must report that it resolves them")
		}
	})
}

// TestExternalStartConfiguredFlagsApplyToProposalsOnly checks the construction
// setting shapes the decide path, while the adopt path always suppresses.
func TestExternalStartConfiguredFlagsApplyToProposalsOnly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		off := false
		s := NewExternalStart(ExternalStartConfig{EnableInterruptions: &off})
		spy := attachStart(s)

		spy.send(s, frames.NewProposedUserStartedSpeakingFrame())
		if p := spy.started[0]; p.EnableInterruptions || !p.EnableUserSpeakingFrames {
			t.Errorf("resolving gave %+v, want interruptions off and speaking frames on", p)
		}

		spy.send(s, frames.NewUserStartedSpeakingFrame())
		if p := spy.started[1]; p.EnableInterruptions || p.EnableUserSpeakingFrames {
			t.Errorf("adopting gave %+v, want both suppressed", p)
		}
	})
}

// TestExternalStop covers the adopt case over a whole turn: a stop with nothing
// transcribed yet holds the turn open, and the stop after the transcript ends it
// without re-emitting the frames the emitter already sent.
func TestExternalStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewExternalStop(ExternalStopConfig{Timeout: 20 * time.Millisecond})
		spy := attachStop(s)
		defer s.Cleanup()

		spy.sendStop(s, frames.NewVADUserStartedSpeakingFrame(0.2, time.Now()))
		spy.sendStop(s, frames.NewUserStartedSpeakingFrame())
		spy.sendStop(s, frames.NewUserStoppedSpeakingFrame())
		if spy.stops() != 0 {
			t.Fatal("a stop with nothing transcribed must not end the turn")
		}

		spy.sendStop(s, frames.NewUserStartedSpeakingFrame())
		spy.sendStop(s, transcript("book me a table"))
		if spy.stops() != 0 {
			t.Fatal("a transcript on its own is not the end of a turn")
		}

		spy.sendStop(s, frames.NewUserStoppedSpeakingFrame())
		if spy.stops() != 1 {
			t.Fatalf("the stop should end the turn at once: stops = %d", spy.stops())
		}

		spy.mu.Lock()
		defer spy.mu.Unlock()
		// The strategy only reports the user done: the controller runs the
		// turn's inference.
		if spy.inferences != 0 {
			t.Errorf("inference triggers = %d, want 0", spy.inferences)
		}
		if p := spy.stopped[0]; p.EnableUserSpeakingFrames {
			t.Error("adopting a turn stop must not re-emit user speaking frames")
		}
	})
}

// TestExternalStopResolvesAProposal covers the decide case: the service proposed
// the end of the turn rather than announcing it, so this strategy decides and
// emits the turn frame itself.
func TestExternalStopResolvesAProposal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewExternalStop(ExternalStopConfig{Timeout: 20 * time.Millisecond})
		spy := attachStop(s)
		defer s.Cleanup()

		spy.sendStop(s, frames.NewProposedUserStartedSpeakingFrame())
		spy.sendStop(s, transcript("book me a table"))
		spy.sendStop(s, frames.NewProposedUserStoppedSpeakingFrame())

		if spy.stops() != 1 {
			t.Fatalf("a proposed stop should end the turn: stops = %d", spy.stops())
		}
		spy.mu.Lock()
		defer spy.mu.Unlock()
		if p := spy.stopped[0]; !p.EnableUserSpeakingFrames {
			t.Errorf("params = %+v, want speaking frames enabled (this strategy decided)", p)
		}
		if !s.ResolvesProposedTurnStopFrames() {
			t.Error("a strategy that acts on a proposal must report that it resolves them")
		}
	})
}

// TestExternalStopLateTranscriptStillEndsTheTurn checks the retry: the stop
// signal lands before any transcript does, so finalization has to come from the
// strategy's own timer once the transcript arrives.
func TestExternalStopLateTranscriptStillEndsTheTurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewExternalStop(ExternalStopConfig{Timeout: 20 * time.Millisecond})
		spy := attachStop(s)
		defer s.Cleanup()

		// The controller opens the turn on every stop strategy before any signal
		// arrives; the retry only runs while a turn is open.
		spy.mu.Lock()
		s.TurnStarted()
		spy.mu.Unlock()

		spy.sendStop(s, frames.NewUserStartedSpeakingFrame())
		spy.sendStop(s, frames.NewUserStoppedSpeakingFrame())
		if spy.stops() != 0 {
			t.Fatal("ended the turn with nothing transcribed")
		}

		// Well past the retry period, so the transcript cannot be caught by the
		// timer the stop signal left running.
		time.Sleep(120 * time.Millisecond)
		spy.sendStop(s, transcript("book me a table"))

		eventually(t, func() bool { return spy.stops() >= 1 }, 2*time.Second,
			"a transcript arriving after the stop never ended the turn")

		spy.mu.Lock()
		defer spy.mu.Unlock()
		if p := spy.stopped[0]; p.EnableUserSpeakingFrames {
			t.Errorf("params = %+v, want the emission setting the adopt path carried", p)
		}
	})
}

// TestExternalStopWaitsForTranscript checks the default: no text yet means no
// turn end, and a pending interim keeps the turn open.
func TestExternalStopWaitsForTranscript(t *testing.T) {
	t.Run("no transcript", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s := NewExternalStop(ExternalStopConfig{Timeout: 10 * time.Millisecond})
			spy := attachStop(s)
			defer s.Cleanup()

			spy.sendStop(s, frames.NewUserStoppedSpeakingFrame())
			time.Sleep(100 * time.Millisecond)
			if spy.stops() != 0 {
				t.Error("must not end the turn without a transcript")
			}
		})
	})

	t.Run("interim still pending", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s := NewExternalStop(ExternalStopConfig{Timeout: 10 * time.Millisecond})
			spy := attachStop(s)
			defer s.Cleanup()

			spy.sendStop(s, transcript("hello"))
			spy.sendStop(s, interim("and also"))
			spy.sendStop(s, frames.NewUserStoppedSpeakingFrame())
			time.Sleep(100 * time.Millisecond)
			if spy.stops() != 0 {
				t.Error("a pending interim means more speech is coming; the turn must stay open")
			}

			// The final transcript clears the interim and lets the next stop through.
			spy.sendStop(s, transcript("and also this"))
			spy.sendStop(s, frames.NewUserStoppedSpeakingFrame())
			eventually(t, func() bool { return spy.stops() == 1 }, 2*time.Second, "stop after the final transcript")
		})
	})

	t.Run("empty transcript does not count", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s := NewExternalStop(ExternalStopConfig{Timeout: 10 * time.Millisecond})
			spy := attachStop(s)
			defer s.Cleanup()

			spy.sendStop(s, transcript(""))
			spy.sendStop(s, frames.NewUserStoppedSpeakingFrame())
			time.Sleep(100 * time.Millisecond)
			if spy.stops() != 0 {
				t.Error("an empty transcript is not text")
			}
		})
	})

	t.Run("disabled", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s := NewExternalStop(ExternalStopConfig{
				Timeout:           10 * time.Millisecond,
				WaitForTranscript: new(false),
			})
			spy := attachStop(s)
			defer s.Cleanup()

			spy.sendStop(s, frames.NewUserStoppedSpeakingFrame())
			eventually(t, func() bool { return spy.stops() == 1 }, 2*time.Second,
				"with WaitForTranscript off the stop should fire regardless")
		})
	})
}

// TestExternalStopUserResumed checks the retry stays quiet while the user is
// speaking again: a stop that could not go through must not land later, over
// speech that has since resumed.
func TestExternalStopUserResumed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewExternalStop(ExternalStopConfig{Timeout: 20 * time.Millisecond})
		spy := attachStop(s)
		defer s.Cleanup()

		spy.mu.Lock()
		s.TurnStarted()
		spy.mu.Unlock()

		spy.sendStop(s, frames.NewUserStartedSpeakingFrame())
		spy.sendStop(s, frames.NewUserStoppedSpeakingFrame()) // nothing transcribed yet
		spy.sendStop(s, frames.NewUserStartedSpeakingFrame()) // and the user carries on
		spy.sendStop(s, transcript("hold on"))

		time.Sleep(150 * time.Millisecond)
		if spy.stops() != 0 {
			t.Error("the turn must not end while the user is speaking again")
		}
	})
}

// TestExternalStopTimerQuietBetweenTurns checks the retry does not fire when no
// turn is open. With the transcript wait off it would otherwise finalize on
// every tick, forever.
func TestExternalStopTimerQuietBetweenTurns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewExternalStop(ExternalStopConfig{
			Timeout:           20 * time.Millisecond,
			WaitForTranscript: new(false),
		})
		spy := attachStop(s)
		defer s.Cleanup()

		// No turn has been opened: several ticks should pass in silence.
		time.Sleep(150 * time.Millisecond)
		if spy.stops() != 0 {
			t.Fatalf("the retry fired with no turn open: stops = %d", spy.stops())
		}

		spy.mu.Lock()
		s.TurnStarted()
		spy.mu.Unlock()
		spy.sendStop(s, frames.NewProposedUserStoppedSpeakingFrame())
		if spy.stops() != 1 {
			t.Fatalf("once a turn is open the stop should end it: stops = %d", spy.stops())
		}

		// And it falls silent again after the turn ends.
		spy.mu.Lock()
		s.TurnStopped()
		spy.mu.Unlock()
		time.Sleep(150 * time.Millisecond)
		if spy.stops() != 1 {
			t.Errorf("the retry fired after the turn ended: stops = %d", spy.stops())
		}
	})
}

// TestExternalStopResetsPerTurn checks TurnStarted/TurnStopped clear the
// transcript evidence so it can't leak into the next turn.
func TestExternalStopResetsPerTurn(t *testing.T) {
	for _, tt := range []struct {
		name  string
		reset func(s *ExternalStop)
	}{
		{"TurnStarted", func(s *ExternalStop) { s.TurnStarted() }},
		{"TurnStopped", func(s *ExternalStop) { s.TurnStopped() }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s := NewExternalStop(ExternalStopConfig{Timeout: 10 * time.Millisecond})
			spy := attachStop(s)
			defer s.Cleanup()

			spy.sendStop(s, transcript("previous turn"))
			spy.mu.Lock()
			tt.reset(s)
			spy.mu.Unlock()

			spy.sendStop(s, frames.NewUserStoppedSpeakingFrame())
			time.Sleep(100 * time.Millisecond)
			if spy.stops() != 0 {
				t.Error("transcript evidence from the previous turn must not end this one")
			}
		})
	}
}

// TestExternalStopDefaultTimeout pins the documented 500ms default.
func TestExternalStopDefaultTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewExternalStop(ExternalStopConfig{})
		if s.timeout != 500*time.Millisecond {
			t.Errorf("timeout = %v, want 500ms", s.timeout)
		}
		if !s.waitForTx {
			t.Error("WaitForTranscript should default to true")
		}
	})
}

// TestMuteStrategies drives each strategy over a frame sequence and checks the
// muted state it reports at every step.
func TestMuteStrategies(t *testing.T) {
	botStart := func() frames.Frame { return frames.NewBotStartedSpeakingFrame() }
	botStop := func() frames.Frame { return frames.NewBotStoppedSpeakingFrame() }
	other := func() frames.Frame { return frames.NewUserSpeakingFrame() }
	ttsError := func() frames.Frame { return frames.NewErrorFrame("TTS failed") }

	type step struct {
		frame frames.Frame
		want  bool
	}
	tests := []struct {
		name  string
		build func() MuteStrategy
		steps []step
	}{
		{
			name:  "AlwaysUserMute mutes for every bot turn",
			build: func() MuteStrategy { return NewAlwaysUserMute() },
			steps: []step{
				{other(), false},
				{botStart(), true},
				{other(), true},
				{botStop(), false},
				{botStart(), true}, // and again on the second turn
				{botStop(), false},
			},
		},
		{
			name:  "FirstSpeechUserMute mutes only the first bot turn",
			build: func() MuteStrategy { return NewFirstSpeechUserMute() },
			steps: []step{
				{other(), false}, // pre-speech input is allowed
				{botStart(), true},
				{other(), true},
				{botStop(), false},
				{botStart(), false}, // never again
				{other(), false},
				{botStop(), false},
			},
		},
		{
			name:  "MuteUntilFirstBotComplete mutes from session start",
			build: func() MuteStrategy { return NewMuteUntilFirstBotComplete() },
			steps: []step{
				{other(), true}, // muted before the bot has even spoken
				{botStart(), true},
				{botStop(), false},
				{other(), false},
				{botStart(), false},
			},
		},
		{
			// A first turn that produces no audio never reports the bot falling
			// silent, and no later turn can supply it either, since a muted
			// user cannot prompt one.
			name:  "MuteUntilFirstBotComplete releases on a first turn that failed",
			build: func() MuteStrategy { return NewMuteUntilFirstBotComplete() },
			steps: []step{
				{other(), true},
				{ttsError(), false},
				{other(), false},
			},
		},
		{
			// Once the bot is speaking the transport ends the turn on its own
			// when the audio dries up, so an error there is not what releases
			// the mute.
			name:  "MuteUntilFirstBotComplete keeps the mute through an error mid-speech",
			build: func() MuteStrategy { return NewMuteUntilFirstBotComplete() },
			steps: []step{
				{botStart(), true},
				{ttsError(), true},
				{other(), true},
				{botStop(), false},
				{other(), false},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := tt.build()
			for i, st := range tt.steps {
				if got := s.ShouldMute(st.frame); got != st.want {
					t.Errorf("step %d (%s): ShouldMute = %v, want %v", i, st.frame.Name(), got, st.want)
				}
			}
		})
	}
}

// TestFunctionCallUserMute checks the strategy stays muted until every in-flight
// call has settled, whether by result or cancellation.
func TestFunctionCallUserMute(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewFunctionCallUserMute()

		if s.ShouldMute(frames.NewUserSpeakingFrame()) {
			t.Error("no calls in flight: want unmuted")
		}

		started := frames.NewFunctionCallsStartedFrame([]frames.FunctionCallFromLLM{
			{ToolCallID: "a", FunctionName: "lookup"},
			{ToolCallID: "b", FunctionName: "book"},
		})
		if !s.ShouldMute(started) {
			t.Error("calls in flight: want muted")
		}

		if !s.ShouldMute(frames.NewFunctionCallResultFrame("a", "lookup", nil, "ok")) {
			t.Error("one call still in flight: want muted")
		}
		if s.ShouldMute(frames.NewFunctionCallCancelFrame("b", "book")) {
			t.Error("all calls settled: want unmuted")
		}

		// An unknown ID must not unmute anything or corrupt the set.
		s.ShouldMute(started)
		if s.ShouldMute(frames.NewFunctionCallResultFrame("zzz", "other", nil, "ok")) != true {
			t.Error("an unrelated result must leave the in-flight calls muted")
		}
	})
}

func TestDefaultStrategyChains(t *testing.T) {
	t.Run("start defaults", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			got := DefaultStartStrategies()
			if len(got) != 2 {
				t.Fatalf("len = %d, want 2", len(got))
			}
			if _, ok := got[0].(*VADStart); !ok {
				t.Errorf("first = %T, want *VADStart", got[0])
			}
			if _, ok := got[1].(*TranscriptionStart); !ok {
				t.Errorf("second = %T, want *TranscriptionStart", got[1])
			}
		})
	})

	t.Run("stop defaults", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			got := DefaultStopStrategies()
			if len(got) != 1 {
				t.Fatalf("len = %d, want 1", len(got))
			}
			// The end of a turn is the model's call by default, so a pause it rates
			// as unfinished does not end the turn.
			stop, ok := got[0].(*TurnAnalyzerStop)
			if !ok {
				t.Fatalf("first = %T, want *TurnAnalyzerStop", got[0])
			}
			if !onnxrt.Available() {
				// With no runtime to load the model with, the chain carries the
				// reason and reports it from Setup rather than pretending to decide.
				if err := stop.Setup(processor.Setup{}); err == nil {
					t.Error("Setup succeeded with no ONNX runtime to load the model with")
				}
				return
			}
			if stop.analyzer == nil {
				t.Error("the default stop strategy has no analyzer")
			}
		})
	})

	t.Run("fillDefaults only fills empty chains", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			custom := NewExternalStart(ExternalStartConfig{})
			s := UserTurnStrategies{Start: []StartStrategy{custom}}
			s.FillDefaults()
			if len(s.Start) != 1 || s.Start[0] != custom {
				t.Error("a provided start chain must be left alone")
			}
			if len(s.Stop) == 0 {
				t.Error("an empty stop chain must be filled")
			}
		})
	})
}

func TestExternalStrategies(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := ExternalStrategies(ExternalStrategiesConfig{})
		if len(s.Start) != 1 {
			t.Fatalf("start len = %d, want 1", len(s.Start))
		}
		if _, ok := s.Start[0].(*ExternalStart); !ok {
			t.Errorf("start = %T, want *ExternalStart", s.Start[0])
		}
		if len(s.Stop) != 1 {
			t.Fatalf("stop len = %d, want 1", len(s.Stop))
		}
		if _, ok := s.Stop[0].(*ExternalStop); !ok {
			t.Errorf("stop = %T, want *ExternalStop", s.Stop[0])
		}
	})
}

// TestFilterIncompleteUserTurnStrategies checks the stop strategies given are
// kept as they are and the LLM gate is added after them.
func TestFilterIncompleteUserTurnStrategies(t *testing.T) {
	t.Run("keeps supplied detectors", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			detector := NewExternalStop(ExternalStopConfig{})
			got := FilterIncompleteUserTurnStrategies([]StopStrategy{detector}, llm.UserTurnCompletionConfig{})
			if len(got.Stop) != 2 {
				t.Fatalf("stop len = %d, want detector + completion", len(got.Stop))
			}
			if got.Stop[0] != StopStrategy(detector) {
				t.Errorf("detector = %T, want the one given", got.Stop[0])
			}
			if _, ok := got.Stop[1].(*LLMTurnCompletionStop); !ok {
				t.Errorf("finalizer = %T, want *LLMTurnCompletionStop", got.Stop[1])
			}
			if len(got.Start) != 0 {
				t.Error("the start chain should be left to fillDefaults")
			}
		})
	})

	t.Run("empty detectors use the defaults", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			got := FilterIncompleteUserTurnStrategies(nil, llm.UserTurnCompletionConfig{})
			if len(got.Stop) != len(DefaultStopStrategies())+1 {
				t.Errorf("stop len = %d, want defaults + completion", len(got.Stop))
			}
		})
	})
}

// TestLLMTurnCompletionStopConfiguresTheLLM checks the gate turns the marker
// protocol on when the pipeline starts. Nothing else configures the LLM, so a
// gate that failed to send this would leave the model answering without the
// protocol and every turn would fall through the unmarked-response path.
func TestLLMTurnCompletionStopConfiguresTheLLM(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := llm.UserTurnCompletionConfig{
			IncompleteShortTimeout: 3 * time.Second,
			IncompleteShortPrompt:  "Go on.",
		}
		spy := newSpy()
		gate := NewLLMTurnCompletionStop(cfg)
		gate.attach(gate, spy.env())

		spy.sendStop(gate, frames.NewStartFrame())

		spy.mu.Lock()
		defer spy.mu.Unlock()
		if len(spy.pushedFrame) != 1 {
			t.Fatalf("the gate pushed %d frames on start, want 1 settings update", len(spy.pushedFrame))
		}
		if spy.pushed[0] != processor.Downstream {
			t.Errorf("the settings update went %v, want downstream to the LLM", spy.pushed[0])
		}

		update, ok := spy.pushedFrame[0].(*frames.LLMUpdateSettingsFrame)
		if !ok {
			t.Fatalf("pushed %T, want an LLMUpdateSettingsFrame", spy.pushedFrame[0])
		}
		if !update.ReachInactiveServices {
			t.Error("the update must reach every LLM behind a switcher, not only the active one")
		}

		delta, ok := update.Delta.(*settings.LLM)
		if !ok {
			t.Fatalf("the update carries %T, want *settings.LLM", update.Delta)
		}
		entries, _ := delta.Extensions.Value()
		if len(entries) != 1 {
			t.Fatalf("the update carries %d extension entries, want one", len(entries))
		}
		build, ok := entries[0].(func() llm.Extension)
		if !ok {
			t.Fatalf("the entry is %T, want a function that builds the extension for each service", entries[0])
		}
		extension, ok := build().(*llm.TurnCompletionExtension)
		if !ok {
			t.Fatal("the entry does not build the turn-completion extension")
		}
		if c := extension.Config(); c.IncompleteShortPrompt != "Go on." {
			t.Errorf("the extension is configured with %+v, want the configuration the gate was built with", c)
		}
		if build() == llm.Extension(extension) {
			t.Error("the entry built the same extension twice; each service needs one of its own")
		}
	})
}

func TestDefaultTurnParams(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		if got := DefaultStartedParams(); !got.EnableInterruptions || !got.EnableUserSpeakingFrames {
			t.Errorf("DefaultStartedParams = %+v, want both enabled", got)
		}
		if got := DefaultStoppedParams(); !got.EnableUserSpeakingFrames {
			t.Errorf("DefaultStoppedParams = %+v, want speaking frames enabled", got)
		}
	})
}

// TestStopStrategyBaseEmits covers the frame-emitting helpers a stop strategy
// uses to reach the pipeline.
func TestStopStrategyBaseEmits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := &plainStop{}
		b.EnableUserSpeakingFrames = new(true)
		spy := newSpy()
		b.attach(b, spy.env())

		b.Push(frames.NewUserSpeakingFrame(), processor.Upstream)
		b.BroadcastFrame(func() frames.Frame { return frames.NewBotSpeakingFrame() })
		b.ReportStopped()

		// The decision is attributed to the strategy that made it, which is what
		// lets a listener tell one stop strategy's verdict from another's.
		if len(spy.stoppedBy) != 1 || spy.stoppedBy[0] != StopStrategy(b) {
			t.Errorf("stoppedBy = %v, want the strategy that triggered", spy.stoppedBy)
		}

		if len(spy.pushed) != 1 || spy.pushed[0] != processor.Upstream {
			t.Errorf("pushed = %v, want one Upstream push", spy.pushed)
		}
		if len(spy.broadcast) != 1 {
			t.Errorf("broadcast = %d frames, want 1", len(spy.broadcast))
		}
		// ReportStopped only reports the decision: the controller runs the
		// inference.
		if spy.inferences != 0 || len(spy.stopped) != 1 {
			t.Errorf("inferences = %d, stops = %d, want 0 and 1", spy.inferences, len(spy.stopped))
		}
		if !spy.stopped[0].EnableUserSpeakingFrames {
			t.Error("the base's EnableUserSpeakingFrames should reach the stop params")
		}
	})
}

// TestStartStrategyBaseEmits covers the frame-emitting helpers a start strategy
// uses to reach the pipeline.
func TestStartStrategyBaseEmits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := &plainStart{}
		spy := newSpy()
		b.attach(b, spy.env())

		b.Push(frames.NewUserSpeakingFrame(), processor.Upstream)
		b.BroadcastFrame(func() frames.Frame { return frames.NewBotSpeakingFrame() })

		if len(spy.pushed) != 1 || spy.pushed[0] != processor.Upstream {
			t.Errorf("pushed = %v, want one Upstream push", spy.pushed)
		}
		if len(spy.broadcast) != 1 {
			t.Errorf("broadcast = %d frames, want 1", len(spy.broadcast))
		}
	})
}

// TestStrategyEnvAfterCancel checks a canceled timeout never runs its callback.
func TestStrategyEnvAfterCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		spy := newSpy()
		env := spy.env()

		fired := false
		spy.mu.Lock()
		cancel := env.after(10*time.Millisecond, func() { fired = true })
		cancel()
		spy.mu.Unlock()

		time.Sleep(100 * time.Millisecond)
		spy.mu.Lock()
		defer spy.mu.Unlock()
		if fired {
			t.Error("a canceled timeout must not run")
		}
	})
}

// TestStrategyEnvAfterRuns checks the callback runs with the shared mutex held,
// which is the contract strategies rely on instead of locking themselves.
func TestStrategyEnvAfterRuns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		spy := newSpy()
		env := spy.env()

		done := make(chan struct{})
		env.after(5*time.Millisecond, func() {
			if spy.mu.TryLock() {
				spy.mu.Unlock()
				t.Error("callback should run with the shared mutex already held")
			}
			close(done)
		})

		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("timeout callback never ran")
		}
	})
}

// errEmit is the failure a fakeEmitter reports.
//
//nolint:gochecknoglobals // sentinel error
var errEmit = errors.New("emit failed")

// fakeEmitter records what the idle controller's callback sends into the
// pipeline.
type fakeEmitter struct {
	pushed    []processor.Direction
	broadcast int
	err       error
}

func (e *fakeEmitter) Push(_ context.Context, _ frames.Frame, dir processor.Direction) error {
	e.pushed = append(e.pushed, dir)
	return e.err
}

func (e *fakeEmitter) BroadcastFrame(_ context.Context, _ func() frames.Frame) error {
	e.broadcast++
	return e.err
}

// TestUserIdleControllerEmit covers the frame-sending helpers an idle callback
// uses, including the guard for a controller that was never set up.
func TestUserIdleControllerEmit(t *testing.T) {
	t.Run("without an emitter", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c := NewUserIdleController(IdleConfig{})
			if err := c.Push(t.Context(), frames.NewUserSpeakingFrame(), processor.Downstream); err != nil {
				t.Errorf("Push before Setup: %v", err)
			}
			if err := c.BroadcastFrame(t.Context(), func() frames.Frame { return frames.NewUserSpeakingFrame() }); err != nil {
				t.Errorf("Broadcast before Setup: %v", err)
			}
		})
	})

	t.Run("with an emitter", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			emit := &fakeEmitter{}
			c := NewUserIdleController(IdleConfig{})
			c.Setup(t.Context(), emit)

			if err := c.Push(t.Context(), frames.NewUserSpeakingFrame(), processor.Upstream); err != nil {
				t.Errorf("Push: %v", err)
			}
			if err := c.BroadcastFrame(t.Context(), func() frames.Frame { return frames.NewUserSpeakingFrame() }); err != nil {
				t.Errorf("Broadcast: %v", err)
			}
			if len(emit.pushed) != 1 || emit.pushed[0] != processor.Upstream {
				t.Errorf("pushed = %v, want one Upstream push", emit.pushed)
			}
			if emit.broadcast != 1 {
				t.Errorf("broadcast = %d, want 1", emit.broadcast)
			}
			c.Cleanup()
		})
	})

	t.Run("emitter errors propagate", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			emit := &fakeEmitter{err: errEmit}
			c := NewUserIdleController(IdleConfig{})
			c.Setup(t.Context(), emit)

			if err := c.Push(t.Context(), frames.NewUserSpeakingFrame(), processor.Downstream); !errors.Is(err, errEmit) {
				t.Errorf("Push error = %v, want errEmit", err)
			}
			build := func() frames.Frame { return frames.NewUserSpeakingFrame() }
			if err := c.BroadcastFrame(t.Context(), build); !errors.Is(err, errEmit) {
				t.Errorf("Broadcast error = %v, want errEmit", err)
			}
		})
	})
}

// slowAnalyzer takes a fixed time to judge the end of a turn, standing in for a
// model whose inference is not free.
type slowAnalyzer struct {
	*turn.Base

	took time.Duration
}

func (slowAnalyzer) SetSampleRate(int) {}
func (slowAnalyzer) AppendAudio([]byte, bool) (turn.EndOfTurnState, error) {
	return turn.Incomplete, nil
}

func (a slowAnalyzer) AnalyzeEndOfTurn() (turn.EndOfTurnState, *turn.MetricsData, error) {
	time.Sleep(a.took)
	return turn.Complete, &turn.MetricsData{Complete: true, Probability: 0.9, E2EProcessing: a.took}, nil
}
func (slowAnalyzer) SpeechTriggered() bool      { return false }
func (slowAnalyzer) Params() turn.Params        { return turn.DefaultSmartTurnParams() }
func (slowAnalyzer) Clear()                     {}
func (slowAnalyzer) Cleanup() error             { return nil }
func (slowAnalyzer) UpdateVADStartSecs(float64) {}

// The STT safety net is anchored to the end of the user's speech, so the time
// the analyzer spends judging the turn comes out of the budget rather than
// extending it.
func TestTurnAnalyzerSTTTimeoutAnchoredToSpeechEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			inference = 150 * time.Millisecond
			stopSecs  = 0.2
			sttP99    = 600 * time.Millisecond
		)

		s := NewTurnAnalyzerStop(TurnAnalyzerConfig{Analyzer: slowAnalyzer{took: inference}})
		spy := attachStop(s)

		spy.sendStop(s, frames.NewSTTMetadataFrame("stt", sttP99))
		spy.sendStop(s, frames.NewVADUserStartedSpeakingFrame(stopSecs, time.Now()))

		// A transcript that is not final: only the safety net can release the turn.
		spy.sendStop(s, transcript("hello"))

		start := time.Now()
		spy.sendStop(s, frames.NewVADUserStoppedSpeakingFrame(stopSecs, time.Now()))

		// Anchored, the turn is released sttP99 minus the VAD's own stop window after
		// the speech ended, whatever the analyzer cost. Unanchored it would be that
		// plus the inference time.
		want := sttP99 - time.Duration(stopSecs*float64(time.Second))
		eventually(t, func() bool { return spy.stops() == 1 }, 2*time.Second, "turn never released")
		elapsed := time.Since(start)

		if elapsed < inference {
			t.Errorf("released after %v, before the analyzer even finished (%v)", elapsed, inference)
		}
		if slack := want + inference/2; elapsed > slack {
			t.Errorf("released after %v, want about %v: the inference time was added to "+
				"the budget rather than taken out of it", elapsed, want)
		}
	})
}

// verdictAnalyzer judges each end of turn by the next verdict in its list.
type verdictAnalyzer struct {
	slowAnalyzer

	mu       sync.Mutex
	verdicts []turn.EndOfTurnState
}

func (a *verdictAnalyzer) AnalyzeEndOfTurn() (turn.EndOfTurnState, *turn.MetricsData, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	v := a.verdicts[0]
	a.verdicts = a.verdicts[1:]
	return v, nil, nil
}

// Speech resumed within a turn needs its own transcript before the turn ends.
// A turn kept open across a pause (the first part judged incomplete) already
// holds the first part's transcript. When the user resumes and the analyzer
// calls the turn complete, that older transcript must not release the turn
// before the resumed speech is transcribed.
func TestSpeechResumedMidTurnWaitsForItsOwnTranscript(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const stopSecs = 0.2

		a := &verdictAnalyzer{verdicts: []turn.EndOfTurnState{turn.Incomplete, turn.Complete}}
		s := NewTurnAnalyzerStop(TurnAnalyzerConfig{Analyzer: a})
		spy := attachStop(s)

		// A p99 below stop_secs leaves no STT wait once the user stops.
		spy.sendStop(s, frames.NewSTTMetadataFrame("stt", 50*time.Millisecond))

		spy.sendStop(s, frames.NewVADUserStartedSpeakingFrame(stopSecs, time.Now()))
		spy.sendStop(s, transcript("I was thinking about buying"))
		spy.sendStop(s, frames.NewVADUserStoppedSpeakingFrame(stopSecs, time.Now()))

		spy.sendStop(s, frames.NewVADUserStartedSpeakingFrame(stopSecs, time.Now()))
		spy.sendStop(s, frames.NewVADUserStoppedSpeakingFrame(stopSecs, time.Now()))
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		if n := spy.stops(); n != 0 {
			t.Fatalf("stops = %d before the resumed speech was transcribed, want 0", n)
		}

		spy.sendStop(s, transcript("a pair of running shoes"))
		eventually(t, func() bool { return spy.stops() == 1 }, time.Second, "turn never released")

		s.Cleanup()
	})
}

// A service whose server decides where a turn ends publishes no latency, and
// none is what the strategy must wait: there is no closing transcript still on
// its way to leave room for.
func TestTurnAnalyzerNoPublishedLatencyWaitsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const stopSecs = 0.2

		s := NewTurnAnalyzerStop(TurnAnalyzerConfig{Analyzer: slowAnalyzer{}})
		spy := attachStop(s)

		spy.sendStop(s, frames.NewSTTMetadataFrame("stt", 0))
		spy.sendStop(s, frames.NewVADUserStartedSpeakingFrame(stopSecs, time.Now()))
		spy.sendStop(s, transcript("hello"))

		start := time.Now()
		spy.sendStop(s, frames.NewVADUserStoppedSpeakingFrame(stopSecs, time.Now()))

		eventually(t, func() bool { return spy.stops() == 1 }, time.Second, "turn never released")
		if elapsed := time.Since(start); elapsed > 250*time.Millisecond {
			t.Errorf("released after %v, want no wait at all", elapsed)
		}
	})
}

// plainStop is a stop strategy that does nothing but carry the base, for testing
// what the base itself provides.
type plainStart struct{ StartStrategyBase }

func (p *plainStart) Process(frames.Frame) (ProcessFrameResult, error) { return Continue, nil }

type plainStop struct{ StopStrategyBase }

func (p *plainStop) Process(frames.Frame) (ProcessFrameResult, error) { return Continue, nil }

// timerStop is a stop strategy that holds nothing but an armed timer, so a test
// can cancel one from cleanup while its callback is running.
type timerStop struct {
	StopStrategyBase
	cancel func()
	fired  atomic.Int64
}

// Process takes no interest in any frame; the timer is all this strategy has.
func (s *timerStop) Process(frames.Frame) (ProcessFrameResult, error) { return Continue, nil }

// arm schedules the timer. Like everything a strategy does, it runs with the
// shared mutex held.
func (s *timerStop) arm(d time.Duration) {
	s.cancel = s.env.after(d, func() { s.fired.Add(1) })
}

// Cleanup cancels the timer, the way every strategy holding one does.
func (s *timerStop) Cleanup() {
	if s.cancel != nil {
		s.cancel()
		s.cancel = nil
	}
}

// TestCleanupCancelsATimerWithoutRacingIt covers tearing a controller down while
// one of its strategies has a timer that has just fired.
//
// Canceling a timer is only safe against its own callback with the shared mutex
// held: the callback takes the mutex and re-reads the cancel flag, which is what
// keeps a timer that fired just before the teardown from acting on a turn that
// is over. Cleaning up without the mutex raced the write to that flag against
// the callback's read of it, and left the callback free to run on state the
// teardown was already releasing.
//
// The test arms a timer and holds the mutex until it has fired, so the callback
// is waiting on the mutex when cleanup starts. Run with -race.
func TestCleanupCancelsATimerWithoutRacingIt(t *testing.T) {
	for range 50 {
		s := &timerStop{}
		c := NewUserTurnController(UserTurnStrategies{Stop: []StopStrategy{s}}, 0)
		if err := c.Setup(t.Context(), processor.Setup{}); err != nil {
			t.Fatalf("setup: %v", err)
		}

		// The callback cannot get past the mutex until this returns, so it is
		// contending for it exactly when cleanup cancels the timer.
		s.env.locked(func() {
			s.arm(time.Millisecond)
			time.Sleep(5 * time.Millisecond)
		})
		c.Cleanup()

		// Whether the callback ran is not fixed, and is not the point: a timer
		// that fired before the teardown may well win the mutex and complete,
		// as a canceled task runs on to its next suspension point. What the
		// mutex buys is that it cannot run *alongside* the teardown, which is
		// what the race detector is here to check.
		//
		// What is fixed is that canceling stops it happening again: once
		// cleanup has returned, the callback either already ran or will take
		// the mutex, see the cancel, and return without running.
		ran := s.fired.Load()
		time.Sleep(10 * time.Millisecond)
		if got := s.fired.Load(); got != ran {
			t.Fatalf("the timer ran its callback after cleanup canceled it")
		}
	}
}

// The phrase reported is the one configured, as written, though it matched
// without its punctuation, and a phrase that is only punctuation is skipped.
// The strategy that heard it is the event's source.
func TestWakePhraseDetectedEvent(t *testing.T) {
	s := NewWakePhraseStart(WakePhraseStartConfig{Phrases: []string{"!!!", "Hey, Jargo!"}, Timeout: time.Minute})
	type detection struct {
		source any
		phrase any
	}
	detected := make(chan detection, 1)
	s.Events().Add(EventWakePhraseDetected, func(_ context.Context, source any, args ...any) {
		detected <- detection{source, args[0]}
	})
	spy := attachStart(s)
	defer s.Cleanup()

	spy.send(s, transcript("hey jargo"))
	select {
	case d := <-detected:
		if d.phrase != "Hey, Jargo!" {
			t.Errorf("detected %q, want %q", d.phrase, "Hey, Jargo!")
		}
		if d.source != s {
			t.Errorf("source = %v, want the strategy", d.source)
		}
	case <-time.After(time.Second):
		t.Fatal("the wake phrase was never reported")
	}
}

// cleanupStop cleans s up at the end of the test, under the spy's mutex as the
// controller would.
func cleanupStop(t *testing.T, sp *spy, s StopStrategy) {
	t.Helper()
	t.Cleanup(func() {
		sp.mu.Lock()
		defer sp.mu.Unlock()
		s.Cleanup()
	})
}

// A service's own endpointing can deliver the transcript before it is asked to
// finalize; the confirmation then has no text to carry and arrives as a
// TranscriptionFinalizedFrame. It releases the turn like a finalized transcript
// instead of waiting out the safety net.
func TestTurnAnalyzerFinalizedFrameReleasesTheTextBeforeIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewTurnAnalyzerStop(TurnAnalyzerConfig{Analyzer: slowAnalyzer{}})
		sp := attachStop(s)
		cleanupStop(t, sp, s)

		// The safety net is far out, so an immediate release is unambiguous.
		sp.sendStop(s, frames.NewSTTMetadataFrame("stt", 5*time.Second))
		sp.sendStop(s, frames.NewVADUserStartedSpeakingFrame(0.2, time.Now()))
		sp.sendStop(s, transcript("hello"))
		sp.sendStop(s, frames.NewVADUserStoppedSpeakingFrame(0.2, time.Now()))
		if sp.stops() != 0 {
			t.Fatal("released before the finalization")
		}

		sp.sendStop(s, frames.NewTranscriptionFinalizedFrame("", ""))

		eventually(t, func() bool { return sp.stops() == 1 }, time.Second, "turn never released")
	})
}

// A confirmation with no transcript before it has no turn to release.
func TestTurnAnalyzerFinalizedFrameWithoutTextReleasesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewTurnAnalyzerStop(TurnAnalyzerConfig{Analyzer: slowAnalyzer{}})
		sp := attachStop(s)
		cleanupStop(t, sp, s)

		sp.sendStop(s, frames.NewSTTMetadataFrame("stt", 5*time.Second))
		sp.sendStop(s, frames.NewVADUserStartedSpeakingFrame(0.2, time.Now()))
		sp.sendStop(s, frames.NewVADUserStoppedSpeakingFrame(0.2, time.Now()))

		sp.sendStop(s, frames.NewTranscriptionFinalizedFrame("", ""))
		time.Sleep(50 * time.Millisecond)

		if sp.stops() != 0 {
			t.Fatal("a confirmation with no text before it released the turn")
		}
	})
}

// A finalization confirmed after its text cancels the STT wait too. An STT's
// own endpointing can deliver the transcript before the VAD stop asks it to
// finalize; the confirmation then arrives without text, as a
// TranscriptionFinalizedFrame.
func TestSpeechTimeoutFinalizedFrameShortCircuitsTheSTTWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const speechTimeout = 100 * time.Millisecond
		s := NewSpeechTimeoutStop(SpeechTimeoutConfig{UserSpeechTimeout: speechTimeout})
		sp := attachStop(s)
		cleanupStop(t, sp, s)

		sp.sendStop(s, frames.NewSTTMetadataFrame("stt", 4*speechTimeout))

		// The transcript is not finalized, so the STT wait is armed.
		sp.sendStop(s, frames.NewVADUserStartedSpeakingFrame(0, time.Now()))
		sp.sendStop(s, transcript("Hello!"))
		start := time.Now()
		sp.sendStop(s, frames.NewVADUserStoppedSpeakingFrame(0, time.Now()))

		sp.sendStop(s, frames.NewTranscriptionFinalizedFrame("", ""))
		if sp.stops() != 0 {
			t.Fatal("released before the speech timeout")
		}

		// The turn stops at the speech timeout rather than at the STT wait.
		eventually(t, func() bool { return sp.stops() == 1 }, 2*time.Second, "turn never released")
		if elapsed := time.Since(start); elapsed >= 3*speechTimeout {
			t.Errorf("released after %v, want about the %v speech timeout rather than the STT wait",
				elapsed, speechTimeout)
		}
	})
}

// A transcript finalized while the analyzer is still judging the turn releases
// the turn as soon as the verdict lands, rather than after the safety net.
func TestTurnAnalyzerFinalizedTranscriptDuringInferenceReleasesAtOnce(t *testing.T) {
	const inference = 300 * time.Millisecond
	s := NewTurnAnalyzerStop(TurnAnalyzerConfig{Analyzer: slowAnalyzer{took: inference}})
	sp := attachStop(s)
	cleanupStop(t, sp, s)

	// The safety net is far out, so an immediate release is unambiguous.
	sp.sendStop(s, frames.NewSTTMetadataFrame("stt", 5*time.Second))
	sp.sendStop(s, frames.NewVADUserStartedSpeakingFrame(0.2, time.Now()))

	judged := make(chan struct{})
	go func() {
		defer close(judged)
		sp.sendStop(s, frames.NewVADUserStoppedSpeakingFrame(0.2, time.Now()))
	}()
	time.Sleep(inference / 3)
	final := transcript("hello")
	final.Finalized = true
	sp.sendStop(s, final)
	<-judged

	eventually(t, func() bool { return sp.stops() == 1 }, time.Second, "turn never released")
}

// Without waiting for a transcript, the analyzer's verdict alone releases the
// turn.
func TestTurnAnalyzerNotWaitingForATranscriptReleasesOnTheVerdict(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewTurnAnalyzerStop(TurnAnalyzerConfig{
			Analyzer:          slowAnalyzer{took: 100 * time.Millisecond},
			WaitForTranscript: new(false),
		})
		sp := attachStop(s)
		cleanupStop(t, sp, s)

		sp.sendStop(s, frames.NewSTTMetadataFrame("stt", 5*time.Second))
		sp.sendStop(s, frames.NewVADUserStartedSpeakingFrame(0.2, time.Now()))
		sp.sendStop(s, frames.NewVADUserStoppedSpeakingFrame(0.2, time.Now()))

		eventually(t, func() bool { return sp.stops() == 1 }, time.Second, "turn never released")
	})
}

// A stop strategy built not to emit the user's stopped frame reports its
// decisions that way.
func TestStopStrategyBaseEmitsNoStoppedFrameWhenToldNotTo(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := &plainStop{}
		b.EnableUserSpeakingFrames = new(false)
		spy := attachStop(b)

		spy.mu.Lock()
		b.ReportStopped()
		spy.mu.Unlock()

		if spy.stops() != 1 || spy.stopped[0].EnableUserSpeakingFrames {
			t.Fatalf("stops = %+v, want one without the user speaking frames", spy.stopped)
		}
	})
}

// While the bot speaks, each transcription is counted on its own, and the
// strategy needs the words again once the next turn has started.
func TestMinWordsStartBotSpeakingTranscriptions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewMinWordsStart(MinWordsStartConfig{MinWords: 2})
		spy := attachStart(s)

		spy.send(s, frames.NewBotStartedSpeakingFrame())
		spy.send(s, transcript("Hello"))
		if spy.starts() != 0 {
			t.Fatal("one word interrupted the bot with MinWords=2")
		}
		spy.send(s, transcript("Hello there!"))
		if spy.starts() != 1 {
			t.Fatalf("starts = %d, want 1", spy.starts())
		}

		spy.mu.Lock()
		s.TurnStarted()
		spy.mu.Unlock()

		spy.send(s, frames.NewBotStartedSpeakingFrame())
		spy.send(s, transcript("Hello!"))
		if spy.starts() != 1 {
			t.Fatal("one word interrupted the bot in the next turn")
		}
		spy.send(s, transcript("How are you?"))
		if spy.starts() != 2 {
			t.Fatalf("starts = %d, want 2", spy.starts())
		}
	})
}

// Single words one after another do not add up to an interruption.
func TestMinWordsStartBotSpeakingSingleWords(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewMinWordsStart(MinWordsStartConfig{MinWords: 3})
		spy := attachStart(s)

		spy.send(s, frames.NewBotStartedSpeakingFrame())
		for _, word := range []string{"One", "Two", "Three"} {
			spy.send(s, transcript(word))
			if spy.starts() != 0 {
				t.Fatalf("%q interrupted the bot with MinWords=3", word)
			}
		}
	})
}

// Interim transcriptions count while the bot speaks, alone or before a final
// one.
func TestMinWordsStartBotSpeakingInterimTranscriptions(t *testing.T) {
	t.Run("interims", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s := NewMinWordsStart(MinWordsStartConfig{MinWords: 2})
			spy := attachStart(s)

			spy.send(s, frames.NewBotStartedSpeakingFrame())
			spy.send(s, interim("Hello"))
			if spy.starts() != 0 {
				t.Fatal("one word interrupted the bot with MinWords=2")
			}
			spy.send(s, frames.NewBotStartedSpeakingFrame())
			spy.send(s, interim("Hello there!"))
			if spy.starts() != 1 {
				t.Fatalf("starts = %d, want 1", spy.starts())
			}
		})
	})

	t.Run("an interim then a transcription", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s := NewMinWordsStart(MinWordsStartConfig{MinWords: 2})
			spy := attachStart(s)

			spy.send(s, frames.NewBotStartedSpeakingFrame())
			spy.send(s, interim("Hello"))
			if spy.starts() != 0 {
				t.Fatal("one word interrupted the bot with MinWords=2")
			}
			spy.send(s, transcript("Hello there!"))
			if spy.starts() != 1 {
				t.Fatalf("starts = %d, want 1", spy.starts())
			}
		})
	})
}

// A transcription start strategy takes no cue from the VAD.
func TestTranscriptionStartIgnoresTheVAD(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewTranscriptionStart(TranscriptionStartConfig{})
		spy := attachStart(s)

		spy.send(s, frames.NewVADUserStartedSpeakingFrame(0, time.Now()))
		if spy.starts() != 0 {
			t.Fatal("the VAD started a turn")
		}
		spy.send(s, transcript("Hello!"))
		if spy.starts() != 1 {
			t.Fatalf("starts = %d, want 1", spy.starts())
		}
	})
}

// A start strategy built not to emit the user's started frame reports its
// decisions that way.
func TestStartStrategyBaseEmitsNoStartedFrameWhenToldNotTo(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewVADStart()
		s.EnableUserSpeakingFrames = new(false)
		spy := attachStart(s)

		spy.send(s, frames.NewVADUserStartedSpeakingFrame(0, time.Now()))

		if spy.starts() != 1 || spy.started[0].EnableUserSpeakingFrames {
			t.Fatalf("starts = %+v, want one without the user speaking frames", spy.started)
		}
	})
}

// A call reported finished twice, as an async tool's update and then its final
// result, stays settled.
func TestFunctionCallUserMuteARepeatedResultStaysUnmuted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewFunctionCallUserMute()

		started := frames.NewFunctionCallsStartedFrame([]frames.FunctionCallFromLLM{{ToolCallID: "1", FunctionName: "fn"}})
		if !s.ShouldMute(started) {
			t.Fatal("a call in flight: want muted")
		}
		result := frames.NewFunctionCallResultFrame("1", "fn", nil, "ok")
		if s.ShouldMute(result) {
			t.Fatal("the call settled: want unmuted")
		}
		if s.ShouldMute(result) {
			t.Error("the same result again: want still unmuted")
		}
	})
}

// A result or cancel for a call never seen starting, such as the built-in
// cancel tool's, leaves the user unmuted.
func TestFunctionCallUserMuteAnUnknownCallStaysUnmuted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewFunctionCallUserMute()

		if s.ShouldMute(frames.NewFunctionCallCancelFrame("unknown", "fn")) {
			t.Error("a cancel for an unknown call muted the user")
		}
		if s.ShouldMute(frames.NewFunctionCallResultFrame("unknown", "fn", nil, "ok")) {
			t.Error("a result for an unknown call muted the user")
		}
	})
}

// errModel stands in for an end-of-turn model whose prediction failed.
var errModel = errors.New("model failed")

// failingAnalyzer fails every end-of-turn analysis. complete is what
// AppendAudio returns, Complete standing in for the silence safety net, and
// appendErr what it fails with.
type failingAnalyzer struct {
	*turn.Base

	complete  turn.EndOfTurnState
	appendErr error
}

func (failingAnalyzer) SetSampleRate(int) {}
func (a failingAnalyzer) AppendAudio([]byte, bool) (turn.EndOfTurnState, error) {
	return a.complete, a.appendErr
}

func (failingAnalyzer) AnalyzeEndOfTurn() (turn.EndOfTurnState, *turn.MetricsData, error) {
	return turn.Incomplete, nil, errModel
}
func (failingAnalyzer) SpeechTriggered() bool      { return false }
func (failingAnalyzer) Params() turn.Params        { return turn.DefaultSmartTurnParams() }
func (failingAnalyzer) Clear()                     {}
func (failingAnalyzer) Cleanup() error             { return nil }
func (failingAnalyzer) UpdateVADStartSecs(float64) {}

// TestTurnAnalyzerStopReturnsAFailedAnalysisOnVADStop checks an analysis that
// fails when the user stops speaking is returned from Process, with the turn
// left undecided and no safety net armed for it.
func TestTurnAnalyzerStopReturnsAFailedAnalysisOnVADStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewTurnAnalyzerStop(TurnAnalyzerConfig{Analyzer: failingAnalyzer{}})
		spy := attachStop(s)

		spy.sendStop(s, frames.NewSTTMetadataFrame("stt", 100*time.Millisecond))
		spy.sendStop(s, frames.NewVADUserStartedSpeakingFrame(0.2, time.Now()))
		spy.sendStop(s, transcript("hello"))
		err := spy.sendStopErr(s, frames.NewVADUserStoppedSpeakingFrame(0.2, time.Now()))
		if !errors.Is(err, errModel) {
			t.Fatalf("Process err = %v, want %v", err, errModel)
		}
		if s.turnComplete {
			t.Error("the turn was taken as complete on a failed analysis")
		}
		if s.cancelTimeout != nil {
			t.Error("a safety net was armed on a failed analysis")
		}
		time.Sleep(time.Second)
		if got := spy.stops(); got != 0 {
			t.Errorf("the turn was stopped %d times, want 0", got)
		}
	})
}

// TestTurnAnalyzerStopReturnsAFailedAnalysisOnTheSafetyNet checks an analysis
// that fails after the silence safety net ended the turn in AppendAudio is
// returned from Process, with the turn left undecided.
func TestTurnAnalyzerStopReturnsAFailedAnalysisOnTheSafetyNet(t *testing.T) {
	s := NewTurnAnalyzerStop(TurnAnalyzerConfig{
		Analyzer:          failingAnalyzer{complete: turn.Complete},
		WaitForTranscript: new(false),
	})
	spy := attachStop(s)

	err := spy.sendStopErr(s, frames.NewInputAudioRawFrame(make([]byte, 640), 16000, 1))
	if !errors.Is(err, errModel) {
		t.Fatalf("Process err = %v, want %v", err, errModel)
	}
	if s.turnComplete || spy.stops() != 0 {
		t.Errorf("turn complete %v, stopped %d times: want neither on a failed analysis",
			s.turnComplete, spy.stops())
	}
}

// errAudio stands in for audio an end-of-turn analyzer cannot take in.
var errAudio = errors.New("bad audio")

// TestTurnAnalyzerStopReturnsAudioTheAnalyzerRefuses checks audio the analyzer
// fails to take in is returned from Process, with no analysis run on it.
func TestTurnAnalyzerStopReturnsAudioTheAnalyzerRefuses(t *testing.T) {
	s := NewTurnAnalyzerStop(TurnAnalyzerConfig{
		Analyzer: failingAnalyzer{complete: turn.Complete, appendErr: errAudio},
	})
	spy := attachStop(s)

	err := spy.sendStopErr(s, frames.NewInputAudioRawFrame(make([]byte, 641), 16000, 1))
	if !errors.Is(err, errAudio) {
		t.Fatalf("Process err = %v, want %v", err, errAudio)
	}
	if s.turnComplete {
		t.Error("the turn was taken as complete on refused audio")
	}
}

// cancelFailingStop fails the frame that withdraws a speculation.
type cancelFailingStop struct{ StopStrategyBase }

func (*cancelFailingStop) Process(f frames.Frame) (ProcessFrameResult, error) {
	if _, ok := f.(*frames.UserTurnResponseCancelFrame); ok {
		return Continue, errModel
	}
	return Continue, nil
}

// TestAStrategyFailingAWithdrawnSpeculationIsLogged checks a stop strategy
// failing the frame that tells every strategy a speculation is gone is logged
// as a failure in the event handler of the strategy that withdrew it, since no
// frame handling is there to return it to.
func TestAStrategyFailingAWithdrawnSpeculationIsLogged(t *testing.T) {
	var buf bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelError})))
	t.Cleanup(func() { slog.SetDefault(previous) })

	withdrawing := &plainStop{}
	c := NewUserTurnControllerWithParams(UserTurnStrategies{
		Start: []StartStrategy{NewVADStart()},
		Stop:  []StopStrategy{withdrawing, &cancelFailingStop{}},
	}, UserTurnStrategiesParams{}, 0)
	if err := c.Setup(t.Context(), processor.Setup{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Cleanup)

	c.Locked(withdrawing.CancelSpeculation)
	logs := buf.String()
	if !strings.Contains(logs, "uncaught exception in event handler") ||
		!strings.Contains(logs, "on_user_turn_speculation_cancelled") || //nolint:misspell // the event's name
		!strings.Contains(logs, errModel.Error()) {
		t.Errorf("logs = %q, want the failure logged against the withdrawal", logs)
	}
}
