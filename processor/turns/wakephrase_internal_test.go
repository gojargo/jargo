package turns

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
)

// The wake phrase strategy starts turns on its own once awake, and combines
// with other start strategies in a StrategyModeAll list.

// endOnDemandStop ends the turn when a test says so.
type endOnDemandStop struct{ StopStrategyBase }

func (s *endOnDemandStop) Process(frames.Frame) (ProcessFrameResult, error) { return Continue, nil }

// wakeHarness runs start strategies under a controller and counts turn starts.
type wakeHarness struct {
	c      *UserTurnController
	stop   *endOnDemandStop
	starts int
}

func newWakeHarness(t *testing.T, startMode StrategyMode, start ...StartStrategy) *wakeHarness {
	t.Helper()
	h := &wakeHarness{stop: &endOnDemandStop{}}
	h.stop.EnableUserSpeakingFrames = new(true)
	h.c = NewUserTurnControllerWithParams(
		UserTurnStrategies{Start: start, Stop: []StopStrategy{h.stop}},
		UserTurnStrategiesParams{StartMode: startMode}, 0)
	h.c.SetHooks(ControllerHooks{
		Started: func(context.Context, StartStrategy, UserTurnStartedParams) { h.starts++ },
	})
	if err := h.c.Setup(t.Context(), processor.Setup{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.c.Cleanup)
	return h
}

func (h *wakeHarness) end() { h.c.Locked(h.stop.ReportStopped) }

func (h *wakeHarness) transcribe(text string) { processFrame(h.c, transcript(text)) }

// say is the VAD hearing the user, then the transcript.
func (h *wakeHarness) say(text string) {
	processFrame(h.c, frames.NewVADUserStartedSpeakingFrame(0, time.Now()))
	processFrame(h.c, frames.NewVADUserStoppedSpeakingFrame(0, time.Now()))
	h.transcribe(text)
}

func (h *wakeHarness) count() int {
	n := 0
	h.c.Locked(func() { n = h.starts })
	return n
}

func newWake(timeout time.Duration) *WakePhraseStart {
	return NewWakePhraseStart(WakePhraseStartConfig{Phrases: []string{"hey jargo"}, Timeout: timeout})
}

// With StrategyModeAll, a turn needs the user speaking and the wake phrase.
func newAllWakeHarness(t *testing.T, wakeFirst bool, timeout time.Duration) (*wakeHarness, *WakePhraseStart) {
	t.Helper()
	wake, vad := newWake(timeout), NewVADStart()
	start := []StartStrategy{vad, wake}
	if wakeFirst {
		start = []StartStrategy{wake, vad}
	}
	return newWakeHarness(t, StrategyModeAll, start...), wake
}

func TestWakeAllSpeechWithoutTheWakePhraseStartsNoTurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, _ := newAllWakeHarness(t, false, 10*time.Second)

		h.say("what is the weather")

		if n := h.count(); n != 0 {
			t.Fatalf("starts = %d, want 0", n)
		}
	})
}

func TestWakeAllTheWakePhraseStartsATurnInEitherOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, wakeFirst := range []bool{false, true} {
			h, _ := newAllWakeHarness(t, wakeFirst, 10*time.Second)

			h.say("hey jargo what is the weather")

			if n := h.count(); n != 1 {
				t.Fatalf("wake first = %v: starts = %d, want 1", wakeFirst, n)
			}
		}
	})
}

func TestWakeAllSpeechStartsATurnWhileAwake(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, _ := newAllWakeHarness(t, false, 10*time.Second)
		h.say("hey jargo")
		h.end()

		h.say("what is the weather")

		if n := h.count(); n != 2 {
			t.Fatalf("starts = %d, want 2", n)
		}
	})
}

func TestWakeAllSpeechStartsNoTurnOnceTheWakePhraseTimesOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, wake := newAllWakeHarness(t, false, 50*time.Millisecond)
		h.say("hey jargo")
		h.end()
		time.Sleep(150 * time.Millisecond)

		h.say("what is the weather")

		awake := true
		h.c.Locked(func() { awake = wake.awake })
		if awake {
			t.Fatal("the strategy is still awake after its timeout")
		}
		if n := h.count(); n != 1 {
			t.Fatalf("starts = %d, want 1", n)
		}
	})
}

// On its own, the wake phrase strategy starts turns, even on speech the VAD
// missed.

func TestWakeAloneSpeechWithoutTheWakePhraseStartsNoTurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newWakeHarness(t, StrategyModeDefault, newWake(10*time.Second))

		h.transcribe("what is the weather")

		if n := h.count(); n != 0 {
			t.Fatalf("starts = %d, want 0", n)
		}
	})
}

func TestWakeAloneTheWakePhraseStartsATurnWithoutVAD(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newWakeHarness(t, StrategyModeDefault, newWake(10*time.Second))

		h.transcribe("hey jargo what is the weather")

		if n := h.count(); n != 1 {
			t.Fatalf("starts = %d, want 1", n)
		}
	})
}

func TestWakeAloneATranscriptionStartsATurnWhileAwakeWithoutVAD(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newWakeHarness(t, StrategyModeDefault, newWake(10*time.Second))
		h.transcribe("hey jargo")
		h.end()

		h.transcribe("what is the weather")

		if n := h.count(); n != 2 {
			t.Fatalf("starts = %d, want 2", n)
		}
	})
}

// In a StrategyModeAll list, the wake phrase combines with other start
// conditions.
func TestWakeOnlyEnoughWordsInterruptTheBotOnceAwake(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newWakeHarness(t, StrategyModeAll, newWake(10*time.Second),
			NewMinWordsStart(MinWordsStartConfig{MinWords: 3}))
		h.transcribe("hey jargo")
		h.end()
		processFrame(h.c, frames.NewBotStartedSpeakingFrame())

		h.transcribe("uh huh")
		if n := h.count(); n != 1 {
			t.Fatalf("starts = %d after a short reply, want 1", n)
		}

		h.transcribe("wait a second please")
		if n := h.count(); n != 2 {
			t.Fatalf("starts = %d, want 2", n)
		}
	})
}

// A wake phrase in a script written without spaces is found with the request
// that follows it, and inside a sentence, where no word boundary sets it off.

func TestWakeChinesePhraseFollowedByRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewWakePhraseStart(WakePhraseStartConfig{Phrases: []string{"小助手"}})
		h := newWakeHarness(t, StrategyModeDefault, s)

		if got, err := s.Process(transcript("小助手，今天天气怎么样？")); err != nil || got != Stop {
			t.Errorf("Process = %v, %v, want Stop", got, err)
		}
		h.c.Locked(func() {
			if !s.awake {
				t.Error("not awake after the wake phrase")
			}
		})
	})
}

func TestWakeChinesePhraseInsideSentence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewWakePhraseStart(WakePhraseStartConfig{Phrases: []string{"小助手"}})
		h := newWakeHarness(t, StrategyModeDefault, s)

		h.transcribe("你好小助手帮我订一张机票")

		h.c.Locked(func() {
			if !s.awake {
				t.Error("not awake after the wake phrase")
			}
		})
	})
}

// isAwake reads the strategy's state under the spy's mutex, which its timeout
// task takes before it acts.
func (s *spy) isAwake(w *WakePhraseStart) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return w.awake
}

// An interim transcript is never matched against the wake phrases: only a final
// one can wake the strategy.
func TestWakeAnInterimTranscriptIsNotMatched(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newWake(10 * time.Second)
		sp := attachStart(s)
		defer s.Cleanup()

		if got := sp.send(s, interim("hey jargo")); got != Stop {
			t.Errorf("Process(interim) = %v, want Stop", got)
		}
		if sp.isAwake(s) || sp.starts() != 0 {
			t.Error("an interim transcript woke the strategy")
		}
	})
}

// A phrase that is blank once its punctuation is stripped is ignored, rather
// than matching every transcript.
func TestWakeABlankPhraseStartsNoTurn(t *testing.T) {
	for _, phrase := range []string{"", " \t", "!!!"} {
		t.Run(phrase, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := NewWakePhraseStart(WakePhraseStartConfig{Phrases: []string{phrase}, Timeout: 10 * time.Second})
				sp := attachStart(s)
				defer s.Cleanup()

				if got := sp.send(s, transcript("hello world")); got != Stop {
					t.Errorf("Process = %v, want Stop", got)
				}
				if sp.isAwake(s) || sp.starts() != 0 {
					t.Error("a blank phrase woke the strategy")
				}
			})
		})
	}
}

// Asleep, the strategy holds the user starting to speak back from the
// strategies after it, and starts no turn.
func TestWakeTheUserSpeakingWhileAsleepIsHeldBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newWake(10 * time.Second)
		sp := attachStart(s)
		defer s.Cleanup()

		if got := sp.send(s, frames.NewVADUserStartedSpeakingFrame(0, time.Now())); got != Stop {
			t.Errorf("Process(vad) = %v, want Stop", got)
		}
		if sp.isAwake(s) || sp.starts() != 0 {
			t.Error("the VAD woke the strategy")
		}
	})
}

// A turn starting keeps the strategy awake.
func TestWakeATurnStartingKeepsTheStrategyAwake(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newWake(10 * time.Second)
		sp := attachStart(s)
		defer s.Cleanup()

		sp.send(s, transcript("hey jargo"))
		if !sp.isAwake(s) {
			t.Fatal("the wake phrase did not wake the strategy")
		}

		sp.mu.Lock()
		s.TurnStarted()
		sp.mu.Unlock()

		if !sp.isAwake(s) {
			t.Error("a turn starting put the strategy to sleep")
		}
	})
}

// The user or the bot speaking starts the inactivity timeout over, and the
// strategy goes back to sleep once a whole timeout passes without either.
func TestWakeActivityStartsTheTimeoutOver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const timeout = 400 * time.Millisecond
		s := newWake(timeout)
		sp := attachStart(s)
		defer s.Cleanup()

		sp.send(s, transcript("hey jargo"))
		if !sp.isAwake(s) {
			t.Fatal("the wake phrase did not wake the strategy")
		}

		time.Sleep(timeout / 2)
		sp.send(s, frames.NewUserSpeakingFrame())
		if !sp.isAwake(s) {
			t.Fatal("asleep before the timeout passed")
		}

		// A whole timeout has now passed since the phrase: only the user speaking
		// kept the strategy awake.
		time.Sleep(timeout / 2)
		sp.send(s, frames.NewBotSpeakingFrame())
		if !sp.isAwake(s) {
			t.Fatal("the user speaking did not start the timeout over")
		}

		eventually(t, func() bool { return !sp.isAwake(s) }, 3*timeout,
			"the strategy never went back to sleep after the last activity")
	})
}

// A wake phrase handler runs as a task of its own: one that pushes a frame and
// then waits leaves the turns to go on being decided meanwhile.
func TestWakeAHandlerThatPushesAndWaitsDoesNotHoldUpTurns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		loop := tasks.New(tasks.Config{})
		defer loop.Close()

		wake := newWake(time.Minute)
		var release tasks.Event
		pushed := make(chan frames.Frame, 1)
		event.On(wake.Events(), EventWakePhraseDetected, func(ctx context.Context, _ string) {
			wake.Push(frames.NewTTSSpeakFrame("yes?"), processor.Downstream)
			release.Wait(ctx, tasks.Current())
		})

		stop := &endOnDemandStop{}
		c := NewUserTurnController(UserTurnStrategies{Start: []StartStrategy{wake}, Stop: []StopStrategy{stop}}, 0)
		starts := 0
		c.SetHooks(ControllerHooks{
			Started: func(context.Context, StartStrategy, UserTurnStartedParams) { starts++ },
			Push:    func(_ context.Context, f frames.Frame, _ processor.Direction) { pushed <- f },
		})
		if err := c.Setup(t.Context(), processor.Setup{TaskManager: tasks.NewManager(loop)}); err != nil {
			t.Fatal(err)
		}
		defer func() {
			// Cleanup waits for the handler, so it is released first.
			release.Set()
			c.Cleanup()
		}()

		step := func(what string, fn func()) {
			t.Helper()
			done := make(chan struct{})
			go func() {
				defer close(done)
				loop.Run(fn)
			}()
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatalf("%s: held up by the wake phrase handler", what)
			}
		}

		step("hearing the wake phrase", func() { processFrame(c, transcript("hey jargo")) })
		select {
		case f := <-pushed:
			if _, ok := f.(*frames.TTSSpeakFrame); !ok {
				t.Errorf("pushed %T, want the handler's TTSSpeakFrame", f)
			}
		case <-time.After(time.Second):
			t.Fatal("the handler never pushed its frame")
		}

		step("ending the turn", func() { c.Locked(stop.ReportStopped) })
		step("starting another turn", func() {
			processFrame(c, frames.NewVADUserStartedSpeakingFrame(0, time.Now()))
		})
		n := 0
		step("counting the turns", func() { c.Locked(func() { n = starts }) })
		if n != 2 {
			t.Errorf("turns started = %d while the handler waited, want 2", n)
		}
	})
}

// cleanupHookStart runs onCleanup when the strategies are cleaned up, which
// the controller does with its lock held.
type cleanupHookStart struct {
	StartStrategyBase
	onCleanup func()
}

func (s *cleanupHookStart) Process(frames.Frame) (ProcessFrameResult, error) { return Continue, nil }

func (s *cleanupHookStart) Cleanup() { s.onCleanup() }

// runWithin runs fn on loop, failing the test if it has not returned within a
// second, so a deadlock fails instead of hanging.
func runWithin(t *testing.T, loop *tasks.Loop, what string, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		loop.Run(fn)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatalf("%s never returned", what)
	}
}

// A wake phrase handler still running when the strategies are cleaned up or
// replaced may call into the controller: cleaning the strategy up does not
// wait for it.
func TestWakeAHandlerStillRunningMayCallTheControllerWhileItIsCleanedUp(t *testing.T) {
	for _, tc := range []struct {
		name    string
		cleanup func(c *UserTurnController)
	}{
		{"Cleanup", func(c *UserTurnController) { c.Cleanup() }},
		{"UpdateStrategies", func(c *UserTurnController) {
			if err := c.UpdateStrategies(UserTurnStrategies{}); err != nil {
				t.Error(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			loop := tasks.New(tasks.Config{})
			defer loop.Close()

			var release tasks.Event
			hook := &cleanupHookStart{onCleanup: release.Set}
			wake := newWake(time.Minute)
			c := NewUserTurnController(UserTurnStrategies{
				Start: []StartStrategy{hook, wake},
				Stop:  []StopStrategy{&endOnDemandStop{}},
			}, 0)
			running := make(chan struct{}, 1)
			handled := make(chan struct{})
			event.On(wake.Events(), EventWakePhraseDetected, func(ctx context.Context, _ string) {
				running <- struct{}{}
				// Released once the cleanup holds the controller's lock.
				_ = release.Wait(ctx, tasks.Current())
				_ = c.Strategies()
				close(handled)
			})
			if err := c.Setup(t.Context(), processor.Setup{TaskManager: tasks.NewManager(loop)}); err != nil {
				t.Fatal(err)
			}

			runWithin(t, loop, "hearing the wake phrase", func() { processFrame(c, transcript("hey jargo")) })
			select {
			case <-running:
			case <-time.After(time.Second):
				t.Fatal("the handler never ran")
			}
			runWithin(t, loop, tc.name, func() { tc.cleanup(c) })
			select {
			case <-handled:
			case <-time.After(time.Second):
				t.Fatal("the handler never got to call the controller")
			}
			runWithin(t, loop, "cleaning up", c.Cleanup)
		})
	}
}
