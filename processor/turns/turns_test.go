package turns_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/audio/turn"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor/aggregators"
	"github.com/gojargo/jargo/processor/turns"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/workers"
)

// recorder captures the turn-decision frames the processor broadcasts.
type recorder struct{ ch chan string }

func newRecorder() *recorder { return &recorder{ch: make(chan string, 64)} }

func (r *recorder) onDown(f frames.Frame) {
	switch f.(type) {
	case *frames.UserStartedSpeakingFrame:
		r.ch <- "started"
	case *frames.UserStoppedSpeakingFrame:
		r.ch <- "stopped"
	case *frames.InterruptionFrame:
		r.ch <- "interruption"
	}
}

func (r *recorder) expect(t *testing.T, want string) {
	t.Helper()
	select {
	case got := <-r.ch:
		if got != want {
			t.Fatalf("event = %q, want %q", got, want)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for %q", want)
	}
}

func (r *recorder) expectNone(t *testing.T, d time.Duration) {
	t.Helper()
	select {
	case got := <-r.ch:
		t.Fatalf("unexpected event %q", got)
	case <-time.After(d):
	}
}

func runTurns(t *testing.T, cfg turns.Config) (*recorder, *pipeline.Worker, chan error) {
	t.Helper()
	rec := newRecorder()
	agg := aggregators.New(frames.NewLLMContext("test"), aggregators.WithTurns(cfg))
	task := pipeline.NewWorker(pipeline.New(agg.User()), pipeline.WorkerConfig{
		ReachedDownstreamFilter: pipeline.AnyFrame,
	})
	event.On(&task.Registry, pipeline.EventFrameReachedDownstream,
		func(_ context.Context, f frames.Frame) { rec.onDown(f) })
	done := make(chan error, 1)
	go func() { done <- task.Run(context.Background(), workers.Params{}) }()
	return rec, task, done
}

func finish(t *testing.T, task *pipeline.Worker, done chan error) {
	t.Helper()
	task.StopWhenDone()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("task did not finish")
	}
}

func finalTranscript(text string) *frames.TranscriptionFrame {
	f := frames.NewTranscriptionFrame(text, "user", "")
	f.Finalized = true
	return f
}

// TestVADStartSpeechTimeoutStop covers the model-free default flow: VAD onset
// opens the turn (with barge-in), and a silence timer plus a finalized
// transcript closes it.
func TestVADStartSpeechTimeoutStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stop := turns.NewSpeechTimeoutStop(turns.SpeechTimeoutConfig{UserSpeechTimeout: 30 * time.Millisecond})
		cfg := turns.Config{
			Strategies: turns.UserTurnStrategies{
				Start: []turns.StartStrategy{turns.NewVADStart()},
				Stop:  []turns.StopStrategy{stop},
			},
			StopTimeout: 2 * time.Second,
		}
		rec, task, done := runTurns(t, cfg)

		task.QueueFrame(frames.NewVADUserStartedSpeakingFrame(0.2, time.Now()))
		rec.expect(t, "started")
		rec.expect(t, "interruption")

		task.QueueFrame(frames.NewVADUserStoppedSpeakingFrame(0.2, time.Now()))
		task.QueueFrame(finalTranscript("hello"))
		rec.expect(t, "stopped")

		finish(t, task, done)
	})
}

// TestWatchdogForceStop covers the stop-timeout watchdog finalizing a turn that
// got stuck open with the user silent.
func TestWatchdogForceStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := turns.Config{
			Strategies: turns.UserTurnStrategies{
				Start: []turns.StartStrategy{turns.NewVADStart()},
				// A stop strategy that never fires on its own.
				Stop: []turns.StopStrategy{turns.NewExternalStop(turns.ExternalStopConfig{})},
			},
			StopTimeout: 40 * time.Millisecond,
		}
		rec, task, done := runTurns(t, cfg)

		task.QueueFrame(frames.NewVADUserStartedSpeakingFrame(0.2, time.Now()))
		rec.expect(t, "started")
		rec.expect(t, "interruption")
		// User went silent; the watchdog force-stops after StopTimeout.
		task.QueueFrame(frames.NewVADUserStoppedSpeakingFrame(0.2, time.Now()))
		rec.expect(t, "stopped")

		finish(t, task, done)
	})
}

// fakeTurn is a turn.Analyzer whose batch analysis always reports Complete.
type fakeTurn struct{ *turn.Base }

func (fakeTurn) SetSampleRate(int)                            {}
func (fakeTurn) AppendAudio([]byte, bool) turn.EndOfTurnState { return turn.Incomplete }
func (fakeTurn) AnalyzeEndOfTurn() (turn.EndOfTurnState, *turn.MetricsData, error) {
	return turn.Complete, &turn.MetricsData{Complete: true, Probability: 1}, nil
}
func (fakeTurn) SpeechTriggered() bool      { return false }
func (fakeTurn) Params() turn.Params        { return turn.DefaultSmartTurnParams() }
func (fakeTurn) UpdateVADStartSecs(float64) {}
func (fakeTurn) Clear()                     {}
func (fakeTurn) Cleanup() error             { return nil }

// TestTurnAnalyzerStop covers the Smart-Turn stop: the model reports complete on
// VAD stop and a finalized transcript closes the turn.
func TestTurnAnalyzerStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := turns.Config{
			Strategies: turns.UserTurnStrategies{
				Start: []turns.StartStrategy{turns.NewVADStart()},
				Stop:  []turns.StopStrategy{turns.NewTurnAnalyzerStop(turns.TurnAnalyzerConfig{Analyzer: fakeTurn{}})},
			},
			StopTimeout: 2 * time.Second,
		}
		rec, task, done := runTurns(t, cfg)

		task.QueueFrame(frames.NewVADUserStartedSpeakingFrame(0.2, time.Now()))
		rec.expect(t, "started")
		rec.expect(t, "interruption")

		task.QueueFrame(frames.NewVADUserStoppedSpeakingFrame(0.2, time.Now()))
		task.QueueFrame(finalTranscript("hello there"))
		rec.expect(t, "stopped")

		finish(t, task, done)
	})
}

// countingTurn records how many times Clear is called.
type countingTurn struct {
	fakeTurn
	clears atomic.Int64
}

func (c *countingTurn) Clear() { c.clears.Add(1) }

// TestTurnAnalyzerClearedOnStopNotStart verifies the analyzer is cleared when a
// turn ends but not when it begins.
func TestTurnAnalyzerClearedOnStopNotStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		analyzer := &countingTurn{}
		cfg := turns.Config{
			Strategies: turns.UserTurnStrategies{
				Start: []turns.StartStrategy{turns.NewVADStart()},
				Stop:  []turns.StopStrategy{turns.NewTurnAnalyzerStop(turns.TurnAnalyzerConfig{Analyzer: analyzer})},
			},
			StopTimeout: 2 * time.Second,
		}
		rec, task, done := runTurns(t, cfg)

		task.QueueFrame(frames.NewVADUserStartedSpeakingFrame(0.2, time.Now()))
		rec.expect(t, "started")
		rec.expect(t, "interruption")
		if n := analyzer.clears.Load(); n != 0 {
			t.Fatalf("analyzer cleared %d times on turn start, want 0", n)
		}

		task.QueueFrame(frames.NewVADUserStoppedSpeakingFrame(0.2, time.Now()))
		task.QueueFrame(finalTranscript("hello there"))
		rec.expect(t, "stopped")
		if n := analyzer.clears.Load(); n != 1 {
			t.Fatalf("analyzer cleared %d times through turn stop, want 1", n)
		}

		finish(t, task, done)
	})
}

// TestMuteSuppressesDuringBotSpeech covers an AlwaysUserMute strategy dropping a
// barge-in while the bot speaks and allowing it once the bot stops.
func TestMuteSuppressesDuringBotSpeech(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := turns.Config{
			Strategies: turns.UserTurnStrategies{
				Start: []turns.StartStrategy{turns.NewVADStart()},
				Stop:  []turns.StopStrategy{turns.NewExternalStop(turns.ExternalStopConfig{})},
			},
			MuteStrategies: []turns.MuteStrategy{turns.NewAlwaysUserMute()},
			StopTimeout:    2 * time.Second,
		}
		rec, task, done := runTurns(t, cfg)

		task.QueueFrame(frames.NewBotStartedSpeakingFrame())
		task.QueueFrame(frames.NewVADUserStartedSpeakingFrame(0.2, time.Now())) // muted: suppressed
		rec.expectNone(t, 150*time.Millisecond)

		task.QueueFrame(frames.NewBotStoppedSpeakingFrame()) // unmute
		task.QueueFrame(frames.NewVADUserStartedSpeakingFrame(0.2, time.Now()))
		rec.expect(t, "started")

		finish(t, task, done)
	})
}

// TestIdleFires covers the idle controller arming on bot-stopped and firing.
func TestIdleFires(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fired := make(chan struct{}, 1)
		cfg := turns.Config{
			Strategies: turns.UserTurnStrategies{
				Start: []turns.StartStrategy{turns.NewVADStart()},
				Stop:  []turns.StopStrategy{turns.NewExternalStop(turns.ExternalStopConfig{})},
			},
			IdleTimeout: 30 * time.Millisecond,
			OnIdle: func(context.Context, *turns.UserIdleController) error {
				fired <- struct{}{}
				return nil
			},
		}
		_, task, done := runTurns(t, cfg)

		task.QueueFrame(frames.NewBotStoppedSpeakingFrame())
		select {
		case <-fired:
		case <-time.After(2 * time.Second):
			t.Fatal("idle did not fire")
		}
		finish(t, task, done)
	})
}

// incompleteTurn is an analyzer that judges the turn unfinished.
type incompleteTurn struct{ fakeTurn }

func (incompleteTurn) AnalyzeEndOfTurn() (turn.EndOfTurnState, *turn.MetricsData, error) {
	return turn.Incomplete, &turn.MetricsData{Probability: 0.17}, nil
}

// The analyzer's verdict is reported as metrics, so a turn that ended on the
// safety-net timeout can be told from one the analyzer judged unfinished. It is
// the only thing that says which happened.
func TestTurnAnalyzerReportsItsPrediction(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := turns.Config{
			Strategies: turns.UserTurnStrategies{
				Start: []turns.StartStrategy{turns.NewVADStart()},
				Stop:  []turns.StopStrategy{turns.NewTurnAnalyzerStop(turns.TurnAnalyzerConfig{Analyzer: incompleteTurn{}})},
			},
			StopTimeout: time.Second,
		}
		agg := aggregators.New(frames.NewLLMContext("test"), aggregators.WithTurns(cfg))

		var mu sync.Mutex
		var pred *frames.TurnMetricsData
		task := pipeline.NewWorker(pipeline.New(agg.User()), pipeline.WorkerConfig{
			ReachedDownstreamFilter: pipeline.AnyFrame,
		})
		event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
			mf, ok := f.(*frames.MetricsFrame)
			if !ok {
				return
			}
			for _, d := range mf.Data {
				if turn, ok := d.(frames.TurnMetricsData); ok {
					mu.Lock()
					pred = &turn
					mu.Unlock()
				}
			}
		})
		runDone := make(chan error, 1)
		go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()

		task.QueueFrame(frames.NewVADUserStartedSpeakingFrame(0.2, time.Now()))
		task.QueueFrame(frames.NewVADUserStoppedSpeakingFrame(0.2, time.Now()))
		time.Sleep(300 * time.Millisecond)
		task.StopWhenDone()
		<-runDone

		mu.Lock()
		defer mu.Unlock()
		if pred == nil {
			t.Fatal("no turn prediction was reported")
		}
		if pred.Complete {
			t.Error("prediction reported complete, want incomplete")
		}
		if pred.Probability != 0.17 {
			t.Errorf("probability = %v, want 0.17", pred.Probability)
		}
	})
}

// A verdict can land in the instant before the turn opens: the analyzer judges
// the speech complete on the VAD stop, and the transcript that follows is what
// opens the turn, wiping the verdict along with the rest of the previous turn's
// state. The transcript fallback is what recovers it, so the turn still closes
// on its own rather than hanging until the stop watchdog.
func TestTurnAnalyzerTranscriptWithNoVADStopStillStops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := turns.Config{
			Strategies: turns.UserTurnStrategies{
				Start: []turns.StartStrategy{turns.NewVADStart(), turns.NewTranscriptionStart(turns.TranscriptionStartConfig{})},
				Stop:  []turns.StopStrategy{turns.NewTurnAnalyzerStop(turns.TurnAnalyzerConfig{Analyzer: fakeTurn{}})},
			},
			StopTimeout: 3 * time.Second,
		}
		rec, task, done := runTurns(t, cfg)

		task.QueueFrame(frames.NewSTTMetadataFrame("stt", 120*time.Millisecond))
		// The analyzer judges the speech complete, but no turn is open yet to close.
		task.QueueFrame(frames.NewVADUserStoppedSpeakingFrame(0.02, time.Now()))
		rec.expectNone(t, 50*time.Millisecond)

		// The transcript opens the turn, discarding that verdict, and must still be
		// what ends it.
		start := time.Now()
		task.QueueFrame(finalTranscript("comment ça va"))
		rec.expect(t, "started")
		rec.expect(t, "interruption")
		rec.expect(t, "stopped")
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Errorf("turn took %v to stop, want the STT safety net rather than the %v watchdog", elapsed, cfg.StopTimeout)
		}

		finish(t, task, done)
	})
}

// An interim transcript means more speech is still in flight, so an earlier
// finalized transcript no longer covers all of it. The turn must fall back to
// the STT safety net instead of closing the moment the VAD stops.
func TestTurnAnalyzerInterimReopensFinalizedTranscript(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := turns.Config{
			Strategies: turns.UserTurnStrategies{
				Start: []turns.StartStrategy{turns.NewVADStart()},
				Stop:  []turns.StopStrategy{turns.NewTurnAnalyzerStop(turns.TurnAnalyzerConfig{Analyzer: fakeTurn{}})},
			},
			StopTimeout: 3 * time.Second,
		}
		rec, task, done := runTurns(t, cfg)

		task.QueueFrame(frames.NewSTTMetadataFrame("stt", 500*time.Millisecond))
		task.QueueFrame(frames.NewVADUserStartedSpeakingFrame(0.2, time.Now()))
		rec.expect(t, "started")
		rec.expect(t, "interruption")

		// The STT endpointer finalizes on a pause too short for the VAD to call it a
		// stop, then keeps transcribing. Each frame is left to land before the next
		// is queued: VAD frames are system frames and would otherwise overtake the
		// transcripts, which are data frames.
		task.QueueFrame(finalTranscript("hello"))
		rec.expectNone(t, 30*time.Millisecond)
		task.QueueFrame(frames.NewInterimTranscriptionFrame("hello how", "user", ""))
		rec.expectNone(t, 30*time.Millisecond)

		// The VAD stop must no longer find a finalized transcript to close on.
		task.QueueFrame(frames.NewVADUserStoppedSpeakingFrame(0.02, time.Now()))
		rec.expectNone(t, 200*time.Millisecond)

		// The tail arrives and closes the turn.
		task.QueueFrame(finalTranscript("hello how are you"))
		rec.expect(t, "stopped")

		finish(t, task, done)
	})
}

// A transcript can arrive with no VAD stop behind it, from speech soft enough
// that the VAD never bracketed it. Nothing will start the silence timers in that
// case, so the strategy measures inactivity from the transcript itself rather
// than leaving the turn to the stop watchdog.
func TestSpeechTimeoutTranscriptWithNoVADStopStillStops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := turns.Config{
			Strategies: turns.UserTurnStrategies{
				Start: []turns.StartStrategy{turns.NewTranscriptionStart(turns.TranscriptionStartConfig{})},
				Stop: []turns.StopStrategy{
					turns.NewSpeechTimeoutStop(turns.SpeechTimeoutConfig{UserSpeechTimeout: 30 * time.Millisecond}),
				},
			},
			StopTimeout: 3 * time.Second,
		}
		rec, task, done := runTurns(t, cfg)

		start := time.Now()
		task.QueueFrame(finalTranscript("hello there"))
		rec.expect(t, "started")
		rec.expect(t, "interruption")
		rec.expect(t, "stopped")
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Errorf("turn took %v to stop, want the speech timeout rather than the %v watchdog", elapsed, cfg.StopTimeout)
		}

		finish(t, task, done)
	})
}

// A strategy can decide a turn is over on a signal that resolves late, by which
// time the user has started speaking again. Finalizing then would cut them off,
// so the turn stays open and the watchdog closes it once they fall silent.
func TestNoFinalizeWhileUserIsSpeaking(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := turns.Config{
			Strategies: turns.UserTurnStrategies{
				Start: []turns.StartStrategy{turns.NewVADStart()},
				Stop:  []turns.StopStrategy{turns.NewExternalStop(turns.ExternalStopConfig{})},
			},
			StopTimeout: 150 * time.Millisecond,
		}
		rec, task, done := runTurns(t, cfg)

		task.QueueFrame(frames.NewVADUserStartedSpeakingFrame(0.2, time.Now()))
		rec.expect(t, "started")
		rec.expect(t, "interruption")

		// The verdict lands while the user is still audibly speaking.
		task.QueueFrame(frames.NewUserTurnInferenceCompletedFrame())
		rec.expectNone(t, 80*time.Millisecond)

		// Once they stop, the watchdog finalizes the turn that was held open.
		task.QueueFrame(frames.NewVADUserStoppedSpeakingFrame(0.2, time.Now()))
		rec.expect(t, "stopped")

		finish(t, task, done)
	})
}

// idleHarness drives a UserIdleController directly, the way a UserTurnProcessor
// does, and reports whether the idle callback ran.
type idleHarness struct {
	ctrl  *turns.UserIdleController
	fired chan struct{}
}

// newIdleHarness builds a controller with the given starting timeout. A timeout
// of 0 leaves idle detection off until a UserIdleTimeoutUpdateFrame turns it on.
func newIdleHarness(t *testing.T, timeout time.Duration) *idleHarness {
	t.Helper()
	h := &idleHarness{fired: make(chan struct{}, 1)}
	h.ctrl = turns.NewUserIdleController(turns.IdleConfig{
		Timeout: timeout,
		Callback: func(context.Context, *turns.UserIdleController) error {
			select {
			case h.fired <- struct{}{}:
			default:
			}
			return nil
		},
	})
	h.ctrl.Setup(t.Context(), nil)
	t.Cleanup(h.ctrl.Cleanup)
	return h
}

// send feeds frames to the controller in order.
func (h *idleHarness) send(fs ...frames.Frame) {
	for _, f := range fs {
		h.ctrl.Process(f)
	}
}

// waitFired reports whether the idle callback ran within d.
func (h *idleHarness) waitFired(d time.Duration) bool {
	select {
	case <-h.fired:
		return true
	case <-time.After(d):
		return false
	}
}

// idleTimeout is the retuned timeout the update tests wait out.
const idleTimeout = 40 * time.Millisecond

// A timeout update restarts a running timer with the new duration, rather than
// leaving the old one to run out first.
func TestIdleUpdateAppliesToRunningTimer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newIdleHarness(t, 10*time.Second)

		h.send(frames.NewBotStoppedSpeakingFrame())
		h.send(frames.NewUserIdleTimeoutUpdateFrame(idleTimeout))

		if !h.waitFired(2 * time.Second) {
			t.Error("retuning a running timer did not shorten it")
		}
	})
}

// Enabling idle detection while the bot is already done speaking arms the timer
// then and there: nothing else is coming that would arm it.
func TestIdleUpdateArmsWhileWaitingForTheUser(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newIdleHarness(t, 0)

		h.send(frames.NewBotStartedSpeakingFrame(), frames.NewBotStoppedSpeakingFrame())
		h.send(frames.NewUserIdleTimeoutUpdateFrame(idleTimeout))

		if !h.waitFired(2 * time.Second) {
			t.Error("enabling idle detection while waiting for the user did not arm the timer")
		}
	})
}

// A timeout update outside that window leaves the timer alone: something else is
// in flight and will arm it when it finishes.
func TestIdleUpdateDoesNotArmOutsideTheWaitingWindow(t *testing.T) {
	cases := map[string][]frames.Frame{
		"bot is speaking": {
			frames.NewBotStartedSpeakingFrame(),
		},
		"the bot has not spoken yet": {},
		"a user turn is in progress": {
			frames.NewBotStartedSpeakingFrame(),
			frames.NewUserStartedSpeakingFrame(),
			frames.NewBotStoppedSpeakingFrame(),
		},
		"the bot's reply is still coming": {
			frames.NewUserStartedSpeakingFrame(),
			frames.NewUserStoppedSpeakingFrame(),
		},
		"a tool call is in flight": {
			frames.NewBotStartedSpeakingFrame(),
			frames.NewBotStoppedSpeakingFrame(),
			frames.NewFunctionCallsStartedFrame([]frames.FunctionCallFromLLM{{ToolCallID: "1", FunctionName: "f"}}),
		},
	}
	for name, prelude := range cases {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newIdleHarness(t, 0)
				h.send(prelude...)
				h.send(frames.NewUserIdleTimeoutUpdateFrame(idleTimeout))

				if h.waitFired(4 * idleTimeout) {
					t.Error("the timer was armed when the conversation was not waiting for the user")
				}
			})
		})
	}
}

// WaitForUser arms the timer after a user turn the bot will not answer: the
// user spoke while the bot was idle, which canceled the timer, and nothing else
// would restart it.
func TestIdleWaitForUserArmsTheTimer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newIdleHarness(t, idleTimeout)

		h.send(frames.NewBotStoppedSpeakingFrame(), frames.NewUserStartedSpeakingFrame(),
			frames.NewUserStoppedSpeakingFrame())
		h.ctrl.WaitForUser()

		if !h.waitFired(2 * time.Second) {
			t.Error("WaitForUser did not arm the timer")
		}
	})
}

// WaitForUser does nothing while the bot is speaking or a function call is
// pending: each arms the timer itself when it is done.
func TestIdleWaitForUserDoesNotArmWhileBusy(t *testing.T) {
	calls := []frames.FunctionCallFromLLM{{ToolCallID: "1"}}
	cases := map[string]frames.Frame{
		"the bot is speaking":            frames.NewBotStartedSpeakingFrame(),
		"a function call is in progress": frames.NewFunctionCallsStartedFrame(calls),
	}
	for name, f := range cases {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newIdleHarness(t, idleTimeout)
				h.send(f)
				h.ctrl.WaitForUser()
				if h.waitFired(3 * idleTimeout) {
					t.Error("WaitForUser armed the timer")
				}
			})
		})
	}
}

// An async tool's intermediate result does not settle the call. An async
// function call (CancelOnInterruption false) can report progress with
// non-final results while it keeps running. The bot may speak each update and
// stop again, but the user is still waiting on the tool, so the idle timer must
// stay off until the final result arrives.
func TestIdleIntermediateResultKeepsFunctionCallInProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newIdleHarness(t, idleTimeout)

		// Async tool starts; bot acknowledges it and stops speaking.
		h.send(frames.NewFunctionCallsStartedFrame([]frames.FunctionCallFromLLM{{ToolCallID: "123", FunctionName: "test"}}),
			frames.NewBotStartedSpeakingFrame(), frames.NewBotStoppedSpeakingFrame())

		// Tool reports progress while still running; bot speaks the update.
		notFinal := false
		update := frames.NewFunctionCallResultFrame("123", "test", nil, "halfway")
		update.Properties = &frames.FunctionCallResultProperties{IsFinal: &notFinal}
		h.send(update)
		if !h.ctrl.FunctionCallsInProgress() {
			t.Fatal("an intermediate result settled the function call")
		}
		h.send(frames.NewBotStartedSpeakingFrame(), frames.NewBotStoppedSpeakingFrame())

		// Wait longer than the timeout: it must not fire while the tool runs.
		if h.waitFired(3 * idleTimeout) {
			t.Fatal("idle fired while the tool was still running")
		}

		// Final result settles the call; bot speaks it.
		h.send(frames.NewFunctionCallResultFrame("123", "test", nil, "done"))
		if h.ctrl.FunctionCallsInProgress() {
			t.Fatal("the final result did not settle the function call")
		}
		h.send(frames.NewBotStartedSpeakingFrame(), frames.NewBotStoppedSpeakingFrame())

		// Now the timer starts and fires.
		if !h.waitFired(2 * time.Second) {
			t.Error("idle did not fire after the final result")
		}
	})
}

// WaitingForUser follows the bot finishing and the user speaking.
func TestIdleWaitingForUser(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newIdleHarness(t, idleTimeout)
		if h.ctrl.WaitingForUser() {
			t.Fatal("waiting for the user before the bot spoke")
		}
		h.send(frames.NewBotStoppedSpeakingFrame())
		if !h.ctrl.WaitingForUser() {
			t.Fatal("not waiting for the user after the bot stopped speaking")
		}
		h.send(frames.NewUserStartedSpeakingFrame())
		if h.ctrl.WaitingForUser() {
			t.Fatal("still waiting for the user once they spoke")
		}
		h.send(frames.NewUserStoppedSpeakingFrame())
		if h.ctrl.WaitingForUser() {
			t.Fatal("waiting for the user again as soon as they stopped")
		}
	})
}

// awaitingTurn is an analyzer whose judgment lets the session's other tasks run
// while it takes its time, as a model run off the loop does.
type awaitingTurn struct {
	fakeTurn
	took time.Duration
}

func (a awaitingTurn) AnalyzeEndOfTurn() (turn.EndOfTurnState, *turn.MetricsData, error) {
	tasks.Await(func() { time.Sleep(a.took) })
	return turn.Complete, &turn.MetricsData{Complete: true, Probability: 1}, nil
}

// The stop timeout running out while the end-of-turn model judges the turn
// waits for the turn's lock without holding the session up, so the model gets
// the session back and the turn still ends.
func TestTheStopTimeoutDuringTheEndOfTurnModelDoesNotDeadlock(t *testing.T) {
	cfg := turns.Config{
		Strategies: turns.UserTurnStrategies{
			Start: []turns.StartStrategy{turns.NewVADStart()},
			Stop: []turns.StopStrategy{turns.NewTurnAnalyzerStop(turns.TurnAnalyzerConfig{
				Analyzer: awaitingTurn{took: 300 * time.Millisecond},
			})},
		},
		StopTimeout: 100 * time.Millisecond,
	}
	rec, task, done := runTurns(t, cfg)

	task.QueueFrame(frames.NewVADUserStartedSpeakingFrame(0.2, time.Now()))
	rec.expect(t, "started")
	rec.expect(t, "interruption")

	task.QueueFrame(frames.NewVADUserStoppedSpeakingFrame(0.2, time.Now()))
	time.Sleep(50 * time.Millisecond)
	task.QueueFrame(finalTranscript("hello there"))
	rec.expect(t, "stopped")

	finish(t, task, done)
}

// cancelIdleTimeout is the idle timeout of the tests that cancel a running
// timer: long enough that the cancel lands well before it runs out.
const cancelIdleTimeout = 200 * time.Millisecond

// Speech or work arriving while the idle timer runs cancels it.
func TestIdleTimerIsCanceled(t *testing.T) {
	cases := map[string]frames.Frame{
		"the user starts speaking": frames.NewUserStartedSpeakingFrame(),
		"the bot starts speaking":  frames.NewBotStartedSpeakingFrame(),
		"a function call starts": frames.NewFunctionCallsStartedFrame(
			[]frames.FunctionCallFromLLM{{ToolCallID: "123", FunctionName: "test"}}),
		"idle detection is turned off": frames.NewUserIdleTimeoutUpdateFrame(0),
	}
	for name, f := range cases {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newIdleHarness(t, cancelIdleTimeout)

				h.send(frames.NewBotStoppedSpeakingFrame())
				time.Sleep(cancelIdleTimeout * 3 / 10)
				h.send(f)

				if h.waitFired(cancelIdleTimeout + 100*time.Millisecond) {
					t.Error("the idle timer fired after it was canceled")
				}
			})
		})
	}
}

// Cleaning the controller up cancels a running idle timer.
func TestIdleCleanupCancelsTheTimer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newIdleHarness(t, cancelIdleTimeout)

		h.send(frames.NewBotStoppedSpeakingFrame())
		time.Sleep(cancelIdleTimeout * 3 / 10)
		h.ctrl.Cleanup()

		if h.waitFired(cancelIdleTimeout + 100*time.Millisecond) {
			t.Error("the idle timer fired after cleanup")
		}
	})
}

// Nothing arms the idle timer before the bot has spoken.
func TestIdleDoesNotFireBeforeTheBotSpeaks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newIdleHarness(t, idleTimeout)

		if h.waitFired(3 * idleTimeout) {
			t.Error("idle fired before the bot spoke")
		}
	})
}

// The bot stopping because the user interrupted it does not arm the timer: the
// user's turn is in progress.
func TestIdleAnInterruptionDoesNotArmTheTimer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newIdleHarness(t, idleTimeout)

		h.send(frames.NewUserStartedSpeakingFrame(), frames.NewBotStoppedSpeakingFrame())

		if h.waitFired(3 * idleTimeout) {
			t.Error("idle fired during the user's turn")
		}
	})
}

// Idle fires once per bot turn the user leaves unanswered.
func TestIdleFiresAgainAfterTheNextBotTurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newIdleHarness(t, idleTimeout)

		h.send(frames.NewBotStoppedSpeakingFrame())
		if !h.waitFired(2 * time.Second) {
			t.Fatal("idle did not fire after the first bot turn")
		}

		h.send(frames.NewBotStartedSpeakingFrame(), frames.NewBotStoppedSpeakingFrame())
		if !h.waitFired(2 * time.Second) {
			t.Fatal("idle did not fire after the second bot turn")
		}
	})
}

// A function call that starts before the bot stops speaking keeps the timer
// off until its result is in and spoken.
func TestIdleAFunctionCallStartedFirstKeepsTheTimerOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newIdleHarness(t, idleTimeout)

		h.send(frames.NewFunctionCallsStartedFrame([]frames.FunctionCallFromLLM{{ToolCallID: "123", FunctionName: "test"}}),
			frames.NewBotStartedSpeakingFrame(), frames.NewBotStoppedSpeakingFrame())
		if h.waitFired(3 * idleTimeout) {
			t.Fatal("idle fired while the function call was in progress")
		}

		h.send(frames.NewFunctionCallResultFrame("123", "test", nil, "ok"),
			frames.NewBotStartedSpeakingFrame(), frames.NewBotStoppedSpeakingFrame())
		if !h.waitFired(2 * time.Second) {
			t.Error("idle did not fire once the result was spoken")
		}
	})
}

// A zero timeout leaves idle detection off.
func TestIdleIsOffByDefault(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newIdleHarness(t, 0)

		h.send(frames.NewBotStoppedSpeakingFrame())

		if h.waitFired(cancelIdleTimeout + 100*time.Millisecond) {
			t.Error("idle fired with no timeout")
		}
	})
}

// A timeout update turns idle detection on for the next bot turn.
func TestIdleUpdateTurnsDetectionOn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newIdleHarness(t, 0)

		h.send(frames.NewBotStoppedSpeakingFrame())
		if h.waitFired(3 * idleTimeout) {
			t.Fatal("idle fired while off")
		}

		h.send(frames.NewUserIdleTimeoutUpdateFrame(idleTimeout), frames.NewBotStoppedSpeakingFrame())
		if !h.waitFired(2 * time.Second) {
			t.Error("idle did not fire once turned on")
		}
	})
}
