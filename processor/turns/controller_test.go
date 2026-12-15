package turns_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/turns"
	"github.com/gojargo/jargo/service/llm"
)

// decidingStop is a stop strategy that decides the user is done when a test
// says so.
type decidingStop struct {
	turns.StopStrategyBase
	frames      []frames.Frame
	result      turns.ProcessFrameResult
	onInference bool
}

func newDecidingStop() *decidingStop {
	s := &decidingStop{}
	s.EnableUserSpeakingFrames = new(true)
	return s
}

// newWaitingStop is a decidingStop that waits for the turn's inference.
func newWaitingStop() *decidingStop {
	s := newDecidingStop()
	s.onInference = true
	return s
}

func (s *decidingStop) WaitsForInference() bool { return s.onInference }

func (s *decidingStop) Process(f frames.Frame) (turns.ProcessFrameResult, error) {
	s.frames = append(s.frames, f)
	return s.result, nil
}

func (s *decidingStop) decide()    { s.ReportStopped() }
func (s *decidingStop) speculate() { s.StartSpeculation(turns.UserTurnSpeculation{Text: "Hi"}) }
func (s *decidingStop) confirm() {
	s.ReportStoppedOverriding(turns.StoppedOverrides{ConfirmsSpeculation: true})
}

// decidingStart is a start strategy that decides the user started when a test
// says so.
type decidingStart struct {
	turns.StartStrategyBase
	frames []frames.Frame
	result turns.ProcessFrameResult
	// err is what Process fails every frame with, nil for none.
	err error
}

func newDecidingStart() *decidingStart {
	s := &decidingStart{}
	s.EnableInterruptions = new(true)
	s.EnableUserSpeakingFrames = new(true)
	return s
}

func (s *decidingStart) Process(f frames.Frame) (turns.ProcessFrameResult, error) {
	s.frames = append(s.frames, f)
	return s.result, s.err
}

func (s *decidingStart) decide() { s.ReportStarted() }

// scheduledStop has a decision of its own scheduled while scheduled is set.
type scheduledStop struct {
	turns.StopStrategyBase
	scheduled bool
}

func (s *scheduledStop) Process(frames.Frame) (turns.ProcessFrameResult, error) {
	return turns.Continue, nil
}
func (s *scheduledStop) DecisionScheduled() bool { return s.scheduled }

type stopEvent struct {
	strategy turns.StopStrategy
	params   turns.UserTurnStoppedParams
}

type startEvent struct {
	strategy turns.StartStrategy
	params   turns.UserTurnStartedParams
}

type inferenceEvent struct {
	strategy    turns.StopStrategy
	speculation *turns.UserTurnSpeculation
}

// harness drives a controller directly and records what it reports.
type harness struct {
	t          *testing.T
	c          *turns.UserTurnController
	starts     []startEvent
	stops      []stopEvent
	inferences []inferenceEvent
	resumes    []turns.UserTurnResumedParams
	timeouts   int
	// events names every inference and turn end, in order.
	events []string
}

func newHarness(
	t *testing.T, strategies turns.UserTurnStrategies, params turns.UserTurnStrategiesParams,
	stopTimeout time.Duration,
) *harness {
	t.Helper()
	h := &harness{t: t}
	h.c = turns.NewUserTurnControllerWithParams(strategies, params, stopTimeout)
	h.c.SetHooks(turns.ControllerHooks{
		Started: func(_ context.Context, s turns.StartStrategy, p turns.UserTurnStartedParams) {
			h.starts = append(h.starts, startEvent{s, p})
		},
		Stopped: func(_ context.Context, s turns.StopStrategy, p turns.UserTurnStoppedParams) {
			h.stops = append(h.stops, stopEvent{s, p})
			h.events = append(h.events, "stopped")
		},
		InferenceTriggered: func(_ context.Context, s turns.StopStrategy, sp *turns.UserTurnSpeculation) {
			h.inferences = append(h.inferences, inferenceEvent{s, sp})
			h.events = append(h.events, "inference_triggered")
		},
		Resumed: func(_ context.Context, p turns.UserTurnResumedParams) {
			h.resumes = append(h.resumes, p)
		},
		StopTimeout: func(context.Context) { h.timeouts++ },
	})
	if err := h.c.Setup(t.Context(), processor.Setup{}); err != nil {
		t.Fatalf("Setup: %v", err)
	}
	h.c.Start()
	t.Cleanup(h.c.Cleanup)
	return h
}

// newStopHarness runs stop under a VAD start, as the stop mode tests do.
func newStopHarness(t *testing.T, stopMode turns.StrategyMode, stop ...turns.StopStrategy) *harness {
	t.Helper()
	return newHarness(t, turns.UserTurnStrategies{
		Start: []turns.StartStrategy{turns.NewVADStart()},
		Stop:  stop,
	}, turns.UserTurnStrategiesParams{StopMode: stopMode}, 0)
}

// do runs fn as a strategy's timer would, under the controller's lock.
func (h *harness) do(fn func()) { h.c.Locked(fn) }

func (h *harness) send(fs ...frames.Frame) {
	for _, f := range fs {
		if err := h.c.Process(f); err != nil {
			h.t.Fatalf("Process(%T): %v", f, err)
		}
	}
}

// speak is the user speaking and stopping.
func (h *harness) speak() {
	h.send(frames.NewVADUserStartedSpeakingFrame(0, time.Now()),
		frames.NewVADUserStoppedSpeakingFrame(0, time.Now()))
}

// read runs fn under the lock, for state the controller's timers write.
func (h *harness) read(fn func()) { h.c.Locked(fn) }

func (h *harness) stoppedBy() []turns.StopStrategy {
	out := make([]turns.StopStrategy, 0, len(h.stops))
	for _, e := range h.stops {
		out = append(out, e.strategy)
	}
	return out
}

func (h *harness) speculative() []bool {
	out := make([]bool, 0, len(h.inferences))
	for _, e := range h.inferences {
		out = append(out, e.speculation != nil)
	}
	return out
}

func vadStarted() frames.Frame { return frames.NewVADUserStartedSpeakingFrame(0, time.Now()) }
func vadStopped() frames.Frame { return frames.NewVADUserStoppedSpeakingFrame(0, time.Now()) }

// captureWarnings points the default logger at a buffer for the test.
func captureWarnings(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return &buf
}

func sameStrategies(got []turns.StopStrategy, want ...turns.StopStrategy) bool {
	return equalLists(got, want)
}

const shortStopTimeout = 100 * time.Millisecond

// The stop timeout ends the turn with what the decisions said, a confirmation
// included.
func TestATurnEndedByTheTimeoutKeepsAConfirmation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		confirming, onInference := newDecidingStop(), newWaitingStop()
		h := newHarness(t, turns.UserTurnStrategies{Stop: []turns.StopStrategy{confirming, onInference}},
			turns.UserTurnStrategiesParams{}, shortStopTimeout)

		h.speak()
		h.do(confirming.speculate)
		h.do(confirming.confirm)
		time.Sleep(shortStopTimeout + 100*time.Millisecond)

		h.read(func() {
			if len(h.stops) != 1 || !h.stops[0].params.ConfirmsSpeculation {
				t.Fatalf("stops = %+v, want one confirming the speculation", h.stops)
			}
		})
	})
}

func TestTheStopTimeoutWaitsForAScheduledDecision(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		scheduled := &scheduledStop{scheduled: true}
		h := newHarness(t, turns.UserTurnStrategies{Stop: []turns.StopStrategy{scheduled}},
			turns.UserTurnStrategiesParams{}, shortStopTimeout)

		h.speak()
		time.Sleep(2*shortStopTimeout + 100*time.Millisecond)
		h.read(func() {
			if len(h.stops) != 0 {
				t.Fatalf("stops = %d, want the timeout to wait for the scheduled decision", len(h.stops))
			}
			scheduled.scheduled = false
		})

		time.Sleep(shortStopTimeout + 100*time.Millisecond)
		h.read(func() {
			if len(h.stops) != 1 || h.stops[0].strategy != nil {
				t.Fatalf("stops = %+v, want the timeout to end the turn", h.stops)
			}
		})
	})
}

// startWithTheMarker opens a turn the user has been decided done with, ahead of
// the marker strategy.
func startWithTheMarker(t *testing.T) (*harness, *turns.LLMTurnCompletionStop) {
	t.Helper()
	user := newDecidingStop()
	marker := turns.NewLLMTurnCompletionStop(llm.UserTurnCompletionConfig{
		IncompleteLongTimeout: 3 * shortStopTimeout,
	})
	h := newHarness(t, turns.UserTurnStrategies{Stop: []turns.StopStrategy{user, marker}},
		turns.UserTurnStrategiesParams{}, shortStopTimeout)
	h.speak()
	h.do(user.decide)
	return h, marker
}

// After the long marker, the turn stays open until the marker strategy's own
// timeout decides.
func TestATurnTheLLMNeedsMoreTimeOnWaitsForTheMarker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, marker := startWithTheMarker(t)
		inference := frames.NewLLMContextFrame(frames.NewLLMContext(""))
		h.send(inference, frames.NewUserTurnCompletionFrame("long", "", inference.ID()))

		time.Sleep(2 * shortStopTimeout)
		h.read(func() {
			if len(h.stops) != 0 {
				t.Fatalf("stops = %d, want the turn to wait for the re-prompt", len(h.stops))
			}
		})

		time.Sleep(2 * shortStopTimeout)
		h.read(func() {
			if !sameStrategies(h.stoppedBy(), marker) || h.timeouts != 0 {
				t.Fatalf("stopped by %v, timeouts = %d, want the marker strategy and none", h.stoppedBy(), h.timeouts)
			}
		})
	})
}

func TestAMarkerThatNeverComesStillTimesOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, _ := startWithTheMarker(t)
		h.send(frames.NewLLMContextFrame(frames.NewLLMContext("")))

		time.Sleep(shortStopTimeout + 100*time.Millisecond)
		h.read(func() {
			if !sameStrategies(h.stoppedBy(), nil) || h.timeouts != 1 {
				t.Fatalf("stopped by %v, timeouts = %d, want the timeout to end the turn", h.stoppedBy(), h.timeouts)
			}
		})
	})
}

// The service says the user is done while the local VAD still hears a breath.
func TestAnExternalTurnDecidedWhileTheVADHearsSpeechEndsOnceTheVADStops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, mode := range []turns.StrategyMode{turns.StrategyModeAll, turns.StrategyModeFirst} {
			h := newHarness(t, turns.ExternalStrategies(turns.ExternalStrategiesConfig{}),
				turns.UserTurnStrategiesParams{StopMode: mode}, 3*time.Second)

			h.send(frames.NewUserStartedSpeakingFrame(), frames.NewUserStoppedSpeakingFrame(),
				vadStarted(), frames.NewTranscriptionFrame("Hello", "", "now"))
			// The transcript settles, and the strategy decides while the VAD still
			// hears speech.
			time.Sleep(700 * time.Millisecond)
			h.read(func() {
				if len(h.stops) != 0 {
					t.Fatalf("mode %v: the turn ended while the VAD heard speech", mode)
				}
			})

			h.send(vadStopped())

			h.read(func() {
				if len(h.stops) != 1 || h.timeouts != 0 {
					t.Fatalf("mode %v: stops = %d, timeouts = %d, want 1 and 0", mode, len(h.stops), h.timeouts)
				}
			})
		}
	})
}

func TestTheTurnEndsOnceEveryStrategyDecides(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, last := newDecidingStop(), newDecidingStop()
		h := newStopHarness(t, turns.StrategyModeDefault, first, last)
		h.speak()

		h.do(first.decide)
		if len(h.stops) != 0 {
			t.Fatal("one decision of two ended the turn")
		}
		h.do(last.decide)
		if !sameStrategies(h.stoppedBy(), last) {
			t.Fatalf("stopped by %v, want the last to decide", h.stoppedBy())
		}
	})
}

func TestTheFirstDecisionEndsTheTurnInFirstMode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, last := newDecidingStop(), newDecidingStop()
		h := newStopHarness(t, turns.StrategyModeFirst, first, last)
		h.speak()

		h.do(first.decide)
		h.do(last.decide)

		if !sameStrategies(h.stoppedBy(), first) {
			t.Fatalf("stopped by %v, want the first to decide", h.stoppedBy())
		}
	})
}

func TestAFirstListWaitsForTheDecisionOnTheInference(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, onInference := newDecidingStop(), newWaitingStop()
		h := newStopHarness(t, turns.StrategyModeFirst, first, onInference)
		h.speak()

		h.do(first.decide)
		if len(h.inferences) != 1 || len(h.stops) != 0 {
			t.Fatalf("inferences = %d, stops = %d, want 1 and 0", len(h.inferences), len(h.stops))
		}
		h.do(onInference.decide)
		if !sameStrategies(h.stoppedBy(), onInference) {
			t.Fatalf("stopped by %v, want the strategy waiting for the inference", h.stoppedBy())
		}
	})
}

func TestAFirstListKeepsAConfirmationUntilTheTurnEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, onInference := newDecidingStop(), newWaitingStop()
		h := newStopHarness(t, turns.StrategyModeFirst, first, onInference)
		h.speak()

		h.do(first.speculate)
		h.do(first.confirm)
		h.do(onInference.decide)

		if len(h.stops) != 1 || !h.stops[0].params.ConfirmsSpeculation {
			t.Fatalf("stops = %+v, want the turn end to confirm the speculation", h.stops)
		}
	})
}

func TestNewSpeechClearsTheDecisions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, last := newDecidingStop(), newDecidingStop()
		h := newStopHarness(t, turns.StrategyModeDefault, first, last)
		h.speak()
		h.do(first.decide)

		h.speak()
		h.do(last.decide)
		if len(h.stops) != 0 {
			t.Fatal("a decision made before the user spoke again still counted")
		}
		h.do(first.decide)
		if !sameStrategies(h.stoppedBy(), first) {
			t.Fatalf("stopped by %v, want the first", h.stoppedBy())
		}
	})
}

func TestADecisionMadeWhileTheUserSpeaksCounts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, last := newDecidingStop(), newDecidingStop()
		h := newStopHarness(t, turns.StrategyModeDefault, first, last)
		h.send(vadStarted())
		h.do(first.decide)
		h.send(vadStopped())

		h.do(last.decide)

		if !sameStrategies(h.stoppedBy(), last) {
			t.Fatalf("stopped by %v, want the last", h.stoppedBy())
		}
	})
}

func TestTheTurnDoesNotEndWhileTheUserSpeaks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, last := newDecidingStop(), newDecidingStop()
		h := newStopHarness(t, turns.StrategyModeDefault, first, last)
		h.send(vadStarted())

		h.do(first.decide)
		h.do(last.decide)

		if len(h.stops) != 0 {
			t.Fatal("the turn ended while the user was speaking")
		}
	})
}

func TestATurnDecidedWhileTheUserSpeaksEndsOnceTheyStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, last := newDecidingStop(), newDecidingStop()
		h := newStopHarness(t, turns.StrategyModeDefault, first, last)
		h.send(vadStarted())
		h.do(first.decide)
		h.do(last.decide)

		h.send(vadStopped())

		if !sameStrategies(h.stoppedBy(), last) {
			t.Fatalf("stopped by %v, want the last", h.stoppedBy())
		}
	})
}

func TestAFirstListEndsATurnDecidedWhileTheUserSpeaksOnceTheyStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		strategy := newDecidingStop()
		h := newStopHarness(t, turns.StrategyModeFirst, strategy)
		h.send(vadStarted())
		h.do(strategy.decide)
		if len(h.stops) != 0 {
			t.Fatal("the turn ended while the user was speaking")
		}

		h.send(vadStopped())

		if !sameStrategies(h.stoppedBy(), strategy) {
			t.Fatalf("stopped by %v, want the strategy", h.stoppedBy())
		}
	})
}

// A decision on the inference is about the answer, so it goes with it.
func TestACanceledAnswerVoidsTheDecisionsMadeOnIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		user, onInference := newDecidingStop(), newWaitingStop()
		h := newStopHarness(t, turns.StrategyModeDefault, user, onInference)
		h.speak()
		h.do(user.speculate)
		h.do(onInference.decide)

		h.send(frames.NewUserTurnResponseCancelFrame())
		h.do(user.decide)

		if len(h.stops) != 0 {
			t.Fatal("a decision made on a canceled answer still ended the turn")
		}
	})
}

// A decision on the user says nothing about the answer, so it outlives it.
func TestACanceledAnswerKeepsTheDecisionsOnTheUser(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		user, eager, onInference := newDecidingStop(), newDecidingStop(), newWaitingStop()
		h := newStopHarness(t, turns.StrategyModeDefault, user, eager, onInference)
		h.speak()
		h.do(eager.speculate)
		h.do(user.decide)

		h.send(frames.NewUserTurnResponseCancelFrame())
		h.do(eager.decide)

		if got := h.speculative(); !equalLists(got, []bool{true, false}) {
			t.Fatalf("speculative inferences = %v, want a speculation then the turn's own", got)
		}
	})
}

// The turn's answer runs again for a decision that confirmed a canceled one.
func TestAConfirmationOutlivesTheAnswerItConfirmed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		confirming, onInference := newDecidingStop(), newWaitingStop()
		h := newStopHarness(t, turns.StrategyModeDefault, confirming, onInference)
		h.speak()
		h.do(confirming.speculate)
		h.do(confirming.confirm)
		h.send(frames.NewUserTurnResponseCancelFrame())

		if len(h.inferences) != 2 || h.inferences[0].strategy != confirming ||
			h.inferences[1].strategy != confirming {
			t.Fatalf("inferences = %+v, want two from the confirming strategy", h.inferences)
		}
		h.do(onInference.decide)
		if len(h.stops) != 1 || h.stops[0].params.ConfirmsSpeculation {
			t.Fatalf("stops = %+v, want one confirming nothing", h.stops)
		}
	})
}

func TestAWithdrawnSpeculationReachesEveryStopStrategy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		withdrawing, other := newDecidingStop(), newDecidingStop()
		h := newStopHarness(t, turns.StrategyModeDefault, withdrawing, other)
		h.speak()

		h.do(withdrawing.CancelSpeculation)

		if _, ok := other.frames[len(other.frames)-1].(*frames.UserTurnResponseCancelFrame); !ok {
			t.Fatalf("last frame = %v, want the withdrawal", other.frames[len(other.frames)-1])
		}
	})
}

// Decisions do not carry over into a turn that starts without speech frames.
func TestEachTurnNeedsItsOwnStopDecisions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, last := newDecidingStop(), newDecidingStop()
		h := newHarness(t, turns.UserTurnStrategies{
			Start: []turns.StartStrategy{turns.NewTranscriptionStart(turns.TranscriptionStartConfig{})},
			Stop:  []turns.StopStrategy{first, last},
		}, turns.UserTurnStrategiesParams{}, 0)
		h.send(frames.NewTranscriptionFrame("Hi", "", ""))
		h.do(first.decide)
		h.do(last.decide)

		h.send(frames.NewTranscriptionFrame("Hi", "", ""))
		h.do(last.decide)

		if len(h.stops) != 1 {
			t.Fatalf("stops = %d, want 1", len(h.stops))
		}
	})
}

func TestEveryStopStrategySeesEveryFrame(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		blocking, other := newDecidingStop(), newDecidingStop()
		blocking.result = turns.Stop
		h := newStopHarness(t, turns.StrategyModeDefault, blocking, other)

		h.speak()

		if len(other.frames) != 2 {
			t.Fatalf("frames seen = %d, want 2", len(other.frames))
		}
	})
}

func TestTheInferenceWaitsForEveryStrategyThatListensToTheUser(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, second, onInference := newDecidingStop(), newDecidingStop(), newWaitingStop()
		h := newStopHarness(t, turns.StrategyModeDefault, first, second, onInference)
		h.speak()

		h.do(first.decide)
		if len(h.inferences) != 0 {
			t.Fatal("the inference ran before every strategy listening to the user decided")
		}
		h.do(second.decide)
		if len(h.inferences) != 1 || h.inferences[0].strategy != second || len(h.stops) != 0 {
			t.Fatalf("inferences = %+v, stops = %d, want one from the second and none", h.inferences, len(h.stops))
		}
		h.do(onInference.decide)
		if !sameStrategies(h.stoppedBy(), onInference) {
			t.Fatalf("stopped by %v, want the strategy waiting for the inference", h.stoppedBy())
		}
	})
}

// With no stop strategy listening to the user, only the stop timeout runs the
// inference.
func TestAListThatOnlyWaitsForTheInferenceWarns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := captureWarnings(t)
		h := newStopHarness(t, turns.StrategyModeDefault, newWaitingStop())
		if err := h.c.UpdateStrategies(turns.UserTurnStrategies{
			Stop: []turns.StopStrategy{newDecidingStop(), newWaitingStop()},
		}); err != nil {
			t.Fatal(err)
		}

		if n := strings.Count(logs.String(), "waits for the turn's inference"); n != 1 {
			t.Fatalf("warnings = %d, want 1:\n%s", n, logs.String())
		}
	})
}

func TestTheInferenceRunsOncePerRoundOfDecisions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, onInference := newDecidingStop(), newWaitingStop()
		h := newStopHarness(t, turns.StrategyModeDefault, first, onInference)
		h.speak()

		h.do(first.decide)
		h.do(first.decide)
		if len(h.inferences) != 1 {
			t.Fatalf("inferences = %d, want 1", len(h.inferences))
		}
		h.speak()
		h.do(first.decide)
		if len(h.inferences) != 2 {
			t.Fatalf("inferences = %d, want 2", len(h.inferences))
		}
	})
}

func TestASpeculationIsTheTurnsAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		eager, onInference := newDecidingStop(), newWaitingStop()
		h := newStopHarness(t, turns.StrategyModeDefault, eager, onInference)
		h.speak()

		h.do(eager.speculate)
		h.do(eager.confirm)

		if got := h.speculative(); !equalLists(got, []bool{true}) {
			t.Fatalf("speculative inferences = %v, want only the speculation", got)
		}
	})
}

func TestAWithdrawnSpeculationLetsTheInferenceRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		eager, onInference := newDecidingStop(), newWaitingStop()
		h := newStopHarness(t, turns.StrategyModeDefault, eager, onInference)
		h.speak()

		h.do(eager.speculate)
		h.do(eager.CancelSpeculation)
		h.do(eager.decide)

		if got := h.speculative(); !equalLists(got, []bool{true, false}) {
			t.Fatalf("speculative inferences = %v, want a speculation then the turn's own", got)
		}
	})
}

func TestSpeakingAgainInAnOpenTurnResumesIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newStopHarness(t, turns.StrategyModeDefault, newDecidingStop(), newDecidingStop())
		h.speak()

		h.speak()

		want := []turns.UserTurnResumedParams{{EnableInterruptions: true, InferenceTriggered: false}}
		if !equalLists(h.resumes, want) {
			t.Fatalf("resumes = %+v, want %+v", h.resumes, want)
		}
	})
}

func TestAResumeAfterTheInferenceWasTriggeredSaysSo(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, onInference := newDecidingStop(), newWaitingStop()
		h := newStopHarness(t, turns.StrategyModeDefault, first, onInference)
		h.speak()
		h.do(first.decide)

		h.speak()

		if len(h.resumes) != 1 || !h.resumes[0].InferenceTriggered {
			t.Fatalf("resumes = %+v, want one after the inference", h.resumes)
		}
	})
}

func TestOneSpeechReportedTwiceResumesTheTurnOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newStopHarness(t, turns.StrategyModeDefault, newDecidingStop(), newDecidingStop())
		h.speak()

		h.send(vadStarted(), frames.NewUserStartedSpeakingFrame())

		if len(h.resumes) != 1 {
			t.Fatalf("resumes = %d, want 1", len(h.resumes))
		}
	})
}

// A turn end announced elsewhere, or confirming a speculation, applies to the
// whole turn.
func TestTheTurnEndCombinesTheDecisions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		announced, confirming := newDecidingStop(), newDecidingStop()
		h := newStopHarness(t, turns.StrategyModeDefault, announced, confirming)
		h.speak()

		h.do(confirming.speculate)
		off := false
		h.do(func() { announced.ReportStoppedOverriding(turns.StoppedOverrides{EnableUserSpeakingFrames: &off}) })
		h.do(confirming.confirm)

		if len(h.stops) != 1 {
			t.Fatalf("stops = %d, want 1", len(h.stops))
		}
		if p := h.stops[0].params; p.EnableUserSpeakingFrames || !p.ConfirmsSpeculation {
			t.Fatalf("params = %+v, want no speaking frames and a confirmation", p)
		}
	})
}

// A confirmation that crosses its speculation's withdrawal confirms nothing.
func TestConfirmingAWithdrawnSpeculationRunsTheTurnsAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		confirming, onInference := newDecidingStop(), newWaitingStop()
		h := newStopHarness(t, turns.StrategyModeDefault, confirming, onInference)
		h.speak()
		h.do(confirming.speculate)
		h.send(frames.NewUserTurnResponseCancelFrame())
		h.do(confirming.confirm)

		if got := h.speculative(); !equalLists(got, []bool{true, false}) {
			t.Fatalf("speculative inferences = %v, want a speculation then the turn's own", got)
		}
		h.do(onInference.decide)
		if len(h.stops) != 1 || h.stops[0].params.ConfirmsSpeculation {
			t.Fatalf("stops = %+v, want one confirming nothing", h.stops)
		}
	})
}

// With StrategyModeAll the turn starts once every start strategy has decided.

func newStartHarness(
	t *testing.T, startMode turns.StrategyMode, start ...turns.StartStrategy,
) (*harness, *decidingStop) {
	t.Helper()
	stop := newDecidingStop()
	h := newHarness(t, turns.UserTurnStrategies{Start: start, Stop: []turns.StopStrategy{stop}},
		turns.UserTurnStrategiesParams{StartMode: startMode}, 0)
	return h, stop
}

func (h *harness) startedBy() []turns.StartStrategy {
	out := make([]turns.StartStrategy, 0, len(h.starts))
	for _, e := range h.starts {
		out = append(out, e.strategy)
	}
	return out
}

func TestTheTurnStartsOnceEveryStrategyDecides(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, last := newDecidingStart(), newDecidingStart()
		h, _ := newStartHarness(t, turns.StrategyModeAll, first, last)

		h.do(first.decide)
		if len(h.starts) != 0 {
			t.Fatal("one decision of two started the turn")
		}
		h.do(last.decide)
		if !equalLists(h.startedBy(), []turns.StartStrategy{last}) {
			t.Fatalf("started by %v, want the last", h.startedBy())
		}
	})
}

func TestTheFirstDecisionStartsTheTurnInFirstMode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, last := newDecidingStart(), newDecidingStart()
		h, _ := newStartHarness(t, turns.StrategyModeFirst, first, last)

		h.do(first.decide)

		if !equalLists(h.startedBy(), []turns.StartStrategy{first}) {
			t.Fatalf("started by %v, want the first", h.startedBy())
		}
	})
}

func TestEveryStartStrategySeesEveryFrame(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		blocking, other := newDecidingStart(), newDecidingStart()
		blocking.result = turns.Stop
		h, _ := newStartHarness(t, turns.StrategyModeAll, blocking, other)

		h.send(vadStarted())

		if len(other.frames) != 1 {
			t.Fatalf("frames seen = %d, want 1", len(other.frames))
		}
	})
}

func TestTheTurnStartCombinesTheDecisions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		quiet, other := newDecidingStart(), newDecidingStart()
		h, _ := newStartHarness(t, turns.StrategyModeAll, quiet, other)

		off := false
		h.do(func() { quiet.ReportStartedOverriding(turns.StartedOverrides{EnableInterruptions: &off}) })
		h.do(other.decide)

		if len(h.starts) != 1 || h.starts[0].params.EnableInterruptions {
			t.Fatalf("starts = %+v, want one that does not interrupt", h.starts)
		}
	})
}

func TestAFirstListStillHonorsAStopWithAWarning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := captureWarnings(t)
		blocking, other := newDecidingStart(), newDecidingStart()
		blocking.result = turns.Stop
		h, _ := newStartHarness(t, turns.StrategyModeFirst, blocking, other)

		h.send(vadStarted())

		if len(other.frames) != 0 {
			t.Fatal("a Stop in a first list let the frame through")
		}
		if n := strings.Count(logs.String(), "ProcessFrameResult is deprecated"); n != 1 {
			t.Fatalf("deprecation warnings = %d, want 1:\n%s", n, logs.String())
		}
	})
}

func TestAWakePhraseAloneInAFirstListDoesNotWarn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := captureWarnings(t)
		h, _ := newStartHarness(t, turns.StrategyModeFirst,
			turns.NewWakePhraseStart(turns.WakePhraseStartConfig{Phrases: []string{"hey jargo"}}))

		h.send(vadStarted())

		if strings.Contains(logs.String(), "deprecated") {
			t.Fatalf("warned:\n%s", logs.String())
		}
	})
}

func TestAWakePhraseInAnAllListDoesNotWarn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := captureWarnings(t)
		h, _ := newStartHarness(t, turns.StrategyModeAll, turns.NewVADStart(),
			turns.NewWakePhraseStart(turns.WakePhraseStartConfig{Phrases: []string{"hey jargo"}}))

		h.send(vadStarted())

		if strings.Contains(logs.String(), "deprecated") {
			t.Fatalf("warned:\n%s", logs.String())
		}
	})
}

func TestEachTurnNeedsItsOwnStartDecisions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, last := newDecidingStart(), newDecidingStart()
		h, stop := newStartHarness(t, turns.StrategyModeAll, first, last)
		h.do(first.decide)
		h.do(last.decide)
		h.do(stop.decide)

		h.do(last.decide)

		if len(h.starts) != 1 {
			t.Fatalf("starts = %d, want 1", len(h.starts))
		}
	})
}

// bareStart is a start strategy written the way an application writes one: it
// embeds the base and sets none of its flags.
type bareStart struct{ turns.StartStrategyBase }

func (s *bareStart) Process(f frames.Frame) (turns.ProcessFrameResult, error) {
	if _, ok := f.(*frames.VADUserStartedSpeakingFrame); ok {
		s.ReportStarted()
	}
	return turns.Continue, nil
}

// bareStop is a stop strategy written the same way.
type bareStop struct{ turns.StopStrategyBase }

func (s *bareStop) Process(f frames.Frame) (turns.ProcessFrameResult, error) {
	if _, ok := f.(*frames.VADUserStoppedSpeakingFrame); ok {
		s.ReportStopped()
	}
	return turns.Continue, nil
}

// TestAStrategyEmbeddingTheBaseInterruptsAndReportsByDefault checks a strategy
// that embeds the base and sets nothing interrupts the bot and reports the user
// speaking, as the built-in ones do.
func TestAStrategyEmbeddingTheBaseInterruptsAndReportsByDefault(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, turns.UserTurnStrategies{
			Start: []turns.StartStrategy{&bareStart{}},
			Stop:  []turns.StopStrategy{&bareStop{}},
		}, turns.UserTurnStrategiesParams{}, 30*time.Second)
		h.speak()

		if len(h.starts) != 1 || len(h.stops) != 1 {
			t.Fatalf("starts = %d, stops = %d, want one of each", len(h.starts), len(h.stops))
		}
		if p := h.starts[0].params; !p.EnableInterruptions || !p.EnableUserSpeakingFrames {
			t.Errorf("start params = %+v, want both on", p)
		}
		if p := h.stops[0].params; !p.EnableUserSpeakingFrames {
			t.Errorf("stop params = %+v, want the user speaking frames on", p)
		}
	})
}

// TestABareStopStrategyBesideABuiltInKeepsTheTurnFrame checks one such stop
// strategy in a list whose decisions are all required does not switch the
// user's stopped frame off for every turn.
func TestABareStopStrategyBesideABuiltInKeepsTheTurnFrame(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		builtIn := newDecidingStop()
		h := newStopHarness(t, turns.StrategyModeAll, builtIn, &bareStop{})
		h.send(frames.NewVADUserStartedSpeakingFrame(0, time.Now()))
		h.do(builtIn.decide)
		h.send(frames.NewVADUserStoppedSpeakingFrame(0, time.Now()))

		if len(h.stops) != 1 {
			t.Fatalf("stops = %d, want one", len(h.stops))
		}
		if p := h.stops[0].params; !p.EnableUserSpeakingFrames {
			t.Errorf("turn params = %+v, want the user speaking frames on", p)
		}
	})
}

// A decision on the inference that lands while the user speaks is stale, so it
// does not end the turn. Once they stop, a fresh one does.
func TestADecisionOnTheInferenceWhileTheUserSpeaksDoesNotEndTheTurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		captureWarnings(t)
		completion := newWaitingStop()
		h := newHarness(t, turns.UserTurnStrategies{
			Start: []turns.StartStrategy{turns.NewVADStart()},
			Stop:  []turns.StopStrategy{completion},
		}, turns.UserTurnStrategiesParams{}, shortStopTimeout)

		h.send(vadStarted())
		h.do(completion.decide)
		if len(h.stops) != 0 {
			t.Fatal("a decision made while the user spoke ended the turn")
		}

		h.send(vadStopped())
		h.do(completion.decide)
		if len(h.stops) != 1 {
			t.Fatalf("stops = %d once the user stopped, want 1", len(h.stops))
		}
	})
}

// With only a stop strategy given, the default start strategies open the turn,
// and the speech timeout ends it.
func TestTheDefaultStartStrategiesOpenTheTurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, turns.UserTurnStrategies{
			Stop: []turns.StopStrategy{turns.NewSpeechTimeoutStop(turns.SpeechTimeoutConfig{
				UserSpeechTimeout: speechTimeout,
			})},
		}, turns.UserTurnStrategiesParams{}, 0)

		h.send(vadStarted())
		h.read(func() {
			if len(h.starts) != 1 || len(h.stops) != 0 {
				t.Fatalf("after speech started: starts = %d, stops = %d, want 1 and 0", len(h.starts), len(h.stops))
			}
		})
		h.send(transcription("Hello!"))
		h.read(func() {
			if len(h.starts) != 1 || len(h.stops) != 0 {
				t.Fatalf("after the transcription: starts = %d, stops = %d, want 1 and 0", len(h.starts), len(h.stops))
			}
		})

		h.send(vadStopped())
		time.Sleep(speechTimeout + 100*time.Millisecond)
		h.read(func() {
			if len(h.starts) != 1 || len(h.stops) != 1 {
				t.Fatalf("after the speech timeout: starts = %d, stops = %d, want 1 and 1", len(h.starts), len(h.stops))
			}
		})
	})
}

// Applying the same strategies again does not make them report twice.
func TestReapplyingTheSameStrategiesReportsEachDecisionOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start, stop := newDecidingStart(), newDecidingStop()
		strategies := turns.UserTurnStrategies{
			Start: []turns.StartStrategy{start},
			Stop:  []turns.StopStrategy{stop},
		}
		h := newHarness(t, strategies, turns.UserTurnStrategiesParams{}, 0)

		for range 3 {
			if err := h.c.UpdateStrategies(strategies); err != nil {
				t.Fatalf("UpdateStrategies: %v", err)
			}
		}

		h.do(start.decide)
		h.do(stop.decide)
		if len(h.starts) != 1 || len(h.stops) != 1 {
			t.Fatalf("starts = %d, stops = %d, want one of each", len(h.starts), len(h.stops))
		}
	})
}

// A start strategy that wants a few words while the bot speaks is ready for the
// next turn once the stop timeout has ended the one before.
func TestAMinWordsStartIsReadyForTheNextTurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, turns.UserTurnStrategies{
			Start: []turns.StartStrategy{turns.NewMinWordsStart(turns.MinWordsStartConfig{MinWords: 3})},
			Stop: []turns.StopStrategy{turns.NewSpeechTimeoutStop(turns.SpeechTimeoutConfig{
				UserSpeechTimeout: speechTimeout,
			})},
		}, turns.UserTurnStrategiesParams{}, shortStopTimeout)
		starts := func() (n int) {
			h.read(func() { n = len(h.starts) })
			return n
		}

		h.send(frames.NewBotStartedSpeakingFrame(), frames.NewTranscriptionFrame("One", "cat", ""))
		if n := starts(); n != 0 {
			t.Fatalf("starts = %d after one word, want 0", n)
		}
		h.send(frames.NewTranscriptionFrame("One two three!", "cat", ""))
		if n := starts(); n != 1 {
			t.Fatalf("starts = %d after three words, want 1", n)
		}

		// The stop timeout ends the turn, so the next one can start.
		time.Sleep(shortStopTimeout + 100*time.Millisecond)

		h.send(frames.NewBotStartedSpeakingFrame(), frames.NewTranscriptionFrame("Hi!", "cat", ""))
		if n := starts(); n != 1 {
			t.Fatalf("starts = %d after one word, want 1", n)
		}
		h.send(frames.NewTranscriptionFrame("How are you?", "cat", ""))
		if n := starts(); n != 2 {
			t.Fatalf("starts = %d after three words, want 2", n)
		}
	})
}

// A proposal leaves the decision to the strategy, which emits the turn frames.
func TestProposalsDriveTheTurnAndEmit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, turns.ExternalStrategies(turns.ExternalStrategiesConfig{}),
			turns.UserTurnStrategiesParams{}, shortStopTimeout)

		h.send(frames.NewProposedUserStartedSpeakingFrame())
		if len(h.starts) != 1 {
			t.Fatalf("starts = %d, want 1", len(h.starts))
		}
		if p := h.starts[0].params; !p.EnableUserSpeakingFrames || !p.EnableInterruptions {
			t.Fatalf("start params = %+v, want both on", p)
		}

		h.send(transcription("Hello!"), frames.NewProposedUserStoppedSpeakingFrame())
		if len(h.stops) != 1 {
			t.Fatalf("stops = %d, want 1", len(h.stops))
		}
		if p := h.stops[0].params; !p.EnableUserSpeakingFrames {
			t.Fatalf("stop params = %+v, want the user speaking frames on", p)
		}
	})
}

// The emitter already announced the turn, so the strategy emits nothing.
func TestTurnFramesDriveTheTurnButEmitNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, turns.ExternalStrategies(turns.ExternalStrategiesConfig{}),
			turns.UserTurnStrategiesParams{}, shortStopTimeout)

		h.send(frames.NewUserStartedSpeakingFrame())
		if len(h.starts) != 1 {
			t.Fatalf("starts = %d, want 1", len(h.starts))
		}
		if p := h.starts[0].params; p.EnableUserSpeakingFrames || p.EnableInterruptions {
			t.Fatalf("start params = %+v, want both off", p)
		}

		h.send(transcription("Hello!"), frames.NewUserStoppedSpeakingFrame())
		if len(h.stops) != 1 {
			t.Fatalf("stops = %d, want 1", len(h.stops))
		}
		if p := h.stops[0].params; p.EnableUserSpeakingFrames {
			t.Fatalf("stop params = %+v, want the user speaking frames off", p)
		}
	})
}

// The controller follows the speech from the proposals too, so a verdict that
// lands mid-speech does not end the turn.
func TestAVerdictWhileAProposalSaysTheUserSpeaksDoesNotEndTheTurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, turns.ExternalStrategies(turns.ExternalStrategiesConfig{}),
			turns.UserTurnStrategiesParams{}, shortStopTimeout)

		h.send(frames.NewProposedUserStartedSpeakingFrame(), frames.NewUserTurnInferenceCompletedFrame())

		if len(h.stops) != 0 {
			t.Fatal("the turn ended while the user was speaking")
		}
	})
}

// A controller whose strategies cannot resolve a proposal says so.
func TestOnlyResolvingStrategiesResolveProposals(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		external := turns.NewUserTurnController(turns.ExternalStrategies(turns.ExternalStrategiesConfig{}), 0)
		if !external.ResolvesProposedTurnStartFrames() || !external.ResolvesProposedTurnStopFrames() {
			t.Fatal("the external strategies do not resolve proposals")
		}

		local := turns.NewUserTurnController(turns.UserTurnStrategies{
			Start: []turns.StartStrategy{turns.NewVADStart()},
			Stop: []turns.StopStrategy{turns.NewSpeechTimeoutStop(turns.SpeechTimeoutConfig{
				UserSpeechTimeout: speechTimeout,
			})},
		}, 0)
		if local.ResolvesProposedTurnStartFrames() || local.ResolvesProposedTurnStopFrames() {
			t.Fatal("the VAD and speech timeout strategies resolve proposals")
		}
	})
}

// Resolving turn starts says nothing about turn stops, and the other way round.
func TestEachSideReportsItsOwnProposalResolution(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := turns.NewUserTurnController(turns.UserTurnStrategies{
			Start: []turns.StartStrategy{turns.NewExternalStart(turns.ExternalStartConfig{})},
			Stop: []turns.StopStrategy{turns.NewSpeechTimeoutStop(turns.SpeechTimeoutConfig{
				UserSpeechTimeout: speechTimeout,
			})},
		}, 0)
		if !c.ResolvesProposedTurnStartFrames() {
			t.Error("the external start strategy does not resolve proposals")
		}
		if c.ResolvesProposedTurnStopFrames() {
			t.Error("the speech timeout strategy resolves proposals")
		}
	})
}

// resolvingStart is a start strategy that says it resolves proposals.
type resolvingStart struct{ turns.StartStrategyBase }

func (s *resolvingStart) Process(frames.Frame) (turns.ProcessFrameResult, error) {
	return turns.Continue, nil
}
func (s *resolvingStart) ResolvesProposedTurnStartFrames() bool { return true }

// resolvingStop is a stop strategy that says it resolves proposals.
type resolvingStop struct{ turns.StopStrategyBase }

func (s *resolvingStop) Process(frames.Frame) (turns.ProcessFrameResult, error) {
	return turns.Continue, nil
}
func (s *resolvingStop) ResolvesProposedTurnStopFrames() bool { return true }

// Resolution follows what a strategy says, not what type it is.
func TestCustomStrategiesCanResolveProposals(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := turns.NewUserTurnController(turns.UserTurnStrategies{
			Start: []turns.StartStrategy{&resolvingStart{}},
			Stop:  []turns.StopStrategy{&resolvingStop{}},
		}, 0)
		if !c.ResolvesProposedTurnStartFrames() || !c.ResolvesProposedTurnStopFrames() {
			t.Fatal("the controller does not resolve what its strategies say they resolve")
		}
	})
}

// A transcription that arrives late, between two turns, does not end the next
// turn before its own transcription is in.
func TestALateTranscriptionBetweenTurnsDoesNotEndTheNextOneEarly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, turns.UserTurnStrategies{
			Start: []turns.StartStrategy{turns.NewVADStart()},
			Stop: []turns.StopStrategy{turns.NewSpeechTimeoutStop(turns.SpeechTimeoutConfig{
				UserSpeechTimeout: speechTimeout,
			})},
		}, turns.UserTurnStrategiesParams{}, 2*speechTimeout)
		counts := func() (starts, stops int) {
			h.read(func() { starts, stops = len(h.starts), len(h.stops) })
			return starts, stops
		}

		h.send(vadStarted(), transcription("Hello!"), vadStopped())
		time.Sleep(speechTimeout + 100*time.Millisecond)
		if starts, stops := counts(); starts != 1 || stops != 1 {
			t.Fatalf("first turn: starts = %d, stops = %d, want 1 and 1", starts, stops)
		}

		// The late transcription lands between the turns.
		h.send(transcription("Hello!"))

		h.send(vadStarted())
		if starts, stops := counts(); starts != 2 || stops != 1 {
			t.Fatalf("second turn opened: starts = %d, stops = %d, want 2 and 1", starts, stops)
		}
		h.send(transcription("How are you?"), vadStopped())
		if _, stops := counts(); stops != 1 {
			t.Fatal("the second turn ended before its speech timeout")
		}
		time.Sleep(speechTimeout + 100*time.Millisecond)
		if _, stops := counts(); stops != 2 {
			t.Fatalf("second turn: stops = %d, want 2", stops)
		}
	})
}

// errStrategy stands in for a strategy failing a frame.
var errStrategy = errors.New("strategy failed")

// TestAFailingStartStrategyEndsTheFrame checks a start strategy that fails a
// frame has its error returned, and that neither the start strategies after it
// nor the stop strategies see the frame.
func TestAFailingStartStrategyEndsTheFrame(t *testing.T) {
	failing, after := newDecidingStart(), newDecidingStart()
	failing.err = errStrategy
	stop := newDecidingStop()
	c := turns.NewUserTurnControllerWithParams(turns.UserTurnStrategies{
		Start: []turns.StartStrategy{failing, after},
		Stop:  []turns.StopStrategy{stop},
	}, turns.UserTurnStrategiesParams{}, 0)

	if err := c.Process(frames.NewVADUserStartedSpeakingFrame(0.2, time.Now())); !errors.Is(err, errStrategy) {
		t.Fatalf("Process err = %v, want %v", err, errStrategy)
	}
	if len(failing.frames) != 1 || len(after.frames) != 0 || len(stop.frames) != 0 {
		t.Errorf("frames seen: failing %d, after %d, stop %d; want 1, 0, 0",
			len(failing.frames), len(after.frames), len(stop.frames))
	}
}
