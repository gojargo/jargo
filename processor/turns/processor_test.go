package turns_test

// Tests for the UserTurnProcessor: the turn decision made in a processor of its
// own, so it can be shared.

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/audio/turn"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/pipeline/pipelinetest"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/aggregators"
	"github.com/gojargo/jargo/processor/turns"
	"github.com/gojargo/jargo/workers"
)

// runProcessor starts a task around the given processors and collects what
// reaches the end of the pipeline.
func runProcessor(t *testing.T, ps ...processor.Processor) (*pipeline.Worker, chan frames.Frame, chan error) {
	t.Helper()
	seen := make(chan frames.Frame, 64)
	task := pipeline.NewWorker(pipeline.New(ps...), pipeline.WorkerConfig{
		ReachedDownstreamFilter: pipeline.AnyFrame,
	})
	event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
		select {
		case seen <- f:
		default:
		}
	})
	runDone := make(chan error, 1)
	go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()
	return task, seen, runDone
}

// await waits for a frame the predicate accepts.
func await(seen chan frames.Frame, match func(frames.Frame) bool) bool {
	deadline := time.After(3 * time.Second)
	for {
		select {
		case f := <-seen:
			if match(f) {
				return true
			}
		case <-deadline:
			return false
		}
	}
}

// TestUserTurnProcessorDefaultChain checks what a processor with no strategies
// configured runs: the VAD and a transcript to open a turn, and the Smart Turn
// model to close it.
func TestUserTurnProcessorDefaultChain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := turns.NewUserTurnProcessor(turns.Config{})
		s := p.Controller().Strategies()

		if len(s.Start) != 2 {
			t.Fatalf("start chain = %d strategies, want 2", len(s.Start))
		}
		if _, ok := s.Start[0].(*turns.VADStart); !ok {
			t.Errorf("first start strategy = %T, want the VAD one", s.Start[0])
		}
		if _, ok := s.Start[1].(*turns.TranscriptionStart); !ok {
			t.Errorf("second start strategy = %T, want the transcription one", s.Start[1])
		}
		if len(s.Stop) != 1 {
			t.Fatalf("stop chain = %d strategies, want 1", len(s.Stop))
		}
		if _, ok := s.Stop[0].(*turns.TurnAnalyzerStop); !ok {
			t.Errorf("stop strategy = %T, want the turn-analyzer one", s.Stop[0])
		}
	})
}

// The speech-timeout chain opens the turn on the VAD and closes it once the
// timeout has elapsed with a transcript in hand. It is the model-free chain, so
// it runs wherever the tests do.
func TestUserTurnProcessorSpeechTimeoutStrategies(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := turns.NewUserTurnProcessor(turns.Config{
			Strategies: turns.UserTurnStrategies{
				Start: turns.DefaultStartStrategies(),
				Stop:  []turns.StopStrategy{turns.NewSpeechTimeoutStop(turns.SpeechTimeoutConfig{})},
			},
		})

		started := make(chan turns.StartStrategy, 1)
		stopped := make(chan turns.StopStrategy, 1)
		event.On(p.Events(), turns.EventUserTurnStarted, func(_ context.Context, s turns.StartStrategy) {
			select {
			case started <- s:
			default:
			}
		})
		event.On(p.Events(), turns.EventUserTurnStopped, func(_ context.Context, s turns.StopStrategy) {
			select {
			case stopped <- s:
			default:
			}
		})

		task, seen, runDone := runProcessor(t, p)
		defer func() { task.StopWhenDone(); <-runDone }()

		task.QueueFrame(frames.NewVADUserStartedSpeakingFrame(0.2, time.Now()))
		if !await(seen, func(f frames.Frame) bool {
			_, ok := f.(*frames.UserStartedSpeakingFrame)
			return ok
		}) {
			t.Fatal("the VAD start never opened a turn")
		}
		select {
		case s := <-started:
			if _, ok := s.(*turns.VADStart); !ok {
				t.Errorf("the turn was opened by %T, want the VAD strategy", s)
			}
		case <-time.After(time.Second):
			t.Fatal("the turn start was never reported")
		}

		task.QueueFrame(frames.NewTranscriptionFrame("hello there", "u", "ts"))
		task.QueueFrame(frames.NewVADUserStoppedSpeakingFrame(0.2, time.Now()))

		if !await(seen, func(f frames.Frame) bool {
			_, ok := f.(*frames.UserStoppedSpeakingFrame)
			return ok
		}) {
			t.Fatal("the turn never closed")
		}
		select {
		case s := <-stopped:
			if _, ok := s.(*turns.SpeechTimeoutStop); !ok {
				t.Errorf("the turn was closed by %T, want the speech-timeout strategy", s)
			}
		case <-time.After(time.Second):
			t.Fatal("the turn stop was never reported")
		}
	})
}

// A proposal leaves the decision here, so the processor announces the turn and
// barges in itself, and the proposal does not travel on to a second resolver.
func TestUserTurnProcessorResolvesProposals(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := turns.NewUserTurnProcessor(turns.Config{
			Strategies: turns.ExternalStrategies(turns.ExternalStrategiesConfig{}),
		})
		task, seen, runDone := runProcessor(t, p)
		defer func() { task.StopWhenDone(); <-runDone }()

		task.QueueFrame(frames.NewProposedUserStartedSpeakingFrame())

		var started, interrupted, forwarded int
		deadline := time.After(3 * time.Second)
		for started == 0 || interrupted == 0 {
			select {
			case f := <-seen:
				switch f.(type) {
				case *frames.UserStartedSpeakingFrame:
					started++
				case *frames.InterruptionFrame:
					interrupted++
				case *frames.ProposedUserStartedSpeakingFrame:
					forwarded++
				}
			case <-deadline:
				t.Fatalf("the proposal was not resolved (started=%d interrupted=%d)", started, interrupted)
			}
		}
		if forwarded != 0 {
			t.Errorf("the proposal was forwarded %d times; the resolver consumes it", forwarded)
		}
	})
}

// Nothing here resolves proposals, so they travel on for a resolver further
// along to decide.
func TestUserTurnProcessorForwardsUnresolvedProposals(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := turns.NewUserTurnProcessor(turns.Config{})
		task, seen, runDone := runProcessor(t, p)
		defer func() { task.StopWhenDone(); <-runDone }()

		task.QueueFrame(frames.NewProposedUserStartedSpeakingFrame())
		if !await(seen, func(f frames.Frame) bool {
			_, ok := f.(*frames.ProposedUserStartedSpeakingFrame)
			return ok
		}) {
			t.Error("an unresolved proposal must travel on")
		}
	})
}

// The watchdog closes a turn no strategy closed, and says so.
func TestUserTurnProcessorStopTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := turns.NewUserTurnProcessor(turns.Config{
			Strategies: turns.UserTurnStrategies{
				Start: []turns.StartStrategy{turns.NewVADStart()},
				Stop:  []turns.StopStrategy{turns.NewExternalStop(turns.ExternalStopConfig{})},
			},
			StopTimeout: 200 * time.Millisecond,
		})

		timedOut := make(chan struct{}, 1)
		event.OnSignal(p.Events(), turns.EventUserTurnStopTimeout, func(context.Context) {
			select {
			case timedOut <- struct{}{}:
			default:
			}
		})

		task, seen, runDone := runProcessor(t, p)
		defer func() { task.StopWhenDone(); <-runDone }()

		task.QueueFrame(frames.NewVADUserStartedSpeakingFrame(0.2, time.Now()))
		task.QueueFrame(frames.NewVADUserStoppedSpeakingFrame(0.2, time.Now()))

		select {
		case <-timedOut:
		case <-time.After(3 * time.Second):
			t.Fatal("a turn nothing closed was never timed out")
		}
		if !await(seen, func(f frames.Frame) bool {
			_, ok := f.(*frames.UserStoppedSpeakingFrame)
			return ok
		}) {
			t.Error("the timed-out turn was never announced as closed")
		}
	})
}

// The end-of-turn parameters the pipeline runs under are published when it
// starts, so a processor downstream can size its own behavior to them and
// clients and observers can mirror them.
func TestTurnAnalyzerStopPublishesItsParams(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := turns.NewUserTurnProcessor(turns.Config{
			Strategies: turns.UserTurnStrategies{
				Start: []turns.StartStrategy{turns.NewVADStart()},
				Stop: []turns.StopStrategy{turns.NewTurnAnalyzerStop(turns.TurnAnalyzerConfig{
					Analyzer: stubAnalyzer{},
				})},
			},
		})
		task, seen, runDone := runProcessor(t, p)
		defer func() { task.StopWhenDone(); <-runDone }()

		if !await(seen, func(f frames.Frame) bool {
			sc, ok := f.(*frames.SpeechControlParamsFrame)
			if !ok {
				return false
			}
			params, ok := sc.TurnParams.(*turn.SmartTurnParams)
			return ok && params.StopSecs == turn.DefaultSmartTurnParams().StopSecs
		}) {
			t.Error("the end-of-turn parameters were never published")
		}
	})
}

// stubAnalyzer is a turn analyzer that judges nothing, for the parameters it
// carries rather than the verdicts it reaches.
type stubAnalyzer struct{ *turn.Base }

func (stubAnalyzer) SetSampleRate(int) {}
func (stubAnalyzer) AppendAudio([]byte, bool) (turn.EndOfTurnState, error) {
	return turn.Incomplete, nil
}

func (stubAnalyzer) AnalyzeEndOfTurn() (turn.EndOfTurnState, *turn.MetricsData, error) {
	return turn.Incomplete, nil, nil
}
func (stubAnalyzer) SpeechTriggered() bool      { return false }
func (stubAnalyzer) UpdateVADStartSecs(float64) {}
func (stubAnalyzer) Params() turn.Params        { return turn.DefaultSmartTurnParams() }
func (stubAnalyzer) Clear()                     {}
func (stubAnalyzer) Cleanup() error             { return nil }

// countingStop is a stop strategy that counts how many times it is cleaned up,
// standing in for one holding a resource it hands back there.
type countingStop struct {
	turns.StopStrategyBase
	cleanups int
}

func (s *countingStop) Process(frames.Frame) (turns.ProcessFrameResult, error) {
	return turns.Continue, nil
}

func (s *countingStop) Cleanup() { s.cleanups++ }

// TestSessionEndDoesNotCleanUpTwice covers the split between ending a session
// and tearing the processor down.
//
// Ending stops the controllers' timers; releasing what they hold waits for
// cleanup, the one call that happens exactly once. Doing both at the end of the
// session leaves an ordinary run cleaning its strategies up twice, and a
// strategy holding a shared resource hands it back once more than it took it.
func TestSessionEndDoesNotCleanUpTwice(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stop := &countingStop{}
		p := turns.NewUserTurnProcessor(turns.Config{
			Strategies: turns.UserTurnStrategies{
				Start: []turns.StartStrategy{turns.NewVADStart()},
				Stop:  []turns.StopStrategy{stop},
			},
		})
		task, _, runDone := runProcessor(t, p)

		task.StopWhenDone()
		<-runDone

		if stop.cleanups != 1 {
			t.Errorf("strategy cleanups = %d, want 1 over an ordinary session", stop.cleanups)
		}
	})
}

// The user speaking again in a turn that is still open resumes it.
func TestUserTurnProcessorUserTurnResumed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := turns.NewUserTurnProcessor(turns.Config{
			Strategies: turns.UserTurnStrategies{
				Stop: []turns.StopStrategy{turns.NewSpeechTimeoutStop(turns.SpeechTimeoutConfig{
					UserSpeechTimeout: time.Second,
				})},
			},
		})
		resumes := make(chan bool, 4)
		event.On(p.Events(), turns.EventUserTurnResumed, func(_ context.Context, params turns.UserTurnResumedParams) {
			resumes <- params.InferenceTriggered
		})
		task, _, runDone := runProcessor(t, p)
		defer func() { task.StopWhenDone(); <-runDone }()

		task.QueueFrame(frames.NewVADUserStartedSpeakingFrame(0.2, time.Now()))
		task.QueueFrame(frames.NewTranscriptionFrame("Book a flight", "", "now"))
		time.Sleep(50 * time.Millisecond)
		task.QueueFrame(frames.NewVADUserStoppedSpeakingFrame(0.2, time.Now()))
		time.Sleep(50 * time.Millisecond)
		// The turn is still open, so speaking again resumes it.
		task.QueueFrame(frames.NewVADUserStartedSpeakingFrame(0.2, time.Now()))

		select {
		case triggered := <-resumes:
			if triggered {
				t.Error("the resume says the inference ran, want it not to have")
			}
		case <-time.After(2 * time.Second):
			t.Fatal("the turn was never resumed")
		}
		select {
		case <-resumes:
			t.Error("the turn was resumed twice")
		case <-time.After(100 * time.Millisecond):
		}
	})
}

// collect gathers the frames that reach the end of the pipeline for d.
func collect(seen chan frames.Frame, d time.Duration) []frames.Frame {
	var out []frames.Frame
	deadline := time.After(d)
	for {
		select {
		case f := <-seen:
			out = append(out, f)
		case <-deadline:
			return out
		}
	}
}

// The processor announces the turn around the frames that drove it: the
// user's start and the interruption after the VAD start, and the user's stop
// after the VAD stop.
func TestUserTurnProcessorEmitsTheTurnFramesInOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := turns.NewUserTurnProcessor(turns.Config{
			Strategies: turns.UserTurnStrategies{
				Stop: []turns.StopStrategy{turns.NewSpeechTimeoutStop(turns.SpeechTimeoutConfig{
					UserSpeechTimeout: 100 * time.Millisecond,
				})},
			},
		})
		task, seen, runDone := runProcessor(t, p)
		defer func() { task.StopWhenDone(); <-runDone }()

		task.QueueFrame(frames.NewVADUserStartedSpeakingFrame(0.2, time.Now()))
		task.QueueFrame(frames.NewTranscriptionFrame("Hello!", "", "now"))
		time.Sleep(50 * time.Millisecond)
		task.QueueFrame(frames.NewVADUserStoppedSpeakingFrame(0.2, time.Now()))

		var got []string
		for _, f := range collect(seen, 400*time.Millisecond) {
			switch f.(type) {
			case *frames.VADUserStartedSpeakingFrame, *frames.UserStartedSpeakingFrame,
				*frames.InterruptionFrame, *frames.TranscriptionFrame,
				*frames.VADUserStoppedSpeakingFrame, *frames.UserStoppedSpeakingFrame:
				got = append(got, fmt.Sprintf("%T", f))
			}
		}
		want := []string{
			"*frames.VADUserStartedSpeakingFrame", "*frames.UserStartedSpeakingFrame",
			"*frames.InterruptionFrame", "*frames.TranscriptionFrame",
			"*frames.VADUserStoppedSpeakingFrame", "*frames.UserStoppedSpeakingFrame",
		}
		if !slices.Equal(got, want) {
			t.Fatalf("frames = %v, want %v", got, want)
		}
	})
}

// A stop strategy that ends the turn before the stop timeout leaves the
// timeout out of it.
func TestUserTurnProcessorStopStrategyEndsTheTurnBeforeTheTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := turns.NewUserTurnProcessor(turns.Config{
			Strategies: turns.UserTurnStrategies{
				Stop: []turns.StopStrategy{turns.NewSpeechTimeoutStop(turns.SpeechTimeoutConfig{
					UserSpeechTimeout: 100 * time.Millisecond,
				})},
			},
			StopTimeout: 300 * time.Millisecond,
		})
		stopped := make(chan struct{}, 1)
		timedOut := make(chan struct{}, 1)
		event.On(p.Events(), turns.EventUserTurnStopped, func(context.Context, turns.StopStrategy) {
			select {
			case stopped <- struct{}{}:
			default:
			}
		})
		event.OnSignal(p.Events(), turns.EventUserTurnStopTimeout, func(context.Context) {
			select {
			case timedOut <- struct{}{}:
			default:
			}
		})
		task, _, runDone := runProcessor(t, p)
		defer func() { task.StopWhenDone(); <-runDone }()

		task.QueueFrame(frames.NewVADUserStartedSpeakingFrame(0.2, time.Now()))
		task.QueueFrame(frames.NewTranscriptionFrame("Hello!", "", "now"))
		task.QueueFrame(frames.NewVADUserStoppedSpeakingFrame(0.2, time.Now()))

		select {
		case <-stopped:
		case <-time.After(3 * time.Second):
			t.Fatal("the turn never stopped")
		}
		select {
		case <-timedOut:
			t.Error("the stop timeout ended a turn the stop strategy had ended")
		case <-time.After(400 * time.Millisecond):
		}
	})
}

// With a user aggregator downstream, the proposal is resolved once: the
// processor consumes it, and the aggregator adopts the turn frames it emitted.
func TestUserTurnProcessorResolvesAProposalOnceWithAnAggregatorDownstream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := turns.NewUserTurnProcessor(turns.Config{
			Strategies: turns.ExternalStrategies(turns.ExternalStrategiesConfig{}),
		})
		agg := aggregators.New(frames.NewLLMContext(""), aggregators.WithTurns(turns.Config{
			Strategies: turns.ExternalStrategies(turns.ExternalStrategiesConfig{}),
		}))
		task, seen, runDone := runProcessor(t, p, agg.User())
		defer func() { task.StopWhenDone(); <-runDone }()

		task.QueueFrame(frames.NewProposedUserStartedSpeakingFrame())
		task.QueueFrame(frames.NewTranscriptionFrame("Hello!", "", "now"))
		task.QueueFrame(frames.NewProposedUserStoppedSpeakingFrame())

		counts := map[string]int{}
		for _, f := range collect(seen, time.Second) {
			counts[fmt.Sprintf("%T", f)]++
		}
		for name, want := range map[string]int{
			"*frames.UserStartedSpeakingFrame":         1,
			"*frames.UserStoppedSpeakingFrame":         1,
			"*frames.InterruptionFrame":                1,
			"*frames.ProposedUserStartedSpeakingFrame": 0,
			"*frames.ProposedUserStoppedSpeakingFrame": 0,
		} {
			if counts[name] != want {
				t.Errorf("%s reached the end %d times, want %d", name, counts[name], want)
			}
		}
	})
}

// errPrediction stands in for an end-of-turn model whose prediction failed.
var errPrediction = errors.New("prediction failed")

// brokenAnalyzer is a turn analyzer whose every analysis fails.
type brokenAnalyzer struct{ stubAnalyzer }

func (brokenAnalyzer) AnalyzeEndOfTurn() (turn.EndOfTurnState, *turn.MetricsData, error) {
	return turn.Incomplete, nil, errPrediction
}

// TestUserTurnProcessorReportsAFailedTurnAnalysis checks an end-of-turn
// analysis that fails reaches the processor running the strategies, which
// reports it as an error frame.
func TestUserTurnProcessorReportsAFailedTurnAnalysis(t *testing.T) {
	p := turns.NewUserTurnProcessor(turns.Config{
		Strategies: turns.UserTurnStrategies{
			Start: []turns.StartStrategy{turns.NewVADStart()},
			Stop: []turns.StopStrategy{turns.NewTurnAnalyzerStop(turns.TurnAnalyzerConfig{
				Analyzer: brokenAnalyzer{},
			})},
		},
	})
	_, up := pipelinetest.RunTest(t, p, pipelinetest.Options{
		FramesToSend: []frames.Frame{
			frames.NewVADUserStartedSpeakingFrame(0.2, time.Now()),
			frames.NewVADUserStoppedSpeakingFrame(0.2, time.Now()),
		},
	})
	for _, f := range up {
		if ef, ok := f.(*frames.ErrorFrame); ok {
			if want := "Error processing frame: " + errPrediction.Error(); ef.Error != want {
				t.Errorf("error = %q, want %q", ef.Error, want)
			}
			return
		}
	}
	t.Error("the failed analysis was never reported")
}

// failingStart is a start strategy that fails every frame.
type failingStart struct{ turns.StartStrategyBase }

func (*failingStart) Process(frames.Frame) (turns.ProcessFrameResult, error) {
	return turns.Continue, errPrediction
}

// TestUserTurnProcessorReportsAFailedStartStrategy checks a start strategy
// that fails a frame reaches the processor running the strategies, which
// reports it as an error frame.
func TestUserTurnProcessorReportsAFailedStartStrategy(t *testing.T) {
	p := turns.NewUserTurnProcessor(turns.Config{
		Strategies: turns.UserTurnStrategies{
			Start: []turns.StartStrategy{&failingStart{}},
			Stop:  []turns.StopStrategy{turns.NewExternalStop(turns.ExternalStopConfig{})},
		},
	})
	_, up := pipelinetest.RunTest(t, p, pipelinetest.Options{
		FramesToSend: []frames.Frame{frames.NewVADUserStartedSpeakingFrame(0.2, time.Now())},
	})
	for _, f := range up {
		if ef, ok := f.(*frames.ErrorFrame); ok {
			if want := "Error processing frame: " + errPrediction.Error(); ef.Error != want {
				t.Errorf("error = %q, want %q", ef.Error, want)
			}
			return
		}
	}
	t.Error("the failed start strategy was never reported")
}
