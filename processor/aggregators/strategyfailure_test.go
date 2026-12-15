package aggregators_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/pipeline/pipelinetest"
	"github.com/gojargo/jargo/processor/aggregators"
	"github.com/gojargo/jargo/processor/turns"
)

// errInference stands in for a turn strategy failing the frame that runs the
// turn's inference.
var errInference = errors.New("inference refused")

// inferenceFailingStop fails the LLMContextFrame that runs the turn's
// inference. With endOnTranscript set, it ends the turn on a final transcript.
type inferenceFailingStop struct {
	turns.StopStrategyBase
	endOnTranscript bool
}

func (s *inferenceFailingStop) Process(f frames.Frame) (turns.ProcessFrameResult, error) {
	switch f.(type) {
	case *frames.LLMContextFrame:
		return turns.Continue, errInference
	case *frames.TranscriptionFrame:
		if s.endOnTranscript {
			s.ReportStopped()
		}
	}
	return turns.Continue, nil
}

// captureErrorLogs sends what is logged at error level to the returned buffer
// for the rest of the test.
func captureErrorLogs(t *testing.T) *syncBuffer {
	t.Helper()
	buf := &syncBuffer{}
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelError})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return buf
}

// syncBuffer is a bytes.Buffer safe to log to from several goroutines.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// TestAStrategyFailingTheTurnInferenceEndsTheInferenceHandler checks a stop
// strategy failing the frame that runs the inference of a turn that ended is
// logged as a failure of the inference triggered event handler, which goes no
// further: neither the user message nor the inference is reported.
func TestAStrategyFailingTheTurnInferenceEndsTheInferenceHandler(t *testing.T) {
	logs := captureErrorLogs(t)
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("system")
		pair := aggregators.New(convo, aggregators.WithTurns(turns.Config{
			Strategies: turns.UserTurnStrategies{
				Start: []turns.StartStrategy{turns.NewVADStart()},
				Stop:  []turns.StopStrategy{&inferenceFailingStop{endOnTranscript: true}},
			},
		}))
		var added, triggered int
		event.On(pair.User().Events(), aggregators.EventUserTurnMessageAdded,
			func(context.Context, aggregators.UserTurnMessageAdded) { added++ })
		pair.User().Events().Add(aggregators.EventUserTurnInferenceTriggered,
			func(context.Context, any, ...any) { triggered++ })

		tf := frames.NewTranscriptionFrame("hello there", "u", "ts")
		tf.Finalized = true
		pipelinetest.RunTest(t, pipeline.New(pair.User()), pipelinetest.Options{
			FramesToSend: []frames.Frame{
				frames.NewVADUserStartedSpeakingFrame(0.2, time.Now()),
				pipelinetest.NewSleepFrame(),
				tf,
			},
		})

		if added != 0 || triggered != 0 {
			t.Errorf("%d user messages added and %d inferences triggered reported, want none after the failure",
				added, triggered)
		}
	})
	got := logs.String()
	if !strings.Contains(got, "uncaught exception in event handler") ||
		!strings.Contains(got, "event="+turns.EventUserTurnInferenceTriggered) ||
		!strings.Contains(got, errInference.Error()) {
		t.Errorf("logs = %q, want the failure logged against the inference triggered handler", got)
	}
}

// TestAStrategyFailingTheInferenceAtTheSessionEndIsReported checks a stop
// strategy failing the frame that runs the inference of the turn committed as
// the session ends is reported as an error by the aggregator.
func TestAStrategyFailingTheInferenceAtTheSessionEndIsReported(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("system")
		pair := aggregators.New(convo, aggregators.WithTurns(turns.Config{
			Strategies: turns.UserTurnStrategies{
				Start: []turns.StartStrategy{turns.NewVADStart()},
				Stop:  []turns.StopStrategy{&inferenceFailingStop{}},
			},
			StopTimeout: time.Minute,
		}))

		tf := frames.NewTranscriptionFrame("actually make it two", "u", "ts")
		tf.Finalized = true
		_, up := pipelinetest.RunTest(t, pipeline.New(pair.User()), pipelinetest.Options{
			FramesToSend: []frames.Frame{
				frames.NewVADUserStartedSpeakingFrame(0.2, time.Now()),
				pipelinetest.NewSleepFrame(),
				tf,
			},
		})

		for _, f := range up {
			if ef, ok := f.(*frames.ErrorFrame); ok {
				if want := "Error processing frame: " + errInference.Error(); ef.Error != want {
					t.Errorf("error = %q, want %q", ef.Error, want)
				}
				return
			}
		}
		t.Error("the failed inference at the session end was never reported")
	})
}
