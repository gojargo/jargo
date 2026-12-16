package aggregators_test

import (
	"context"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/aggregators"
	"github.com/gojargo/jargo/processor/turns"
	"github.com/gojargo/jargo/workers"
)

// lifecycleMute is a mute strategy that never mutes and counts its setups and
// cleanups.
type lifecycleMute struct {
	setups, cleanups atomic.Int32
}

func (*lifecycleMute) ShouldMute(frames.Frame) bool { return false }

func (m *lifecycleMute) Setup(processor.Setup) error {
	m.setups.Add(1)
	return nil
}

func (m *lifecycleMute) Cleanup() { m.cleanups.Add(1) }

var (
	_ turns.MuteStrategySetup   = (*lifecycleMute)(nil)
	_ turns.MuteStrategyCleanup = (*lifecycleMute)(nil)
)

// The user aggregator sets its mute strategies up with itself and cleans them
// up at teardown.
func TestTheUserAggregatorSetsUpAndCleansUpItsMuteStrategies(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mute := &lifecycleMute{}
		pair := aggregators.New(frames.NewLLMContext(""), aggregators.WithMuteStrategies(mute))

		task := pipeline.NewWorker(pipeline.New(pair.User(), pair.Assistant()), pipeline.WorkerConfig{
			Params: pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
		})
		done := make(chan error, 1)
		go func() { done <- task.Run(context.Background(), workers.Params{}) }()
		task.StopWhenDone()
		if err := <-done; err != nil {
			t.Fatal(err)
		}

		if s, c := mute.setups.Load(), mute.cleanups.Load(); s != 1 || c != 1 {
			t.Errorf("setups = %d, cleanups = %d, want one of each", s, c)
		}
	})
}

// The mute logic does not run on lifecycle frames, so StartFrame reaches
// downstream before the user is reported muted. The speech control parameters
// the default VAD and the default stop strategy raise at start come back through
// the aggregator, and that frame is what mutes the user.
func TestStartFrameReachesDownstreamBeforeTheMuteEvent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pair := aggregators.New(frames.NewLLMContext(""),
			aggregators.WithMuteStrategies(turns.NewMuteUntilFirstBotComplete()))

		var got []string
		for _, f := range sendAndCollect(t, []processor.Processor{pair.User()}) {
			switch f.(type) {
			case *frames.EndFrame, *frames.PipelineFlushFrame, *frames.OutputTransportMessageUrgentFrame:
				continue
			}
			got = append(got, fmt.Sprintf("%T", f))
		}

		want := []string{
			"*frames.StartFrame",
			"*frames.UserMuteStartedFrame",
			"*frames.SpeechControlParamsFrame",
			"*frames.SpeechControlParamsFrame",
		}
		if !slices.Equal(got, want) {
			t.Errorf("reached the end %v, want %v", got, want)
		}
	})
}
