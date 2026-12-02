package aggregators_test

import (
	"context"
	"sync/atomic"
	"testing"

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
	mute := &lifecycleMute{}
	pair := aggregators.New(frames.NewLLMContext(""), aggregators.WithMuteStrategies(mute))

	task := pipeline.NewWorker(pipeline.New(pair.User(), pair.Assistant()), pipeline.WorkerConfig{})
	done := make(chan error, 1)
	go func() { done <- task.Run(context.Background(), workers.Params{}) }()
	task.StopWhenDone()
	if err := <-done; err != nil {
		t.Fatal(err)
	}

	if s, c := mute.setups.Load(), mute.cleanups.Load(); s != 1 || c != 1 {
		t.Errorf("setups = %d, cleanups = %d, want one of each", s, c)
	}
}
