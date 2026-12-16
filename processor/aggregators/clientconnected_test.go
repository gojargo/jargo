package aggregators_test

import (
	"context"
	"testing"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/pipeline/pipelinetest"
	"github.com/gojargo/jargo/processor/aggregators"
	"github.com/gojargo/jargo/processor/turns"
)

func TestTheUserAggregatorWaitsForTheUserFromClientConnected(t *testing.T) {
	const idleTimeout = 200 * time.Millisecond
	pair := aggregators.New(frames.NewLLMContext(""), aggregators.WithTurns(turns.Config{
		IdleTimeout:           idleTimeout,
		IdleOnClientConnected: true,
	}))
	var events []string
	event.OnSignal(pair.User().Events(), aggregators.EventUserTurnIdle, func(context.Context) {
		events = append(events, "idle")
	})

	down, _ := pipelinetest.RunTest(t, pipeline.New(pair.User(), pair.Assistant()), pipelinetest.Options{
		FramesToSend: []frames.Frame{
			frames.NewClientConnectedFrame(), pipelinetest.NewSleepFrame(idleTimeout + 200*time.Millisecond),
		},
	})

	if len(events) != 1 {
		t.Errorf("events = %v, want one idle", events)
	}
	n := 0
	for _, f := range down {
		if _, ok := f.(*frames.UserTurnIdleFrame); ok {
			n++
		}
	}
	if n != 1 {
		t.Errorf("UserTurnIdleFrames downstream = %d, want 1", n)
	}
}
