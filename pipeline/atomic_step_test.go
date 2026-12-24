package pipeline_test

import (
	"context"
	"testing"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
)

// twoStep handles a text frame in two steps with time passing between them,
// and starts a timeout that is due in the middle. Its state is deliberately
// unguarded: only one task of the session runs at a time.
type twoStep struct {
	*processor.Base
	// halfway is set between the two steps of handling a frame.
	halfway bool
	// sawHalfway is what the timeout found when it fired.
	sawHalfway bool
	fired      chan struct{}
}

func newTwoStep() *twoStep {
	p := &twoStep{fired: make(chan struct{})}
	p.Base = processor.New("TwoStep", p)
	return p
}

func (p *twoStep) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := p.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	if _, ok := f.(*frames.TextFrame); ok {
		p.CreateTask(context.WithoutCancel(ctx), "timeout", func(ctx context.Context) {
			if tasks.Sleep(ctx, 5*time.Millisecond) != nil {
				return
			}
			p.sawHalfway = p.halfway
			close(p.fired)
		})
		p.halfway = true
		// Computed, not waited for, so the frame is still being handled when
		// the timeout comes due.
		for start := time.Now(); time.Since(start) < 40*time.Millisecond; { //nolint:revive // busy on purpose, see above
		}
		p.halfway = false
	}
	return p.PushFrame(ctx, f, dir)
}

// A timeout that comes due while a frame is being handled fires once the
// handling is over, never in the middle of it. Handling a frame and acting on
// a timeout are each one step of the session.
func TestATimeoutNeverFiresInTheMiddleOfAFrame(t *testing.T) {
	p := newTwoStep()
	task := pipeline.NewWorker(pipeline.New(p), pipeline.WorkerConfig{
		Params: pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
	})
	done := runTask(t, task)

	task.QueueFrame(frames.NewTextFrame("hello"))
	select {
	case <-p.fired:
	case <-time.After(5 * time.Second):
		t.Fatal("the timeout never fired")
	}
	task.QueueFrame(frames.NewEndFrame())
	waitDoneWithin(t, done, 5*time.Second)

	if p.sawHalfway {
		t.Fatal("the timeout fired between the two steps of handling a frame")
	}
}
