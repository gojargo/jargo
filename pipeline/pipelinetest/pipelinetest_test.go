package pipelinetest_test

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline/pipelinetest"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
)

// slowSetup takes longer to set up than the test waits for the pipeline to
// start.
type slowSetup struct {
	*processor.Base
	returned atomic.Bool
}

func newSlowSetup() *slowSetup {
	p := &slowSetup{}
	p.Base = processor.New("SlowSetup", p)
	return p
}

func (p *slowSetup) Setup(ctx context.Context, s processor.Setup) error {
	defer p.returned.Store(true)
	if err := p.Base.Setup(ctx, s); err != nil {
		return err
	}
	return tasks.Sleep(ctx, 10*time.Second)
}

func (p *slowSetup) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := p.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	return p.PushFrame(ctx, f, dir)
}

// failures is a testing.TB that records a failure instead of ending the test.
type failures struct {
	testing.TB
	failed atomic.Bool
	msg    atomic.Value
}

func (f *failures) Helper() {}

func (f *failures) Fatal(args ...any) {
	f.failed.Store(true)
	f.msg.Store(fmt.Sprint(args...))
}

func (f *failures) Fatalf(format string, args ...any) { f.Fatal(fmt.Sprintf(format, args...)) }

func (f *failures) Logf(string, ...any) {}

func TestAPipelineThatDoesNotStartInTimeLeavesNothingRunning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newSlowSetup()
		tb := &failures{TB: t}
		start := time.Now()
		pipelinetest.RunTest(tb, p, pipelinetest.Options{
			FramesToSend: []frames.Frame{frames.NewTextFrame("hi")},
			StartTimeout: 100 * time.Millisecond,
		})

		if !tb.failed.Load() {
			t.Fatal("RunTest did not fail a pipeline that never started")
		}
		if msg, _ := tb.msg.Load().(string); !strings.Contains(msg, "did not start") {
			t.Errorf("failure = %q, want it to say the pipeline did not start", msg)
		}
		synctest.Wait()
		if !p.returned.Load() {
			t.Error("the slow setup was left running after RunTest returned")
		}
		if elapsed := time.Since(start); elapsed >= 10*time.Second {
			t.Errorf("RunTest took %v, want it to stop the run, not wait out the setup", elapsed)
		}
	})
}
