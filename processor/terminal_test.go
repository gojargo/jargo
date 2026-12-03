package processor_test

import (
	"context"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/clock"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
)

// lateInterrupter takes a while over a text frame, long enough for the frame
// that ends the pipeline to be queued behind it, then pushes an interruption
// downstream ahead of the text frame.
type lateInterrupter struct {
	*processor.Base
}

func newLateInterrupter() *lateInterrupter {
	p := &lateInterrupter{}
	p.Base = processor.New("LateInterrupter", p)
	return p
}

func (p *lateInterrupter) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := p.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	if _, ok := f.(*frames.TextFrame); ok {
		if err := tasks.Sleep(ctx, 100*time.Millisecond); err != nil {
			return err
		}
		if err := p.PushFrame(ctx, frames.NewInterruptionFrame(), dir); err != nil {
			return err
		}
	}
	return p.PushFrame(ctx, f, dir)
}

// names lists the type names of the frames that reached s, in order.
func (s *sink) names() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, 0, len(s.got))
	for _, f := range s.got {
		out = append(out, strings.SplitN(f.Name(), "#", 2)[0])
	}
	return out
}

// terminalSurvives queues a text frame and then terminal behind it, and checks
// terminal comes out after the interruption the text frame raises.
func terminalSurvives(t *testing.T, terminal frames.Frame) {
	t.Helper()
	ctx := t.Context()
	p, s := newLateInterrupter(), newSink("Capture")
	linkChain(t, ctx, processor.Setup{Clock: clock.NewSystem()}, p, s)

	queue(t, ctx, p, frames.NewStartFrame())
	queue(t, ctx, p, frames.NewTextFrame("trigger"))
	queue(t, ctx, p, terminal)

	want := []string{"StartFrame", "InterruptionFrame", "TextFrame", strings.SplitN(terminal.Name(), "#", 2)[0]}
	if !waitFor(t, func() bool { return len(s.names()) >= len(want) }) {
		t.Fatalf("frames that came out = %v, want %v", s.names(), want)
	}
	got := s.names()
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("frames that came out = %v, want %v", got, want)
		}
	}
}

// An EndFrame queued while an interruption is on its way is not discarded by
// it: losing it would leave the pipeline waiting for an end that never comes.
func TestEndFrameSurvivesAnInterruption(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		terminalSurvives(t, frames.NewEndFrame())
	})
}

// A StopFrame queued while an interruption is on its way is not discarded by
// it either.
func TestStopFrameSurvivesAnInterruption(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		terminalSurvives(t, frames.NewStopFrame())
	})
}
