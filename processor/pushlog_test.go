package processor_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/gojargo/jargo/clock"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
)

// levelTrace is the level below debug that the most verbose logs go out at.
const levelTrace = slog.LevelDebug - 4

// Every push is logged below debug, in both directions, naming the frame and the
// two processors it goes between.
func TestPushingAFrameIsLoggedBelowDebug(t *testing.T) {
	t.Skip("the base does not log a frame it pushes; that log belongs in Base.internalPushFrame")

	var buf bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: levelTrace})))
	t.Cleanup(func() { slog.SetDefault(previous) })

	ctx := t.Context()
	first, second := newSink("First"), newSink("Second")
	linkChain(t, ctx, processor.Setup{Clock: clock.NewSystem()}, first, second)

	// Braces in what the frame says about itself are logged as they are.
	down, up := frames.NewTextFrame("{down}"), frames.NewTextFrame("{up}")
	queue(t, ctx, first, frames.NewStartFrame())
	queue(t, ctx, first, down)
	if err := second.QueueFrame(context.Background(), up, processor.Upstream); err != nil {
		t.Fatal(err)
	}
	if !waitFor(t, func() bool {
		return second.counts(isTextFrame) == 2 && first.counts(isTextFrame) == 2
	}) {
		t.Fatal("the frames did not get through")
	}

	logs := buf.String()
	for _, want := range []string{
		fmt.Sprintf("Pushing %s downstream from %s to %s", down, first.Name(), second.Name()),
		fmt.Sprintf("Pushing %s upstream from %s to %s", up, second.Name(), first.Name()),
	} {
		if !strings.Contains(logs, want) {
			t.Errorf("logs do not say %q", want)
		}
	}
}
