package processor_test

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/gojargo/jargo/clock"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
)

// startBase hands base its StartFrame, which is what starts it.
func startBase(t *testing.T, base *processor.Base) {
	t.Helper()
	if err := base.ProcessFrame(context.Background(), frames.NewStartFrame(), processor.Downstream); err != nil {
		t.Fatalf("start: %v", err)
	}
}

// startedBase is a processor set up and started, which is the state a service
// measures anything in. The reporting settings reach it through its setup,
// which is where a processor learns its configuration.
func startedBase(t *testing.T, reportOnlyInitial bool) *processor.Base {
	t.Helper()
	ctx := context.Background()
	e := newEcho()
	setup := processor.Setup{
		Clock:                 clock.NewSystem(),
		EnableMetrics:         true,
		ReportOnlyInitialTTFB: reportOnlyInitial,
	}
	if err := e.Setup(ctx, setup); err != nil {
		t.Fatalf("setup: %v", err)
	}
	t.Cleanup(func() { _ = e.Cleanup(ctx) })
	startBase(t, e.Base)
	return e.Base
}

// The setting is read back from the setup, and is off until there is one.
func TestReportOnlyInitialTTFB(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		if newEcho().ReportOnlyInitialTTFB() {
			t.Error("set before the processor was set up")
		}
		if !startedBase(t, true).ReportOnlyInitialTTFB() {
			t.Error("not set by a setup asking for it")
		}
		if startedBase(t, false).ReportOnlyInitialTTFB() {
			t.Error("set by a setup not asking for it")
		}
	})
}
