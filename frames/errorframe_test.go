package frames_test

import (
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/gojargo/jargo/frames"
)

// warnings returns the warnings logged while fn runs.
func warnings(fn func()) []string {
	var seen []string
	prev := slog.Default()
	slog.SetDefault(slog.New(recordingHandler{func(r slog.Record) {
		if r.Level >= slog.LevelWarn {
			seen = append(seen, r.Message)
		}
	}}))
	defer slog.SetDefault(prev)
	fn()
	return seen
}

type recordingHandler struct{ record func(slog.Record) }

func (recordingHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h recordingHandler) Handle(_ context.Context, r slog.Record) error {
	h.record(r)
	return nil
}

func (h recordingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h recordingHandler) WithGroup(string) slog.Handler { return h }

// TestFatalErrorFrameWarnsAboutItselfOnly checks building a FatalErrorFrame
// reports its deprecation once.
func TestFatalErrorFrameWarnsAboutItselfOnly(t *testing.T) {
	got := warnings(func() { frames.NewFatalErrorFrame("service failed") })
	if len(got) != 1 || !strings.Contains(got[0], "FatalErrorFrame is deprecated") {
		t.Errorf("warnings = %q, want one FatalErrorFrame deprecation", got)
	}
}

// TestErrorFrameStaysQuietWithoutFatal checks a plain error frame reports no
// deprecation.
func TestErrorFrameStaysQuietWithoutFatal(t *testing.T) {
	if got := warnings(func() { frames.NewErrorFrame("service failed") }); len(got) != 0 {
		t.Errorf("warnings = %q, want none", got)
	}
}
