package runner

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	"github.com/gojargo/jargo/processor"
)

// TestLogHandlerPaintsTheLinesThatAskForIt checks a record naming a color is
// written in it on a terminal, without the attribute, and the others as they
// stand.
func TestLogHandlerPaintsTheLinesThatAskForIt(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(newLogHandler(&buf, nil, true)).With("session", "s1")

	log.Info("> Frame: TextFrame#0", processor.LogColorKey, "red")
	log.Info("plain")

	lines := strings.Split(strings.TrimSuffix(buf.String(), "\n"), "\n")
	if len(lines) != 2 {
		t.Fatalf("wrote %q, want two lines", buf.String())
	}
	if !strings.HasPrefix(lines[0], "\x1b[31m") || !strings.HasSuffix(lines[0], "\x1b[0m") {
		t.Errorf("colored line = %q, want it wrapped in red", lines[0])
	}
	if strings.Contains(lines[0], processor.LogColorKey+"=") {
		t.Errorf("colored line = %q, want the color attribute left out", lines[0])
	}
	if !strings.Contains(lines[0], "session=s1") {
		t.Errorf("colored line = %q, want the logger's attributes kept", lines[0])
	}
	if strings.Contains(lines[1], "\x1b[") {
		t.Errorf("plain line = %q, want no escape codes", lines[1])
	}
}

// TestLogHandlerDropsTheColorOffATerminal checks the color is neither painted
// nor printed where escape codes would only be noise.
func TestLogHandlerDropsTheColorOffATerminal(t *testing.T) {
	var buf bytes.Buffer
	slog.New(newLogHandler(&buf, nil, false)).Info("> Frame: TextFrame#0", processor.LogColorKey, "red")

	if got := buf.String(); strings.Contains(got, "\x1b[") || strings.Contains(got, processor.LogColorKey+"=") {
		t.Errorf("wrote %q, want the plain line", got)
	}
}
