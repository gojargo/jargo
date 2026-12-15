package wsserver

import (
	"bytes"
	"errors"
	"io"
	"log/slog"
	"net"
	"strings"
	"testing"

	"github.com/coder/websocket"
)

// captureLogs records what is logged at level and above while the test runs.
func captureLogs(t *testing.T, level slog.Level) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: level})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return &buf
}

var errBoom = errors.New("boom")

// A close that fails is logged as an error, with the error's type and text,
// not returned.
func TestACloseErrorIsLoggedWithItsType(t *testing.T) {
	logs := captureLogs(t, slog.LevelError)
	logCloseError(errBoom)
	if got := logs.String(); !strings.Contains(got, "exception while closing the websocket") ||
		!strings.Contains(got, "*errors.errorString (boom)") {
		t.Errorf("logged %q, want the failed close with its type and text", got)
	}
}

// A close the peer had already ended is logged at debug level, not as an error.
func TestACloseAfterThePeerWentLogsDebugNotError(t *testing.T) {
	errorLogs := captureLogs(t, slog.LevelError)
	logCloseError(websocket.CloseError{Code: websocket.StatusAbnormalClosure})
	if got := errorLogs.String(); got != "" {
		t.Errorf("logged %q at error level, want nothing", got)
	}

	debugLogs := captureLogs(t, slog.LevelDebug)
	logCloseError(websocket.CloseError{Code: websocket.StatusAbnormalClosure})
	if got := debugLogs.String(); !strings.Contains(got, "peer already disconnected") ||
		!strings.Contains(got, "(code=1006)") {
		t.Errorf("logged %q, want the peer gone with the close code", got)
	}
}

// A close that went through logs nothing.
func TestACloseThatSucceedsLogsNothing(t *testing.T) {
	logs := captureLogs(t, slog.LevelDebug)
	logCloseError(nil)
	if got := logs.String(); got != "" {
		t.Errorf("logged %q, want nothing", got)
	}
}

// A read that ended with the connection is the peer leaving, not a failure to
// log; anything else is.
func TestOnlyAReadThatOutlivedTheConnectionIsLogged(t *testing.T) {
	ctx := t.Context()
	for _, tc := range []struct {
		err  error
		gone bool
	}{
		{websocket.CloseError{Code: websocket.StatusNormalClosure}, true},
		{websocket.CloseError{Code: websocket.StatusGoingAway}, true},
		{io.EOF, true},
		{net.ErrClosed, true},
		{&net.OpError{Op: "read", Err: errBoom}, true},
		{errBoom, false},
	} {
		if got := peerDisconnected(ctx, tc.err); got != tc.gone {
			t.Errorf("peerDisconnected(%v) = %t, want %t", tc.err, got, tc.gone)
		}
	}
}
