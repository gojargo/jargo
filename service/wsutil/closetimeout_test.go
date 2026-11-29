package wsutil

import (
	"bytes"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// closeLogs collects what the default logger writes, at debug level, for the
// rest of the test.
type closeLogs struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *closeLogs) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *closeLogs) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

func captureLogs(t *testing.T) *closeLogs {
	t.Helper()
	logs := &closeLogs{}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return logs
}

const unacknowledgedClose = "peer did not acknowledge the websocket close"

// TestDialAppliesTheDefaultCloseTimeout checks a dialed connection bounds its
// close without the caller asking.
func TestDialAppliesTheDefaultCloseTimeout(t *testing.T) {
	conn, err := Dial(t.Context(), deafPeer(t), nil, 0)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer func() { _ = conn.CloseNow() }()
	if conn.closeTimeout != DefaultCloseTimeout {
		t.Errorf("close timeout = %s, want %s", conn.closeTimeout, DefaultCloseTimeout)
	}
}

// TestACloseThePeerNeverAcknowledgesIsLogged checks a close that runs out its
// bound leaves a trace, so the time a teardown spent waiting can be accounted
// for.
func TestACloseThePeerNeverAcknowledgesIsLogged(t *testing.T) {
	logs := captureLogs(t)
	conn, err := Dial(t.Context(), deafPeer(t), nil, 0)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	conn.SetCloseTimeout(50 * time.Millisecond)

	_ = conn.Close(websocket.StatusNormalClosure, "")

	if !strings.Contains(logs.String(), unacknowledgedClose) {
		t.Errorf("nothing logged for an unacknowledged close:\n%s", logs.String())
	}
}

// TestACleanCloseLogsNothing checks a close the peer answers is not reported.
func TestACleanCloseLogsNothing(t *testing.T) {
	logs := captureLogs(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = c.CloseNow() }()
		_, _, _ = c.Read(r.Context()) // answers the close
	}))
	t.Cleanup(srv.Close)
	conn, err := Dial(t.Context(), "ws"+strings.TrimPrefix(srv.URL, "http"), nil, 0)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	conn.SetCloseTimeout(5 * time.Second)

	_ = conn.Close(websocket.StatusNormalClosure, "")

	if strings.Contains(logs.String(), unacknowledgedClose) {
		t.Errorf("a clean close was reported as unacknowledged:\n%s", logs.String())
	}
}
