package wsutil

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// burstPeer accepts a WebSocket, sends n messages at once and keeps the
// connection open until the test ends.
func burstPeer(t *testing.T, n int) string {
	t.Helper()
	done := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = c.CloseNow() }()
		go func() {
			for {
				if _, _, err := c.Read(r.Context()); err != nil {
					return
				}
			}
		}()
		for range n {
			if err := c.Write(r.Context(), websocket.MessageText, []byte("m")); err != nil {
				return
			}
		}
		<-done
	}))
	t.Cleanup(func() {
		close(done)
		srv.Close()
	})
	return "ws" + strings.TrimPrefix(srv.URL, "http")
}

// waitFor polls cond until it holds or a second passes.
func waitFor(cond func() bool) bool {
	for deadline := time.Now().Add(time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if cond() {
			return true
		}
	}
	return cond()
}

// The reader reads one message ahead of the reads at most: with messages
// waiting on the connection and nobody reading, it holds the next one and stops
// reading, rather than taking in whatever the peer sends.
func TestReaderReadsOneMessageAhead(t *testing.T) {
	conn, err := dial(t.Context(), burstPeer(t, 5), nil, 0, time.Hour, time.Hour)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.CloseNow() })

	if _, _, err := conn.Read(t.Context()); err != nil {
		t.Fatalf("read: %v", err)
	}
	if !waitFor(func() bool { return conn.reading.Load() == 0 }) {
		t.Fatal("the reader is still reading with a message nobody has taken")
	}
	select {
	case <-conn.reads.failed:
		t.Fatalf("the reader ended: %v", conn.reads.err)
	default:
	}
}

// Closing the connection ends the reader, also when it holds a message no read
// will take.
func TestCloseEndsTheReader(t *testing.T) {
	for name, closeConn := range map[string]func(*Conn){
		"Close":    func(c *Conn) { _ = c.Close(websocket.StatusNormalClosure, "") },
		"CloseNow": func(c *Conn) { _ = c.CloseNow() },
	} {
		t.Run(name, func(t *testing.T) {
			conn, err := dial(t.Context(), burstPeer(t, 3), nil, 0, time.Hour, time.Hour)
			if err != nil {
				t.Fatalf("dial: %v", err)
			}
			if _, _, err := conn.Read(t.Context()); err != nil {
				t.Fatalf("read: %v", err)
			}
			closeConn(conn)
			select {
			case <-conn.reads.done:
			case <-time.After(2 * time.Second):
				t.Fatal("the reader is still running after the connection closed")
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			if _, _, err := conn.Read(ctx); err == nil || ctx.Err() != nil {
				t.Errorf("read after close = %v, want the closed connection reported", err)
			}
		})
	}
}

// A connection reports itself closed once it was closed, or once reading it
// failed, and open while a read is merely given up on.
func TestClosedFollowsTheConnection(t *testing.T) {
	conn, err := dial(t.Context(), burstPeer(t, 0), nil, 0, time.Hour, time.Hour)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	if conn.Closed() {
		t.Fatal("a connection just dialed reports itself closed")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if _, _, err := conn.Read(ctx); err == nil {
		t.Fatal("read got a message from a peer that sent none")
	}
	if conn.Closed() {
		t.Error("a read given up on closed the connection")
	}
	_ = conn.Close(websocket.StatusNormalClosure, "")
	if !conn.Closed() {
		t.Error("a closed connection reports itself open")
	}
}

// A connection the peer closes reports itself closed once the close is read.
func TestClosedSeesThePeerClose(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		_ = c.Close(websocket.StatusGoingAway, "")
	}))
	t.Cleanup(srv.Close)
	conn, err := dial(t.Context(), "ws"+strings.TrimPrefix(srv.URL, "http"), nil, 0, time.Hour, time.Hour)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.CloseNow() })
	if _, _, err := conn.Read(t.Context()); websocket.CloseStatus(err) != websocket.StatusGoingAway {
		t.Fatalf("read = %v, want the peer's close", err)
	}
	if !conn.Closed() {
		t.Error("a connection the peer closed reports itself open")
	}
}
