package wsutil_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/service/wsutil"
)

// wsURL turns an httptest server URL into a WebSocket one.
func wsURL(srv *httptest.Server) string {
	return "ws" + strings.TrimPrefix(srv.URL, "http")
}

// echoServer accepts a WebSocket and echoes each message back, recording the
// headers of the handshake request.
func echoServer(t *testing.T, got *http.Header) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got != nil {
			*got = r.Header.Clone()
		}
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{OriginPatterns: []string{"*"}})
		if err != nil {
			return
		}
		defer func() { _ = c.CloseNow() }()
		for {
			typ, data, err := c.Read(r.Context())
			if err != nil {
				return
			}
			if err := c.Write(r.Context(), typ, data); err != nil {
				return
			}
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

// TestDialSendsHeaders checks the vendor headers a provider supplies (in
// practice its API key) reach the handshake.
func TestDialSendsHeaders(t *testing.T) {
	var seen http.Header
	srv := echoServer(t, &seen)

	h := http.Header{}
	h.Set("Authorization", "Token secret")
	conn, err := wsutil.Dial(t.Context(), wsURL(srv), h, 0)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer func() { _ = conn.CloseNow() }()

	if got := seen.Get("Authorization"); got != "Token secret" {
		t.Errorf("Authorization = %q, want the supplied header", got)
	}
}

// TestDialRoundTrip checks the returned connection is usable.
func TestDialRoundTrip(t *testing.T) {
	srv := echoServer(t, nil)

	conn, err := wsutil.Dial(t.Context(), wsURL(srv), nil, wsutil.DefaultReadLimit)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer func() { _ = conn.CloseNow() }()

	if err := conn.Write(t.Context(), websocket.MessageText, []byte("ping")); err != nil {
		t.Fatalf("write: %v", err)
	}
	_, data, err := conn.Read(t.Context())
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if string(data) != "ping" {
		t.Errorf("echo = %q, want %q", data, "ping")
	}
}

// TestDialAppliesReadLimit checks a positive limit is enforced, so a vendor
// cannot exhaust memory with an oversized message.
func TestDialAppliesReadLimit(t *testing.T) {
	srv := echoServer(t, nil)

	conn, err := wsutil.Dial(t.Context(), wsURL(srv), nil, 16)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer func() { _ = conn.CloseNow() }()

	if err := conn.Write(t.Context(), websocket.MessageText, make([]byte, 64)); err != nil {
		t.Fatalf("write: %v", err)
	}
	if _, _, err := conn.Read(t.Context()); err == nil {
		t.Error("reading a message past the limit should fail")
	}
}

// TestDialZeroReadLimitLeavesDefault checks a non-positive limit is not applied,
// leaving the library default in place rather than pinning it to zero.
func TestDialZeroReadLimitLeavesDefault(t *testing.T) {
	srv := echoServer(t, nil)

	conn, err := wsutil.Dial(t.Context(), wsURL(srv), nil, 0)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer func() { _ = conn.CloseNow() }()

	if err := conn.Write(t.Context(), websocket.MessageText, make([]byte, 4096)); err != nil {
		t.Fatalf("write: %v", err)
	}
	if _, _, err := conn.Read(t.Context()); err != nil {
		t.Errorf("read: %v; a zero limit should not restrict message size", err)
	}
}

// TestDialFailure checks a failed handshake reports the error and no connection,
// rather than a half-open one.
func TestDialFailure(t *testing.T) {
	// A plain HTTP handler never upgrades, so the handshake fails.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	}))
	defer srv.Close()

	conn, err := wsutil.Dial(t.Context(), wsURL(srv), nil, 0)
	if err == nil {
		_ = conn.CloseNow()
		t.Fatal("Dial succeeded against a non-WebSocket endpoint, want an error")
	}
	if conn != nil {
		t.Error("Dial returned a connection alongside an error")
	}
}

// deafServer accepts a WebSocket and then reads nothing, so a close frame is
// never answered: the closing handshake can only end by giving up on it.
func deafServer(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{OriginPatterns: []string{"*"}})
		if err != nil {
			return
		}
		defer func() { _ = c.CloseNow() }()
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)
	return srv
}

// A peer that never answers the closing handshake does not hold the caller for
// the library's own deadline: a teardown runs while the pipeline is ending, so
// the wait has to be bounded.
func TestCloseGivesUpOnAnUnresponsivePeer(t *testing.T) {
	srv := deafServer(t)

	conn, err := wsutil.Dial(t.Context(), wsURL(srv), nil, 0)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	conn.SetCloseTimeout(200 * time.Millisecond)

	start := time.Now()
	if err := conn.Close(websocket.StatusNormalClosure, ""); err != nil {
		t.Errorf("Close: %v", err)
	}
	elapsed := time.Since(start)

	if elapsed < 200*time.Millisecond {
		t.Errorf("Close returned after %v, before waiting for the peer at all", elapsed)
	}
	if elapsed > 2*time.Second {
		t.Errorf("Close took %v, so it waited out the library's own deadline rather than the configured one", elapsed)
	}
}

// A peer that answers is not made to wait: the bound only applies when the
// handshake does not complete.
func TestCloseReturnsAsSoonAsThePeerAnswers(t *testing.T) {
	srv := echoServer(t, nil)

	conn, err := wsutil.Dial(t.Context(), wsURL(srv), nil, 0)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	conn.SetCloseTimeout(5 * time.Second)

	start := time.Now()
	if err := conn.Close(websocket.StatusNormalClosure, ""); err != nil {
		t.Errorf("Close: %v", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("Close took %v against a peer that answers", elapsed)
	}
}

// Closing a connection that is already closed succeeds, as closing one twice
// does: there is nothing left to fail.
func TestCloseOfAClosedConnectionSucceeds(t *testing.T) {
	srv := echoServer(t, nil)

	conn, err := wsutil.Dial(t.Context(), wsURL(srv), nil, 0)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	if err := conn.CloseNow(); err != nil {
		t.Fatalf("CloseNow: %v", err)
	}
	if err := conn.Close(websocket.StatusNormalClosure, ""); err != nil {
		t.Errorf("Close after CloseNow: %v, want nil", err)
	}
}

// SetCloseTimeout ignores a negative value, so a caller cannot turn the bound
// into nonsense by mistake.
func TestSetCloseTimeoutIgnoresANegativeValue(t *testing.T) {
	srv := deafServer(t)

	conn, err := wsutil.Dial(t.Context(), wsURL(srv), nil, 0)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	const timeout = 150 * time.Millisecond
	conn.SetCloseTimeout(timeout)
	conn.SetCloseTimeout(-time.Second) // ignored: the timeout above still stands

	start := time.Now()
	_ = conn.Close(websocket.StatusNormalClosure, "")
	if elapsed := time.Since(start); elapsed < timeout {
		t.Errorf("Close returned after %v, so a negative timeout replaced the one set", elapsed)
	}
}

// A zero close timeout sends the close and does not wait for a peer that never
// acknowledges it.
func TestZeroCloseTimeoutDoesNotWait(t *testing.T) {
	srv := deafServer(t)

	conn, err := wsutil.Dial(t.Context(), wsURL(srv), nil, 0)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	conn.SetCloseTimeout(0)

	start := time.Now()
	_ = conn.Close(websocket.StatusNormalClosure, "")
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Errorf("Close took %v with a zero timeout, want no wait", elapsed)
	}
}

// A handshake the server refused comes back naming the status, so a caller can
// tell a request that will keep being refused from a failure that may not
// repeat.
func TestDialReportsTheRefusedStatus(t *testing.T) {
	cases := map[int]bool{
		http.StatusUnauthorized:       true,  // a rejected key: refused again next time
		http.StatusForbidden:          true,  // likewise
		http.StatusServiceUnavailable: false, // may well work on the next dial
		http.StatusBadGateway:         false,
	}
	for status, wantPermanent := range cases {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(status)
		}))

		_, err := wsutil.Dial(t.Context(), wsURL(srv), nil, 0)
		srv.Close()
		if err == nil {
			t.Fatalf("status %d: Dial succeeded against a server that refused it", status)
		}

		var he *wsutil.HandshakeError
		if !errors.As(err, &he) {
			t.Errorf("status %d: error %v does not carry the refused status", status, err)
			continue
		}
		if he.StatusCode != status {
			t.Errorf("reported status %d, want %d", he.StatusCode, status)
		}
		if got := wsutil.Permanent(err); got != wantPermanent {
			t.Errorf("status %d: Permanent = %v, want %v", status, got, wantPermanent)
		}
	}
}

// A refused handshake carries the response's header and the start of its body,
// where a provider says why it refused.
func TestDialReportsWhyTheHandshakeWasRefused(t *testing.T) {
	reason := `{"error": {"code": "invalid_parameter", "message": "Voice not found"}}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", "1")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = io.WriteString(w, reason+strings.Repeat(" ", 2048))
	}))
	defer srv.Close()

	_, err := wsutil.Dial(t.Context(), wsURL(srv), nil, 0)
	var he *wsutil.HandshakeError
	if !errors.As(err, &he) {
		t.Fatalf("error %v does not carry the refusal", err)
	}
	if he.Header.Get("Retry-After") != "1" {
		t.Errorf("header = %v, want the Retry-After the server sent", he.Header)
	}
	if !strings.HasPrefix(string(he.Body), reason) || len(he.Body) != 1024 {
		t.Errorf("body = %q (%d bytes), want the first kilobyte of the reason", he.Body, len(he.Body))
	}
}

// A failure with no handshake behind it, an address nothing is listening on, is
// left as it is: there is no status to read and it may not repeat.
func TestDialFailureWithoutAHandshakeIsNotPermanent(t *testing.T) {
	_, err := wsutil.Dial(t.Context(), "ws://127.0.0.1:1", nil, 0)
	if err == nil {
		t.Fatal("Dial succeeded against a closed port")
	}
	if wsutil.Permanent(err) {
		t.Errorf("a dial that never reached a server is treated as permanent: %v", err)
	}
}

// A failed dial names the host it tried and why, but not the query, where a
// provider may carry its credential.
func TestDialFailureLeavesTheQueryOut(t *testing.T) {
	_, err := wsutil.Dial(t.Context(), "ws://127.0.0.1:1/v1?api_key=sk-secret&version=v1", nil, 0)
	if err == nil {
		t.Fatal("dial to a closed port succeeded")
	}
	msg := err.Error()
	if strings.Contains(msg, "sk-secret") || strings.Contains(msg, "api_key") {
		t.Fatalf("error carries the query: %s", msg)
	}
	if !strings.Contains(msg, "127.0.0.1:1") {
		t.Fatalf("error does not name the host: %s", msg)
	}
	if _, ok := errors.AsType[*url.Error](err); !ok {
		t.Fatalf("error %T is no longer a *url.Error", err)
	}
}

// silentServer accepts connections and never answers their handshake.
func silentServer(t *testing.T) string {
	t.Helper()
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	t.Cleanup(func() { close(release); srv.Close() })
	return wsURL(srv)
}

// A server that takes the connection and never answers fails the dial once the
// open timeout runs out, which is not the caller giving up.
func TestDialGivesUpAtTheOpenTimeout(t *testing.T) {
	t.Parallel()
	ctx := wsutil.WithOpenTimeout(t.Context(), 50*time.Millisecond)
	_, err := wsutil.Dial(ctx, silentServer(t), nil, 0)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want the open timeout", err)
	}
	if ctx.Err() != nil {
		t.Errorf("the caller's context ended: %v", ctx.Err())
	}
}

// The open timeout bounds the handshake alone: the connection outlives it.
func TestTheConnectionOutlivesTheOpenTimeout(t *testing.T) {
	t.Parallel()
	const timeout = 200 * time.Millisecond
	conn, err := wsutil.Dial(wsutil.WithOpenTimeout(t.Context(), timeout), wsURL(echoServer(t, nil)), nil, 0)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.CloseNow() }()
	time.Sleep(timeout + 50*time.Millisecond)
	if err := conn.Write(t.Context(), websocket.MessageText, []byte("hi")); err != nil {
		t.Fatalf("write: %v", err)
	}
	if _, data, err := conn.Read(t.Context()); err != nil || string(data) != "hi" {
		t.Errorf("read = %q, %v, want the echo", data, err)
	}
}

// Redacting the URL keeps the cause, so a caller can still tell a dial that
// was canceled from one that failed.
func TestDialFailureKeepsItsCause(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := wsutil.Dial(ctx, "ws://127.0.0.1:1/v1?key=sk-secret", nil, 0)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want it to wrap context.Canceled", err)
	}
	if strings.Contains(err.Error(), "sk-secret") {
		t.Fatalf("error carries the query: %v", err)
	}
}

// TestDialSubprotocolsReportsTheSelectedOne checks the subprotocols offered
// reach the handshake and the one the server selected is the connection's.
func TestDialSubprotocolsReportsTheSelectedOne(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"v1.json"}})
		if err != nil {
			return
		}
		defer func() { _ = c.CloseNow() }()
		_, _, _ = c.Read(r.Context())
	}))
	t.Cleanup(srv.Close)

	conn, err := wsutil.DialSubprotocols(t.Context(), wsURL(srv), nil, 0, []string{"v1.binary", "v1.json"})
	if err != nil {
		t.Fatalf("DialSubprotocols: %v", err)
	}
	defer func() { _ = conn.CloseNow() }()
	if got := conn.Subprotocol(); got != "v1.json" {
		t.Errorf("Subprotocol() = %q, want the one the server selected", got)
	}
}
