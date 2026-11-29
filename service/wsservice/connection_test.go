package wsservice_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/service/wsservice"
	"github.com/gojargo/jargo/service/wsutil"
)

// peer is a local WebSocket server that records which connections are still
// open, and the close code each one ended with.
type peer struct {
	srv *httptest.Server
	url string

	mu         sync.Mutex
	open       int
	closeCodes []websocket.StatusCode
}

func newPeer(t *testing.T) *peer {
	t.Helper()
	p := &peer{}
	p.srv = httptest.NewServer(http.HandlerFunc(p.handle))
	t.Cleanup(p.srv.Close)
	p.url = "ws" + strings.TrimPrefix(p.srv.URL, "http")
	return p
}

func (p *peer) handle(w http.ResponseWriter, r *http.Request) {
	c, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	p.mu.Lock()
	p.open++
	p.mu.Unlock()
	for {
		if _, _, err := c.Read(context.Background()); err != nil {
			p.mu.Lock()
			p.open--
			p.closeCodes = append(p.closeCodes, websocket.CloseStatus(err))
			p.mu.Unlock()
			return
		}
	}
}

// openCount is how many connections the peer still has open.
func (p *peer) openCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.open
}

// codes is the close code of every connection that has ended, -1 for one that
// ended without a closing handshake.
func (p *peer) codes() []websocket.StatusCode {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]websocket.StatusCode(nil), p.closeCodes...)
}

// waitOpen waits until the peer has exactly n connections open, reporting
// whether it got there in time.
func (p *peer) waitOpen(n int) bool {
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if p.openCount() == n {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return p.openCount() == n
}

func dial(t *testing.T, p *peer) *wsutil.Conn {
	t.Helper()
	conn, err := wsutil.Dial(t.Context(), p.url, nil, 0)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	return conn
}

func TestClearingAnOpenConnectionAbortsIt(t *testing.T) {
	p := newPeer(t)
	b := wsservice.New(nil, wsservice.Config{})
	b.SetWebsocket(dial(t, p))
	conn := b.Websocket()
	if !p.waitOpen(1) {
		t.Fatalf("peer has %d connections open, want 1", p.openCount())
	}

	b.SetWebsocket(nil)

	if !p.waitOpen(0) {
		t.Fatalf("peer still has %d connections open after the clear", p.openCount())
	}
	if !conn.Closed() {
		t.Fatal("the cleared connection still reads as open")
	}
	if b.Websocket() != nil {
		t.Fatal("the base still holds a connection after the clear")
	}
}

func TestClearingAClosedConnectionLeavesItsCloseAlone(t *testing.T) {
	p := newPeer(t)
	b := wsservice.New(nil, wsservice.Config{})
	b.SetWebsocket(dial(t, p))
	conn := b.Websocket()
	if err := conn.Close(websocket.StatusNormalClosure, ""); err != nil {
		t.Fatalf("close: %v", err)
	}

	b.SetWebsocket(nil)

	if !p.waitOpen(0) {
		t.Fatalf("peer still has %d connections open", p.openCount())
	}
	if got := p.codes(); len(got) != 1 || got[0] != websocket.StatusNormalClosure {
		t.Fatalf("peer saw close codes %v, want one normal closure", got)
	}
}

func TestReplacingAConnectionAbortsOnlyTheOldOne(t *testing.T) {
	p := newPeer(t)
	b := wsservice.New(nil, wsservice.Config{})
	old := dial(t, p)
	replacement := dial(t, p)
	b.SetWebsocket(old)
	if !p.waitOpen(2) {
		t.Fatalf("peer has %d connections open, want 2", p.openCount())
	}

	b.SetWebsocket(replacement)

	if !p.waitOpen(1) {
		t.Fatalf("peer has %d connections open after the replacement, want 1", p.openCount())
	}
	if !old.Closed() {
		t.Fatal("the replaced connection still reads as open")
	}
	if replacement.Closed() {
		t.Fatal("the replacement was closed too")
	}
	if b.Websocket() != replacement {
		t.Fatal("the base does not hold the replacement")
	}
	_ = replacement.Close(websocket.StatusNormalClosure, "")
}

// disconnectingService disconnects the way most services do, with a wait before
// the close.
type disconnectingService struct {
	*wsservice.Base
	disconnecting chan struct{}
}

func (s *disconnectingService) DisconnectWebsocket(ctx context.Context) error {
	defer s.SetWebsocket(nil)
	if s.Websocket() == nil {
		return nil
	}
	// Stands in for a final message to the provider that never goes out, so
	// the close after it is never reached.
	close(s.disconnecting)
	<-ctx.Done()
	return ctx.Err()
}

func TestACanceledDisconnectStillEndsTheConnection(t *testing.T) {
	p := newPeer(t)
	s := &disconnectingService{
		Base:          wsservice.New(nil, wsservice.Config{}),
		disconnecting: make(chan struct{}),
	}
	s.SetWebsocket(dial(t, p))
	if !p.waitOpen(1) {
		t.Fatalf("peer has %d connections open, want 1", p.openCount())
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- s.DisconnectWebsocket(ctx) }()
	<-s.disconnecting

	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("disconnect returned %v, want it canceled", err)
	}

	if s.Websocket() != nil {
		t.Fatal("the canceled disconnect left the connection held")
	}
	if !p.waitOpen(0) {
		t.Fatalf("peer still has %d connections open after the canceled disconnect", p.openCount())
	}
}

// fakeConnection is a Connection that is not a *wsutil.Conn, as a test double
// is.
type fakeConnection struct {
	mu     sync.Mutex
	closes int
}

func (*fakeConnection) Read(context.Context) (websocket.MessageType, []byte, error) {
	return 0, nil, context.Canceled
}

func (*fakeConnection) Write(context.Context, websocket.MessageType, []byte) error { return nil }

func (*fakeConnection) Ping(context.Context) error { return nil }

func (f *fakeConnection) Close(websocket.StatusCode, string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closes++
	return nil
}

// CloseNow would be the abort, were this a connection the base aborts.
func (f *fakeConnection) CloseNow() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closes++
	return nil
}

func (*fakeConnection) Closed() bool { return false }

func TestClearingSomethingOtherThanAConnectionDoesNothing(t *testing.T) {
	b := wsservice.New(nil, wsservice.Config{})
	fake := &fakeConnection{}
	b.SetWebsocket(fake)

	b.SetWebsocket(nil)

	fake.mu.Lock()
	defer fake.mu.Unlock()
	if fake.closes != 0 {
		t.Fatalf("the base closed the connection %d times, want it left alone", fake.closes)
	}
}

func TestTheConnectionReadsAsNilOnABaseNotBuiltWithNew(t *testing.T) {
	var b wsservice.Base

	if b.Websocket() != nil {
		t.Fatal("a zero base holds a connection")
	}
}

func TestATypedNilConnectionIsHeldAsNone(t *testing.T) {
	b := wsservice.New(nil, wsservice.Config{})
	var conn *wsutil.Conn

	b.SetWebsocket(conn)

	if b.Websocket() != nil {
		t.Fatal("a nil *wsutil.Conn is held as a connection")
	}
}
