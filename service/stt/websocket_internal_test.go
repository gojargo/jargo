package stt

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

// The service holds the connection of a session that runs over a WebSocket, so
// a session replaced or closed never leaves its connection open.

// errCloseRefused is what a session that cannot close its connection returns.
//
//nolint:gochecknoglobals // sentinel error
var errCloseRefused = errors.New("close refused")

// wsPeer is a local WebSocket server that counts the connections still open.
type wsPeer struct {
	url  string
	mu   sync.Mutex
	open int
}

func newWSPeer(t *testing.T) *wsPeer {
	t.Helper()
	p := &wsPeer{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
				p.mu.Unlock()
				return
			}
		}
	}))
	t.Cleanup(srv.Close)
	p.url = "ws" + strings.TrimPrefix(srv.URL, "http")
	return p
}

// waitOpen waits until the peer has exactly n connections open, reporting
// whether it got there in time.
func (p *wsPeer) waitOpen(n int) bool {
	deadline := time.Now().Add(2 * time.Second)
	for {
		p.mu.Lock()
		open := p.open
		p.mu.Unlock()
		if open == n {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// wsStream is a session over a WebSocket whose Close leaves the connection
// open, as one whose final message fails before its close does.
type wsStream struct {
	conn *wsutil.Conn
}

func (*wsStream) Send([]byte) error { return nil }

func (*wsStream) Recv() ([]Result, error) { return nil, errSessionClosed }

func (*wsStream) Close() error { return errCloseRefused }

func (s *wsStream) Websocket() wsservice.Connection { return s.conn }

// wsConnector opens a wsStream on a fresh connection to the peer each time.
type wsConnector struct {
	url     string
	mu      sync.Mutex
	streams []*wsStream
}

func (c *wsConnector) Connect(ctx context.Context, _ int) (Stream, error) {
	conn, err := wsutil.Dial(ctx, c.url, nil, 0)
	if err != nil {
		return nil, err
	}
	st := &wsStream{conn: conn}
	c.mu.Lock()
	c.streams = append(c.streams, st)
	c.mu.Unlock()
	return st, nil
}

func TestASessionWhoseCloseLeavesItsConnectionOpenHasItAborted(t *testing.T) {
	peer := newWSPeer(t)
	svc := NewStream("FakeSTT", &wsConnector{url: peer.url}, 16000)
	if err := svc.ConnectWebsocket(t.Context()); err != nil {
		t.Fatalf("connect: %v", err)
	}
	if !peer.waitOpen(1) {
		t.Fatal("the session's connection did not open")
	}

	_ = svc.DisconnectWebsocket(t.Context())

	if !peer.waitOpen(0) {
		t.Fatal("the connection the session's close left open is still open")
	}
	if svc.ws.Websocket() != nil {
		t.Fatal("the service still holds the connection of a closed session")
	}
}

func TestReplacingASessionAbortsTheConnectionItLeftOpen(t *testing.T) {
	peer := newWSPeer(t)
	conn := &wsConnector{url: peer.url}
	svc := NewStream("FakeSTT", conn, 16000)
	if err := svc.ConnectWebsocket(t.Context()); err != nil {
		t.Fatalf("connect: %v", err)
	}

	if err := svc.ConnectWebsocket(t.Context()); err != nil {
		t.Fatalf("reconnect: %v", err)
	}

	if !peer.waitOpen(1) {
		t.Fatal("the replaced session's connection is still open")
	}
	conn.mu.Lock()
	first, second := conn.streams[0], conn.streams[1]
	conn.mu.Unlock()
	if !first.conn.Closed() || second.conn.Closed() {
		t.Fatalf("closed: first %v, second %v; want only the first closed",
			first.conn.Closed(), second.conn.Closed())
	}
	_ = second.conn.Close(websocket.StatusNormalClosure, "")
}
