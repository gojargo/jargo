package llm_test

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline/pipelinetest"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/service/wsservice"
)

// fakeConn is a connection that hands out scripted messages and records what
// is written to it. Once failed, every read and write fails.
type fakeConn struct {
	mu       sync.Mutex
	incoming [][]byte
	written  []string
	failed   bool
}

func (c *fakeConn) Read(context.Context) (websocket.MessageType, []byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failed || len(c.incoming) == 0 {
		return 0, nil, net.ErrClosed
	}
	m := c.incoming[0]
	c.incoming = c.incoming[1:]
	return websocket.MessageText, m, nil
}

func (c *fakeConn) Write(_ context.Context, _ websocket.MessageType, p []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failed {
		return net.ErrClosed
	}
	c.written = append(c.written, string(p))
	return nil
}

func (*fakeConn) Ping(context.Context) error { return nil }

func (c *fakeConn) Close(websocket.StatusCode, string) error {
	c.fail()
	return nil
}

func (c *fakeConn) Closed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.failed
}

func (c *fakeConn) fail() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.failed = true
}

func (c *fakeConn) sent() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.written...)
}

// wsLLM is a websocket LLM service over fake connections, logging every
// connect and disconnect.
type wsLLM struct {
	*llm.Base
	ws *llm.Websocket

	mu  sync.Mutex
	log []string
	// conns is every connection opened, in order.
	conns []*fakeConn
}

func newWSLLM() *wsLLM {
	s := &wsLLM{}
	s.Base = llm.New("FakeWebsocketLLM", s)
	s.ws = llm.NewWebsocket(s.Base, s, wsservice.Config{})
	return s
}

func (s *wsLLM) record(entry string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.log = append(s.log, entry)
}

func (s *wsLLM) entries() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.log...)
}

func (s *wsLLM) opened() []*fakeConn {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*fakeConn(nil), s.conns...)
}

func (*wsLLM) Generate(context.Context, *frames.LLMContext, llm.Emit) error { return nil }

func (s *wsLLM) ConnectWebsocket(context.Context) error {
	s.record("connect")
	if s.ws.Websocket() != nil {
		return nil
	}
	conn := &fakeConn{}
	s.mu.Lock()
	s.conns = append(s.conns, conn)
	s.mu.Unlock()
	s.ws.SetWebsocket(conn)
	return nil
}

func (s *wsLLM) DisconnectWebsocket(context.Context) error {
	s.record("disconnect")
	if conn := s.ws.Websocket(); conn != nil {
		_ = conn.Close(websocket.StatusNormalClosure, "")
	}
	s.ws.SetWebsocket(nil)
	return nil
}

func (s *wsLLM) Connected() bool {
	conn := s.ws.Websocket()
	return conn != nil && !conn.Closed()
}

// leavesService logs the frames of type T the websocket service pushes on.
type leavesService[T frames.Frame] struct{ svc *wsLLM }

func (o leavesService[T]) OnPushFrame(data processor.FramePushed) {
	if _, ok := data.Frame.(T); !ok || data.Source == nil {
		return
	}
	if strings.HasPrefix(data.Source.Name(), "FakeWebsocketLLM") {
		o.svc.record("pushed " + data.Frame.Name())
	}
}

// TestWebsocketLLMConnectsAtSetupAndDisconnectsOnEnd checks the base opens the
// connection when the service is set up, and closes it while the service
// stops, before the EndFrame goes on.
func TestWebsocketLLMConnectsAtSetupAndDisconnectsOnEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := newWSLLM()
		pipelinetest.RunTest(t, svc, pipelinetest.Options{
			Observers: []processor.Observer{leavesService[*frames.EndFrame]{svc}},
		})

		got := svc.entries()
		if len(got) != 3 || got[0] != "connect" || got[1] != "disconnect" ||
			!strings.HasPrefix(got[2], "pushed EndFrame") {
			t.Errorf("log = %q, want connect, disconnect, then the EndFrame pushed on", got)
		}
	})
}

// TestWebsocketLLMDisconnectsOnCancel checks a canceled pipeline closes the
// connection before the CancelFrame goes on.
func TestWebsocketLLMDisconnectsOnCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := newWSLLM()
		pipelinetest.RunTest(t, svc, pipelinetest.Options{
			FramesToSend: []frames.Frame{frames.NewCancelFrame()},
			SendEndFrame: new(false),
			Observers:    []processor.Observer{leavesService[*frames.CancelFrame]{svc}},
		})

		got := svc.entries()
		if len(got) != 3 || got[0] != "connect" || got[1] != "disconnect" ||
			!strings.HasPrefix(got[2], "pushed CancelFrame") {
			t.Errorf("log = %q, want connect, disconnect, then the CancelFrame pushed on", got)
		}
	})
}

// TestWebsocketLLMSendEncodesJSON checks a message goes out encoded as JSON.
func TestWebsocketLLMSendEncodesJSON(t *testing.T) {
	ctx := context.Background()
	svc := newWSLLM()
	svc.ws.Connect(ctx)

	if err := svc.ws.Send(ctx, map[string]string{"type": "response.create"}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if got := svc.opened()[0].sent(); len(got) != 1 || got[0] != `{"type":"response.create"}` {
		t.Errorf("sent = %q, want the message as JSON", got)
	}
}

// TestWebsocketLLMSendRestoresALostConnection checks a send that finds the
// connection gone restores it and says the inference has to start over.
func TestWebsocketLLMSendRestoresALostConnection(t *testing.T) {
	ctx := context.Background()
	svc := newWSLLM()
	svc.ws.Connect(ctx)
	svc.opened()[0].fail()

	err := svc.ws.Send(ctx, map[string]string{"type": "response.create"})
	if !errors.Is(err, llm.ErrWebsocketReconnected) {
		t.Fatalf("Send = %v, want ErrWebsocketReconnected", err)
	}
	if n := len(svc.opened()); n != 2 || !svc.Connected() {
		t.Errorf("connections opened = %d, connected = %v, want a second live one", n, svc.Connected())
	}
}

// TestWebsocketLLMSendWhileDisconnectingSendsNothing checks nothing is sent,
// and nothing reconnected, once the service is disconnecting.
func TestWebsocketLLMSendWhileDisconnectingSendsNothing(t *testing.T) {
	ctx := context.Background()
	svc := newWSLLM()
	svc.ws.Connect(ctx)
	svc.ws.Disconnect(ctx)

	if err := svc.ws.Send(ctx, map[string]string{"type": "response.create"}); err != nil {
		t.Fatalf("Send = %v, want nil", err)
	}
	if n := len(svc.opened()); n != 1 {
		t.Errorf("connections opened = %d, want no reconnect", n)
	}
}

// TestWebsocketLLMRecvDecodesJSON checks a message read is decoded into the
// value given.
func TestWebsocketLLMRecvDecodesJSON(t *testing.T) {
	ctx := context.Background()
	svc := newWSLLM()
	svc.ws.Connect(ctx)
	svc.opened()[0].incoming = [][]byte{[]byte(`{"type":"response.completed"}`)}

	var ev struct{ Type string }
	if err := svc.ws.Recv(ctx, &ev); err != nil {
		t.Fatalf("Recv: %v", err)
	}
	if ev.Type != "response.completed" {
		t.Errorf("type = %q, want response.completed", ev.Type)
	}
}

// TestWebsocketLLMRecvRestoresALostConnection checks a read that finds the
// connection gone restores it and says the inference has to start over.
func TestWebsocketLLMRecvRestoresALostConnection(t *testing.T) {
	ctx := context.Background()
	svc := newWSLLM()
	svc.ws.Connect(ctx)
	svc.opened()[0].fail()

	var ev map[string]any
	if err := svc.ws.Recv(ctx, &ev); !errors.Is(err, llm.ErrWebsocketReconnected) {
		t.Fatalf("Recv = %v, want ErrWebsocketReconnected", err)
	}
	if n := len(svc.opened()); n != 2 || !svc.Connected() {
		t.Errorf("connections opened = %d, connected = %v, want a second live one", n, svc.Connected())
	}
}

// TestWebsocketLLMRecvWhileDisconnectingReturnsTheError checks a read failing
// during a deliberate disconnect reports the failure and restores nothing.
func TestWebsocketLLMRecvWhileDisconnectingReturnsTheError(t *testing.T) {
	ctx := context.Background()
	svc := newWSLLM()
	svc.ws.Connect(ctx)
	conn := svc.opened()[0]
	svc.ws.Disconnect(ctx)
	// The service still holds a connection that has failed.
	svc.ws.SetWebsocket(conn)

	var ev map[string]any
	err := svc.ws.Recv(ctx, &ev)
	if err == nil || errors.Is(err, llm.ErrWebsocketReconnected) {
		t.Fatalf("Recv = %v, want the read's error", err)
	}
	if n := len(svc.opened()); n != 1 {
		t.Errorf("connections opened = %d, want no reconnect", n)
	}
}

// TestWebsocketLLMRecvWithoutAConnection checks a read with no connection is
// a connection error.
func TestWebsocketLLMRecvWithoutAConnection(t *testing.T) {
	svc := newWSLLM()
	var ev map[string]any
	if err := svc.ws.Recv(context.Background(), &ev); !errors.Is(err, llm.ErrWebsocketNotConnected) {
		t.Fatalf("Recv = %v, want ErrWebsocketNotConnected", err)
	}
}
