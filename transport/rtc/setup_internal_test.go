package rtc

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/transport"
)

// The transport connects to the client as the pipeline sets it up: a peer
// that is already connected is reported then, before any StartFrame, and once
// only although the input and the output both connect.
func TestAPeerAlreadyConnectedIsReportedAtSetup(t *testing.T) {
	conn, err := NewConnection(WithICEServers())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	conn.mu.Lock()
	conn.lastReceived = time.Now().Add(time.Hour) // the client keeps pinging
	conn.mu.Unlock()

	tr := NewTransport(conn, videoParams())
	var connected atomic.Int32
	reported := make(chan struct{}, 2)
	event.On(tr.Events(), transport.EventClientConnected, func(context.Context, *Connection) {
		connected.Add(1)
		reported <- struct{}{}
	})
	ctx := context.Background()
	if err := tr.in.Setup(ctx, processor.Setup{AudioInSampleRate: 16000}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tr.in.teardown(ctx) })
	select {
	case <-reported:
	case <-time.After(2 * time.Second):
		t.Fatal("the connected peer was not reported at setup")
	}
	if err := tr.out.Setup(ctx, processor.Setup{AudioOutSampleRate: 16000}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	if n := connected.Load(); n != 1 {
		t.Errorf("the client was reported connected %d times, want once", n)
	}
}

// A pipeline with only the output has a client too: its connecting and its
// messages are raised although the input never reads.
func TestClientEventsAreRaisedWithoutTheInput(t *testing.T) {
	conn, err := NewConnection(WithICEServers())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	conn.mu.Lock()
	conn.lastReceived = time.Now().Add(time.Hour) // the client keeps pinging
	conn.mu.Unlock()

	tr := NewTransport(conn, videoParams())
	connected := make(chan struct{}, 1)
	messages := make(chan string, 1)
	event.On(tr.Events(), transport.EventClientConnected, func(context.Context, *Connection) {
		connected <- struct{}{}
	})
	tr.Events().Add(transport.EventAppMessage, func(_ context.Context, _ any, args ...any) {
		raw, _ := args[0].(json.RawMessage)
		messages <- string(raw)
	})
	if err := tr.out.Setup(context.Background(), processor.Setup{AudioOutSampleRate: 16000}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-connected:
	case <-time.After(2 * time.Second):
		t.Fatal("the connected peer was not reported")
	}
	tr.onAppMessage([]byte(`{"hello":1}`))
	select {
	case m := <-messages:
		if m != `{"hello":1}` {
			t.Errorf("message = %s", m)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the message was not raised")
	}
}

// The input and the output share the client: the connection closes once the
// last of them has let go, so the input stopping first leaves the output free
// to send what it still holds.
func TestTheConnectionClosesWhenTheLastProcessorLetsGo(t *testing.T) {
	conn, err := NewConnection(WithICEServers())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	conn.mu.Lock()
	conn.lastReceived = time.Now().Add(time.Hour) // the client keeps pinging
	conn.mu.Unlock()

	tr := NewTransport(conn, videoParams())
	ctx := context.Background()
	if err := tr.in.Setup(ctx, processor.Setup{AudioInSampleRate: 16000}); err != nil {
		t.Fatal(err)
	}
	if err := tr.out.Setup(ctx, processor.Setup{AudioOutSampleRate: 16000}); err != nil {
		t.Fatal(err)
	}
	if err := tr.in.StopReading(ctx, nil); err != nil {
		t.Fatal(err)
	}
	select {
	case <-conn.Done():
		t.Fatal("the connection closed while the output still held it")
	case <-time.After(100 * time.Millisecond):
	}
	if err := tr.out.StopWriting(ctx, nil); err != nil {
		t.Fatal(err)
	}
	select {
	case <-conn.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("the connection did not close once the output let go")
	}
}
