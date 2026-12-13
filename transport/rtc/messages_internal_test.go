package rtc

import (
	"testing"
	"time"

	"github.com/pion/webrtc/v4"
)

// A data channel message is an application message unless it is a
// signaling message with something in it; one that is not a JSON object with
// a type is dropped, and so is a signaling message that is not a track
// status.
//
//nolint:misspell // "signalling" is the wire value
func TestDataChannelMessagesAreRoutedByTypeAndContent(t *testing.T) {
	for _, tc := range []struct {
		message string
		app     bool
	}{
		{`{"type":"signalling","message":{}}`, true},
		{`{"type":"signalling","message":null}`, true},
		{`{"type":"signalling","message":""}`, true},
		{`{"type":"signalling"}`, true},
		{`{"type":"chat","message":"hi"}`, true},
		{`{"message":"hi"}`, false},
		{`[1,2]`, false},
		{`"text"`, false},
		{`{"type":"signalling","message":{"type":"bogus"}}`, false},
		{`{"type":"signalling","message":{"type":"trackStatus","receiver_index":1}}`, false},
		{`{"type":"signalling","message":{"type":"trackStatus","receiver_index":1,"enabled":true}}`, false},
	} {
		conn, err := NewConnection()
		if err != nil {
			t.Fatal(err)
		}
		conn.mu.Lock()
		gen := conn.gen
		conn.mu.Unlock()
		conn.handleDataChannelMessage(gen, webrtc.DataChannelMessage{IsString: true, Data: []byte(tc.message)})
		conn.mu.Lock()
		queued := len(conn.pendingApp)
		conn.mu.Unlock()
		_ = conn.Close()
		if got := queued == 1; got != tc.app {
			t.Errorf("%s: delivered as an app message = %t, want %t", tc.message, got, tc.app)
		}
	}
}

// A lapse in connectivity, disconnected then connected again, is no change of
// state: the connection stays connected, and neither a disconnection nor a
// second connection is reported. A lapse that ends in failure is.
func TestALapseInConnectivityIsNoChangeOfState(t *testing.T) {
	conn, err := NewConnection()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	events := make(chan string, 8)
	conn.OnConnected(func() { events <- "connected" })
	conn.OnDisconnected(func() { events <- "disconnected" })
	conn.OnFailed(func() { events <- "failed" })
	conn.mu.Lock()
	gen := conn.gen
	conn.connectInvoked = true
	conn.mu.Unlock()
	next := func() string {
		select {
		case e := <-events:
			return e
		case <-time.After(100 * time.Millisecond):
			return ""
		}
	}

	conn.handleConnectionState(gen, webrtc.PeerConnectionStateConnected)
	if e := next(); e != "connected" {
		t.Fatalf("event %q, want connected", e)
	}
	conn.handleConnectionState(gen, webrtc.PeerConnectionStateDisconnected)
	conn.mu.Lock()
	connected := conn.isConnectedLocked()
	conn.mu.Unlock()
	if !connected {
		t.Error("the connection reports itself disconnected during a lapse")
	}
	conn.handleConnectionState(gen, webrtc.PeerConnectionStateConnected)
	if e := next(); e != "" {
		t.Errorf("a lapse that resumed reported %q", e)
	}

	conn.handleConnectionState(gen, webrtc.PeerConnectionStateDisconnected)
	conn.handleConnectionState(gen, webrtc.PeerConnectionStateFailed)
	if e := next(); e != "failed" {
		t.Errorf("a lapse that failed reported %q, want failed", e)
	}
}
