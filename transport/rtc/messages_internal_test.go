package rtc

import (
	"testing"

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
