package wsserver_test

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/transport/wsserver/genesys"
)

// readJSON reads one message from the socket and decodes it as a JSON object.
func (c *call) readJSON(t *testing.T) map[string]any {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	typ, data, err := c.client.Read(ctx)
	if err != nil {
		t.Fatalf("client read: %v", err)
	}
	if typ != websocket.MessageText {
		t.Fatalf("message type = %v, want text", typ)
	}
	var m map[string]any
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatalf("unmarshal %q: %v", data, err)
	}
	return m
}

// writeJSON writes one JSON object onto the socket as a text message.
func (c *call) writeJSON(t *testing.T, m map[string]any) {
	t.Helper()
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if err := c.client.Write(t.Context(), websocket.MessageText, b); err != nil {
		t.Fatalf("client write: %v", err)
	}
}

// TestGenesysRepliesReachTheClient checks the replies the Genesys serializer
// builds while reading (opened, pong) travel down the pipeline as urgent
// messages and are written back to the client by the output, and that audio
// sent as binary reaches the pipeline once the session is open.
func TestGenesysRepliesReachTheClient(t *testing.T) {
	t.Parallel()
	ser, err := genesys.New(genesys.Config{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	c := dial(t, ser, params())
	defer c.shutdown(t)

	c.writeJSON(t, map[string]any{
		"version": "2", "type": "open", "seq": 1, "id": "session-1",
		"parameters": map[string]any{
			"conversationId": "conv-1",
			"media": []any{map[string]any{
				"type": "audio", "format": "PCMU", "channels": []any{"external"}, "rate": 8000,
			}},
		},
	})
	opened := c.readJSON(t)
	if opened["type"] != "opened" || opened["id"] != "session-1" || opened["clientseq"] != 1.0 {
		t.Fatalf("reply = %v, want opened for session-1 answering seq 1", opened)
	}

	c.writeJSON(t, map[string]any{"version": "2", "type": "ping", "seq": 2, "id": "session-1", "position": "PT1.5S"})
	pong := c.readJSON(t)
	if pong["type"] != "pong" || pong["clientseq"] != 2.0 || pong["position"] != "PT1.500S" {
		t.Fatalf("reply = %v, want pong answering seq 2 at PT1.500S", pong)
	}

	if err := c.client.Write(t.Context(), websocket.MessageBinary, bytes.Repeat([]byte{0xff}, 160)); err != nil {
		t.Fatalf("client write: %v", err)
	}
	c.waitFor(t, "the caller's audio", func(fs []frames.Frame) bool {
		for _, f := range fs {
			if _, ok := f.(*frames.InputAudioRawFrame); ok {
				return true
			}
		}
		return false
	})
}
