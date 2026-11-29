package realtime

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/tasks"
)

// TestSTTLetsTheLoopRunWhileItWaits checks a transcription session called on
// its session's loop lets go of it while it waits for a transcript. The server
// holds the transcript back until another task of the same loop has run, which
// that task can only do once the session has let go.
func TestSTTLetsTheLoopRunWhileItWaits(t *testing.T) {
	configured := make(chan struct{})
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = c.Close(websocket.StatusNormalClosure, "") }()
		ctx := r.Context()
		if _, _, err := c.Read(ctx); err != nil {
			return
		}
		close(configured)
		select {
		case <-release:
		case <-ctx.Done():
			return
		}
		b, _ := json.Marshal(map[string]any{"type": sttEventCompleted, "transcript": "Hello."})
		_ = c.Write(ctx, websocket.MessageText, b)
		_, _, _ = c.Read(ctx)
	}))
	t.Cleanup(srv.Close)
	conn := &sttConnector{cfg: STTConfig{
		APIKey: "k", BaseURL: "ws" + strings.TrimPrefix(srv.URL, "http"), Model: defaultSTTModel,
	}}
	if !conn.AwaitsIO() {
		t.Fatal("the connector does not say its sessions run on the loop")
	}

	loop := tasks.New(tasks.Config{})
	defer loop.Close()
	mgr := tasks.NewManager(loop)
	// order is what the two tasks did, in the order they did it. Only the loop
	// keeps them apart, so the race detector fails the test if it does not.
	var order []string
	done := make(chan error, 1)
	loop.Run(func() {
		mgr.CreateTask(t.Context(), "receive", func(ctx context.Context) {
			stream, err := conn.Connect(ctx, sttSampleRate)
			if err != nil {
				done <- err
				return
			}
			defer func() { _ = stream.Close() }()
			results, err := stream.Recv()
			if !loop.Running() {
				t.Error("the transcript was read off the session's loop")
			}
			for _, r := range results {
				order = append(order, "result "+r.Text)
			}
			done <- err
		})
		mgr.CreateTask(t.Context(), "other", func(context.Context) {
			tasks.Await(func() { <-configured })
			order = append(order, "other")
			close(release)
		})
	})

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("session: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the session held the loop while it waited, so the other task never ran")
	}
	loop.Run(func() {
		if want := []string{"other", "result Hello."}; !slices.Equal(order, want) {
			t.Errorf("the tasks ran as %q, want %q", order, want)
		}
	})
}
