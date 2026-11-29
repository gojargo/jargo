package anthropic

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/tasks"
)

// TestGenerateLetsTheSessionRunWhileItWaits checks a generation running as a
// task lets go of its session's loop while it waits for the model's next event,
// and handles each event back on it. The server sends the first piece of text,
// then holds the rest back until another task of the same loop has run, which
// that task does only once the first piece was handled. A generation that held
// the loop while it waited for the rest would never get it.
func TestGenerateLetsTheSessionRunWhileItWaits(t *testing.T) {
	release := make(chan struct{})
	var once sync.Once
	open := func() { once.Do(func() { close(release) }) }
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, messageStart+textBlockStart+textDelta)
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		_, _ = io.WriteString(w, strings.Replace(textDelta, "Hello", "again", 1)+messageStop)
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(open)

	svc := NewLLM(Config{APIKey: "k", BaseURL: srv.URL})
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("hi")

	loop := tasks.New(tasks.Config{})
	defer loop.Close()
	mgr := tasks.NewManager(loop)
	// order is what the two tasks did, in the order they did it. Only the loop
	// keeps them apart, so the race detector fails the test if it does not.
	var order []string
	first := make(chan struct{})
	done := make(chan error, 1)
	loop.Run(func() {
		mgr.CreateTask(t.Context(), "generate", func(ctx context.Context) {
			done <- svc.Generate(ctx, convo, func(text string) error {
				if !loop.Running() {
					t.Error("the text was handled off the session's loop")
				}
				order = append(order, "text "+text)
				if len(order) == 1 {
					close(first)
				}
				return nil
			})
		})
		mgr.CreateTask(t.Context(), "other", func(context.Context) {
			tasks.Await(func() { <-first })
			order = append(order, "other")
			open()
		})
	})

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Generate: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the generation held the loop while it waited, so the other task never ran")
	}
	loop.Run(func() {
		if want := []string{"text Hello", "other", "text again"}; !slices.Equal(order, want) {
			t.Errorf("the tasks ran as %q, want %q", order, want)
		}
	})
}
