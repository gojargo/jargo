package stream_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/gojargo/jargo/provider/google/internal/stream"
	"github.com/gojargo/jargo/tasks"
)

// errStatus is what the test's StatusError reports.
//
//nolint:gochecknoglobals // sentinel error for the test
var errStatus = errors.New("unexpected status")

// TestWithRetryLetsTheSessionRunWhileItWaits checks a task streaming a response
// lets go of its session's loop while it waits for the response to begin, and
// handles the events back on it. The server answers only once another task of
// the same loop has run, so a request that held the loop through the round
// trip would never be answered.
func TestWithRetryLetsTheSessionRunWhileItWaits(t *testing.T) {
	release := make(chan struct{})
	var once sync.Once
	open := func() { once.Do(func() { close(release) }) }
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: one\n\n")
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(open)

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL, http.NoBody)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	loop := tasks.New(tasks.Config{})
	defer loop.Close()
	mgr := tasks.NewManager(loop)
	// order is what the two tasks did, in the order they did it. Only the loop
	// keeps them apart, so the race detector fails the test if it does not.
	var order []string
	done := make(chan error, 1)
	loop.Run(func() {
		mgr.CreateTask(t.Context(), "reader", func(context.Context) {
			done <- stream.WithRetry(req, stream.Config{
				Client:      srv.Client(),
				Begin:       func() { order = append(order, "begin") },
				StatusError: func(*http.Response) error { return errStatus },
			}, func(_ context.Context, data string) error {
				if !loop.Running() {
					t.Error("an event was handled off the session's loop")
				}
				order = append(order, "event "+data)
				return nil
			})
		})
		mgr.CreateTask(t.Context(), "other", func(context.Context) {
			order = append(order, "other")
			open()
		})
	})

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("WithRetry: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the request held the loop while it waited, so the other task never ran")
	}
	loop.Run(func() {
		if want := []string{"begin", "other", "event one"}; !slices.Equal(order, want) {
			t.Errorf("the tasks ran as %q, want %q", order, want)
		}
	})
}
