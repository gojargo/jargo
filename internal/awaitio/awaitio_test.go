package awaitio_test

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

	"github.com/gojargo/jargo/internal/awaitio"
	"github.com/gojargo/jargo/tasks"
)

// gate is a channel a test opens once, from whichever side gets there first.
type gate struct {
	ch   chan struct{}
	once sync.Once
}

func newGate() *gate { return &gate{ch: make(chan struct{})} }

func (g *gate) open() { g.once.Do(func() { close(g.ch) }) }

// heldServer answers only once headers is open, and sends its body only once
// body is open, so a client that held its loop while it waited for either would
// never see them.
func heldServer(t *testing.T, headers, body *gate) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-headers.ch:
		case <-r.Context().Done():
			return
		}
		w.Header().Set("Content-Type", "audio/pcm")
		w.WriteHeader(http.StatusOK)
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		select {
		case <-body.ch:
		case <-r.Context().Done():
			return
		}
		_, _ = io.WriteString(w, "audio")
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(headers.open)
	t.Cleanup(body.open)
	return srv
}

// TestClientLetsTheSessionRunWhileItWaits checks a task sending a request lets
// go of its session's loop while it waits for the response headers, and again
// while it waits for the body, and has it back in between. Each wait is ended
// by another task of the same loop, so a client that held the loop through
// either would never get its answer.
func TestClientLetsTheSessionRunWhileItWaits(t *testing.T) {
	headers, body := newGate(), newGate()
	srv := heldServer(t, headers, body)
	client := awaitio.Client(nil)

	loop := tasks.New(tasks.Config{})
	defer loop.Close()
	mgr := tasks.NewManager(loop)
	// order is what the tasks did, in the order they did it. Only the loop keeps
	// them apart, so the race detector fails the test if it does not.
	var order []string
	done := make(chan error, 1)
	loop.Run(func() {
		mgr.CreateTask(t.Context(), "request", func(ctx context.Context) {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
			if err != nil {
				done <- err
				return
			}
			resp, err := client.Do(req)
			if err != nil {
				done <- err
				return
			}
			defer func() { _ = resp.Body.Close() }()
			if !loop.Running() {
				t.Error("the response was handled off the session's loop")
			}
			order = append(order, "headers")
			mgr.CreateTask(ctx, "other body", func(context.Context) {
				order = append(order, "other body")
				body.open()
			})
			data, err := io.ReadAll(resp.Body)
			if !loop.Running() {
				t.Error("the body was handled off the session's loop")
			}
			order = append(order, "body "+string(data))
			done <- err
		})
		mgr.CreateTask(t.Context(), "other headers", func(context.Context) {
			order = append(order, "other headers")
			headers.open()
		})
	})

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("request: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the request held the loop while it waited, so the other task never ran")
	}
	loop.Run(func() {
		want := []string{"other headers", "headers", "other body", "body audio"}
		if !slices.Equal(order, want) {
			t.Errorf("the tasks ran as %q, want %q", order, want)
		}
	})
}

// TestClientOutsideATask checks the client works as a plain one from a
// goroutine that is not a task, and from inside a call that already let go of
// the loop.
func TestClientOutsideATask(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "audio")
	}))
	t.Cleanup(srv.Close)
	client := awaitio.Client(nil)
	get := func() string {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("Do: %v", err)
		}
		defer func() { _ = resp.Body.Close() }()
		data, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		return string(data)
	}

	if got := get(); got != "audio" {
		t.Errorf("outside a task the body read %q, want %q", got, "audio")
	}

	loop := tasks.New(tasks.Config{})
	defer loop.Close()
	mgr := tasks.NewManager(loop)
	got := make(chan string, 1)
	loop.Run(func() {
		mgr.CreateTask(t.Context(), "awaited", func(context.Context) {
			var s string
			tasks.Await(func() { s = get() })
			got <- s
		})
	})
	select {
	case s := <-got:
		if s != "audio" {
			t.Errorf("inside an await the body read %q, want %q", s, "audio")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a request inside an await never finished")
	}
}

// roundTripFunc is an http.RoundTripper made of a function.
type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// TestClientLeavesTheCallersClient checks Client sends through the caller's
// own transport and settings without changing the caller's client, and does not
// wrap a client twice.
func TestClientLeavesTheCallersClient(t *testing.T) {
	var sent bool
	own := roundTripFunc(func(*http.Request) (*http.Response, error) {
		sent = true
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("audio"))}, nil
	})
	caller := &http.Client{Transport: own, Timeout: time.Minute}
	client := awaitio.Client(caller)

	if _, ok := caller.Transport.(roundTripFunc); !ok {
		t.Errorf("the caller's transport became %T, want it left as it was", caller.Transport)
	}
	if client.Timeout != time.Minute {
		t.Errorf("the client's timeout is %v, want the caller's", client.Timeout)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://example.invalid", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	_ = resp.Body.Close()
	if !sent {
		t.Error("the request did not go through the caller's transport")
	}

	again := awaitio.Client(client)
	tr, ok := again.Transport.(*awaitio.Transport)
	if !ok {
		t.Fatalf("the transport is %T, want an awaiting one", again.Transport)
	}
	if _, nested := tr.Base.(*awaitio.Transport); nested {
		t.Error("a client already awaiting was wrapped a second time")
	}
}
