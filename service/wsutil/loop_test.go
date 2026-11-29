package wsutil_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/service/wsutil"
	"github.com/gojargo/jargo/tasks"
)

// A task waiting on a read lets go of its session's loop, so the session's
// other tasks run while it waits, and it holds the loop again once the message
// is in.
func TestReadLetsGoOfTheLoop(t *testing.T) {
	srv := echoServer(t, nil)
	conn, err := wsutil.Dial(t.Context(), wsURL(srv), nil, wsutil.DefaultReadLimit)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer func() { _ = conn.CloseNow() }()

	loop := tasks.New(tasks.Config{})
	defer loop.Close()
	tm := tasks.NewManager(loop)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var heldAfterRead bool
	reader := tm.CreateTask(ctx, "reader", func(ctx context.Context) {
		if _, _, err := conn.Read(ctx); err != nil {
			t.Errorf("read: %v", err)
		}
		heldAfterRead = loop.Running()
	})
	// Runs only once the reader has let go of the loop, and sends what the
	// reader is waiting for: the write lets go of the loop in turn.
	writer := tm.CreateTask(ctx, "writer", func(ctx context.Context) {
		if err := conn.Write(ctx, websocket.MessageText, []byte("hello")); err != nil {
			t.Errorf("write: %v", err)
		}
	})
	if err := writer.Wait(ctx); err != nil {
		t.Fatal("the writer never ran: the reader held the loop while it waited")
	}
	if err := reader.Wait(ctx); err != nil {
		t.Fatal("the reader never got its message")
	}
	if !heldAfterRead {
		t.Error("the reader did not hold the loop again after its read")
	}
}

// stallingServer accepts a WebSocket and reads one message, then stops reading,
// so a large write to it gets stuck once the buffers fill.
func stallingServer(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{OriginPatterns: []string{"*"}})
		if err != nil {
			return
		}
		defer func() { _ = c.CloseNow() }()
		_, _, _ = c.Read(r.Context())
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)
	return srv
}

// A write waits for the writes called before it, and gives up its turn when its
// context ends first: a write stuck behind a peer that stopped reading does not
// hold up one that is bounded.
func TestWriteGivesUpItsTurnWhenItsContextEnds(t *testing.T) {
	srv := stallingServer(t)
	conn, err := wsutil.Dial(t.Context(), wsURL(srv), nil, wsutil.DefaultReadLimit)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer func() { _ = conn.CloseNow() }()
	conn.SetSendTimeout(0)
	if err := conn.Write(t.Context(), websocket.MessageText, []byte("first")); err != nil {
		t.Fatalf("write: %v", err)
	}

	stuck := make(chan error, 1)
	go func() { stuck <- conn.Write(t.Context(), websocket.MessageBinary, make([]byte, 64<<20)) }()
	time.Sleep(200 * time.Millisecond)

	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	err = conn.Write(ctx, websocket.MessageText, []byte("bounded"))
	if err == nil {
		t.Fatal("a write behind a stuck one went out")
	}
	if waited := time.Since(start); waited > 2*time.Second {
		t.Errorf("the bounded write waited %s behind the stuck one", waited)
	}
	_ = conn.CloseNow()
	select {
	case <-stuck:
	case <-time.After(5 * time.Second):
		t.Fatal("the stuck write did not end with the connection")
	}
}

// A read already wrapped in tasks.Await, or made by a goroutine that is not a
// task, just blocks.
func TestReadInsideAwaitStillWorks(t *testing.T) {
	srv := echoServer(t, nil)
	conn, err := wsutil.Dial(t.Context(), wsURL(srv), nil, wsutil.DefaultReadLimit)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer func() { _ = conn.CloseNow() }()

	loop := tasks.New(tasks.Config{})
	defer loop.Close()
	tm := tasks.NewManager(loop)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	task := tm.CreateTask(ctx, "awaited", func(ctx context.Context) {
		tasks.Await(func() {
			if err := conn.Write(ctx, websocket.MessageText, []byte("hello")); err != nil {
				t.Errorf("write: %v", err)
			}
			if _, data, err := conn.Read(ctx); err != nil || string(data) != "hello" {
				t.Errorf("read %q, %v; want the echo", data, err)
			}
		})
	})
	if err := task.Wait(ctx); err != nil {
		t.Fatal("the awaited round trip did not finish")
	}
}
