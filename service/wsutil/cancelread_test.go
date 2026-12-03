package wsutil_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/service/wsutil"
	"github.com/gojargo/jargo/tasks"
)

// scriptedPeer is a WebSocket server the test drives: it sends what the test
// puts on send, closes with the status put on closeWith, and reports what it
// read on received and how the connection ended on ended.
type scriptedPeer struct {
	send      chan string
	closeWith chan websocket.StatusCode
	received  chan string
	// ended carries the error the peer's read ended with: a close the client
	// sent shows up as its status.
	ended chan error
}

func newScriptedPeer(t *testing.T) (*scriptedPeer, string) {
	t.Helper()
	p := &scriptedPeer{
		send:      make(chan string, 256),
		closeWith: make(chan websocket.StatusCode, 1),
		received:  make(chan string, 256),
		ended:     make(chan error, 1),
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{OriginPatterns: []string{"*"}})
		if err != nil {
			return
		}
		defer func() { _ = c.CloseNow() }()
		ctx := r.Context()
		go func() {
			for {
				_, data, err := c.Read(ctx)
				if err != nil {
					p.ended <- err
					return
				}
				p.received <- string(data)
			}
		}()
		for {
			select {
			case <-ctx.Done():
				return
			case msg := <-p.send:
				if err := c.Write(ctx, websocket.MessageText, []byte(msg)); err != nil {
					return
				}
			case code := <-p.closeWith:
				// A select picks at random among ready cases, so a message
				// queued before the close may still be waiting: send it first,
				// as a peer writing in order would have.
				for drained := false; !drained; {
					select {
					case msg := <-p.send:
						if err := c.Write(ctx, websocket.MessageText, []byte(msg)); err != nil {
							return
						}
					default:
						drained = true
					}
				}
				_ = c.Close(code, "bye")
				<-ctx.Done()
				return
			}
		}
	}))
	t.Cleanup(srv.Close)
	return p, wsURL(srv)
}

// dialPeer dials url and closes the connection when the test ends.
func dialPeer(t *testing.T, url string) *wsutil.Conn {
	t.Helper()
	conn, err := wsutil.Dial(t.Context(), url, nil, wsutil.DefaultReadLimit)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.CloseNow() })
	return conn
}

// readWithin reads one message, failing the test if none comes in time.
func readWithin(t *testing.T, conn *wsutil.Conn, d time.Duration) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), d)
	defer cancel()
	_, data, err := conn.Read(ctx)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	return string(data)
}

// A read given up on leaves the connection open: the service can still send on
// it, and close it with the closing handshake the peer sees as a normal close.
func TestCanceledReadLeavesTheConnectionOpen(t *testing.T) {
	peer, url := newScriptedPeer(t)
	conn := dialPeer(t, url)

	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if _, _, err := conn.Read(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("read = %v, want the read's own deadline", err)
	}

	if err := conn.Write(t.Context(), websocket.MessageText, []byte("last words")); err != nil {
		t.Fatalf("write after a canceled read: %v", err)
	}
	select {
	case got := <-peer.received:
		if got != "last words" {
			t.Errorf("peer read %q, want the message sent after the canceled read", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the peer never got the message sent after the canceled read")
	}

	conn.SetCloseTimeout(5 * time.Second)
	start := time.Now()
	if err := conn.Close(websocket.StatusNormalClosure, ""); err != nil {
		t.Errorf("Close: %v", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("Close took %v, so the closing handshake did not complete", elapsed)
	}
	select {
	case err := <-peer.ended:
		if got := websocket.CloseStatus(err); got != websocket.StatusNormalClosure {
			t.Errorf("peer saw the connection end with %v, want a normal close", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the peer never saw the connection end")
	}
}

// A message that arrives after a read was given up on is returned by the next
// read rather than lost.
func TestMessageAfterACanceledReadGoesToTheNextRead(t *testing.T) {
	peer, url := newScriptedPeer(t)
	conn := dialPeer(t, url)

	ctx, cancel := context.WithCancel(t.Context())
	errc := make(chan error, 1)
	go func() {
		_, _, err := conn.Read(ctx)
		errc <- err
	}()
	time.Sleep(20 * time.Millisecond)
	cancel()
	if err := <-errc; !errors.Is(err, context.Canceled) {
		t.Fatalf("read = %v, want it canceled", err)
	}

	peer.send <- "late"
	// Leave the reader time to read the message before anyone asks for it.
	time.Sleep(50 * time.Millisecond)
	if got := readWithin(t, conn, 2*time.Second); got != "late" {
		t.Errorf("next read = %q, want the message that arrived after the canceled one", got)
	}
}

// Reads given up on again and again lose no message and return none twice:
// every message comes back once, in the order it was sent.
func TestRepeatedlyCanceledReadsKeepTheOrder(t *testing.T) {
	peer, url := newScriptedPeer(t)
	conn := dialPeer(t, url)

	const n = 100
	go func() {
		for i := range n {
			peer.send <- strconv.Itoa(i)
			if i%10 == 0 {
				time.Sleep(time.Millisecond)
			}
		}
	}()

	deadline := time.Now().Add(10 * time.Second)
	var got []int
	for i := 0; len(got) < n && time.Now().Before(deadline); i++ {
		// Most reads are given up on early, some before they even start.
		ctx, cancel := context.WithTimeout(t.Context(), time.Duration(i*37%300)*time.Microsecond)
		_, data, err := conn.Read(ctx)
		cancel()
		if err != nil {
			if ctx.Err() == nil {
				t.Fatalf("read: %v", err)
			}
			continue
		}
		v, err := strconv.Atoi(string(data))
		if err != nil {
			t.Fatalf("read %q", data)
		}
		got = append(got, v)
	}
	if len(got) != n {
		t.Fatalf("read %d messages, want %d", len(got), n)
	}
	for i, v := range got {
		if v != i {
			t.Fatalf("message %d is %d: messages were lost, repeated or reordered (%v)", i, v, got)
		}
	}
}

// Once reading the connection fails, every later read returns that failure:
// a peer's close is reported to each read, not to the first alone.
func TestReadFailureIsReturnedToEveryLaterRead(t *testing.T) {
	peer, url := newScriptedPeer(t)
	conn := dialPeer(t, url)

	peer.send <- "before"
	peer.closeWith <- websocket.StatusGoingAway
	if got := readWithin(t, conn, 2*time.Second); got != "before" {
		t.Fatalf("read %q, want the message sent before the close", got)
	}
	for i := range 3 {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		_, _, err := conn.Read(ctx)
		cancel()
		if got := websocket.CloseStatus(err); got != websocket.StatusGoingAway {
			t.Errorf("read %d after the peer closed = %v, want the peer's close", i, err)
		}
	}
}

// Closing the connection while a read waits ends that read, and the closing
// handshake still completes: the waiting read takes in the peer's answer.
func TestCloseWhileAReadWaits(t *testing.T) {
	peer, url := newScriptedPeer(t)
	conn := dialPeer(t, url)
	conn.SetCloseTimeout(5 * time.Second)

	errc := make(chan error, 1)
	go func() {
		_, _, err := conn.Read(context.Background())
		errc <- err
	}()
	time.Sleep(20 * time.Millisecond)

	start := time.Now()
	if err := conn.Close(websocket.StatusNormalClosure, ""); err != nil {
		t.Errorf("Close: %v", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("Close took %v with a read waiting, so the closing handshake did not complete", elapsed)
	}
	select {
	case err := <-errc:
		if err == nil {
			t.Error("the waiting read ended without an error")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the waiting read did not end with the connection")
	}
	select {
	case err := <-peer.ended:
		if got := websocket.CloseStatus(err); got != websocket.StatusNormalClosure {
			t.Errorf("peer saw the connection end with %v, want a normal close", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the peer never saw the connection end")
	}
}

// A task whose read is canceled lets go of the loop while it waits, and leaves
// the connection to the session: a later task of the same loop still talks on
// it.
func TestCanceledTaskReadKeepsTheConnectionForTheSession(t *testing.T) {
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

	var readErr error
	receive := tm.CreateTask(ctx, "receive", func(ctx context.Context) {
		_, _, readErr = conn.Read(ctx)
	})
	// Runs only once the receiving task has let go of the loop.
	canceler := tm.CreateTask(ctx, "cancel", func(ctx context.Context) {
		if err := tm.CancelTask(ctx, receive, time.Second); err != nil {
			t.Errorf("CancelTask: %v", err)
		}
	})
	if err := canceler.Wait(ctx); err != nil {
		t.Fatal("the canceling task never ran: the receiving task held the loop while it read")
	}
	if !errors.Is(readErr, context.Canceled) {
		t.Fatalf("canceled read = %v, want it canceled", readErr)
	}

	var echoed string
	talk := tm.CreateTask(ctx, "talk", func(ctx context.Context) {
		if err := conn.Write(ctx, websocket.MessageText, []byte("still here")); err != nil {
			t.Errorf("write: %v", err)
			return
		}
		_, data, err := conn.Read(ctx)
		if err != nil {
			t.Errorf("read: %v", err)
		}
		echoed = string(data)
	})
	if err := talk.Wait(ctx); err != nil {
		t.Fatal("the round trip after the canceled read did not finish")
	}
	if echoed != "still here" {
		t.Errorf("echo = %q, want the message sent after the canceled read", echoed)
	}
}
