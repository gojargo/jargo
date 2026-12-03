package wsutil_test

import (
	"testing"

	"github.com/coder/websocket"
)

// The library closes a connection as it reads the peer's close frame, before
// the reader reports it. A send in between finds the connection closed although
// Closed said it was open: it was not open, so nothing is sent and it is no
// error, and the connection reads as closed from then on.
func TestWriteIfOpenTakesAConnectionTheLibraryClosedAsNotOpen(t *testing.T) {
	t.Parallel()
	peer, url := newScriptedPeer(t)
	conn := dialPeer(t, url)

	// Closed by the library alone, as on the peer's close frame: nothing told
	// the wrapper.
	_ = conn.Conn.CloseNow()
	if conn.Closed() {
		t.Fatal("the wrapper already reads the connection as closed: the gap is not reproduced")
	}

	sent, err := conn.WriteIfOpen(t.Context(), websocket.MessageText, []byte("late"))
	if err != nil || sent {
		t.Fatalf("WriteIfOpen = (%v, %v), want nothing sent and no error", sent, err)
	}
	if !conn.Closed() {
		t.Error("the connection still reads as open")
	}
	select {
	case got := <-peer.received:
		t.Errorf("the peer received %q", got)
	default:
	}
}

func TestWriteIfOpenSendsOnAnOpenConnection(t *testing.T) {
	t.Parallel()
	peer, url := newScriptedPeer(t)
	conn := dialPeer(t, url)

	sent, err := conn.WriteIfOpen(t.Context(), websocket.MessageText, []byte("hello"))
	if err != nil || !sent {
		t.Fatalf("WriteIfOpen = (%v, %v), want it sent", sent, err)
	}
	if got := <-peer.received; got != "hello" {
		t.Errorf("the peer received %q", got)
	}
}

func TestWriteIfOpenSendsNothingOnAClosedConnection(t *testing.T) {
	t.Parallel()
	peer, url := newScriptedPeer(t)
	conn := dialPeer(t, url)
	_ = conn.CloseNow()

	sent, err := conn.WriteIfOpen(t.Context(), websocket.MessageText, []byte("late"))
	if err != nil || sent {
		t.Fatalf("WriteIfOpen = (%v, %v), want nothing sent and no error", sent, err)
	}
	select {
	case got := <-peer.received:
		t.Errorf("the peer received %q", got)
	default:
	}
}
