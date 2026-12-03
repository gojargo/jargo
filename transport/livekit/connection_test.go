package livekit

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
)

// errPublishFailed is a join that fails partway, at the publish.
var errPublishFailed = errors.New("publish failed")

// countDisconnects registers a disconnect handler on c and returns how many
// times it has run.
func countDisconnects(c *Connection) *atomic.Int32 {
	var n atomic.Int32
	c.OnDisconnected(func() { n.Add(1) })
	return &n
}

// A join that fails partway is rolled back, so the retry joins again and
// connects.
func TestFailedPublishIsRolledBackSoRetryPublishes(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		c := &Connection{}
		var attempts int
		c.joinRoom = func() error {
			attempts++
			if attempts == 1 {
				return errPublishFailed
			}
			return nil
		}

		if err := c.connect(context.Background()); err != nil {
			t.Fatalf("connect: %v", err)
		}
		if attempts != 2 {
			t.Errorf("attempts = %d, want 2", attempts)
		}
		if !c.connected {
			t.Error("the connection is not marked connected after the retry joined")
		}
	})
}

// A disconnect the client did not start is reported once.
func TestRoomDisconnectEventReportsDisconnectOfConnectedClient(t *testing.T) {
	t.Parallel()
	c := &Connection{connected: true}
	n := countDisconnects(c)

	c.roomDisconnected()

	if c.connected {
		t.Error("the connection is still marked connected")
	}
	if got := n.Load(); got != 1 {
		t.Errorf("disconnects reported = %d, want 1", got)
	}
}

// The room's own event as the client leaves does not report a second
// disconnect.
func TestDisconnectReportsDisconnectOnce(t *testing.T) {
	t.Parallel()
	c := &Connection{}
	n := countDisconnects(c)
	if err := c.connect(context.Background()); err != nil {
		t.Fatalf("connect: %v", err)
	}

	if err := c.disconnect(); err != nil {
		t.Fatalf("disconnect: %v", err)
	}
	// LiveKit reports the room disconnected as it is left.
	c.roomDisconnected()

	if got := n.Load(); got != 1 {
		t.Errorf("disconnects reported = %d, want 1", got)
	}
}

// Rolling back a failed connect does not report a disconnect.
func TestFailedConnectDoesNotReportDisconnect(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		c := &Connection{}
		n := countDisconnects(c)
		c.joinRoom = func() error {
			// The rollback leaves the room, which reports it disconnected.
			c.roomDisconnected()
			return errPublishFailed
		}

		if err := c.connect(context.Background()); !errors.Is(err, errPublishFailed) {
			t.Fatalf("connect = %v, want the publish failure", err)
		}
		if got := n.Load(); got != 0 {
			t.Errorf("disconnects reported = %d, want 0", got)
		}
	})
}
