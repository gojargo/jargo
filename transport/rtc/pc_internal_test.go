package rtc

import "testing"

// PC is the peer connection in use now: a restart replaces it, along with the
// pc_id.
func TestPCIsTheCurrentPeerConnection(t *testing.T) {
	conn, err := NewConnection(WithICEServers())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	first, firstID := conn.PC(), conn.PCID()
	if first == nil {
		t.Fatal("no peer connection")
	}
	if again := conn.PC(); again != first {
		t.Fatal("the peer connection changed without a restart")
	}

	// What a renegotiation that restarts does before it answers.
	conn.mu.Lock()
	err = conn.initializeLocked()
	conn.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = first.Close() })

	if conn.PC() == first {
		t.Fatal("the peer connection is still the one from before the restart")
	}
	if conn.PCID() == firstID {
		t.Fatal("the pc_id did not change with the peer connection")
	}
}

// Closing puts message queueing back on, after a data channel that never
// opened had turned it off.
func TestClosingTurnsMessageQueueingBackOn(t *testing.T) {
	conn, err := NewConnection(WithICEServers())
	if err != nil {
		t.Fatal(err)
	}
	conn.mu.Lock()
	conn.dataChannelEnabled = false
	conn.mu.Unlock()

	_ = conn.Close()

	conn.mu.Lock()
	enabled := conn.dataChannelEnabled
	conn.mu.Unlock()
	if !enabled {
		t.Fatal("message queueing is still off after the connection closed")
	}
}
