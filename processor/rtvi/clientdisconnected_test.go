package rtvi_test

import (
	"testing"
	"testing/synctest"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor/rtvi"
)

// readyFrame is a client-ready declaring version, sent by participantID when the
// transport knows who sent it.
func readyFrame(version, participantID string) *frames.InputTransportMessageFrame {
	f := frames.NewInputTransportMessageFrame([]byte(`{"label":"rtvi-ai","type":"client-ready","id":"ready-` +
		version + `","data":{"version":"` + version + `","about":{"library":"test-client"}}}`))
	f.ParticipantID = participantID
	return f
}

// checkClient checks whether a client is negotiated, once every frame queued so
// far has been handled.
func checkClient(t *testing.T, c *client, ready bool, version [3]int) {
	t.Helper()
	synctest.Wait()
	if got := c.proc.ClientReady(); got != ready {
		t.Errorf("client ready = %v, want %v", got, ready)
	}
	if got := c.proc.ClientVersion(); got != version {
		t.Errorf("client version = %v, want %v", got, version)
	}
}

// A client that leaves takes what it negotiated with it, and the next one
// negotiates its own version. On a transport with several participants, only the
// one that sent the client-ready does.
func TestClientDisconnected(t *testing.T) {
	t.Parallel()
	left := func(id string) frames.Frame { return frames.NewClientDisconnectedFrame(id) }
	for name, tc := range map[string]struct {
		send    []frames.Frame
		ready   bool
		version [3]int
	}{
		"clears the negotiated client": {
			send: []frames.Frame{readyFrame("2.2.0", ""), left("")},
		},
		"lets the next client negotiate its own version": {
			send:  []frames.Frame{readyFrame("2.2.0", ""), left(""), readyFrame("2.4.0", "")},
			ready: true, version: [3]int{2, 4, 0},
		},
		"another participant leaving keeps the negotiated client": {
			send:  []frames.Frame{readyFrame("2.2.0", "user"), left("observer")},
			ready: true, version: [3]int{2, 2, 0},
		},
		"the negotiated participant leaving clears it": {
			send: []frames.Frame{readyFrame("2.2.0", "user"), left("user")},
		},
		// A rejoining participant can send client-ready before the room reports
		// its previous session gone.
		"a replacement that negotiated first survives the old participant leaving": {
			send:  []frames.Frame{readyFrame("2.2.0", "old"), readyFrame("2.4.0", "new"), left("old")},
			ready: true, version: [3]int{2, 4, 0},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				c := newClient(t)
				for _, f := range tc.send {
					c.task.QueueFrame(f)
					synctest.Wait()
				}
				checkClient(t, c, tc.ready, tc.version)
			})
		})
	}
}

// Neither frame waits for the other, so the client-ready is still queued when the
// disconnect arrives.
func TestAClientReadySentBeforeTheDisconnectDoesNotSurviveIt(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		c := newClient(t)
		synctest.Wait()
		c.task.QueueFrame(readyFrame("2.2.0", ""))
		c.task.QueueFrame(frames.NewClientDisconnectedFrame(""))
		// The client-ready was answered, so it was not merely lost.
		waitMessageOfType(t, c.out, rtvi.TypeBotReady)
		checkClient(t, c, false, [3]int{})
	})
}

func TestADisconnectIsPassedOn(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		c := newClient(t)
		c.task.QueueFrame(frames.NewClientDisconnectedFrame("user"))
		if f := await[*frames.ClientDisconnectedFrame](t, c); f.ClientID != "user" {
			t.Errorf("client id = %q, want the participant that left", f.ClientID)
		}
	})
}
