package tts

import (
	"context"
	"net/http"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/service/wsservice"
	"github.com/gojargo/jargo/service/wsutil"
)

// hookedWSSynth records the hooks the base calls around a redial and a
// disconnect, with whether the turn's context had been replaced yet.
type hookedWSSynth struct {
	*wsSynth
	b *Base

	hmu   sync.Mutex
	hooks []string
	turn  string
}

func (s *hookedWSSynth) PrepareReconnectWebsocket(context.Context) { s.hook("prepare") }

func (s *hookedWSSynth) CloseConnectionContexts() { s.hook("close contexts") }

func (s *hookedWSSynth) DisconnectWebsocket(ctx context.Context) error {
	s.hook("disconnect websocket")
	return s.wsSynth.DisconnectWebsocket(ctx)
}

func (s *hookedWSSynth) hook(name string) {
	s.hmu.Lock()
	defer s.hmu.Unlock()
	if s.b.turnContextID() != s.turn {
		name += " (contexts ended)"
	}
	s.hooks = append(s.hooks, name)
}

// TestARedialPreparesBeforeTheContextsEnd checks the service prepares a redial
// before the base ends the replaced connection's contexts, and is told about
// those contexts just before they end, on a redial and on a disconnect alike.
func TestARedialPreparesBeforeTheContextsEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		syn := &hookedWSSynth{wsSynth: newWSSynth()}
		b := newTestBase("WebsocketTTS", syn)
		syn.b = b
		syn.ws = NewWebsocket(b, syn, wsservice.Options{})
		b.setTurnContextID("turn")
		syn.turn = "turn"

		if !syn.ws.TryReconnect(t.Context()) {
			t.Fatal("the redial failed")
		}
		syn.hmu.Lock()
		syn.turn = b.turnContextID()
		syn.hmu.Unlock()
		syn.ws.Disconnect()

		want := []string{
			"prepare", "close contexts", "disconnect websocket (contexts ended)",
			"close contexts",
		}
		syn.hmu.Lock()
		defer syn.hmu.Unlock()
		if !slices.Equal(syn.hooks, want) {
			t.Errorf("hooks = %q, want %q", syn.hooks, want)
		}
	})
}

// TestARedialEndsTheContextsBeforeItWaits checks the replaced connection's
// contexts end as the redial begins, not after the wait a refused handshake
// asked for: a reply cut off by the drop does not stay open through it.
func TestARedialEndsTheContextsBeforeItWaits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		syn := newWSSynth()
		b := newTestBase("WebsocketTTS", syn)
		syn.ws = NewWebsocket(b, syn, wsservice.Options{})
		b.setTurnContextID("turn")
		refused := &wsutil.HandshakeError{
			StatusCode: http.StatusTooManyRequests, Header: http.Header{"Retry-After": {"10"}}, Err: errConnectionReset,
		}
		if err := syn.ws.WebsocketConnect(t.Context(), func(context.Context) error { return refused }); err == nil {
			t.Fatal("the refused handshake succeeded")
		}

		done := make(chan bool, 1)
		go func() { done <- syn.ws.TryReconnect(t.Context()) }()
		time.Sleep(time.Second)
		if syn.Connected() {
			t.Error("reconnected before the wait was over")
		}
		if b.turnContextID() == "turn" {
			t.Error("the turn is still on the dropped connection's context while the redial waits")
		}
		if !<-done {
			t.Error("the redial failed")
		}
	})
}
