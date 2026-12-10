package stt

import (
	"context"
	"slices"
	"sync"
	"testing"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/service"
)

// TestTheServicesRegisterTheConnectionEvents checks a streaming and a segmented
// service both take handlers for the connection events.
func TestTheServicesRegisterTheConnectionEvents(t *testing.T) {
	t.Parallel()
	registries := map[string]*event.Registry{
		"stream":  NewStream("FakeSTT", &describingConnector{}, 16000).Events(),
		"segment": NewSegment("FakeSTT", &describingTranscriber{}, 16000).Events(),
	}
	for kind, r := range registries {
		for _, name := range []string{service.EventConnected, service.EventDisconnected} {
			if r.Add(name, func(context.Context, any, ...any) {}) == 0 {
				t.Errorf("%s service: %s is not registered", kind, name)
			}
		}
	}
}

// disconnectingConnector records each session it closes and each disconnect it
// is told of, in order.
type disconnectingConnector struct {
	mu  sync.Mutex
	log []string
}

func (c *disconnectingConnector) Connect(ctx context.Context, _ int) (Stream, error) {
	return &loggedStream{ctx: ctx, c: c}, nil
}

func (c *disconnectingConnector) DisconnectWebsocket(context.Context) { c.record("disconnect") }

func (c *disconnectingConnector) record(s string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.log = append(c.log, s)
}

func (c *disconnectingConnector) recorded() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.log)
}

type loggedStream struct {
	settingsStream
	c *disconnectingConnector
}

func (s *loggedStream) Close() error {
	s.c.record("close")
	return nil
}

// TestEveryDisconnectReachesTheConnector checks the connector is told of every
// disconnect, the one with no session open included, and after the session it
// had open is closed.
func TestEveryDisconnectReachesTheConnector(t *testing.T) {
	t.Parallel()
	conn := &disconnectingConnector{}
	svc := NewStream("FakeSTT", conn, 16000)

	_ = svc.DisconnectWebsocket(t.Context())
	if err := svc.ConnectWebsocket(t.Context()); err != nil {
		t.Fatalf("connect: %v", err)
	}
	_ = svc.DisconnectWebsocket(t.Context())

	if got, want := conn.recorded(), []string{"disconnect", "close", "disconnect"}; !slices.Equal(got, want) {
		t.Errorf("log = %v, want %v", got, want)
	}
}
