package responses

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/clock"
	events "github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/service/wsservice"
	"github.com/gojargo/jargo/workers"
)

// refusingWS is a Responses WebSocket endpoint that refuses its first
// handshakes, then answers every request with a short text reply.
type refusingWS struct {
	*httptest.Server
	mu     sync.Mutex
	dials  int
	refuse int
}

func newRefusingWS(t *testing.T, refuse int) *refusingWS {
	t.Helper()
	f := &refusingWS{refuse: refuse}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.dials++
		refused := f.refuse > 0
		if refused {
			f.refuse--
		}
		f.mu.Unlock()
		if refused {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = c.CloseNow() }()
		for {
			if _, _, err := c.Read(r.Context()); err != nil {
				return
			}
			for _, ev := range textTurn("Hello") {
				if c.Write(r.Context(), websocket.MessageText, []byte(ev)) != nil {
					return
				}
			}
		}
	}))
	t.Cleanup(f.Close)
	return f
}

func (f *refusingWS) url() string { return "ws" + strings.TrimPrefix(f.URL, "http") }

func (f *refusingWS) dialed() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.dials
}

// quickService is a WebSocket service on url whose reconnect backoff costs no
// real time.
func quickService(t *testing.T, url string) *LLMService {
	t.Helper()
	svc := NewLLM(Config{APIKey: "k", WSURL: url})
	svc.ws = llm.NewWebsocket(svc.Base, svc, wsservice.Config{
		ReconnectBackoffMinWait: time.Millisecond, ReconnectBackoffMaxWait: time.Millisecond,
	})
	t.Cleanup(svc.disconnect)
	return svc
}

// TestConnectsAtSetup checks the connection opens when the service is set up,
// so the first turn does not pay for the handshake.
func TestConnectsAtSetup(t *testing.T) {
	t.Parallel()
	srv := newRefusingWS(t, 0)
	svc := quickService(t, srv.url())

	if err := svc.Setup(t.Context(), processor.Setup{Clock: clock.NewSystem()}); err != nil {
		t.Fatalf("Setup: %v", err)
	}
	if got := srv.dialed(); got != 1 {
		t.Errorf("connections opened at setup = %d, want 1", got)
	}
	if !svc.Connected() {
		t.Error("Connected = false after setup, want the connection open")
	}
}

// TestDisconnectsWhenThePipelineEnds checks an EndFrame or a CancelFrame
// closes the connection, and that a send does not reopen it.
func TestDisconnectsWhenThePipelineEnds(t *testing.T) {
	t.Parallel()
	for _, f := range []frames.Frame{frames.NewEndFrame(), frames.NewCancelFrame()} {
		srv := newRefusingWS(t, 0)
		svc := quickService(t, srv.url())
		if err := svc.Setup(t.Context(), processor.Setup{Clock: clock.NewSystem()}); err != nil {
			t.Fatalf("Setup: %v", err)
		}
		_ = svc.ProcessFrame(t.Context(), f, processor.Downstream)
		if svc.Connected() {
			t.Errorf("%T: Connected = true, want the connection closed", f)
		}
		if err := svc.ws.Send(t.Context(), map[string]string{"type": "response.create"}); err != nil {
			t.Errorf("%T: Send = %v, want nothing sent and no error", f, err)
		}
		if got := srv.dialed(); got != 1 {
			t.Errorf("%T: connections opened = %d, want the one from setup alone", f, got)
		}
	}
}

// TestRefusedHandshakeIsRetried checks a refused handshake is retried with
// backoff before the turn gives up, so one refusal does not cost the reply.
func TestRefusedHandshakeIsRetried(t *testing.T) {
	t.Parallel()
	srv := newRefusingWS(t, 1)
	svc := quickService(t, srv.url())

	var text strings.Builder
	err := svc.Generate(context.Background(), userConvo("hi"), func(s string) error {
		text.WriteString(s)
		return nil
	})
	if err != nil || text.String() != "Hello" {
		t.Errorf("turn = (%q, %v) after %d dials, want Hello after a retry", text.String(), err, srv.dialed())
	}
}

// TestUnreachableEndpointMakesTheServiceUnusable checks an endpoint that keeps
// refusing is given up on after the reconnect attempts run out, and that doing
// so reports a permanent error, which leaves the service unusable rather than
// failing every turn forever.
func TestUnreachableEndpointMakesTheServiceUnusable(t *testing.T) {
	t.Parallel()
	srv := newRefusingWS(t, 1000)
	svc := quickService(t, srv.url())

	err := svc.Generate(context.Background(), userConvo("hi"), func(string) error { return nil })
	if !errors.Is(err, llm.ErrWebsocketNotConnected) {
		t.Errorf("Generate = %v, want ErrWebsocketNotConnected", err)
	}
	if got := srv.dialed(); got != wsservice.DefaultMaxRetries {
		t.Errorf("dialed %d times, want %d attempts", got, wsservice.DefaultMaxRetries)
	}
	if svc.Usable() {
		t.Error("Usable = true, want the service given up on")
	}
}

// TestDisconnectClosesTheConnectionGracefully checks closing the connection
// goes through the closing handshake, so the server sees a normal closure
// rather than the connection dropping, although its read loop is reading it.
func TestDisconnectClosesTheConnectionGracefully(t *testing.T) {
	t.Parallel()
	ended := make(chan error, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = c.CloseNow() }()
		for {
			if _, _, err := c.Read(r.Context()); err != nil {
				ended <- err
				return
			}
		}
	}))
	t.Cleanup(srv.Close)
	svc := quickService(t, "ws"+strings.TrimPrefix(srv.URL, "http"))
	if err := svc.Setup(t.Context(), processor.Setup{Clock: clock.NewSystem()}); err != nil {
		t.Fatalf("Setup: %v", err)
	}

	svc.disconnect()

	select {
	case err := <-ended:
		if got := websocket.CloseStatus(err); got != websocket.StatusNormalClosure {
			t.Errorf("the server saw the connection end with %v, want a normal closure", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the server never saw the connection end")
	}
}

// connectionProbe is a tool resource that records, when it is released,
// whether the service's connection was still open.
type connectionProbe struct {
	svc       *LLMService
	connected []bool
}

func (p *connectionProbe) CloseTools(context.Context) error {
	p.connected = append(p.connected, p.svc.Connected())
	return nil
}

// TestCleanupRunsRegisteredToolCleanupBeforeClosingClient checks registered
// tool resources are released while the connection is still available, and
// that the connection is closed once they are.
func TestCleanupRunsRegisteredToolCleanupBeforeClosingClient(t *testing.T) {
	t.Parallel()
	srv := newRefusingWS(t, 0)
	svc := quickService(t, srv.url())
	probe := &connectionProbe{svc: svc}
	if err := svc.RegisterFunction("test_tool", func(context.Context, llm.FunctionCallParams) error { return nil },
		llm.WithToolCleanup(probe)); err != nil {
		t.Fatal(err)
	}
	if err := svc.Setup(t.Context(), processor.Setup{Clock: clock.NewSystem()}); err != nil {
		t.Fatalf("Setup: %v", err)
	}

	if err := svc.Cleanup(t.Context()); err != nil {
		t.Fatalf("Cleanup: %v", err)
	}
	if !slices.Equal(probe.connected, []bool{true}) {
		t.Errorf("connected while the tool resource was released = %v, want [true]", probe.connected)
	}
	if svc.Connected() {
		t.Error("Connected = true after cleanup, want the connection closed")
	}
}

// TestDisconnectReportsTheMetricsInFlight checks closing the connection stops
// and reports what was being timed: an inference it cuts short will not.
func TestDisconnectReportsTheMetricsInFlight(t *testing.T) {
	t.Parallel()
	srv := newRefusingWS(t, 0)
	svc := quickService(t, srv.url())

	var mu sync.Mutex
	var ttfb, processing int
	started := make(chan struct{})
	worker := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{
		ReachedDownstreamFilter: pipeline.AnyFrame,
		Params: pipeline.Params{
			EnableUsageMetrics:      new(false),
			EnableMetrics:           new(true),
			SendInitialEmptyMetrics: new(false),
		},
	})
	events.On(&worker.Registry, pipeline.EventPipelineStarted, func(context.Context, *frames.StartFrame) {
		close(started)
	})
	events.On(&worker.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
		m, ok := f.(*frames.MetricsFrame)
		if !ok {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		for _, d := range m.Data {
			switch d.(type) {
			case frames.TTFBMetricsData:
				ttfb++
			case frames.ProcessingMetricsData:
				processing++
			}
		}
	})
	runDone := make(chan error, 1)
	go func() { runDone <- worker.Run(context.Background(), workers.Params{}) }()
	<-started

	ctx := context.Background()
	svc.StartProcessingMetrics(time.Time{})
	svc.StartTTFBMetrics(time.Time{})
	if err := svc.DisconnectWebsocket(ctx); err != nil {
		t.Fatalf("DisconnectWebsocket: %v", err)
	}

	worker.StopWhenDone()
	<-runDone
	mu.Lock()
	defer mu.Unlock()
	if ttfb != 1 || processing != 1 {
		t.Errorf("reported %d TTFB and %d processing measurements, want one of each", ttfb, processing)
	}
}
