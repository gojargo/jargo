package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

// Opening and closing the connection: what a caller canceled on the way leaves
// behind.

// hookedTransport runs hook inside the connect, before the transport it wraps
// connects, the way a server that is slow to answer holds a connect open.
type hookedTransport struct {
	mcpsdk.Transport
	hook func(ctx context.Context) error
}

func (t hookedTransport) Connect(ctx context.Context) (mcpsdk.Connection, error) {
	if err := t.hook(ctx); err != nil {
		return nil, err
	}
	return t.Transport.Connect(ctx)
}

// hookedClient is a client of pool whose next connect runs hook first. The
// client is not started.
func hookedClient(t *testing.T, hook func(ctx context.Context) error) (*Client, *serverPool) {
	t.Helper()
	pool := &serverPool{t: t}
	var hooked bool
	c := newClient(func(ctx context.Context) mcpsdk.Transport {
		tr := pool.dial(ctx)
		if hooked {
			return tr
		}
		hooked = true
		return hookedTransport{Transport: tr, hook: hook}
	}, Config{})
	t.Cleanup(func() { _ = c.Close() })
	return c, pool
}

// Canceling the caller of a connect stops the connect: a server that never
// answers would otherwise hold the transport, a spawned server process say,
// with nothing left able to reach it. The client then holds nothing, so the
// next listing connects afresh.
func TestCancelingTheCallerStopsAConnectInFlight(t *testing.T) {
	connecting := make(chan struct{})
	stopped := make(chan struct{})
	c, pool := hookedClient(t, func(ctx context.Context) error {
		close(connecting)
		<-ctx.Done() // a server that never answers
		close(stopped)
		return ctx.Err()
	})

	ctx, cancel := context.WithCancel(t.Context())
	listed := make(chan error, 1)
	go func() {
		_, err := c.Tools(ctx)
		listed <- err
	}()
	<-connecting
	cancel()

	select {
	case err := <-listed:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("Tools = %v, want the cancellation", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the canceled caller is still waiting on the connect")
	}
	select {
	case <-stopped:
	default:
		t.Error("the connect went on after its caller was canceled")
	}
	if held(c) != nil {
		t.Error("the client holds a session nobody asked for")
	}
	// Nothing is left for Close to do.
	if err := c.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}

	if _, err := c.Tools(t.Context()); err != nil {
		t.Fatalf("Tools after the canceled connect: %v", err)
	}
	if got := pool.dials(); got != 2 {
		t.Errorf("dials = %d, want a fresh connect", got)
	}
}

// A connect whose caller is canceled from inside it leaves no session open,
// whether the connect goes on to succeed or to fail: nobody is left to hand the
// session to, and a failure has nowhere to go.
func TestAConnectNobodyAwaitsLeavesNothingOpen(t *testing.T) {
	for name, fail := range map[string]bool{"connects": false, "fails": true} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			c, pool := hookedClient(t, func(context.Context) error {
				cancel()
				if fail {
					return errConnectFailed
				}
				return nil
			})

			if _, err := c.Tools(ctx); err == nil {
				t.Fatal("Tools succeeded for a caller canceled during its connect")
			}
			if held(c) != nil {
				t.Error("the client holds the session of a canceled caller")
			}
			if got := pool.openConnections(); got != 0 {
				t.Errorf("%d connections are still open", got)
			}
		})
	}
}

// A caller waiting for the client behind a connect that does not end leaves
// when it is canceled, as a waiter on an asyncio lock does.
func TestACallerWaitingBehindAConnectLeavesWhenCanceled(t *testing.T) {
	connecting := make(chan struct{})
	c, _ := hookedClient(t, func(ctx context.Context) error {
		close(connecting)
		<-ctx.Done()
		return ctx.Err()
	})
	first, cancelFirst := context.WithCancel(t.Context())
	defer cancelFirst()
	go func() { _, _ = c.Tools(first) }()
	<-connecting

	second, cancelSecond := context.WithCancel(t.Context())
	waited := make(chan error, 1)
	go func() { waited <- c.Start(second) }()
	cancelSecond()
	select {
	case err := <-waited:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("Start = %v, want the cancellation", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the canceled caller is still waiting for the client")
	}
}

// A tool call canceled while it waits on the server ends with its
// cancellation, which goes to the caller rather than to the model as a failed
// call, and the session it ran on is kept.
func TestACanceledToolCallReturnsItsCancellation(t *testing.T) {
	c, pool := pooledClient(t)
	inCall, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	pool.set(func(p *serverPool) {
		p.onCall = func() {
			close(inCall)
			<-release
		}
	})
	before := held(c)

	ctx, cancel := context.WithCancel(t.Context())
	called := make(chan error, 1)
	go func() {
		_, err := c.call(ctx, "greet", nil)
		called <- err
	}()
	<-inCall
	cancel()
	select {
	case err := <-called:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("call = %v, want the cancellation", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the canceled call is still waiting on the server")
	}
	if held(c) != before {
		t.Error("a canceled call dropped the session")
	}
}

// The initialize request names the client as the reference client does and
// advertises no capability it would have to honor, since the client answers
// none of the server's requests.
func TestInitializeNamesTheClientAndAdvertisesNoCapability(t *testing.T) {
	_, pool := pooledClient(t)
	pool.mu.Lock()
	params := pool.sessions[0].InitializeParams()
	pool.mu.Unlock()

	if info := params.ClientInfo; info == nil || info.Name != "mcp" || info.Version != "0.1.0" {
		t.Errorf("client info = %+v, want mcp 0.1.0", info)
	}
	caps, err := json.Marshal(params.Capabilities)
	if err != nil {
		t.Fatalf("marshal capabilities: %v", err)
	}
	// The SDK writes an empty roots object whatever it is told (its Roots field
	// is a struct, not a pointer), so that is the least it can send.
	if string(caps) != `{"roots":{}}` {
		t.Errorf("capabilities = %s, want none beyond the SDK's empty roots", caps)
	}
}

// Concurrent opens share one connection.
func TestConcurrentStartsOpenOneConnection(t *testing.T) {
	pool := &serverPool{t: t}
	c := newClient(pool.dial, Config{})
	t.Cleanup(func() { _ = c.Close() })

	errs := make(chan error, 3)
	for range 3 {
		go func() { errs <- c.Start(t.Context()) }()
	}
	for range 3 {
		if err := <-errs; err != nil {
			t.Fatalf("Start: %v", err)
		}
	}
	if got := pool.dials(); got != 1 {
		t.Errorf("dials = %d, want one connection", got)
	}
}

// An open and a close are taken in turn, so the one that reaches the client
// last decides. An open behind a close leaves a live session for the next
// call.
func TestAStartBehindACloseLeavesALiveSession(t *testing.T) {
	c, pool := pooledClient(t)
	closing, release := make(chan struct{}), make(chan struct{})
	pool.set(func(p *serverPool) {
		p.onClose = func() {
			close(closing)
			<-release
		}
	})
	closed := make(chan error, 1)
	go func() { closed <- c.Close() }()
	<-closing // the close holds the client
	started := make(chan error, 1)
	go func() { started <- c.Start(t.Context()) }()
	close(release)

	if err := <-closed; err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := <-started; err != nil {
		t.Fatalf("Start: %v", err)
	}
	if got := pool.dials(); got != 2 {
		t.Errorf("dials = %d, want the start to have connected again", got)
	}
	if out, err := c.call(t.Context(), "greet", nil); err != nil || out != "hello there" {
		t.Errorf("call = %q, %v; want the tool's output", out, err)
	}
}

// A close behind an open leaves nothing open, and a call after it fails
// without connecting.
func TestACloseBehindAStartLeavesNothingOpen(t *testing.T) {
	connecting, release := make(chan struct{}), make(chan struct{})
	c, pool := hookedClient(t, func(context.Context) error {
		close(connecting)
		<-release
		return nil
	})
	started := make(chan error, 1)
	go func() { started <- c.Start(t.Context()) }()
	<-connecting // the start holds the client
	closed := make(chan error, 1)
	go func() { closed <- c.Close() }()
	close(release)

	if err := <-started; err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := <-closed; err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := pool.openConnections(); got != 0 {
		t.Errorf("%d connections are still open", got)
	}
	if _, err := c.call(t.Context(), "greet", nil); !errors.Is(err, errNotConnected) {
		t.Errorf("call = %v, want it to report holding no session", err)
	}
	if got := pool.dials(); got != 1 {
		t.Errorf("dials = %d, want no connection behind the close", got)
	}
}
