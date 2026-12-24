package wsservice

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gojargo/jargo/service/wsutil"
)

// How failed handshakes hold back the next ones.

// backoffWait is the reconnect backoff the gate tests run with.
const backoffWait = 50 * time.Millisecond

// refusedWith is a handshake refused with 429, asking for retryAfter in
// Retry-After when it is not empty.
func refusedWith(retryAfter string) error {
	header := http.Header{}
	if retryAfter != "" {
		header.Set("Retry-After", retryAfter)
	}
	return &wsutil.HandshakeError{StatusCode: http.StatusTooManyRequests, Header: header, Err: errRefused}
}

// handshakes stands in for the dial, refusing the first failures handshakes.
type handshakes struct {
	failures int
	refusal  func() error
	times    []time.Time
	clk      *clock
}

func (h *handshakes) dial(context.Context) error {
	h.times = append(h.times, h.clk.Now())
	if len(h.times) <= h.failures {
		if h.refusal != nil {
			return h.refusal()
		}
		return refusedWith("")
	}
	return nil
}

// gateEnv is a Base under test, the dial it connects with, and what it
// reported.
type gateEnv struct {
	base *Base
	clk  *clock
	rec  *recorder
	hs   *handshakes
}

func newGateEnv(t *testing.T, failures int, refusal func() error) *gateEnv {
	t.Helper()
	clk := newClock()
	rec := newRecorder()
	b := New(&handler{usable: rec.Usable}, Config{
		ReconnectBackoffMinWait: backoffWait,
		ReconnectBackoffMaxWait: backoffWait,
	})
	b.now = clk.Now
	b.sleep = func(context.Context, time.Duration) {}
	return &gateEnv{base: b, clk: clk, rec: rec, hs: &handshakes{failures: failures, refusal: refusal, clk: clk}}
}

func (e *gateEnv) tryConnect(t *testing.T) error {
	t.Helper()
	return e.base.WebsocketConnect(t.Context(), e.rec.report, e.hs.dial)
}

func isRefusal(err error) bool {
	_, ok := errors.AsType[*wsutil.HandshakeError](err)
	return ok
}

func TestAFirstFailureIsRetriedAtOnce(t *testing.T) {
	e := newGateEnv(t, 1, nil)
	if err := e.tryConnect(t); !isRefusal(err) {
		t.Fatalf("first handshake = %v, want the refusal", err)
	}
	if err := e.tryConnect(t); err != nil {
		t.Fatalf("second handshake = %v, want it made at once", err)
	}
	if len(e.hs.times) != 2 {
		t.Errorf("%d handshakes, want 2", len(e.hs.times))
	}
}

func TestASecondFailureHoldsBackTheNextUntilTheBackoffPasses(t *testing.T) {
	e := newGateEnv(t, 2, nil)
	for i := range 2 {
		if err := e.tryConnect(t); !isRefusal(err) {
			t.Fatalf("handshake %d = %v, want the refusal", i+1, err)
		}
	}
	if err := e.tryConnect(t); !errors.Is(err, ErrConnectDeferred) {
		t.Fatalf("third attempt = %v, want ErrConnectDeferred", err)
	}
	if len(e.hs.times) != 2 {
		t.Fatalf("%d handshakes, want the third held back", len(e.hs.times))
	}

	e.clk.advance(backoffWait)
	if err := e.tryConnect(t); err != nil {
		t.Fatalf("attempt after the backoff = %v, want it made", err)
	}
	if len(e.hs.times) != 3 {
		t.Errorf("%d handshakes, want 3", len(e.hs.times))
	}
}

func TestHandshakesStopAfterTheMaximumFailuresInARow(t *testing.T) {
	e := newGateEnv(t, 100, nil)
	for i := range ConnectMaxFailures {
		if err := e.tryConnect(t); !isRefusal(err) {
			t.Fatalf("handshake %d = %v, want the refusal", i+1, err)
		}
		e.clk.advance(backoffWait)
	}
	if err := e.tryConnect(t); !errors.Is(err, ErrConnectDeferred) {
		t.Fatalf("attempt after giving up = %v, want ErrConnectDeferred", err)
	}

	if len(e.hs.times) != ConnectMaxFailures {
		t.Errorf("%d handshakes, want %d", len(e.hs.times), ConnectMaxFailures)
	}
	if e.rec.Usable() {
		t.Error("the service is still usable after giving up")
	}
	e.rec.mu.Lock()
	permanent := e.rec.permanent[len(e.rec.permanent)-1]
	e.rec.mu.Unlock()
	if !permanent {
		t.Error("giving up was not reported as permanent")
	}
	if last := e.rec.last(); !strings.Contains(last, "failed to connect 6 times in a row") {
		t.Errorf("reported %q, want the give-up", last)
	}
}

func TestARetryAfterLongerThanTheBackoffIsWaitedOut(t *testing.T) {
	e := newGateEnv(t, 1, func() error { return refusedWith("1") })
	_ = e.tryConnect(t)
	if wait := e.base.handshakeWait(); wait <= 900*time.Millisecond {
		t.Errorf("wait = %v, want the second Retry-After asks", wait)
	}
}

func TestARetryAfterIsCapped(t *testing.T) {
	e := newGateEnv(t, 1, func() error { return refusedWith("3600") })
	_ = e.tryConnect(t)
	if wait := e.base.handshakeWait(); wait > ConnectMaxRetryAfter {
		t.Errorf("wait = %v, want at most %v", wait, ConnectMaxRetryAfter)
	}
}

func TestASuccessfulHandshakeStartsTheCountOver(t *testing.T) {
	e := newGateEnv(t, 2, nil)
	for range 3 {
		_ = e.tryConnect(t)
		e.clk.advance(backoffWait)
	}
	if len(e.hs.times) != 3 {
		t.Errorf("%d handshakes, want 3", len(e.hs.times))
	}
	e.base.mu.Lock()
	defer e.base.mu.Unlock()
	if e.base.handshakeFailures != 0 || !e.base.handshakeNotBefore.IsZero() {
		t.Errorf("failures = %d, not before = %v; want the count started over",
			e.base.handshakeFailures, e.base.handshakeNotBefore)
	}
}

func TestMakingTheServiceUsableAgainStartsTheCountOver(t *testing.T) {
	e := newGateEnv(t, ConnectMaxFailures, nil)
	for range ConnectMaxFailures {
		_ = e.tryConnect(t)
		e.clk.advance(backoffWait)
	}
	if e.rec.Usable() {
		t.Fatal("the service is still usable after giving up")
	}

	e.rec.SetUsable(t.Context(), true)
	if err := e.tryConnect(t); err != nil {
		t.Fatalf("attempt once usable = %v, want it made", err)
	}
	e.base.mu.Lock()
	defer e.base.mu.Unlock()
	if e.base.handshakeFailures != 0 {
		t.Errorf("failures = %d, want 0", e.base.handshakeFailures)
	}
}

func TestReceiveLoopReconnectsAreNotHeldBackButCount(t *testing.T) {
	e := newGateEnv(t, 2, nil)
	_ = e.tryConnect(t)
	_ = e.tryConnect(t)
	// Set by the receive loop around its reconnects.
	e.base.beginReconnect()
	defer e.base.endReconnect()
	if err := e.tryConnect(t); err != nil {
		t.Fatalf("reconnect = %v, want it made within the backoff", err)
	}
	if len(e.hs.times) != 3 {
		t.Errorf("%d handshakes, want 3", len(e.hs.times))
	}
}

func TestConnectAndDisconnectCyclesDoNotStartTheCountOver(t *testing.T) {
	e := newGateEnv(t, 100, nil)
	for range ConnectMaxFailures + 2 {
		e.base.Disconnect()
		e.base.Connect()
		_ = e.tryConnect(t)
		e.clk.advance(backoffWait)
	}
	if len(e.hs.times) != ConnectMaxFailures {
		t.Errorf("%d handshakes, want %d", len(e.hs.times), ConnectMaxFailures)
	}
}

func TestConnectHeldBackFollowsTheGate(t *testing.T) {
	e := newGateEnv(t, ConnectMaxFailures, nil)
	check := func(step string, want bool) {
		t.Helper()
		if got := e.base.ConnectHeldBack(); got != want {
			t.Errorf("%s: held back = %v, want %v", step, got, want)
		}
	}
	check("before any handshake", false)
	_ = e.tryConnect(t)
	check("after one failure", false)
	_ = e.tryConnect(t)
	check("after two failures", true)
	e.clk.advance(backoffWait)
	check("after the backoff", false)

	for range ConnectMaxFailures - 2 {
		_ = e.tryConnect(t)
		e.clk.advance(backoffWait)
	}
	check("after giving up", true)

	e.rec.SetUsable(t.Context(), true)
	check("once usable again", false)
}

func TestAReceiveLoopReconnectWaitsOutARetryAfter(t *testing.T) {
	e := newGateEnv(t, 1, func() error { return refusedWith("5") })
	_ = e.tryConnect(t)
	var waits []time.Duration
	e.base.sleep = func(_ context.Context, d time.Duration) { waits = append(waits, d) }
	e.base.handler = &handler{connect: func(int) error { return e.tryConnect(t) }}

	// Set by the receive loop around its reconnects.
	e.base.beginReconnect()
	defer e.base.endReconnect()
	if _, err := e.base.reconnectWebsocket(t.Context(), 1); err != nil {
		t.Fatalf("reconnect = %v", err)
	}
	if len(waits) != 1 || waits[0] <= 4900*time.Millisecond || waits[0] > 5*time.Second {
		t.Errorf("waits = %v, want one of the 5 s Retry-After asked", waits)
	}
	if len(e.hs.times) != 2 {
		t.Errorf("%d handshakes, want 2", len(e.hs.times))
	}
}

// A dial with the options, under a context carrying the gate, is held back
// like one through WebsocketConnect, and counted once.
func TestTheGateAContextCarriesHoldsBackADial(t *testing.T) {
	e := newGateEnv(t, 100, nil)
	ctx := WithConnectGate(t.Context(), e.base, e.rec.report)
	for range 2 {
		if err := gated(ctx, e.hs.dial); !isRefusal(err) {
			t.Fatalf("gated dial = %v, want the refusal", err)
		}
	}
	if err := gated(ctx, e.hs.dial); !errors.Is(err, ErrConnectDeferred) {
		t.Fatalf("third gated dial = %v, want ErrConnectDeferred", err)
	}
	// A dial already going through the gate is not counted again by a gate its
	// context carries.
	e.clk.advance(backoffWait)
	_ = e.base.WebsocketConnect(ctx, e.rec.report, func(ctx context.Context) error { return gated(ctx, e.hs.dial) })
	e.base.mu.Lock()
	defer e.base.mu.Unlock()
	if e.base.handshakeFailures != 3 {
		t.Errorf("failures = %d, want 3: one per handshake", e.base.handshakeFailures)
	}
}

// Only the seconds form of Retry-After is read: a first failure naming a date is
// retried at once, as any first failure is.
func TestARetryAfterDateIsIgnored(t *testing.T) {
	e := newGateEnv(t, 1, func() error { return refusedWith("Wed, 21 Oct 2026 07:28:00 GMT") })
	if err := e.tryConnect(t); !isRefusal(err) {
		t.Fatalf("first handshake = %v, want the refusal", err)
	}
	if wait := e.base.handshakeWait(); wait != 0 {
		t.Errorf("wait = %v, want none", wait)
	}
	if err := e.tryConnect(t); err != nil {
		t.Fatalf("second handshake = %v, want it made at once", err)
	}
	if len(e.hs.times) != 2 {
		t.Errorf("%d handshakes, want 2", len(e.hs.times))
	}
}

// The receive loop's failed reconnects and the first connect's add up to giving
// up, and the reconnects stop there.
func TestReceiveLoopReconnectsCountTowardTheLimit(t *testing.T) {
	e := newGateEnv(t, 100, nil)
	e.base.sleep = func(_ context.Context, d time.Duration) { e.clk.advance(d) }
	e.base.handler = &handler{connect: func(int) error { return e.tryConnect(t) }, usable: e.rec.Usable}
	_ = e.tryConnect(t)

	if e.base.TryReconnect(t.Context(), e.rec.report) {
		t.Fatal("reconnected against a server refusing every handshake")
	}

	if len(e.hs.times) != ConnectMaxFailures {
		t.Errorf("%d handshakes, want %d", len(e.hs.times), ConnectMaxFailures)
	}
	want := []string{
		"reconnection attempt 1 failed", "reconnection attempt 2 failed",
		"reconnection attempt 3 failed", "reconnection attempt 4 failed",
		"failed to connect 6 times in a row", "reconnection attempt 5 failed",
	}
	got := e.rec.all()
	if len(got) != len(want) {
		t.Fatalf("reported %q, want %q", got, want)
	}
	for i, prefix := range want {
		if !strings.HasPrefix(got[i], prefix) {
			t.Errorf("report %d = %q, want %q", i, got[i], prefix)
		}
	}
	if e.rec.Usable() {
		t.Error("the service is still usable after giving up")
	}
}

// A sleep may end just before its deadline: the reconnect connects all the same.
func TestAReceiveLoopReconnectThatWakesEarlyIsNotHeldBack(t *testing.T) {
	e := newGateEnv(t, 1, func() error { return refusedWith("10") })
	_ = e.tryConnect(t)
	e.base.sleep = func(_ context.Context, d time.Duration) { e.clk.advance(d - time.Millisecond) }
	e.base.handler = &handler{connect: func(int) error { return e.tryConnect(t) }}

	if !e.base.TryReconnect(t.Context(), e.rec.report) {
		t.Fatalf("the reconnect failed: %q", e.rec.all())
	}
	if len(e.hs.times) != 2 {
		t.Fatalf("%d handshakes, want 2", len(e.hs.times))
	}
	if waited := e.hs.times[1].Sub(e.hs.times[0]); waited != 10*time.Second-time.Millisecond {
		t.Errorf("the reconnect came after %v, want it as the sleep ended", waited)
	}
}

// A handshake given up on because its caller was canceled did not fail, however
// many there are in a row; one that ran out of time did.
func TestACanceledHandshakeIsNotCounted(t *testing.T) {
	e := newGateEnv(t, 0, nil)
	for range ConnectMaxFailures + 1 {
		ctx, cancel := context.WithCancel(t.Context())
		err := e.base.WebsocketConnect(ctx, e.rec.report, func(ctx context.Context) error {
			cancel()
			return ctx.Err()
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled handshake = %v, want the cancellation", err)
		}
	}
	if e.base.ConnectHeldBack() || !e.rec.Usable() || len(e.rec.all()) != 0 {
		t.Errorf("held back = %v, usable = %v, reported %q; want the cancellations to leave no trace",
			e.base.ConnectHeldBack(), e.rec.Usable(), e.rec.all())
	}

	ctx, cancel := context.WithTimeout(t.Context(), 0)
	defer cancel()
	_ = e.base.WebsocketConnect(ctx, e.rec.report, func(ctx context.Context) error { return ctx.Err() })
	e.base.mu.Lock()
	defer e.base.mu.Unlock()
	if e.base.handshakeFailures != 1 {
		t.Errorf("failures = %d after a handshake that timed out, want 1", e.base.handshakeFailures)
	}
}
