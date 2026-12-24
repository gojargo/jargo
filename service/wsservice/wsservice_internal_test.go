package wsservice

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/retry"
	"github.com/gojargo/jargo/service/wsutil"
)

// Static failures for the tests to hand back, so each one names what broke.
//
//nolint:gochecknoglobals // sentinel errors
var (
	errBroke    = errors.New("something broke")
	errDialFail = errors.New("fail")
	errRefused  = errors.New("connection refused")
)

// clock is a stand-in for the wall clock, so a test can say how long a
// connection lasted rather than wait for it to last that long.
type clock struct {
	mu  sync.Mutex
	now time.Time
}

func newClock() *clock {
	return &clock{now: time.Date(2026, time.August, 3, 12, 0, 0, 0, time.UTC)}
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *clock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// handler is a Handler whose every step is scripted by the test.
type handler struct {
	mu sync.Mutex

	// receive is what ReceiveMessages does on its call'th call, counting from
	// one. Returning nil stands for the peer closing the connection gracefully.
	receive func(call int) error
	// connect is what ConnectWebsocket returns on its call'th call.
	connect func(call int) error
	// live is what Connected reports. A redial that leaves nothing behind is
	// how a service reports a dial it could not complete.
	live func() bool
	// usable is what Usable reports; nil means the service can still work.
	usable func() bool

	receiveCalls    int
	connectCalls    int
	disconnectCalls int
}

func (h *handler) ConnectWebsocket(context.Context) error {
	h.mu.Lock()
	h.connectCalls++
	call := h.connectCalls
	fn := h.connect
	h.mu.Unlock()
	if fn == nil {
		return nil
	}
	return fn(call)
}

func (h *handler) DisconnectWebsocket(context.Context) error {
	h.mu.Lock()
	h.disconnectCalls++
	h.mu.Unlock()
	return nil
}

func (h *handler) ReceiveMessages(context.Context) error {
	h.mu.Lock()
	h.receiveCalls++
	call := h.receiveCalls
	fn := h.receive
	h.mu.Unlock()
	if fn == nil {
		return nil
	}
	return fn(call)
}

func (h *handler) Connected() bool {
	h.mu.Lock()
	fn := h.live
	h.mu.Unlock()
	if fn == nil {
		return true
	}
	return fn()
}

func (h *handler) Usable() bool {
	h.mu.Lock()
	fn := h.usable
	h.mu.Unlock()
	if fn == nil {
		return true
	}
	return fn()
}

func (h *handler) counts() (receive, connect, disconnect int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.receiveCalls, h.connectCalls, h.disconnectCalls
}

// recorder collects what the base reported to the pipeline. It reports through
// a real processor, the way a service does, so the category is settled and the
// usability verdict is in by the time the base reads it back.
type recorder struct {
	*processor.Base
	mu        sync.Mutex
	messages  []string
	permanent []bool
}

func newRecorder() *recorder {
	r := &recorder{}
	r.Base = processor.New("Recorder", r)
	return r
}

func (r *recorder) report(ctx context.Context, ef *frames.ErrorFrame, forceTreatAsPermanent bool) {
	r.mu.Lock()
	r.messages = append(r.messages, ef.Error)
	r.permanent = append(r.permanent, forceTreatAsPermanent)
	r.mu.Unlock()
	r.PushErrorFrame(ctx, ef, forceTreatAsPermanent)
}

func (r *recorder) all() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.messages...)
}

func (r *recorder) last() string {
	all := r.all()
	if len(all) == 0 {
		return ""
	}
	return all[len(all)-1]
}

// newTestBase builds a Base whose backoff costs no wall-clock time and whose
// clock the test drives.
func newTestBase(t *testing.T, h *handler, clk *clock) *Base {
	t.Helper()
	b := New(h, Config{})
	b.now = clk.Now
	b.sleep = func(context.Context, time.Duration) {}
	b.random = func() float64 { return 0 }
	return b
}

func closeErr(code websocket.StatusCode, reason string) error {
	return websocket.CloseError{Code: code, Reason: reason}
}

// The receive loop, and what it makes of each way a connection can end.

// A peer closing the connection gracefully, with a normal closure or going
// away, is the server closing it while the call carries on: the connection is
// restored, as when the read ends with no error at all.
func TestGracefulCloseCodesTriggerReconnect(t *testing.T) {
	t.Parallel()

	for _, code := range []websocket.StatusCode{
		websocket.StatusNormalClosure, websocket.StatusGoingAway,
	} {
		t.Run(code.String(), func(t *testing.T) {
			t.Parallel()

			h := &handler{}
			rec := newRecorder()
			b := newTestBase(t, h, newClock())
			h.receive = func(call int) error {
				if call == 1 {
					return closeErr(code, "closing")
				}
				b.Disconnect()
				return nil
			}

			b.ReceiveTaskHandler(t.Context(), rec.report)

			receives, connects, _ := h.counts()
			if receives != 2 {
				t.Errorf("read %d times, want 2", receives)
			}
			if connects != 1 {
				t.Errorf("redialed %d times, want 1", connects)
			}
			if got := rec.all(); len(got) != 0 {
				t.Errorf("reported %v, want nothing reported for a restored connection", got)
			}
		})
	}
}

func TestCloseWithErrorTriggersReconnect(t *testing.T) {
	t.Parallel()

	h := &handler{}
	rec := newRecorder()
	b := newTestBase(t, h, newClock())
	h.receive = func(call int) error {
		if call == 1 {
			return closeErr(websocket.StatusAbnormalClosure, "Abnormal closure")
		}
		b.Disconnect()
		return nil
	}

	b.ReceiveTaskHandler(t.Context(), rec.report)

	receives, connects, _ := h.counts()
	if receives != 2 {
		t.Errorf("read %d times, want 2", receives)
	}
	if connects != 1 {
		t.Errorf("redialed %d times, want 1", connects)
	}
}

func TestGracefulServerCloseTriggersReconnect(t *testing.T) {
	t.Parallel()

	h := &handler{}
	rec := newRecorder()
	b := newTestBase(t, h, newClock())
	h.receive = func(call int) error {
		if call > 1 {
			b.Disconnect()
		}
		return nil
	}

	b.ReceiveTaskHandler(t.Context(), rec.report)

	receives, connects, _ := h.counts()
	if receives != 2 {
		t.Errorf("read %d times, want 2", receives)
	}
	if connects != 1 {
		t.Errorf("redialed %d times, want 1", connects)
	}
}

func TestGeneralErrorTriggersReconnect(t *testing.T) {
	t.Parallel()

	h := &handler{}
	rec := newRecorder()
	b := newTestBase(t, h, newClock())
	h.receive = func(call int) error {
		if call == 1 {
			return errBroke
		}
		b.Disconnect()
		return nil
	}

	b.ReceiveTaskHandler(t.Context(), rec.report)

	receives, connects, _ := h.counts()
	if receives != 2 {
		t.Errorf("read %d times, want 2", receives)
	}
	if connects != 1 {
		t.Errorf("redialed %d times, want 1", connects)
	}
}

// Retrying a server that will not answer.

func TestReconnectSucceedsOnLaterAttempt(t *testing.T) {
	t.Parallel()

	h := &handler{connect: func(call int) error {
		if call < 3 {
			return errDialFail
		}
		return nil
	}}
	rec := newRecorder()
	b := newTestBase(t, h, newClock())

	if !b.TryReconnect(t.Context(), rec.report) {
		t.Fatal("reconnect gave up despite the third attempt succeeding")
	}
	if _, connects, _ := h.counts(); connects != 3 {
		t.Errorf("redialed %d times, want 3", connects)
	}
}

func TestReconnectExhaustedReportsTheFailure(t *testing.T) {
	t.Parallel()

	h := &handler{connect: func(int) error { return errRefused }}
	rec := newRecorder()
	b := newTestBase(t, h, newClock())

	if b.TryReconnect(t.Context(), rec.report) {
		t.Fatal("reconnect claimed success with every attempt failing")
	}
	if _, connects, _ := h.counts(); connects != DefaultMaxRetries {
		t.Errorf("redialed %d times, want %d", connects, DefaultMaxRetries)
	}
	if last := rec.last(); !strings.Contains(last, "connection refused") {
		t.Errorf("final report %q does not name the failure that caused it", last)
	}
}

// A redial that reports its failure by leaving no connection behind, rather than
// by returning an error, still counts as a failed attempt.
func TestReconnectExhaustedWhenRedialLeavesNoConnection(t *testing.T) {
	t.Parallel()

	h := &handler{live: func() bool { return false }}
	rec := newRecorder()
	b := newTestBase(t, h, newClock())

	if b.TryReconnect(t.Context(), rec.report) {
		t.Fatal("reconnect claimed success with no connection to show for it")
	}
	if got := len(rec.all()); got != DefaultMaxRetries+1 {
		t.Errorf("reported %d times, want %d: one per attempt plus one for giving up", got, DefaultMaxRetries+1)
	}
	if last := rec.last(); !strings.Contains(last, "failed to reconnect after 5 attempts") {
		t.Errorf("final report %q does not say the retrying ran out", last)
	}
	if first := rec.all()[0]; !strings.Contains(first, ErrVerification.Error()) {
		t.Errorf("first report %q does not say the redial left nothing behind", first)
	}
}

// A connection that keeps dying the instant it is established.

func TestQuickFailuresEndTheRetrying(t *testing.T) {
	t.Parallel()

	clk := newClock()
	h := &handler{receive: func(int) error {
		// The connection dies at once, so no time passes before it fails.
		return closeErr(websocket.StatusPolicyViolation, "Invalid API key")
	}}
	rec := newRecorder()
	b := newTestBase(t, h, clk)

	b.ReceiveTaskHandler(t.Context(), rec.report)

	receives, _, _ := h.counts()
	if receives != b.tracker.MaxConsecutiveFailures() {
		t.Errorf("read %d times, want %d: one per tolerated instant failure",
			receives, b.tracker.MaxConsecutiveFailures())
	}
	reported := rec.all()
	if len(reported) != 1 {
		t.Fatalf("reported %v, want a single report saying the retrying stopped", reported)
	}
	if !strings.Contains(reported[0], "failed 3 times immediately after connecting") {
		t.Errorf("report %q does not say why the retrying stopped", reported[0])
	}
}

func TestStableConnectionResetsTheQuickFailureStreak(t *testing.T) {
	t.Parallel()

	clk := newClock()
	// How long each connection lasts before it fails. The third outlives the
	// stable duration, so the streak before it does not count towards the
	// three that end the retrying.
	lifetimes := []time.Duration{0, time.Second, 10 * time.Second, time.Second, time.Second, time.Second}
	h := &handler{receive: func(call int) error {
		if call <= len(lifetimes) {
			clk.advance(lifetimes[call-1])
		}
		return closeErr(websocket.StatusAbnormalClosure, "Abnormal closure")
	}}
	rec := newRecorder()
	b := newTestBase(t, h, clk)

	b.ReceiveTaskHandler(t.Context(), rec.report)

	if receives, _, _ := h.counts(); receives != len(lifetimes) {
		t.Errorf("read %d times, want %d: the stable connection restarts the count",
			receives, len(lifetimes))
	}
	if got := rec.all(); len(got) != 1 {
		t.Errorf("reported %v, want a single report saying the retrying stopped", got)
	}
}

// Lifecycle and guards.

func TestDeliberateDisconnectPreventsReconnection(t *testing.T) {
	t.Parallel()

	h := &handler{receive: func(int) error {
		return closeErr(websocket.StatusAbnormalClosure, "Abnormal closure")
	}}
	rec := newRecorder()
	b := newTestBase(t, h, newClock())
	b.Disconnect()

	b.ReceiveTaskHandler(t.Context(), rec.report)

	if got := rec.all(); len(got) != 0 {
		t.Errorf("reported %v, want nothing reported for a disconnect we asked for", got)
	}
	if _, connects, _ := h.counts(); connects != 0 {
		t.Errorf("redialed %d times, want none while disconnecting", connects)
	}
}

// A read that failed because the session ended is not a lost connection: the
// context it would redial on is already finished, so every attempt would fail
// and say so in the log.
func TestEndedSessionPreventsReconnection(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	h := &handler{receive: func(int) error {
		cancel()
		return ctx.Err()
	}}
	rec := newRecorder()
	b := newTestBase(t, h, newClock())

	b.ReceiveTaskHandler(ctx, rec.report)

	if got := rec.all(); len(got) != 0 {
		t.Errorf("reported %v, want nothing reported for a session that ended", got)
	}
	if _, connects, _ := h.counts(); connects != 0 {
		t.Errorf("redialed %d times, want none after the session ended", connects)
	}
}

func TestConnectResetsState(t *testing.T) {
	t.Parallel()

	b := newTestBase(t, &handler{}, newClock())
	b.Disconnect()
	b.tracker.Record(time.Second)
	b.tracker.Record(time.Second)

	b.Connect()

	if b.Disconnecting() {
		t.Error("connecting left the service marked as disconnecting")
	}
	if got := b.tracker.Count(); got != 0 {
		t.Errorf("quick-failure streak after connecting: got %d, want 0", got)
	}
}

func TestReconnectRefusesToRunTwiceAtOnce(t *testing.T) {
	t.Parallel()

	h := &handler{}
	rec := newRecorder()
	b := newTestBase(t, h, newClock())
	// A reconnect entered from within a reconnect is the concurrent attempt the
	// guard exists to refuse.
	var inner bool
	h.connect = func(int) error {
		inner = b.TryReconnect(t.Context(), rec.report)
		return nil
	}

	if !b.TryReconnect(t.Context(), rec.report) {
		t.Fatal("the outer reconnect failed")
	}
	if inner {
		t.Error("a second reconnect ran while the first was still going")
	}
}

// Sending, and the reconnect behind it.

// A handshake the server refused ends the retrying at once: it will refuse the
// next dial the same way, so redialing only delays the news. Reporting the first
// rejection is what costs the service its usability, and the base abandons the
// remaining attempts on that verdict rather than on a rule of its own.
func TestPermanentRefusalStopsRetrying(t *testing.T) {
	t.Parallel()

	refused := &wsutil.HandshakeError{StatusCode: 401, Err: errRefused}
	rec := newRecorder()
	h := &handler{connect: func(int) error { return refused }, usable: rec.Usable}
	b := newTestBase(t, h, newClock())

	if b.TryReconnect(t.Context(), rec.report) {
		t.Fatal("reconnect claimed success against a refused handshake")
	}
	if _, connects, _ := h.counts(); connects != 1 {
		t.Errorf("redialed %d times, want 1: a refusal is not worth repeating", connects)
	}
	if rec.Usable() {
		t.Error("rejected credentials should have cost the service its usability")
	}
	if last := rec.last(); !strings.Contains(last, "401") {
		t.Errorf("final report %q does not say what the refusal was", last)
	}
}

// A service that cannot do its job is not reconnected at all: redialing cannot
// fix whatever stopped it working.
func TestAnUnusableServiceDoesNotReconnect(t *testing.T) {
	t.Parallel()

	rec := newRecorder()
	rec.SetUsable(t.Context(), false)
	h := &handler{usable: rec.Usable}
	b := newTestBase(t, h, newClock())

	if b.TryReconnect(t.Context(), rec.report) {
		t.Fatal("reconnect claimed success for a service that cannot work")
	}
	if _, connects, _ := h.counts(); connects != 0 {
		t.Errorf("redialed %d times, want 0", connects)
	}
}

// Only the error that gives up says the service can no longer be given work: a
// failed attempt on its own is still worth retrying.
func TestOnlyGivingUpReportsTheServiceAsSpent(t *testing.T) {
	t.Parallel()

	failed := &wsutil.HandshakeError{StatusCode: 503, Err: errRefused}
	rec := newRecorder()
	h := &handler{connect: func(int) error { return failed }, usable: rec.Usable}
	b := newTestBase(t, h, newClock())
	b.maxRetries = 2

	b.TryReconnect(t.Context(), rec.report)

	rec.mu.Lock()
	got := append([]bool(nil), rec.permanent...)
	rec.mu.Unlock()
	want := []bool{false, false, true}
	if len(got) != len(want) {
		t.Fatalf("reported %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("reported %v, want %v", got, want)
		}
	}
	if rec.Usable() {
		t.Error("a service out of attempts should not be given more work")
	}
}

// A transient refusal uses every attempt: the server may not refuse the next one.
func TestTransientFailuresUseEveryAttempt(t *testing.T) {
	t.Parallel()

	failed := &wsutil.HandshakeError{StatusCode: 503, Err: errRefused}
	rec := newRecorder()
	h := &handler{connect: func(int) error { return failed }, usable: rec.Usable}
	b := newTestBase(t, h, newClock())
	b.maxRetries = 2

	b.TryReconnect(t.Context(), rec.report)

	if _, connects, _ := h.counts(); connects != 2 {
		t.Errorf("redialed %d times, want 2", connects)
	}
}

// A refusal the server may not repeat is retried like any other failure.
func TestServerErrorIsRetried(t *testing.T) {
	t.Parallel()

	failed := &wsutil.HandshakeError{StatusCode: 503, Err: errRefused}
	h := &handler{connect: func(int) error { return failed }}
	b := newTestBase(t, h, newClock())

	if b.TryReconnect(t.Context(), nil) {
		t.Fatal("reconnect claimed success with every attempt failing")
	}
	if _, connects, _ := h.counts(); connects != DefaultMaxRetries {
		t.Errorf("redialed %d times, want %d: a server-side failure may not repeat", connects, DefaultMaxRetries)
	}
}

// TestReconnectBackoffBoundsAreConfigurable covers the waits between redials
// being the caller's to set: a provider that refuses a burst wants a longer
// ceiling than one that merely dropped the socket.
func TestReconnectBackoffBoundsAreConfigurable(t *testing.T) {
	t.Parallel()

	var waits []time.Duration
	h := &handler{connect: func(int) error { return errRefused }}
	b := New(h, Config{
		MaxRetries:              4,
		ReconnectBackoffMinWait: 20 * time.Millisecond,
		ReconnectBackoffMaxWait: 50 * time.Millisecond,
	})
	b.now = newClock().Now
	b.sleep = func(_ context.Context, d time.Duration) { waits = append(waits, d) }

	b.TryReconnect(t.Context(), newRecorder().report)

	if len(waits) == 0 {
		t.Fatal("no backoff was waited out")
	}
	for _, w := range waits {
		if w < 20*time.Millisecond || w > 50*time.Millisecond {
			t.Errorf("wait = %s, want it within the configured 20ms to 50ms", w)
		}
	}
}

// TestReconnectStopsWhenCanceledDuringTheBackoff covers the session ending while
// a reconnect waits out its backoff. The retrying stops there, with no further
// redial and no report: the connection did not fail, the session was stopped.
func TestReconnectStopsWhenCanceledDuringTheBackoff(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	h := &handler{connect: func(int) error { return errRefused }}
	rec := newRecorder()
	b := newTestBase(t, h, newClock())
	b.sleep = func(context.Context, time.Duration) { cancel() }

	if b.TryReconnect(ctx, rec.report) {
		t.Fatal("reconnect claimed success with the session stopped")
	}
	if _, connects, _ := h.counts(); connects != 1 {
		t.Errorf("redialed %d times, want 1: nothing is redialed once the session ends", connects)
	}
	if got := rec.all(); len(got) != 1 {
		t.Errorf("reported %v, want only the failed attempt and no report of giving up", got)
	}
}

// TestReconnectStopsWhenCanceledDuringARedial covers the session ending while a
// redial is in flight. The redial fails because it was stopped, which is not a
// failed attempt to report.
func TestReconnectStopsWhenCanceledDuringARedial(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	h := &handler{connect: func(int) error {
		cancel()
		return context.Canceled
	}}
	rec := newRecorder()
	b := newTestBase(t, h, newClock())

	if b.TryReconnect(ctx, rec.report) {
		t.Fatal("reconnect claimed success with the session stopped")
	}
	if _, connects, _ := h.counts(); connects != 1 {
		t.Errorf("redialed %d times, want 1", connects)
	}
	if got := rec.all(); len(got) != 0 {
		t.Errorf("reported %v, want nothing for a redial the session stopped", got)
	}
}

// reconnectWaits runs a reconnect that fails every attempt and returns the waits
// it asked for, with every jitter drawn falling part of the way into its range.
func reconnectWaits(t *testing.T, cfg Config, part float64) []time.Duration {
	t.Helper()
	var waits []time.Duration
	b := New(&handler{connect: func(int) error { return errRefused }}, cfg)
	b.now = newClock().Now
	b.sleep = func(_ context.Context, d time.Duration) { waits = append(waits, d) }
	b.random = func() float64 { return part }
	if b.TryReconnect(t.Context(), newRecorder().report) {
		t.Fatal("reconnect claimed success with every attempt failing")
	}
	return waits
}

// The wait starts at half a second and doubles, up to half of it more is added
// at random, and the last attempt is not waited after.
func TestReconnectBackoffDoublesFromHalfASecond(t *testing.T) {
	t.Parallel()
	const ms = time.Millisecond
	for _, tc := range []struct {
		name string
		cfg  Config
		part float64
		want []time.Duration
	}{
		{"no jitter", Config{}, 0, []time.Duration{500 * ms, 1000 * ms, 2000 * ms, 4000 * ms}},
		{"most jitter", Config{}, 1, []time.Duration{750 * ms, 1500 * ms, 3000 * ms, 6000 * ms}},
		{
			"capped",
			Config{ReconnectBackoffMinWait: time.Second, ReconnectBackoffMaxWait: 2500 * ms},
			1,
			[]time.Duration{1500 * ms, 2500 * ms, 2500 * ms, 2500 * ms},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := reconnectWaits(t, tc.cfg, tc.part); !slices.Equal(got, tc.want) {
				t.Errorf("waits = %v, want %v", got, tc.want)
			}
		})
	}
}

// Only a reconnect shortens the open timeout, and one given explicitly wins.
func TestOnlyAReconnectShortensTheOpenTimeout(t *testing.T) {
	t.Parallel()
	b := newTestBase(t, &handler{}, newClock())
	opened := func(ctx context.Context) time.Duration {
		t.Helper()
		got := time.Duration(-1)
		if err := b.WebsocketConnect(ctx, nil, func(ctx context.Context) error {
			if d, given := wsutil.OpenTimeout(ctx); given {
				got = d
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return got
	}
	if got := opened(t.Context()); got != -1 {
		t.Errorf("a first connection asked for an open timeout of %v, want the default", got)
	}
	b.beginReconnect()
	if got := opened(t.Context()); got != ReconnectOpenTimeout {
		t.Errorf("a reconnect's open timeout = %v, want %v", got, ReconnectOpenTimeout)
	}
	if got := opened(wsutil.WithOpenTimeout(t.Context(), time.Minute)); got != time.Minute {
		t.Errorf("a reconnect's open timeout = %v, want the minute asked for", got)
	}
	b.endReconnect()
	if got := opened(t.Context()); got != -1 {
		t.Errorf("a connection after the reconnect asked for an open timeout of %v, want the default", got)
	}
}

// Waiting for the receive loop lasts as long as the loop owns a connection that
// is not open: until it reconnects, until it exits, or until the wait is
// canceled.
func TestWaitForReceiveLoop(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		settle func(b *Base, live *atomic.Bool, cancel context.CancelFunc)
		want   bool
	}{
		"reconnected": {func(b *Base, live *atomic.Bool, _ context.CancelFunc) {
			live.Store(true)
			b.endReconnect()
		}, true},
		"exited": {func(b *Base, _ *atomic.Bool, _ context.CancelFunc) {
			b.setReceiveLoopActive(false)
			b.endReconnect()
		}, true},
		"canceled": {func(_ *Base, _ *atomic.Bool, cancel context.CancelFunc) { cancel() }, false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				var live atomic.Bool
				b := newTestBase(t, &handler{live: live.Load}, newClock())
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if !b.WaitForReceiveLoop(ctx) {
					t.Fatal("waited with no receive loop running")
				}
				b.setReceiveLoopActive(true)
				b.beginReconnect()

				done := make(chan bool, 1)
				go func() { done <- b.WaitForReceiveLoop(ctx) }()
				synctest.Wait()
				select {
				case <-done:
					t.Fatal("the wait ended with the receive loop still reconnecting")
				default:
				}
				tc.settle(b, &live, cancel)
				if got := <-done; got != tc.want {
					t.Errorf("wait = %v, want %v", got, tc.want)
				}
			})
		})
	}
}

// TestReconnectBackoffDefaults covers a caller that sets neither bound.
func TestReconnectBackoffDefaults(t *testing.T) {
	t.Parallel()

	b := New(&handler{}, Config{})
	if b.minWait != DefaultReconnectBackoffMinWait || b.maxWait != retry.DefaultMaxWait {
		t.Errorf("bounds = %s to %s, want %s to %s",
			b.minWait, b.maxWait, DefaultReconnectBackoffMinWait, retry.DefaultMaxWait)
	}
}
