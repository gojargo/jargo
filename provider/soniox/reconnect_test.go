package soniox

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

//nolint:gochecknoglobals // fixed test data
var reconnectOffer = map[string]any{"type": "reconnect", "reconnect_url": "wss://soniox/r", "reconnect_token": "t1"}

// fakeClock is a clock a test moves by hand.
type fakeClock struct{ at time.Time }

func newFakeClock() *fakeClock           { return &fakeClock{at: time.Unix(1000, 0)} }
func (c *fakeClock) now() time.Time      { return c.at }
func (c *fakeClock) set(seconds float64) { c.at = time.Unix(1000, 0).Add(secs(seconds)) }
func (c *fakeClock) add(seconds float64) { c.at = c.at.Add(secs(seconds)) }

func secs(s float64) time.Duration { return time.Duration(s * float64(time.Second)) }

func trackerWithOffer(t *testing.T, clock *fakeClock) *reconnectTracker {
	t.Helper()
	if clock == nil {
		clock = newFakeClock()
	}
	tracker := newReconnectTracker(clock.now)
	if !tracker.handleServerMessage(reconnectOffer) {
		t.Fatal("the reconnect offer was handed on")
	}
	return tracker
}

func pongFor(t *testing.T, ping []byte) map[string]any {
	t.Helper()
	var p map[string]any
	if err := json.Unmarshal(ping, &p); err != nil {
		t.Fatal(err)
	}
	return map[string]any{"type": "pong", "id": p["id"]}
}

func binary(s string) clientMessage      { return clientMessage{websocket.MessageBinary, []byte(s)} }
func textMessage(s string) clientMessage { return clientMessage{websocket.MessageText, []byte(s)} }

// numbered pairs each number with the message after it.
func numbered(pairs ...any) []numberedMessage {
	var out []numberedMessage
	for pair := range slices.Chunk(pairs, 2) {
		number, _ := pair[0].(int)
		message, _ := pair[1].(clientMessage)
		out = append(out, numberedMessage{number, message})
	}
	return out
}

func equalNumbered(a, b []numberedMessage) bool {
	return slices.EqualFunc(a, b, func(x, y numberedMessage) bool {
		return x.number == y.number && x.message.typ == y.message.typ && string(x.message.data) == string(y.message.data)
	})
}

func TestCanReconnectOnceSonioxOffersAReconnect(t *testing.T) {
	tracker := newReconnectTracker(newFakeClock().now)
	if tracker.canReconnect() {
		t.Fatal("can reconnect before any offer")
	}

	tracker.handleServerMessage(reconnectOffer)

	if !tracker.canReconnect() || tracker.reconnectURL != "wss://soniox/r" {
		t.Errorf("canReconnect = %v, url = %q", tracker.canReconnect(), tracker.reconnectURL)
	}
}

func TestAResponseBeforeAnyOfferDisablesReconnect(t *testing.T) {
	tracker := newReconnectTracker(newFakeClock().now)
	tracker.trackSent(binary("audio"))

	if tracker.handleServerMessage(map[string]any{"tokens": []any{}}) {
		t.Error("a response was taken for the protocol")
	}
	tracker.trackSent(binary("audio"))

	if tracker.canReconnect() || len(tracker.unacknowledgedAfter(0)) != 0 {
		t.Error("reconnect still available after a response before any offer")
	}
}

func TestASeqResponseBeforeAnyOfferDisablesReconnect(t *testing.T) {
	tracker := newReconnectTracker(newFakeClock().now)

	tracker.handleServerMessage(map[string]any{"tokens": []any{}, "seq": 1.0})
	tracker.trackSent(binary("audio"))

	if len(tracker.unacknowledgedAfter(0)) != 0 {
		t.Error("a message was kept after reconnect was disabled")
	}
}

func TestAnEndedStreamCannotBeReconnected(t *testing.T) {
	for _, response := range []map[string]any{
		{"tokens": []any{}, "error_code": 408.0, "error_type": "request_timeout", "seq": 2.0},
		{"tokens": []any{}, "finished": true, "seq": 2.0},
	} {
		tracker := trackerWithOffer(t, nil)

		if tracker.handleServerMessage(response) {
			t.Errorf("%v was taken for the protocol", response)
		}
		if tracker.canReconnect() {
			t.Errorf("can reconnect after %v", response)
		}
	}
}

func TestARefusedReconnectDisablesReconnect(t *testing.T) {
	tracker := trackerWithOffer(t, nil)

	_, err := tracker.handleReconnectReply(map[string]any{"tokens": []any{}, "error_type": "reconnect_failed"})

	if !errors.Is(err, errReconnectRefused) {
		t.Errorf("err = %v, want a refusal", err)
	}
	if tracker.canReconnect() {
		t.Error("can reconnect after a refusal")
	}
}

func TestSentMessagesAreNumberedFromOneInSendOrder(t *testing.T) {
	tracker := trackerWithOffer(t, nil)

	for _, m := range []clientMessage{binary("a"), textMessage(`{"type": "finalize"}`), binary("b")} {
		tracker.trackSent(m)
	}

	want := numbered(2, textMessage(`{"type": "finalize"}`), 3, binary("b"))
	if got := tracker.unacknowledgedAfter(1); !equalNumbered(got, want) {
		t.Errorf("unacknowledged = %v, want %v", got, want)
	}
}

func TestAPongAcknowledgesTheMessagesSentBeforeItsPing(t *testing.T) {
	tracker := trackerWithOffer(t, nil)
	tracker.trackSent(binary("a"))
	tracker.trackSent(binary("b"))
	ping := tracker.createPing()
	tracker.trackSent(binary("c"))

	if !tracker.handleServerMessage(pongFor(t, ping)) {
		t.Error("a pong was handed on")
	}

	if got, want := tracker.unacknowledgedAfter(0), numbered(3, binary("c")); !equalNumbered(got, want) {
		t.Errorf("unacknowledged = %v, want %v", got, want)
	}
}

func TestAPongAlsoAnswersEarlierPings(t *testing.T) {
	clock := newFakeClock()
	tracker := trackerWithOffer(t, clock)
	tracker.createPing()
	clock.set(1)
	later := tracker.createPing()

	tracker.handleServerMessage(pongFor(t, later))
	clock.set(10)

	if tracker.isPongOverdue(5 * time.Second) {
		t.Error("an earlier ping is still waiting for its pong")
	}
}

func TestPongIsOverdueAfterTheTimeout(t *testing.T) {
	clock := newFakeClock()
	tracker := trackerWithOffer(t, clock)
	tracker.createPing()

	clock.set(4.9)
	if tracker.isPongOverdue(5 * time.Second) {
		t.Error("overdue before the timeout")
	}
	clock.set(5)
	if !tracker.isPongOverdue(5 * time.Second) {
		t.Error("not overdue at the timeout")
	}
}

func TestReconnectRequestCarriesTheNewestTokenAndLastSeq(t *testing.T) {
	tracker := trackerWithOffer(t, nil)
	tracker.handleServerMessage(map[string]any{"tokens": []any{}, "seq": 7.0})

	var got map[string]any
	_ = json.Unmarshal(tracker.createReconnectRequest(), &got)
	if got["type"] != "reconnect" || got["reconnect_token"] != "t1" || got["last_seq"] != 7.0 || len(got) != 3 {
		t.Errorf("request = %v", got)
	}
}

func TestReconnectReplyAcknowledgesReceivedMessagesAndUpdatesTheToken(t *testing.T) {
	tracker := trackerWithOffer(t, nil)
	for _, m := range []string{"a", "b", "c"} {
		tracker.trackSent(binary(m))
	}

	received, err := tracker.handleReconnectReply(reconnected(2, "t2"))

	if err != nil || received != 2 {
		t.Fatalf("received = %d, err = %v, want 2", received, err)
	}
	if got, want := tracker.unacknowledgedAfter(0), numbered(3, binary("c")); !equalNumbered(got, want) {
		t.Errorf("unacknowledged = %v, want %v", got, want)
	}
	var request map[string]any
	_ = json.Unmarshal(tracker.createReconnectRequest(), &request)
	if request["reconnect_token"] != "t2" {
		t.Errorf("token = %v, want t2", request["reconnect_token"])
	}
}

func TestReconnectReplyClearsPendingPings(t *testing.T) {
	clock := newFakeClock()
	tracker := trackerWithOffer(t, clock)
	tracker.createPing()

	if _, err := tracker.handleReconnectReply(reconnected(0, "t2")); err != nil {
		t.Fatal(err)
	}
	clock.set(10)

	if tracker.isPongOverdue(5 * time.Second) {
		t.Error("a ping sent before the reconnect is still waited for")
	}
}

func TestFailedReconnectReplyRaises(t *testing.T) {
	for _, tc := range []struct {
		reply   map[string]any
		refused bool
	}{
		{map[string]any{"tokens": []any{}, "error_type": "reconnect_failed", "error_code": 400.0}, true},
		{map[string]any{"tokens": []any{}, "error_type": "service_unavailable", "error_code": 503.0}, false},
	} {
		tracker := trackerWithOffer(t, nil)

		_, err := tracker.handleReconnectReply(tc.reply)

		if err == nil || errors.Is(err, errReconnectRefused) != tc.refused {
			t.Errorf("%v: err = %v, want refused = %v", tc.reply, err, tc.refused)
		}
	}
}

func TestReconnectIsDisabledAfterTheWindowExpires(t *testing.T) {
	clock := newFakeClock()
	tracker := trackerWithOffer(t, clock)
	tracker.trackSent(binary("a"))
	tracker.markDisconnected()

	clock.set(20)
	if !tracker.canReconnect() {
		t.Fatal("the window closed at its end")
	}
	clock.set(20.1)
	tracker.trackSent(binary("b"))

	if tracker.canReconnect() || len(tracker.unacknowledgedAfter(0)) != 0 {
		t.Error("reconnect still available after the window")
	}
}

func TestReconnectWindowStartsAtTheFirstDisconnect(t *testing.T) {
	clock := newFakeClock()
	tracker := trackerWithOffer(t, clock)
	tracker.markDisconnected()
	clock.set(15)
	tracker.markDisconnected()
	clock.set(21)

	if tracker.canReconnect() {
		t.Error("the window restarted at the second disconnect")
	}
}

func TestTheReconnectWindowStaysOpenUntilTheReconnectCompletes(t *testing.T) {
	clock := newFakeClock()
	tracker := trackerWithOffer(t, clock)
	tracker.markDisconnected()
	if _, err := tracker.handleReconnectReply(reconnected(0, "t2")); err != nil {
		t.Fatal(err)
	}

	clock.set(21)
	if tracker.canReconnect() {
		t.Error("a reply alone ended the reconnect window")
	}
}

func TestACompletedReconnectEndsTheReconnectWindow(t *testing.T) {
	clock := newFakeClock()
	tracker := trackerWithOffer(t, clock)
	tracker.markDisconnected()
	tracker.markReconnected()

	clock.set(21)
	if !tracker.canReconnect() {
		t.Error("the window was still running after the reconnect")
	}
}

// errFakeDropped is what a fakeConn fails with once it has dropped.
//
//nolint:gochecknoglobals // sentinel error
var errFakeDropped = errors.New("connection dropped")

// errUnreachable is a reconnect attempt that fails.
//
//nolint:gochecknoglobals // sentinel error
var errUnreachable = errors.New("unreachable")

// fakeItem is one thing a fakeConn's reader gets: a message, or the end of the
// connection.
type fakeItem struct {
	typ     websocket.MessageType
	data    []byte
	dropped bool
	closed  bool
}

// fakeConn is a connection whose responses a test feeds, and that can drop.
type fakeConn struct {
	mu      sync.Mutex
	closed  bool
	sent    []clientMessage
	aborts  int
	queue   chan fakeItem
	onWrite func(m clientMessage) error
}

func newFakeConn(responses ...any) *fakeConn {
	c := &fakeConn{queue: make(chan fakeItem, 64)}
	for _, r := range responses {
		c.feed(r)
	}
	return c
}

func (c *fakeConn) feed(response any) {
	switch r := response.(type) {
	case string:
		c.queue <- fakeItem{typ: websocket.MessageText, data: []byte(r)}
	default:
		b, _ := json.Marshal(r)
		c.queue <- fakeItem{typ: websocket.MessageText, data: b}
	}
}

func (c *fakeConn) drop() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.closed {
		c.closed = true
		c.queue <- fakeItem{dropped: true}
	}
}

func (c *fakeConn) Read(ctx context.Context) (websocket.MessageType, []byte, error) {
	select {
	case item := <-c.queue:
		switch {
		case item.dropped:
			c.queue <- item
			return 0, nil, errFakeDropped
		case item.closed:
			c.queue <- item
			return 0, nil, websocket.CloseError{Code: websocket.StatusNormalClosure}
		}
		return item.typ, item.data, nil
	case <-ctx.Done():
		return 0, nil, ctx.Err()
	}
}

func (c *fakeConn) Write(_ context.Context, typ websocket.MessageType, p []byte) error {
	m := clientMessage{typ, p}
	if c.onWrite != nil {
		return c.onWrite(m)
	}
	return c.record(m)
}

func (c *fakeConn) record(m clientMessage) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return errFakeDropped
	}
	c.sent = append(c.sent, m)
	return nil
}

func (c *fakeConn) Ping(context.Context) error { return nil }

func (c *fakeConn) Close(websocket.StatusCode, string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	c.queue <- fakeItem{closed: true}
	return nil
}

func (c *fakeConn) CloseNow() error {
	c.mu.Lock()
	c.aborts++
	c.mu.Unlock()
	c.drop()
	return nil
}

func (c *fakeConn) Closed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

func (c *fakeConn) sentMessages() []clientMessage {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.sent)
}

func reconnected(lastRequest int, token string) map[string]any {
	return map[string]any{"type": "reconnected", "reconnect_token": token, "last_request": float64(lastRequest)}
}

// connectRecorder hands out the reconnect connections in order, and records
// the URLs it was asked for. An error in the list fails that attempt.
type connectRecorder struct {
	mu        sync.Mutex
	urls      []string
	remaining []any
}

func (r *connectRecorder) connect(_ context.Context, url string) (streamConn, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.urls = append(r.urls, url)
	next := r.remaining[0]
	r.remaining = r.remaining[1:]
	if err, ok := next.(error); ok {
		return nil, err
	}
	conn, _ := next.(*fakeConn)
	return conn, nil
}

func (r *connectRecorder) asked() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.urls)
}

// testOptions are quick timings: no ping for a minute and no wait between
// attempts.
func testOptions() reconnectOptions {
	o := defaultReconnectOptions()
	o.pingInterval = time.Minute
	o.retryDelay = 0
	return o
}

// sonioxConn is a stream on first that Soniox offered a reconnect, and its
// reconnect URLs.
func sonioxConn(first *fakeConn, opts reconnectOptions, reconnects ...any) (*reconnectingConn, *connectRecorder) {
	rec := &connectRecorder{remaining: reconnects}
	first.feed(reconnectOffer)
	return newReconnectingConn(first, rec.connect, opts), rec
}

func readWithin(t *testing.T, c *reconnectingConn) (map[string]any, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	_, data, err := c.Read(ctx)
	if err != nil {
		return nil, err
	}
	var m map[string]any
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatalf("read %q: %v", data, err)
	}
	return m, nil
}

func mustRead(t *testing.T, c *reconnectingConn) map[string]any {
	t.Helper()
	m, err := readWithin(t, c)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	return m
}

func TestReconnectMessagesNeverReachTheCaller(t *testing.T) {
	first := newFakeConn()
	conn, _ := sonioxConn(first, testOptions())
	first.feed(map[string]any{"type": "pong", "id": 1})
	first.feed(map[string]any{"tokens": []any{}, "seq": 1})

	if got := mustRead(t, conn); got["seq"] != 1.0 || len(got) != 2 {
		t.Errorf("read %v, want the response", got)
	}
}

func TestADroppedConnectionReconnectsAndResendsTheMissingMessages(t *testing.T) {
	first, second := newFakeConn(), newFakeConn(reconnected(1, "t2"))
	conn, rec := sonioxConn(first, testOptions(), second)
	first.feed(map[string]any{"tokens": []any{}, "seq": 1})
	if got := mustRead(t, conn); got["seq"] != 1.0 {
		t.Fatalf("read %v", got)
	}
	for _, m := range []string{"a", "b", "c"} {
		if err := conn.Write(t.Context(), websocket.MessageBinary, []byte(m)); err != nil {
			t.Fatal(err)
		}
	}

	first.drop()
	second.feed(map[string]any{"tokens": []any{}, "seq": 2})

	if got := mustRead(t, conn); got["seq"] != 2.0 {
		t.Fatalf("read %v, want seq 2", got)
	}
	if urls := rec.asked(); !slices.Equal(urls, []string{"wss://soniox/r"}) {
		t.Errorf("urls = %v", urls)
	}
	sent := second.sentMessages()
	var request map[string]any
	_ = json.Unmarshal(sent[0].data, &request)
	if request["type"] != "reconnect" || request["reconnect_token"] != "t1" || request["last_seq"] != 1.0 {
		t.Errorf("request = %v", request)
	}
	var resent []string
	for _, m := range sent[1:] {
		resent = append(resent, string(m.data))
	}
	if !slices.Equal(resent, []string{"b", "c"}) {
		t.Errorf("resent %v, want [b c]", resent)
	}
}

func TestMessagesSentWhileReconnectingFollowTheResentOnes(t *testing.T) {
	first, second := newFakeConn(), newFakeConn(reconnected(0, "t2"))
	conn, _ := sonioxConn(first, testOptions(), second)
	if err := conn.Write(t.Context(), websocket.MessageBinary, []byte("a")); err != nil {
		t.Fatal(err)
	}
	second.onWrite = func(m clientMessage) error {
		if err := second.record(m); err != nil {
			return err
		}
		if string(m.data) == "a" {
			return conn.Write(t.Context(), websocket.MessageBinary, []byte("b"))
		}
		return nil
	}

	first.drop()
	second.feed(map[string]any{"tokens": []any{}})
	mustRead(t, conn)

	var got []string
	for _, m := range second.sentMessages()[1:] {
		got = append(got, string(m.data))
	}
	if !slices.Equal(got, []string{"a", "b"}) {
		t.Errorf("sent %v, want [a b]", got)
	}
}

func TestStateStaysOpenWhileADroppedConnectionWaitsToReconnect(t *testing.T) {
	first := newFakeConn()
	conn, _ := sonioxConn(first, testOptions())
	readNothing(t, conn)

	first.drop()

	if conn.Closed() {
		t.Error("the stream reads as closed while it can still reconnect")
	}
	if err := conn.Write(t.Context(), websocket.MessageBinary, []byte("kept")); err != nil {
		t.Errorf("Write: %v", err)
	}
}

// readNothing lets the receive side take the pending reconnect offer.
func readNothing(t *testing.T, conn *reconnectingConn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	if _, _, err := conn.Read(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Read: %v, want it to time out", err)
	}
}

func TestAFailedReconnectAttemptIsRetried(t *testing.T) {
	first, second := newFakeConn(), newFakeConn(reconnected(0, "t2"))
	conn, rec := sonioxConn(first, testOptions(), errUnreachable, second)

	first.drop()
	second.feed(map[string]any{"tokens": []any{}})
	mustRead(t, conn)

	if urls := rec.asked(); !slices.Equal(urls, []string{"wss://soniox/r", "wss://soniox/r"}) {
		t.Errorf("urls = %v", urls)
	}
}

func TestARefusedReconnectRaisesTheDropAndCloses(t *testing.T) {
	first := newFakeConn()
	refusing := newFakeConn(map[string]any{"tokens": []any{}, "error_code": 400, "error_type": "reconnect_failed"})
	conn, _ := sonioxConn(first, testOptions(), refusing)

	first.drop()

	if _, err := readWithin(t, conn); !errors.Is(err, errFakeDropped) {
		t.Errorf("Read: %v, want the drop", err)
	}
	if refusing.aborts != 1 {
		t.Errorf("the refusing connection was aborted %d times, want once", refusing.aborts)
	}
	if !conn.Closed() {
		t.Error("the stream reads as open after a refused reconnect")
	}
}

func TestADropAfterTheStreamFinishedIsNotReconnected(t *testing.T) {
	first := newFakeConn()
	conn, rec := sonioxConn(first, testOptions())
	first.feed(map[string]any{"tokens": []any{}, "finished": true, "seq": 1})
	mustRead(t, conn)

	first.drop()

	if _, err := readWithin(t, conn); !errors.Is(err, errFakeDropped) {
		t.Errorf("Read: %v, want the drop", err)
	}
	if urls := rec.asked(); len(urls) != 0 {
		t.Errorf("urls = %v, want no reconnect", urls)
	}
}

func TestALatePongDropsTheConnectionAndReconnects(t *testing.T) {
	first, second := newFakeConn(), newFakeConn(reconnected(0, "t2"))
	opts := testOptions()
	opts.pingInterval = 10 * time.Millisecond
	opts.reconnectTimeout = 20 * time.Millisecond
	conn, rec := sonioxConn(first, opts, second)
	second.feed(map[string]any{"tokens": []any{}})

	mustRead(t, conn)

	pinged := slices.ContainsFunc(first.sentMessages(), func(m clientMessage) bool {
		var p map[string]any
		return json.Unmarshal(m.data, &p) == nil && p["type"] == "ping"
	})
	if !pinged {
		t.Error("no ping was sent")
	}
	if !first.Closed() {
		t.Error("the connection with a late pong is still open")
	}
	if urls := rec.asked(); !slices.Equal(urls, []string{"wss://soniox/r"}) {
		t.Errorf("urls = %v", urls)
	}
}

func TestReadingStopsWhenTheStreamIsClosed(t *testing.T) {
	first := newFakeConn()
	conn, rec := sonioxConn(first, testOptions())
	first.feed(map[string]any{"tokens": []any{}, "seq": 1})

	if err := conn.Close(websocket.StatusNormalClosure, ""); err != nil {
		t.Fatal(err)
	}
	var received int
	for {
		_, err := readWithin(t, conn)
		if err != nil {
			if websocket.CloseStatus(err) != websocket.StatusNormalClosure {
				t.Errorf("Read: %v, want a normal closure", err)
			}
			break
		}
		received++
	}

	if !conn.Closed() {
		t.Error("the stream reads as open after it was closed")
	}
	if urls := rec.asked(); len(urls) != 0 {
		t.Errorf("urls = %v, want no reconnect", urls)
	}
	if received != 1 {
		t.Errorf("received %d messages, want 1", received)
	}
}

func TestAReconnectThatDropsWhileResendingStillEndsWithTheWindow(t *testing.T) {
	clock := newFakeClock()
	first := newFakeConn(reconnectOffer)
	second := newFakeConn(reconnected(0, "t2"))
	second.onWrite = func(m clientMessage) error {
		if string(m.data) == "a" {
			second.drop()
			return errFakeDropped
		}
		return second.record(m)
	}
	attempts := []*fakeConn{second}
	connect := func(context.Context, string) (streamConn, error) {
		clock.add(10)
		if len(attempts) == 0 {
			return nil, errUnreachable
		}
		next := attempts[0]
		attempts = attempts[1:]
		return next, nil
	}
	opts := testOptions()
	opts.now = clock.now
	conn := newReconnectingConn(first, connect, opts)
	if err := conn.Write(t.Context(), websocket.MessageBinary, []byte("a")); err != nil {
		t.Fatal(err)
	}

	first.drop()

	if _, err := readWithin(t, conn); !errors.Is(err, errFakeDropped) {
		t.Errorf("Read: %v, want the drop", err)
	}
}
