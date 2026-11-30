package soniox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/service/wsservice"
	"github.com/gojargo/jargo/tasks"
)

// Soniox stream reconnect: a connection that resumes its stream after a drop.
// See https://docs.soniox.com/stt/rt/stream-reconnect.

const (
	// reconnectWindow is how long Soniox keeps a dropped stream open for a
	// reconnect (its default idle timeout).
	reconnectWindow = 20 * time.Second
	// pingInterval and reconnectTimeout are each a quarter of the reconnect
	// window, as Soniox recommends.
	pingInterval     = reconnectWindow / 4
	reconnectTimeout = reconnectWindow / 4
	// reconnectRetryDelay is the wait between failed reconnect attempts, which
	// retry until the window closes.
	reconnectRetryDelay = time.Second
)

// errReconnectRefused reports that Soniox refused the reconnect, so the stream
// must be restarted.
//
//nolint:gochecknoglobals // sentinel error
var errReconnectRefused = errors.New("soniox: reconnect refused")

// errReconnecting reports a ping asked for while the stream is reconnecting,
// with no connection to ping.
//
//nolint:gochecknoglobals // sentinel error
var errReconnecting = errors.New("soniox: stream is reconnecting")

// errReconnectFailed reports a reconnect that failed and can be retried.
//
//nolint:gochecknoglobals // sentinel error
var errReconnectFailed = errors.New("soniox: reconnect failed")

// clientMessage is one message the client sent, kept for a resend.
type clientMessage struct {
	typ  websocket.MessageType
	data []byte
}

// numberedMessage is a kept message with its number among the client messages.
type numberedMessage struct {
	number  int
	message clientMessage
}

// pendingPing is a ping waiting for its pong: how many messages were sent
// before it, and when it was sent.
type pendingPing struct {
	sentCount int
	at        time.Time
}

// reconnectTracker tracks the state needed to reconnect to a Soniox stream.
//
// Soniox counts the client messages it receives (all but pings) and numbers
// its responses with seq. On reconnect, the client sends its last seq and
// Soniox replies with its received count, so the client resends only the
// messages Soniox is missing. Sent messages are kept until a pong acknowledges
// them. The tracker does no I/O.
type reconnectTracker struct {
	now func() time.Time

	reconnectURL   string
	reconnectToken *string
	lastSeq        int
	sentCount      int
	unacknowledged []numberedMessage
	pendingPings   map[int]pendingPing
	nextPingID     int
	disconnectedAt *time.Time
	disabled       bool
}

func newReconnectTracker(now func() time.Time) *reconnectTracker {
	return &reconnectTracker{now: now, pendingPings: map[int]pendingPing{}}
}

// canReconnect reports whether Soniox offered a reconnect and the reconnect
// window is still open.
func (t *reconnectTracker) canReconnect() bool {
	t.disableIfWindowExpired()
	return !t.disabled && t.reconnectToken != nil
}

// trackSent numbers a sent message other than a ping, and keeps it until
// Soniox acknowledges it.
func (t *reconnectTracker) trackSent(m clientMessage) {
	t.disableIfWindowExpired()
	if t.disabled {
		return
	}
	t.sentCount++
	t.unacknowledged = append(t.unacknowledged, numberedMessage{t.sentCount, m})
}

// unacknowledgedAfter returns the kept messages numbered above count, oldest
// first.
func (t *reconnectTracker) unacknowledgedAfter(count int) []numberedMessage {
	var out []numberedMessage
	for _, m := range t.unacknowledged {
		if m.number > count {
			out = append(out, m)
		}
	}
	return out
}

// handleServerMessage updates the state from a Soniox message, reporting
// whether it was a reconnect offer or a pong and needs no further handling.
func (t *reconnectTracker) handleServerMessage(content map[string]any) bool {
	switch content["type"] {
	case "reconnect":
		t.reconnectURL, _ = content["reconnect_url"].(string)
		token, _ := content["reconnect_token"].(string)
		t.reconnectToken = &token
		return true
	case "pong":
		t.handlePong(content["id"])
		return true
	}
	if truthy(content["error_code"]) || truthy(content["finished"]) {
		// The stream has ended.
		t.disable()
	} else if t.reconnectToken == nil {
		// A response before any reconnect offer: reconnect is unavailable.
		t.disable()
	} else if seq, ok := jsonInt(content["seq"]); ok {
		t.lastSeq = seq
	}
	return false
}

// createPing creates a ping whose pong acknowledges every message sent before
// it.
func (t *reconnectTracker) createPing() []byte {
	t.nextPingID++
	t.pendingPings[t.nextPingID] = pendingPing{sentCount: t.sentCount, at: t.now()}
	b, _ := json.Marshal(map[string]any{"type": "ping", "id": t.nextPingID}) //nolint:errchkjson // known-serializable
	return b
}

// isPongOverdue reports whether any ping has waited timeout or more for its
// pong, in which case the connection is taken to be lost.
func (t *reconnectTracker) isPongOverdue(timeout time.Duration) bool {
	now := t.now()
	for _, p := range t.pendingPings {
		if now.Sub(p.at) >= timeout {
			return true
		}
	}
	return false
}

// markDisconnected starts the reconnect window, unless already started.
func (t *reconnectTracker) markDisconnected() {
	if t.disconnectedAt == nil {
		now := t.now()
		t.disconnectedAt = &now
	}
}

// markReconnected ends the reconnect window, once the missing messages are
// resent.
func (t *reconnectTracker) markReconnected() { t.disconnectedAt = nil }

// createReconnectRequest creates the first message for a reconnect connection.
func (t *reconnectTracker) createReconnectRequest() []byte {
	token := ""
	if t.reconnectToken != nil {
		token = *t.reconnectToken
	}
	b, _ := json.Marshal(map[string]any{ //nolint:errchkjson // known-serializable
		"type":            "reconnect",
		"reconnect_token": token,
		"last_seq":        t.lastSeq,
	})
	return b
}

// handleReconnectReply applies Soniox's reply to a reconnect request. It
// returns the number of messages Soniox received, the ones after which are to
// be resent. It fails with errReconnectRefused when Soniox refused the
// reconnect, and with another error when the reconnect failed and can be
// retried.
func (t *reconnectTracker) handleReconnectReply(reply map[string]any) (int, error) {
	if reply["type"] != "reconnected" {
		reason := errorField(reply["error_type"]) + ": " + errorField(reply["error_message"])
		if reply["error_type"] == "reconnect_failed" {
			t.disable()
			return 0, fmt.Errorf("%w: %s", errReconnectRefused, reason)
		}
		return 0, fmt.Errorf("%w (%s)", errReconnectFailed, reason)
	}
	token, _ := reply["reconnect_token"].(string)
	t.reconnectToken = &token
	// Soniox never sends pongs lost with the old connection.
	clear(t.pendingPings)
	received, _ := jsonInt(reply["last_request"])
	t.acknowledge(received)
	return received, nil
}

func (t *reconnectTracker) handlePong(id any) {
	pingID, ok := jsonInt(id)
	if !ok {
		return
	}
	ping, ok := t.pendingPings[pingID]
	if !ok {
		return
	}
	delete(t.pendingPings, pingID)
	// Pongs arrive in order, so earlier pings are answered too.
	for other, p := range t.pendingPings {
		if !p.at.After(ping.at) {
			delete(t.pendingPings, other)
		}
	}
	t.acknowledge(ping.sentCount)
}

func (t *reconnectTracker) acknowledge(count int) {
	n := 0
	for n < len(t.unacknowledged) && t.unacknowledged[n].number <= count {
		n++
	}
	t.unacknowledged = t.unacknowledged[n:]
}

func (t *reconnectTracker) disableIfWindowExpired() {
	if t.disconnectedAt != nil && t.now().Sub(*t.disconnectedAt) > reconnectWindow {
		t.disable()
	}
}

func (t *reconnectTracker) disable() {
	t.disabled = true
	t.unacknowledged = nil
	clear(t.pendingPings)
}

// streamConn is one connection to a Soniox stream: what a session reads,
// writes and closes, and the abort that drops it without the closing
// handshake, which would end the stream.
type streamConn interface {
	wsservice.Connection
	CloseNow() error
}

// reconnectingConn is a Soniox stream connection that reconnects to the same
// stream after a drop. It is a wsservice.Connection, so the session uses it
// like the connection it wraps. Underneath it follows Soniox's stream
// reconnect protocol: it numbers and keeps every message it sends, pings
// Soniox from the receive side, and, when the connection drops or a pong is
// late, opens a new connection to the same stream and resends what Soniox is
// missing. Reconnect messages and pongs never reach the caller.
//
// While reconnecting, the connection reports itself open and sent messages are
// kept for the resend. When the stream can't be reconnected (Soniox refused,
// or the reconnect window closed), reading fails with the error that dropped
// the connection, as the wrapped connection would.
type reconnectingConn struct {
	// conn is the connection in use, nil while reconnecting.
	conn    streamConn
	connect func(ctx context.Context, url string) (streamConn, error)

	pingInterval     time.Duration
	reconnectTimeout time.Duration
	retryDelay       time.Duration
	now              func() time.Time

	tracker    *reconnectTracker
	nextPingAt time.Time
	closing    bool
}

// reconnectOptions tunes a reconnectingConn.
type reconnectOptions struct {
	pingInterval     time.Duration
	reconnectTimeout time.Duration
	retryDelay       time.Duration
	// now is the clock; nil uses time.Now.
	now func() time.Time
}

// defaultReconnectOptions are the timings Soniox recommends.
func defaultReconnectOptions() reconnectOptions {
	return reconnectOptions{
		pingInterval:     pingInterval,
		reconnectTimeout: reconnectTimeout,
		retryDelay:       reconnectRetryDelay,
	}
}

// newReconnectingConn wraps conn, the stream's connection after its
// configuration message. connect opens a connection to a URL, authenticated
// with the API key that started the stream.
func newReconnectingConn(
	conn streamConn, connect func(ctx context.Context, url string) (streamConn, error), opts reconnectOptions,
) *reconnectingConn {
	if opts.now == nil {
		opts.now = time.Now
	}
	return &reconnectingConn{
		conn:             conn,
		connect:          connect,
		pingInterval:     opts.pingInterval,
		reconnectTimeout: opts.reconnectTimeout,
		retryDelay:       opts.retryDelay,
		now:              opts.now,
		tracker:          newReconnectTracker(opts.now),
		nextPingAt:       opts.now().Add(opts.pingInterval),
	}
}

// Closed reports whether the stream is closed. It stays open while connected
// or reconnecting.
func (r *reconnectingConn) Closed() bool {
	if r.conn == nil {
		return r.closing
	}
	if r.conn.Closed() && !r.closing && r.tracker.canReconnect() {
		// Dropped, and the receive side has yet to reconnect.
		return false
	}
	return r.conn.Closed()
}

// Write sends a message, keeping it for a resend after a reconnect. It fails
// when the connection is closed and the stream can't be reconnected.
func (r *reconnectingConn) Write(ctx context.Context, typ websocket.MessageType, p []byte) error {
	r.tracker.trackSent(clientMessage{typ, p})
	conn := r.conn
	if conn == nil {
		// Reconnecting: resent once the new connection is up.
		return nil
	}
	if err := conn.Write(ctx, typ, p); err != nil {
		if ctx.Err() != nil || r.closing || !r.tracker.canReconnect() {
			return err
		}
	}
	return nil
}

// Read receives the next Soniox response, reconnecting if the connection
// drops. It fails when the connection closed and the stream can't be
// reconnected.
func (r *reconnectingConn) Read(ctx context.Context) (websocket.MessageType, []byte, error) {
	for {
		conn := r.conn
		if conn == nil {
			return 0, nil, errReconnecting
		}
		typ, data, err := r.readWithPings(ctx, conn)
		if err != nil {
			if ctx.Err() != nil || r.closing || !r.tracker.canReconnect() {
				return 0, nil, err
			}
			if rerr := r.reconnect(ctx, conn, err); rerr != nil {
				return 0, nil, rerr
			}
			continue
		}
		if !r.consume(typ, data) {
			return typ, data, nil
		}
	}
}

// Ping sends a websocket protocol ping on the current connection. It fails
// while reconnecting, with no connection to ping.
func (r *reconnectingConn) Ping(ctx context.Context) error {
	if r.conn == nil {
		return errReconnecting
	}
	return r.conn.Ping(ctx)
}

// Close closes the connection with the closing handshake, which ends the
// stream.
func (r *reconnectingConn) Close(code websocket.StatusCode, reason string) error {
	r.closing = true
	conn := r.conn
	if conn == nil {
		return nil
	}
	err := conn.Close(code, reason)
	if !conn.Closed() {
		_ = conn.CloseNow()
	}
	return err
}

// readWithPings receives a message, sending a ping whenever one is due.
func (r *reconnectingConn) readWithPings(ctx context.Context, conn streamConn) (websocket.MessageType, []byte, error) {
	for {
		delay := r.nextPingAt.Sub(r.now())
		if delay <= 0 {
			r.nextPingAt = r.now().Add(r.pingInterval)
			r.pingOrAbort(ctx, conn)
			continue
		}
		// A read given up on loses no message.
		readCtx, cancel := context.WithTimeout(ctx, delay)
		typ, data, err := conn.Read(readCtx)
		cancel()
		if err != nil && ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
			continue
		}
		return typ, data, err
	}
}

// pingOrAbort pings Soniox, or drops the connection if a pong is late.
func (r *reconnectingConn) pingOrAbort(ctx context.Context, conn streamConn) {
	if !r.tracker.canReconnect() {
		return
	}
	if r.tracker.isPongOverdue(r.reconnectTimeout) {
		slog.Warn("soniox stt: pong overdue, reconnecting")
		// The pending read then fails and reconnects.
		_ = conn.CloseNow()
		return
	}
	// A failed send fails the pending read the same way, which reconnects.
	_ = conn.Write(ctx, websocket.MessageText, r.tracker.createPing())
}

// consume applies a Soniox message to the reconnect state, reporting whether
// the message is for the reconnect protocol only.
func (r *reconnectingConn) consume(typ websocket.MessageType, data []byte) bool {
	if typ != websocket.MessageText {
		return false
	}
	var content map[string]any
	if err := json.Unmarshal(data, &content); err != nil || content == nil {
		return false
	}
	if content["error_type"] == "connection_replaced" {
		// Another connection took the stream over; ignore this one's errors.
		slog.Debug("soniox stt: connection replaced by a reconnect")
		return true
	}
	return r.tracker.handleServerMessage(content)
}

// reconnect reconnects to the stream, retrying until Soniox refuses or the
// window closes. lost is the connection that dropped, and dropped why it
// did, returned if the stream can't be reconnected.
func (r *reconnectingConn) reconnect(ctx context.Context, lost streamConn, dropped error) error {
	r.tracker.markDisconnected()
	r.conn = nil
	// Abort rather than close: a close with status 1000 ends the stream.
	_ = lost.CloseNow()
	slog.Debug("soniox stt: reconnecting to the stream")
	for {
		conn, err := r.reconnectOnce(ctx)
		switch {
		case err == nil:
			r.conn = conn
			r.tracker.markReconnected()
			r.nextPingAt = r.now().Add(r.pingInterval)
			slog.Debug("soniox stt: reconnected to the stream")
			return nil
		case ctx.Err() != nil:
			r.conn = lost
			return ctx.Err()
		case errors.Is(err, errReconnectRefused):
			slog.Warn("soniox stt: Soniox refused the reconnect", "err", err)
			r.conn = lost
			return dropped
		case !r.tracker.canReconnect():
			slog.Warn("soniox stt: reconnect window closed", "err", err)
			r.conn = lost
			return dropped
		}
		slog.Warn("soniox stt: reconnect failed, retrying", "err", err)
		if err := tasks.Sleep(ctx, r.retryDelay); err != nil {
			r.conn = lost
			return err
		}
	}
}

// reconnectOnce opens a connection to the stream and resends what Soniox is
// missing. Messages sent meanwhile are kept, and resent after the missing
// ones.
func (r *reconnectingConn) reconnectOnce(ctx context.Context) (conn streamConn, err error) {
	defer func() {
		if err != nil && conn != nil {
			// Abort rather than close: a close with status 1000 ends the stream.
			_ = conn.CloseNow()
			conn = nil
		}
	}()
	timeoutCtx, cancel := context.WithTimeout(ctx, r.reconnectTimeout)
	defer cancel()
	conn, err = r.connect(timeoutCtx, r.tracker.reconnectURL)
	if err != nil {
		return conn, err
	}
	if err = conn.Write(timeoutCtx, websocket.MessageText, r.tracker.createReconnectRequest()); err != nil {
		return conn, err
	}
	_, data, err := conn.Read(timeoutCtx)
	if err != nil {
		return conn, err
	}
	var reply map[string]any
	if err = json.Unmarshal(data, &reply); err != nil {
		return conn, err
	}
	received, err := r.tracker.handleReconnectReply(reply)
	if err != nil {
		return conn, err
	}
	for {
		missing := r.tracker.unacknowledgedAfter(received)
		if len(missing) == 0 {
			return conn, nil
		}
		for _, m := range missing {
			received = m.number
			if err = conn.Write(ctx, m.message.typ, m.message.data); err != nil {
				return conn, err
			}
		}
	}
}

// truthy reports whether a decoded JSON value is set to something: a true, a
// non-zero number, a non-empty string, array or object.
func truthy(v any) bool {
	switch v := v.(type) {
	case nil:
		return false
	case bool:
		return v
	case float64:
		return v != 0
	case string:
		return v != ""
	case []any:
		return len(v) > 0
	case map[string]any:
		return len(v) > 0
	}
	return true
}

// jsonInt reads a decoded JSON number as an integer.
func jsonInt(v any) (int, bool) {
	f, ok := v.(float64)
	if !ok || f != float64(int(f)) {
		return 0, false
	}
	return int(f), true
}

// errorField renders a field of an error reply in a message, a missing one as
// "None".
func errorField(v any) string {
	if v == nil {
		return "None"
	}
	return fmt.Sprint(v)
}
