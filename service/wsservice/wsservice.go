// Package wsservice is the shared base for services that talk to a provider
// over a WebSocket held open for the length of a call.
//
// Such a connection drops for ordinary reasons: a network blip, a server
// recycling, a proxy timing out an idle socket. Left alone that ends the
// service for the rest of the call, so the base reconnects. It runs the receive
// loop, and when the connection fails it retries with an exponential backoff,
// reporting each failed attempt without ending the call. Retrying has two
// limits: a connection that keeps failing the instant it is established is not
// waiting on the network, and a handshake the server refused outright (a
// rejected key, say) will be refused again. Either way the base gives up rather
// than retry into a wall.
//
// A service supplies the provider-specific half through Handler: how to open
// its connection, close it, and read from it. The connection it opens is held
// by the base (see Base.SetWebsocket), so replacing it or letting go of it never
// leaves an open connection behind.
package wsservice

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/retry"
	"github.com/gojargo/jargo/service/wsutil"
	"github.com/gojargo/jargo/tasks"
)

// DefaultMaxRetries is how many times the base redials before it reports the
// connection lost.
const DefaultMaxRetries = 5

const (
	// DefaultReconnectBackoffMinWait is the wait after the first failed
	// reconnection attempt, when the configuration names none.
	DefaultReconnectBackoffMinWait = 500 * time.Millisecond
	// ReconnectOpenTimeout bounds opening a connection while reconnecting, from
	// the DNS lookup to the end of the handshake. A stalled network costs each
	// attempt this much, and a live conversation is silent meanwhile. A first
	// connection gets the longer wsutil.DefaultOpenTimeout, since its server may
	// still be starting up.
	ReconnectOpenTimeout = 5 * time.Second
)

// maxJitter is the largest part of a reconnect's backoff added to it at random.
const maxJitter = 0.5

// ErrVerification is returned by a reconnect attempt that redialed without an
// error but did not leave a live connection behind.
//
//nolint:gochecknoglobals // sentinel error
var ErrVerification = errors.New("wsservice: websocket reconnection failed verification")

// ErrNotConnected is returned by a send that had no connection to send on.
//
//nolint:gochecknoglobals // sentinel error
var ErrNotConnected = errors.New("wsservice: no websocket connected")

// ReportError reports a connection error to the pipeline. The base calls it for
// every failed reconnect attempt and once more when it stops retrying, so a
// service typically pushes a non-fatal error frame: the call continues, and the
// application decides what a lost provider connection means for it.
//
// forceTreatAsPermanent says the failure will keep recurring, which is what the base
// reports when it has stopped trying. A service passes it through to
// PushErrorFrame, whose verdict the base then reads back to decide whether
// reconnecting is worth attempting at all.
type ReportError func(ctx context.Context, ef *frames.ErrorFrame, forceTreatAsPermanent bool)

// Connection is the WebSocket connection API a service uses. A *wsutil.Conn
// provides it. A service can hold anything else that does, such as a
// connection that redials on its own.
type Connection interface {
	// Read reads the next message.
	Read(ctx context.Context) (websocket.MessageType, []byte, error)
	// Write sends a message.
	Write(ctx context.Context, typ websocket.MessageType, p []byte) error
	// Ping sends a ping and waits for its pong.
	Ping(ctx context.Context) error
	// Close closes the connection with the closing handshake.
	Close(code websocket.StatusCode, reason string) error
	// Closed reports whether the connection is no longer open.
	Closed() bool
}

// Handler is the service-specific half of a WebSocket service: the three
// things the base needs to drive its connection, plus the liveness check that
// decides whether a redial actually worked. ConnectWebsocket hands the
// connection it opens to the base with SetWebsocket, and DisconnectWebsocket
// clears it once it has closed it.
type Handler interface {
	// ConnectWebsocket opens the connection. It is called for the redial of
	// every reconnect attempt, so it must be safe to call repeatedly.
	ConnectWebsocket(ctx context.Context) error
	// DisconnectWebsocket closes the connection. It is called before every
	// redial, so it must tolerate there being nothing to close.
	DisconnectWebsocket(ctx context.Context) error
	// ReceiveMessages reads from the connection until it ends, handling each
	// message. Returning nil means the peer closed the connection gracefully;
	// returning an error means it failed. Either way the base decides whether
	// to reconnect and calls it again.
	ReceiveMessages(ctx context.Context) error
	// Connected reports whether there is a live connection. The base asks after
	// a redial, because a service that reports its dial failure by leaving no
	// connection behind would otherwise look like it had succeeded.
	Connected() bool
	// Usable reports whether the service can still do its job. Every service
	// embedding processor.Base has it. Reconnecting cannot fix whatever made a
	// service unusable, so the base stops trying once this is false.
	Usable() bool
}

// ReconnectPreparer is an optional interface a Handler implements when it has
// something to do as each reconnect attempt begins. PrepareReconnect comes
// ahead of everything else, the wait failed handshakes may still ask for
// included, so what it settles does not wait that out.
type ReconnectPreparer interface {
	PrepareReconnect(ctx context.Context)
}

// Config configures a Base. A zero field takes its default.
type Config struct {
	// ReconnectOnError says whether a failed connection is reconnected at all.
	// Nil enables it. Setting it to false turns every failure into a reported
	// error and ends the receive loop, for a service whose session cannot be
	// resumed by redialing.
	ReconnectOnError *bool
	// MaxRetries is how many times a reconnect redials before giving up.
	MaxRetries int
	// ReconnectBackoffMinWait is the wait after the first failed reconnection
	// attempt; zero uses half a second. The wait doubles after each later one,
	// and up to half of it is added at random so that sessions dropped together
	// do not reconnect together.
	ReconnectBackoffMinWait time.Duration
	// ReconnectBackoffMaxWait is the longest wait between two reconnection
	// attempts; zero uses ten seconds. A provider that refuses a burst of
	// redials wants a longer ceiling than one that simply dropped the socket.
	ReconnectBackoffMaxWait time.Duration
	// QuickFailure configures when repeated instant failures end the retrying.
	QuickFailure retry.QuickFailureConfig
}

// Base holds a service's WebSocket connection and runs the receive loop and the
// reconnection around it. Build it into a service that holds a WebSocket open,
// and hand it the Handler that opens, closes and reads the connection.
type Base struct {
	handler          Handler
	reconnectOnError bool
	maxRetries       int
	minWait, maxWait time.Duration
	tracker          *retry.QuickFailureTracker

	mu sync.Mutex
	// conn is the connection the service is using, nil when it has none. The
	// lock is only held to read or swap it, never across a wait.
	conn                Connection
	disconnecting       bool
	reconnectInProgress bool
	lastConnect         time.Time
	// receiveLoopActive is true while the receive loop runs. The loop owns the
	// connection then: a dropped one is the loop's to reopen.
	receiveLoopActive bool
	// handshakeFailures are the failed handshakes in a row, and
	// handshakeNotBefore the time before which no other handshake starts.
	handshakeFailures  int
	handshakeNotBefore time.Time

	// receiveLoopSettled is set when the receive loop finishes a reconnect or
	// exits, and when the connection is replaced.
	receiveLoopSettled tasks.Event

	// now and sleep are the clock, replaced in tests so a backoff does not cost
	// the wall-clock time it asks for, and random draws a jitter from 0 to 1.
	now    func() time.Time
	sleep  func(ctx context.Context, d time.Duration)
	random func() float64
}

// New builds a Base driving handler.
func New(handler Handler, cfg Config) *Base {
	b := &Base{
		handler:          handler,
		reconnectOnError: cfg.ReconnectOnError == nil || *cfg.ReconnectOnError,
		maxRetries:       cfg.MaxRetries,
		minWait:          cfg.ReconnectBackoffMinWait,
		maxWait:          cfg.ReconnectBackoffMaxWait,
		tracker:          retry.NewQuickFailureTracker(cfg.QuickFailure),
		now:              time.Now,
		sleep:            sleepContext,
		random:           rand.Float64,
	}
	if b.maxRetries <= 0 {
		b.maxRetries = DefaultMaxRetries
	}
	if b.minWait <= 0 {
		b.minWait = DefaultReconnectBackoffMinWait
	}
	if b.maxWait <= 0 {
		b.maxWait = retry.DefaultMaxWait
	}
	if b.maxWait < b.minWait {
		b.maxWait = b.minWait
	}
	return b
}

// Websocket is the connection the service is using, nil when it has none.
func (b *Base) Websocket() Connection {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.conn
}

// SetWebsocket makes conn the connection the service is using; nil clears it.
//
// Replacing or clearing the connection aborts a *wsutil.Conn it held, without
// the closing handshake, unless that connection is already closed, so the
// service never loses track of an open connection. The abort does not wait for
// the peer: a disconnect that gives up before its close completes, because its
// context ended while it waited, still ends the connection when it clears it.
// A graceful close is the service's to make before it clears the connection.
// Any other Connection is left for its owner to close.
func (b *Base) SetWebsocket(conn Connection) {
	if c, ok := conn.(*wsutil.Conn); ok && c == nil {
		conn = nil
	}
	b.mu.Lock()
	previous := b.conn
	b.conn = conn
	b.mu.Unlock()
	if previous != conn {
		// Whoever waits for the receive loop checks the new connection.
		b.receiveLoopSettled.Set()
	}
	old, ok := previous.(*wsutil.Conn)
	if !ok {
		return
	}
	if replacement, _ := conn.(*wsutil.Conn); replacement == old || old.Closed() {
		return
	}
	slog.Debug("dropping a websocket connection that is still open, aborting it")
	_ = old.CloseNow()
}

// Connect readies the base for a fresh connection: reconnection is allowed
// again, and the streak of instant failures starts over. Call it from the
// service's own connect, before opening the socket.
func (b *Base) Connect() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.disconnecting = false
	b.tracker.Reset()
}

// Disconnect marks the disconnection as deliberate, so the receive loop ending
// is read as the shutdown it is rather than as a connection to restore. Call it
// from the service's own disconnect, before closing the socket.
func (b *Base) Disconnect() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.disconnecting = true
}

// Disconnecting reports whether a deliberate disconnect is under way.
func (b *Base) Disconnecting() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.disconnecting
}

// ReceiveTaskHandler reads from the connection until there is nothing left to
// recover, reconnecting in between. It returns when the service is
// disconnecting, or when reconnecting has stopped being worth trying. Run it as
// a task of the session for as long as the service is connected: it runs on the
// session's loop, and the handler's I/O is what lets go of it (a wsutil
// connection does so on its own), as does the backoff between two attempts.
func (b *Base) ReceiveTaskHandler(ctx context.Context, report ReportError) {
	b.setReceiveLoopActive(true)
	defer func() {
		b.setReceiveLoopActive(false)
		b.receiveLoopSettled.Set()
	}()
	for {
		b.setLastConnect(b.now())

		err := b.handler.ReceiveMessages(ctx)

		var message string
		switch {
		case err == nil || isNormalClosure(err):
			// The peer closed the connection gracefully: a server recycling its
			// sockets during a deploy closes with going away, and one that simply
			// ends the session with a normal closure. Either way the connection
			// is gone while the call carries on, so it is worth restoring. A
			// close the service asked for is told apart by Disconnecting, not by
			// its code.
			message = "connection closed by server"
			err = nil
		case isCloseError(err):
			message = fmt.Sprintf("connection closed, but with an error: %v", err)
		default:
			message = fmt.Sprintf("error receiving messages: %v", err)
		}

		if !b.maybeTryReconnect(ctx, message, err, report) {
			return
		}
	}
}

// maybeTryReconnect decides whether the connection just lost is worth restoring
// and restores it when it is. It reports whether the receive loop should carry
// on.
func (b *Base) maybeTryReconnect(ctx context.Context, message string, err error, report ReportError) bool {
	if b.Disconnecting() {
		// The service asked for this, so there is nothing to report and nothing
		// to reconnect.
		slog.Debug("websocket receive loop ended during disconnect", "err", err)
		return false
	}

	if ctx.Err() != nil {
		// The session is over: the read did not fail, it was stopped. Redialing
		// would dial on the same finished context and fail every attempt, which
		// reads in the log like a provider that went down at the end of every
		// call.
		slog.Debug("websocket receive loop ended with the session", "err", err)
		return false
	}

	if errors.Is(err, ErrNotConfirmed) {
		// The connection never carried a session, so it counts as failing right
		// after connecting, and the receive loop gives up after a few in a row
		// rather than retrying forever.
		b.setLastConnect(b.now())
	}

	if last := b.lastConnectTime(); !last.IsZero() {
		lasted := b.now().Sub(last)
		result := b.tracker.Record(lasted)
		if result.QuickFailure {
			slog.Warn("websocket connection failed immediately after connecting",
				"lasted", lasted,
				"consecutive", b.tracker.Count(),
				"limit", b.tracker.MaxConsecutiveFailures())
		}
		if result.GiveUp {
			// Redialing keeps succeeding and the connection keeps dying, so
			// waiting longer between attempts is not the answer, and the service
			// is finished until something about it changes.
			giveUp := fmt.Sprintf("connection failed %d times immediately after connecting",
				b.tracker.MaxConsecutiveFailures())
			slog.Error(giveUp)
			reportError(ctx, report, frames.NewErrorFrame(giveUp), nil, true)
			return false
		}
	}

	slog.Warn(message)

	if !b.reconnectOnError {
		// reconnectOnError governs this loop alone: a service that turns it off
		// decides for itself when to reconnect, so the drop is reported as one it
		// can recover from rather than as terminal.
		reportError(ctx, report, frames.NewErrorFrame(message), err, false)
		return false
	}
	return b.TryReconnect(ctx, report)
}

// TryReconnect redials until it has a live connection or has run out of
// attempts, waiting longer after each failure. It reports whether it succeeded.
// Every failed attempt is reported, and so is running out of them.
func (b *Base) TryReconnect(ctx context.Context, report ReportError) bool {
	if !b.beginReconnect() {
		slog.Warn("websocket reconnect attempt aborted: already in progress")
		return false
	}
	if !b.handler.Usable() {
		// Reconnecting cannot fix whatever made the service unusable.
		b.endReconnect()
		slog.Error("not reconnecting: the service is no longer usable")
		return false
	}
	defer b.endReconnect()

	var lastErr error
	for attempt := 1; attempt <= b.maxRetries; attempt++ {
		ok, err := b.reconnectWebsocket(ctx, attempt)
		if ctx.Err() != nil {
			// The session ended while this was redialing. The attempt did not
			// fail, it was stopped, so there is nothing to report.
			slog.Debug("websocket reconnection stopped with the session", "attempt", attempt)
			return false
		}
		switch {
		case err != nil:
			lastErr = err
			slog.Error("websocket reconnection attempt failed", "attempt", attempt, "err", err)
			reportError(ctx, report,
				frames.NewErrorFrame(fmt.Sprintf("reconnection attempt %d failed: %v", attempt, err)),
				err, false)
			if !b.handler.Usable() {
				// The attempt was refused for a reason reporting it identified as
				// terminal: a rejected key, or a model the account cannot use. The
				// next attempt is refused the same way, so retrying only delays the
				// news.
				slog.Error("abandoning reconnection: the service is no longer usable")
				return false
			}
		case ok:
			slog.Info("websocket reconnected", "attempt", attempt)
			b.setLastConnect(b.now())
			return true
		}
		if attempt == b.maxRetries {
			// Nothing follows the last attempt, so its failure is reported at once.
			break
		}
		// Sessions dropped by the same outage spread out their attempts.
		wait := time.Duration(float64(b.reconnectBackoff(attempt)) * (1 + maxJitter*b.random()))
		b.sleep(ctx, min(wait, b.maxWait))
		if ctx.Err() != nil {
			// Stopped while waiting out the backoff.
			slog.Debug("websocket reconnection stopped with the session", "attempt", attempt)
			return false
		}
	}

	message := fmt.Sprintf("failed to reconnect after %d attempts", b.maxRetries)
	if lastErr != nil {
		message = fmt.Sprintf("%s: %v", message, lastErr)
	}
	slog.Error(message)
	// Out of attempts, so the service is finished until something about it
	// changes, whatever the last failure was.
	reportError(ctx, report, frames.NewErrorFrame(message), lastErr, true)
	return false
}

// reconnectBackoff is how long to wait after failures failed attempts in a row,
// before any jitter.
func (b *Base) reconnectBackoff(failures int) time.Duration {
	return retry.ExponentialBackoffTime(failures, b.minWait, b.maxWait, b.minWait.Seconds())
}

// reportError hands ef to report, if there is one, carrying the error behind it
// so the category can be worked out from it.
func reportError(
	ctx context.Context, report ReportError, ef *frames.ErrorFrame, err error, forceTreatAsPermanent bool,
) {
	if report == nil {
		return
	}
	ef.Err = err
	report(ctx, ef, forceTreatAsPermanent)
}

// reconnectWebsocket closes what is left of the old connection and opens a new
// one, then checks it is really there. Once the handler has prepared (see
// ReconnectPreparer), it waits while failed handshakes
// still hold back a new one, as when a refused handshake's Retry-After asks for
// longer than the receive loop's own backoff.
func (b *Base) reconnectWebsocket(ctx context.Context, attempt int) (bool, error) {
	if p, ok := b.handler.(ReconnectPreparer); ok {
		p.PrepareReconnect(ctx)
		if err := ctx.Err(); err != nil {
			return false, err
		}
	}
	if wait := b.handshakeWait(); wait > 0 {
		slog.Debug("waiting before reconnecting websocket", "wait", wait)
		b.sleep(ctx, wait)
		if err := ctx.Err(); err != nil {
			return false, err
		}
	}
	slog.Warn("reconnecting websocket", "attempt", attempt)
	if err := b.handler.DisconnectWebsocket(ctx); err != nil {
		return false, err
	}
	if err := b.handler.ConnectWebsocket(ctx); err != nil {
		return false, err
	}
	if !b.handler.Connected() {
		return false, ErrVerification
	}
	return true, nil
}

// ReconnectInProgress reports whether the receive loop is redialing. A service
// whose connection the loop owns until it is back holds off on using it
// meanwhile.
func (b *Base) ReconnectInProgress() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.reconnectInProgress
}

func (b *Base) beginReconnect() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.reconnectInProgress {
		return false
	}
	b.reconnectInProgress = true
	return true
}

func (b *Base) endReconnect() {
	b.mu.Lock()
	b.reconnectInProgress = false
	b.mu.Unlock()
	b.receiveLoopSettled.Set()
}

// ReceiveLoopActive reports whether the receive loop runs. It owns the
// connection then: one that dropped is the loop's to reopen.
func (b *Base) ReceiveLoopActive() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.receiveLoopActive
}

func (b *Base) setReceiveLoopActive(active bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.receiveLoopActive = active
}

// WaitForReceiveLoop waits while the receive loop still owns a connection that
// is not open. A connection opened meanwhile would replace the loop's, or be
// replaced by it. It reports false when the caller was canceled first.
func (b *Base) WaitForReceiveLoop(ctx context.Context) bool {
	for b.ReceiveLoopActive() && !b.Disconnecting() && (b.ReconnectInProgress() || !b.handler.Connected()) {
		b.receiveLoopSettled.Clear()
		if !b.receiveLoopSettled.Wait(ctx, tasks.Current()) {
			return false
		}
	}
	return ctx.Err() == nil
}

func (b *Base) setLastConnect(t time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.lastConnect = t
}

func (b *Base) lastConnectTime() time.Time {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.lastConnect
}

// isCloseError reports whether err is the peer closing the connection, as
// opposed to a read failing for some other reason.
func isCloseError(err error) bool {
	return websocket.CloseStatus(err) != -1
}

// isNormalClosure reports whether err is the peer closing the connection
// gracefully, with a normal closure or going away.
func isNormalClosure(err error) bool {
	switch websocket.CloseStatus(err) {
	case websocket.StatusNormalClosure, websocket.StatusGoingAway:
		return true
	default:
		return false
	}
}

// sleepContext waits for d, or until ctx ends, letting the other tasks of the
// session run meanwhile.
func sleepContext(ctx context.Context, d time.Duration) {
	_ = tasks.Sleep(ctx, d)
}
