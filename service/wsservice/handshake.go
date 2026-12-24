package wsservice

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/service/wsutil"
)

// Opening a connection is held back after failed handshakes, wherever the
// attempt comes from: a service that connects on demand, for example on each
// text to speak, does not make a new handshake each time. The first failure is
// retried on the next attempt, since a one-off failure should not cost the next
// request. After a second failure in a row, WebsocketConnect fails with
// ErrConnectDeferred instead of connecting until the reconnect backoff has
// passed. A refused handshake's Retry-After can ask for a longer wait after any
// failure. After ConnectMaxFailures failed handshakes in a row it reports the
// error as permanent and stops connecting until the service is usable again.
// The receive loop's reconnects wait out their own backoff, so they are not
// held back, but their failures count toward the same limit.
const (
	// ConnectMaxFailures is how many failed handshakes in a row make the
	// service stop connecting: a first connect, then the five attempts to
	// reconnect.
	ConnectMaxFailures = 6
	// ConnectMaxRetryAfter is the longest wait a refused handshake's
	// Retry-After gets.
	ConnectMaxRetryAfter = 30 * time.Second
)

// ErrConnectDeferred is returned instead of opening a connection while failed
// handshakes hold it back: during the wait that follows a failed one, or once
// the service has given up connecting.
//
//nolint:gochecknoglobals // sentinel error
var ErrConnectDeferred = errors.New("wsservice: connection held back after failed handshakes")

// WebsocketConnect makes a handshake with dial, holding it back after failed
// handshakes as the package describes. dial opens the connection and keeps it;
// its error is the handshake's. A handshake given up on because ctx was
// canceled did not fail, and is not counted. report hears the failure that makes the
// service give up, as permanent; nil logs it instead.
//
// A reconnect gets ReconnectOpenTimeout to open the connection, unless ctx
// carries an open timeout of its own (see wsutil.WithOpenTimeout).
//
// It fails with ErrConnectDeferred, without calling dial, while failed
// handshakes hold this one back.
func (b *Base) WebsocketConnect(ctx context.Context, report ReportError, dial func(ctx context.Context) error) error {
	if err := b.checkConnectAllowed(); err != nil {
		return err
	}
	dialCtx := ctx
	if _, given := wsutil.OpenTimeout(ctx); !given && b.ReconnectInProgress() {
		dialCtx = wsutil.WithOpenTimeout(ctx, ReconnectOpenTimeout)
	}
	// The dial goes through no other gate: this handshake is counted here.
	if err := dial(context.WithValue(dialCtx, gateKey{}, nil)); err != nil {
		// Canceled by the caller, an interrupted turn say, which tells nothing
		// about the server. A handshake that ran out of time did fail.
		if !errors.Is(ctx.Err(), context.Canceled) {
			b.recordConnectFailure(ctx, err, report)
		}
		return err
	}
	b.mu.Lock()
	b.handshakeFailures = 0
	b.handshakeNotBefore = time.Time{}
	b.mu.Unlock()
	return nil
}

// ConnectHeldBack reports whether failed handshakes hold back a new one. A
// service that connects on demand checks it to skip connecting quietly, rather
// than have WebsocketConnect fail with ErrConnectDeferred.
func (b *Base) ConnectHeldBack() bool {
	b.mu.Lock()
	failures := b.handshakeFailures
	b.mu.Unlock()
	if failures >= ConnectMaxFailures {
		return !b.handler.Usable()
	}
	return b.handshakeWait() > 0
}

// handshakeWait is how long is left before failed handshakes allow another, or
// zero.
func (b *Base) handshakeWait() time.Duration {
	b.mu.Lock()
	notBefore := b.handshakeNotBefore
	b.mu.Unlock()
	if notBefore.IsZero() {
		return 0
	}
	return max(notBefore.Sub(b.now()), 0)
}

// checkConnectAllowed fails with ErrConnectDeferred if failed handshakes hold
// back a new one.
func (b *Base) checkConnectAllowed() error {
	b.mu.Lock()
	failures := b.handshakeFailures
	reconnecting := b.reconnectInProgress
	b.mu.Unlock()

	if failures >= ConnectMaxFailures {
		if !b.handler.Usable() {
			return fmt.Errorf("%w: gave up after %d failed attempts", ErrConnectDeferred, failures)
		}
		// Made usable again since giving up, so the attempts start over.
		b.mu.Lock()
		b.handshakeFailures = 0
		b.handshakeNotBefore = time.Time{}
		b.mu.Unlock()
		return nil
	}

	if remaining := b.handshakeWait(); remaining > 0 && !reconnecting {
		return fmt.Errorf("%w: not connecting for another %.1fs after %d failed attempts",
			ErrConnectDeferred, remaining.Seconds(), failures)
	}
	return nil
}

// recordConnectFailure counts a failed handshake, then holds the next one back
// or gives up.
func (b *Base) recordConnectFailure(ctx context.Context, err error, report ReportError) {
	b.mu.Lock()
	b.handshakeFailures++
	failures := b.handshakeFailures
	b.mu.Unlock()

	if failures >= ConnectMaxFailures {
		message := fmt.Sprintf("failed to connect %d times in a row: %v", failures, err)
		if report == nil {
			slog.Error("wsservice: " + message)
			return
		}
		reportError(ctx, report, frames.NewErrorFrame(message), err, true)
		return
	}

	var wait time.Duration
	if failures > 1 {
		wait = b.reconnectBackoff(failures - 1)
	}
	if retryAfter, ok := retryAfter(err); ok {
		wait = max(wait, min(retryAfter, ConnectMaxRetryAfter))
	}
	b.mu.Lock()
	b.handshakeNotBefore = b.now().Add(wait)
	b.mu.Unlock()
	slog.Warn("websocket connection attempt failed",
		"attempt", failures, "next_in", wait, "err", err)
}

// retryAfter is how long a refused handshake's Retry-After header asks to
// wait, if it asks.
//
// A WebSocket handshake is an HTTP request, so a provider that refuses one (a
// 429 at its rate or concurrency limit, a 503 while it is down) answers with an
// HTTP response, and Retry-After is the standard HTTP header (RFC 9110) for
// saying how long to wait before trying again. It is read for every provider
// since it is part of HTTP, not of any provider's protocol; providers that do
// not send it get the normal backoff.
//
// Only the delay-seconds form is read; an HTTP date is ignored.
func retryAfter(err error) (time.Duration, bool) {
	refused, ok := errors.AsType[*wsutil.HandshakeError](err)
	if !ok || refused.Header == nil {
		return 0, false
	}
	value := strings.TrimSpace(refused.Header.Get("Retry-After"))
	if value == "" || strings.TrimLeft(value, "0123456789") != "" {
		return 0, false
	}
	seconds, convErr := strconv.Atoi(value)
	if convErr != nil {
		return 0, false
	}
	return time.Duration(seconds) * time.Second, true
}

// gateKey is the context key under which a Base's handshake gate travels.
type gateKey struct{}

// connectGate is a Base's handshake gate, with the report it gives up through.
type connectGate struct {
	base   *Base
	report ReportError
}

// WithConnectGate returns ctx carrying b's handshake gate, so a connection
// Options.Dial or Options.DialSubprotocols opens with it, or with a context
// derived from it, is held back after failed handshakes as WebsocketConnect
// does. A service whose provider code dials with the options it was given
// passes such a context to that code.
func WithConnectGate(ctx context.Context, b *Base, report ReportError) context.Context {
	return context.WithValue(ctx, gateKey{}, connectGate{base: b, report: report})
}

// gated dials through the handshake gate ctx carries, if any.
func gated(ctx context.Context, dial func(ctx context.Context) error) error {
	if g, ok := ctx.Value(gateKey{}).(connectGate); ok {
		return g.base.WebsocketConnect(ctx, g.report, dial)
	}
	return dial(ctx)
}
