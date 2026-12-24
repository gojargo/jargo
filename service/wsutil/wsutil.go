// Package wsutil holds small shared helpers for the provider WebSocket clients.
// The streaming STT and TTS providers each dial a vendor WebSocket the same way;
// this package factors out that dial boilerplate so a provider only writes the
// request and reads the vendor's message frames.
//
// Every call that waits on the network (dialing, reading, writing, pinging,
// closing) lets go of the session's loop while it waits (see package tasks),
// so a provider calling it from a task of its session holds no other part of
// the session up. Called from a goroutine that is not a task, or from inside
// tasks.Await, it simply blocks.
//
// A read is safe to give up on: when the context of a Read ends, only that
// wait ends. The connection stays open and the message the read was waiting
// for goes to the next Read. A service can therefore cancel the task that
// receives its messages and then go on talking on the connection, to send a
// last message or close it with the closing handshake.
package wsutil

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	neturl "net/url"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/tasks"
)

// DefaultReadLimit bounds a single inbound WebSocket message. It guards against
// a server that streams without end, not against large messages: a TTS provider
// generating a long sentence in one go sends base64 audio well past a megabyte,
// and a limit tight enough to cut that off fails the synthesis mid-reply.
const DefaultReadLimit = 16 << 20

// handshakeBodyLimit is how much of the body of a refused handshake is kept:
// what the WebSocket library reads of it.
const handshakeBodyLimit = 1024

// DefaultOpenTimeout bounds opening a connection, from the DNS lookup to the end
// of the handshake, so a server that accepts the connection and never answers
// does not hold its caller forever. WithOpenTimeout gives another.
const DefaultOpenTimeout = 10 * time.Second

// openTimeoutKey is the context key under which an open timeout travels.
type openTimeoutKey struct{}

// WithOpenTimeout returns ctx carrying d as the open timeout of the connections
// dialed with it, in place of DefaultOpenTimeout. Zero or less removes it.
func WithOpenTimeout(ctx context.Context, d time.Duration) context.Context {
	return context.WithValue(ctx, openTimeoutKey{}, d)
}

// OpenTimeout is the open timeout ctx carries, if it carries one.
func OpenTimeout(ctx context.Context) (d time.Duration, ok bool) {
	d, ok = ctx.Value(openTimeoutKey{}).(time.Duration)
	return d, ok
}

// DefaultCloseTimeout bounds how long a close waits for the peer to answer.
// Disconnecting happens while a service handles the EndFrame, before the frame
// carries on downstream, so a close the peer never acknowledges holds up the end
// of the pipeline for that long. The library waits 5s, which is long enough to
// be felt once several WebSocket services tear down one after another.
const DefaultCloseTimeout = 2 * time.Second

// DefaultSendTimeout is the default ceiling on a single send. A send only waits
// once the peer has stopped taking data and the write buffers are full, so on a
// working connection it returns at once.
const DefaultSendTimeout = 5 * time.Second

// DefaultPingInterval is how often a dialed connection pings its peer, and
// DefaultPingTimeout how long it waits for the answer before dropping the
// connection. The pings keep an idle connection alive through a NAT or proxy
// that expires quiet flows, and a peer that stopped answering is found within
// about the two together rather than when TCP gives up, minutes later.
const (
	DefaultPingInterval = 20 * time.Second
	DefaultPingTimeout  = 20 * time.Second
)

// Conn is a WebSocket connection whose closing handshake and sends are bounded,
// so a peer that never answers, or stops reading, cannot hold up a teardown or
// the service writing to it. A dialed one also pings its peer, and drops the
// connection when the peer stops answering. Everything else is the underlying
// connection's.
type Conn struct {
	*websocket.Conn
	// responseHeader is the header of the response that accepted the handshake,
	// nil for a connection that was not dialed.
	responseHeader http.Header
	// closeTimeout is how long Close waits for the peer's answer.
	closeTimeout time.Duration
	// sendTimeout is how long one Write may wait on a peer that has stopped
	// reading; zero waits indefinitely.
	sendTimeout time.Duration
	// reading is one while the reader is reading the connection. The library
	// only takes in a pong while a read is in progress, so a ping that goes
	// unanswered says the peer is gone only while something was reading.
	reading atomic.Int32
	// reads is how the connection is read; see Read.
	reads reads
	// gone records that the library refused a write because it had already
	// closed the connection: it closes it as it reads the peer's close frame,
	// before the reader reports the failure.
	gone atomic.Bool
	// stopPinging ends the keepalive, and keepaliveDone is closed once it has
	// ended. Both are nil when the connection has none.
	stopPinging   context.CancelFunc
	keepaliveDone chan struct{}

	// Writes go out in the order Write was called, although each waits off the
	// session's loop: a write takes a ticket when it is called and is sent once
	// every ticket before it has been. A write whose context ends while it waits
	// gives its ticket up, and the ones after it do not wait for it.
	writeMu      sync.Mutex
	writeTurn    *sync.Cond
	nextTicket   uint64
	servedTicket uint64
	givenUp      map[uint64]bool
}

// reads is the state of a connection's reader: one goroutine, started by the
// first Read, that reads the connection and hands each message over to a Read.
type reads struct {
	once sync.Once
	// received hands a message the reader read over to a Read. It is
	// unbuffered, so the reader reads one message ahead of the Reads at most.
	received chan message
	// failed is closed once the reader has ended, err telling why. Every Read
	// from then on returns err.
	failed chan struct{}
	err    error
	// closing is closed when the connection is closed, so a reader holding a
	// message no Read will take ends.
	closing     chan struct{}
	closingOnce sync.Once
	// started reports whether the reader was started, and done is closed once
	// it has ended.
	started atomic.Bool
	done    chan struct{}
}

// message is one message read from the connection.
type message struct {
	typ  websocket.MessageType
	data []byte
}

// errClosed is what a Read returns once the connection was closed while a
// message was still waiting to be read.
//
//nolint:gochecknoglobals // sentinel error
var errClosed = fmt.Errorf("wsutil: read: %w", net.ErrClosed)

// init makes the reader's channels, once.
func (r *reads) init() {
	r.once.Do(func() {
		r.received = make(chan message)
		r.failed = make(chan struct{})
		r.closing = make(chan struct{})
		r.done = make(chan struct{})
	})
}

// Read reads the next message, letting go of the session's loop while it
// waits.
//
// It is safe to give up on, as a read from a connection that is read in the
// background is: when ctx ends, Read returns ctx's error and the connection
// stays open. The message it was waiting for is returned by the next Read, and
// messages come back in the order they arrived, none lost and none twice. So a
// service may cancel the task that receives its messages and then still send a
// last message on the connection or close it with the closing handshake. A
// caller that wants the connection gone when it stops reading closes it.
//
// The connection is read by one goroutine, started by the first Read, which
// reads one message ahead of the Reads at most. Once reading the connection
// fails (the peer closed it, it was closed, it dropped), every Read returns
// that error.
func (c *Conn) Read(ctx context.Context) (typ websocket.MessageType, p []byte, err error) {
	c.reads.init()
	if c.reads.started.CompareAndSwap(false, true) {
		//nolint:gosec // G118: the reader outlives the Read that starts it and ends with the connection
		go c.readMessages()
	}
	tasks.Await(func() {
		select {
		case m := <-c.reads.received:
			typ, p = m.typ, m.data
		case <-c.reads.failed:
			err = c.reads.err
		case <-ctx.Done():
			err = ctx.Err()
		}
	})
	return typ, p, err
}

// readMessages is the reader: it reads the connection with a context of its
// own, so no caller giving up on a Read closes the connection, and hands each
// message over to a Read before it reads the next one. It ends when reading
// fails, or when the connection is closed while it holds a message.
func (c *Conn) readMessages() {
	r := &c.reads
	defer close(r.done)
	for {
		c.reading.Add(1)
		typ, data, err := c.Conn.Read(context.Background())
		c.reading.Add(-1)
		if err != nil {
			r.err = err
			close(r.failed)
			return
		}
		select {
		case r.received <- message{typ: typ, data: data}:
		case <-r.closing:
			r.err = errClosed
			close(r.failed)
			return
		}
	}
}

// Closed reports whether the connection is no longer open: it was closed,
// reading it failed (the peer closed it, or it dropped), or a write found it
// closed. A connection that has not been read yet is open until it is closed:
// the peer closing it is only seen by reading.
func (c *Conn) Closed() bool {
	c.reads.init()
	if c.gone.Load() {
		return true
	}
	select {
	case <-c.reads.failed:
		return true
	case <-c.reads.closing:
		return true
	default:
		return false
	}
}

// endReads tells the reader the connection is being closed.
func (c *Conn) endReads() {
	c.reads.init()
	c.reads.closingOnce.Do(func() { close(c.reads.closing) })
}

// Ping sends a ping and waits for the pong, letting go of the session's loop
// while it waits. A pong is only taken in while a read is in progress.
func (c *Conn) Ping(ctx context.Context) (err error) {
	tasks.Await(func() { err = c.Conn.Ping(ctx) })
	return err
}

// startKeepalive pings the peer every interval and drops the connection when a
// ping goes unanswered for timeout.
func (c *Conn) startKeepalive(interval, timeout time.Duration) {
	ctx, cancel := context.WithCancel(context.Background())
	c.stopPinging = cancel
	c.keepaliveDone = make(chan struct{})
	go func() {
		defer close(c.keepaliveDone)
		c.keepalive(ctx, interval, timeout)
	}()
}

// keepalive runs the pings until the connection closes or the peer stops
// answering. Dropping the connection fails the read in progress, which is how
// the service reading it learns the peer is gone and reconnects.
func (c *Conn) keepalive(ctx context.Context, interval, timeout time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if c.reading.Load() == 0 {
			// Nothing would take in the pong, so its absence would say nothing.
			continue
		}
		pingCtx, cancel := context.WithTimeout(ctx, timeout)
		err := c.Conn.Ping(pingCtx)
		cancel()
		switch {
		case err == nil:
			continue
		case ctx.Err() != nil:
			return
		case !errors.Is(err, context.DeadlineExceeded):
			// The connection is already closed, or the ping could not be sent,
			// which closes it: the read in progress fails either way.
			return
		case c.reading.Load() == 0:
			// The read ended while the ping waited, so the pong may simply have
			// gone unread.
			continue
		}
		slog.Warn("websocket peer did not answer a keepalive ping in time, dropping the connection",
			"timeout", timeout)
		_ = c.Conn.CloseNow()
		return
	}
}

// CloseNow closes the connection without the closing handshake. A Read waiting
// meanwhile returns the error of reading a closed connection.
func (c *Conn) CloseNow() error {
	c.endKeepalive()
	c.endReads()
	return c.Conn.CloseNow()
}

// endKeepalive stops the pings, if the connection sends any.
func (c *Conn) endKeepalive() {
	if c.stopPinging != nil {
		c.stopPinging()
	}
}

// Write sends a message, dropping the connection if the send stalls.
//
// The library puts no bound of its own on a send: once the peer stops reading
// and the write buffer fills, the send waits until the connection drops, and TCP
// can take many minutes to notice, holding up the service writing and every
// processor after it. The send is bounded by the send timeout instead. A send
// that outlasts it closes the connection, as the library does whenever a
// write's context ends, so the send fails the way any dropped connection does
// and the service's reconnect handling takes over.
//
// It lets go of the session's loop while it sends. Messages still go out in the
// order Write was called, as they would on a connection a single goroutine
// writes to.
func (c *Conn) Write(ctx context.Context, typ websocket.MessageType, p []byte) (err error) {
	ticket := c.takeTicket()
	if c.sendTimeout <= 0 {
		tasks.Await(func() {
			if err = c.waitTurn(ctx, ticket); err != nil {
				return
			}
			defer c.endTurn()
			err = c.Conn.Write(ctx, typ, p)
		})
		return err
	}
	sendCtx, cancel := context.WithTimeout(ctx, c.sendTimeout)
	defer cancel()
	tasks.Await(func() {
		if err = c.waitTurn(ctx, ticket); err != nil {
			return
		}
		defer c.endTurn()
		err = c.Conn.Write(sendCtx, typ, p)
	})
	if err != nil && ctx.Err() == nil && errors.Is(sendCtx.Err(), context.DeadlineExceeded) {
		slog.Warn("websocket send did not complete in time; the peer has stopped reading, "+
			"dropping the connection", "timeout", c.sendTimeout)
		return fmt.Errorf("%w within %s: %w", ErrSendTimeout, c.sendTimeout, err)
	}
	return err
}

// takeTicket gives a write its place in the order writes go out.
func (c *Conn) takeTicket() uint64 {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.writeTurn == nil {
		c.writeTurn = sync.NewCond(&c.writeMu)
	}
	t := c.nextTicket
	c.nextTicket++
	return t
}

// waitTurn waits until every write that took a ticket before this one has been
// sent, or until ctx ends, which gives the ticket up. It runs off the session's
// loop.
func (c *Conn) waitTurn(ctx context.Context, ticket uint64) error {
	stop := context.AfterFunc(ctx, func() {
		c.writeMu.Lock()
		defer c.writeMu.Unlock()
		c.writeTurn.Broadcast()
	})
	defer stop()
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	for c.servedTicket != ticket {
		if err := ctx.Err(); err != nil {
			if c.givenUp == nil {
				c.givenUp = map[uint64]bool{}
			}
			c.givenUp[ticket] = true
			return err
		}
		c.writeTurn.Wait()
	}
	return nil
}

// endTurn lets the next write go, past the tickets given up.
func (c *Conn) endTurn() {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	c.servedTicket++
	for c.givenUp[c.servedTicket] {
		delete(c.givenUp, c.servedTicket)
		c.servedTicket++
	}
	c.writeTurn.Broadcast()
}

// WriteIfOpen sends a message if the connection is open and sends nothing
// otherwise, reporting whether it went out.
//
// A service that only sends on an open connection checks its state and sends,
// and on a single event loop the two are one step: nothing changes the state in
// between. Here the connection is read by a goroutine of its own, and the
// library closes the connection as that goroutine reads the peer's close frame,
// before the failure is reported. A write in that gap finds the connection
// closed although Closed said it was open. WriteIfOpen takes such a write for
// what it is, a connection that was not open: nothing was sent, and it is no
// error. Any other failure is returned as Write returns it.
func (c *Conn) WriteIfOpen(ctx context.Context, typ websocket.MessageType, p []byte) (sent bool, err error) {
	if c.Closed() {
		return false, nil
	}
	if err := c.Write(ctx, typ, p); err != nil {
		// A send that stalled closed the connection itself, and still failed.
		if errors.Is(err, net.ErrClosed) && !errors.Is(err, ErrSendTimeout) {
			c.gone.Store(true)
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// ErrSendTimeout is wrapped by the error of a send that outlasted the send
// timeout, which dropped the connection.
//
//nolint:gochecknoglobals // sentinel error
var ErrSendTimeout = errors.New("wsutil: websocket send did not complete")

// SetSendTimeout sets how long one Write may wait on a peer that has stopped
// reading before the connection is dropped. Zero or less waits indefinitely.
func (c *Conn) SetSendTimeout(d time.Duration) {
	c.sendTimeout = max(d, 0)
}

// Close closes the connection, giving up on the closing handshake once the
// timeout passes rather than waiting the library's own deadline out. The peer
// not answering is logged, since a teardown that quietly cost the full timeout
// would otherwise go unnoticed; the library drops the connection behind us.
//
// A Read waiting meanwhile returns once the connection is closed, with the
// peer's close when it answered. A message read before the close and not yet
// taken by a Read is dropped, as every message the peer sends during the
// closing handshake is.
//
// It lets go of the session's loop while it waits for the peer. Closing a
// connection that is already closed succeeds.
func (c *Conn) Close(code websocket.StatusCode, reason string) (err error) {
	c.endKeepalive()
	c.endReads()
	done := make(chan error, 1)
	go func() { done <- c.Conn.Close(code, reason) }()
	tasks.Await(func() {
		select {
		case err = <-done:
		case <-time.After(c.closeTimeout):
			slog.Debug("peer did not acknowledge the websocket close, dropping the connection",
				"timeout", c.closeTimeout)
		}
	})
	// A connection already gone, closed by the peer or dropped, is closed:
	// there is nothing left to fail.
	if errors.Is(err, net.ErrClosed) {
		return nil
	}
	return err
}

// SetCloseTimeout sets how long Close waits for the peer to answer. Raise it for
// a peer that needs longer to close gracefully; zero sends the close and does
// not wait at all, for a peer that never acknowledges it. A negative value is
// ignored.
func (c *Conn) SetCloseTimeout(d time.Duration) {
	if d >= 0 {
		c.closeTimeout = d
	}
}

// HandshakeError is returned when the server refused the WebSocket handshake. It
// carries the status it refused with, so a caller can tell a request the server
// will go on refusing (a rejected key, a model the account cannot use) from a
// failure that may not repeat.
type HandshakeError struct {
	// StatusCode is the HTTP status the server refused the handshake with.
	StatusCode int
	// Header is the header of the response that refused the handshake, where a
	// provider may explain the refusal.
	Header http.Header
	// Body is the start of the body of the response that refused the
	// handshake, up to a kilobyte, where a provider may explain the refusal
	// too. It is nil when the response had none.
	Body []byte
	// Err is the underlying dial failure.
	Err error
}

// Error implements error.
func (e *HandshakeError) Error() string {
	return fmt.Sprintf("websocket handshake refused with status %d: %v", e.StatusCode, e.Err)
}

// Unwrap returns the underlying dial failure.
func (e *HandshakeError) Unwrap() error { return e.Err }

// HTTPStatusCode implements the interface the shared error classification looks
// for, so a refused handshake is classified by the status the server refused
// with: rejected credentials from a server that is merely unwell.
func (e *HandshakeError) HTTPStatusCode() int { return e.StatusCode }

// Permanent reports whether the server refused the request itself, rather than
// failing in a way that might not repeat. Retrying a refusal only spends the
// time before the caller learns of it.
func (e *HandshakeError) Permanent() bool {
	return e.StatusCode >= http.StatusBadRequest && e.StatusCode < http.StatusInternalServerError
}

// Permanent reports whether err is a refusal the server will repeat, so there is
// nothing to gain by dialing again.
func Permanent(err error) bool {
	var he *HandshakeError
	return errors.As(err, &he) && he.Permanent()
}

// Adopt wraps a connection that was accepted rather than dialed, so a server
// side gets the same bounded close a dialed one has. It applies readLimit when
// that is positive.
//
// The caller owns the connection either way: Accept hands it over, and this only
// takes over how it is closed.
func Adopt(conn *websocket.Conn, readLimit int64) *Conn {
	if readLimit > 0 {
		conn.SetReadLimit(readLimit)
	}
	return &Conn{Conn: conn, closeTimeout: DefaultCloseTimeout}
}

// Dial opens a WebSocket to url with the given headers, closes the handshake
// response body, and applies readLimit when it is positive. The caller owns the
// returned connection and must Close it. A handshake the server refused comes
// back as a *HandshakeError carrying the status.
//
// The connection pings the peer every DefaultPingInterval while it is being
// read, and drops itself when a ping goes unanswered for DefaultPingTimeout.
//
// A dial that fails reports the host it tried and why, but never the query: a
// provider may carry its credential there, and the error ends up in the log.
func Dial(ctx context.Context, url string, header http.Header, readLimit int64) (*Conn, error) {
	return dial(ctx, url, header, readLimit, DefaultPingInterval, DefaultPingTimeout)
}

// DialSubprotocols is Dial offering subprotocols in the handshake, most
// preferred first, for a provider that selects its message format by
// subprotocol. The one the server selected is the connection's Subprotocol,
// empty when it selected none: a caller that needs one checks it.
func DialSubprotocols(
	ctx context.Context, url string, header http.Header, readLimit int64, subprotocols []string,
) (*Conn, error) {
	return dialWith(ctx, url, header, readLimit, subprotocols, DefaultPingInterval, DefaultPingTimeout)
}

// dial is Dial with the keepalive's timing given.
func dial(
	ctx context.Context, url string, header http.Header, readLimit int64,
	pingInterval, pingTimeout time.Duration,
) (*Conn, error) {
	return dialWith(ctx, url, header, readLimit, nil, pingInterval, pingTimeout)
}

// dialWith is dial offering subprotocols in the handshake.
func dialWith(
	ctx context.Context, url string, header http.Header, readLimit int64, subprotocols []string,
	pingInterval, pingTimeout time.Duration,
) (*Conn, error) {
	var (
		conn *websocket.Conn
		resp *http.Response
		err  error
	)
	timeout, given := OpenTimeout(ctx)
	if !given {
		timeout = DefaultOpenTimeout
	}
	if timeout > 0 {
		// It bounds the handshake alone: the open connection outlives it.
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	tasks.Await(func() {
		//nolint:bodyclose // closed below, once the dial is back on the loop
		conn, resp, err = websocket.Dial(ctx, url, &websocket.DialOptions{HTTPHeader: header, Subprotocols: subprotocols})
	})
	status := 0
	var respHeader http.Header
	var respBody []byte
	if resp != nil {
		status = resp.StatusCode
		respHeader = resp.Header
		if resp.Body != nil {
			// A refused handshake's body is already read, up to a kilobyte.
			if err != nil {
				respBody, _ = io.ReadAll(io.LimitReader(resp.Body, handshakeBodyLimit))
			}
			_ = resp.Body.Close()
		}
	}
	if err != nil {
		err = redactDialError(err)
		if status != 0 {
			return nil, &HandshakeError{StatusCode: status, Header: respHeader, Body: respBody, Err: err}
		}
		return nil, err
	}
	if readLimit > 0 {
		conn.SetReadLimit(readLimit)
	}
	c := &Conn{
		Conn: conn, responseHeader: respHeader, closeTimeout: DefaultCloseTimeout, sendTimeout: DefaultSendTimeout,
	}
	c.startKeepalive(pingInterval, pingTimeout)
	return c, nil
}

// ResponseHeader is the header of the response that accepted the handshake,
// where a provider may name the session it opened. It is nil for a connection
// that was not dialed.
func (c *Conn) ResponseHeader() http.Header { return c.responseHeader }

// redactDialError rewrites a dial error so it no longer carries the query of
// the URL it dialed. The URL is spelled out by the HTTP client in the error
// text itself, which the library then wraps, so the whole message is rebuilt
// around the cause rather than the URL replaced in place.
func redactDialError(err error) error {
	var ue *neturl.Error
	if !errors.As(err, &ue) {
		return err
	}
	u, perr := neturl.Parse(ue.URL)
	if perr == nil && u.RawQuery == "" && u.User == nil && u.Fragment == "" {
		return err
	}
	// A URL that does not parse is left out altogether, since nothing says
	// which part of it is safe to show.
	redacted := ""
	if perr == nil {
		u.RawQuery, u.User, u.Fragment = "", nil, ""
		redacted = u.String()
	}
	return fmt.Errorf("websocket dial: %w", &neturl.Error{Op: ue.Op, URL: redacted, Err: ue.Err})
}
