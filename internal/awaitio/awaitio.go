// Package awaitio lets a task of a session's loop (see package tasks) wait on
// I/O without holding the loop: an HTTP client whose round trips and response
// bodies let go of the loop while they wait, and a reader that does the same
// for any stream.
//
// A provider built on it runs its own code on the loop, as the session's other
// tasks do, and only the network lets go: the request going out and its answer
// coming back, each read of the response body, and closing it. Everything in
// between (building the request, parsing what came back, yielding audio)
// happens as one step of the session.
//
// Every wait goes through tasks.Await for the task the calling goroutine runs,
// looked up at the moment it waits. So the same client works unchanged from a
// goroutine that is not a task, where each call just blocks, and from inside a
// call already wrapped in tasks.Await, where the loop is already let go and
// each call runs as it is.
package awaitio

import (
	"context"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/gojargo/jargo/tasks"
)

// Transport is an http.RoundTripper that lets go of the calling task's loop
// while Base answers, and hands back a response whose body lets go of it for
// each read and for closing.
type Transport struct {
	// Base sends the requests. Nil uses http.DefaultTransport.
	Base http.RoundTripper
}

// RoundTrip sends req through Base, letting go of the loop until the response
// headers arrive or the request fails.
func (t *Transport) RoundTrip(req *http.Request) (*http.Response, error) {
	base := t.Base
	if base == nil {
		base = http.DefaultTransport
	}
	var (
		resp *http.Response
		err  error
	)
	// The body is wrapped below and closed by whoever reads it, outside the
	// closure the linter looks in.
	tasks.Await(func() {
		resp, err = base.RoundTrip(req) //nolint:bodyclose // see above
		if err != nil {
			awaitClientTimeout(req, err)
		}
	})
	if err != nil {
		return nil, err
	}
	// A protocol switch hands back the connection itself as the body, which
	// its new owner writes to as well, so it is left as it is.
	if resp.Body != nil && resp.Body != http.NoBody && resp.StatusCode != http.StatusSwitchingProtocols {
		resp.Body = &body{rc: resp.Body}
	}
	return resp, nil
}

// CloseIdleConnections closes the idle connections of Base, when it keeps any,
// so a client sending through t can still drop them.
func (t *Transport) CloseIdleConnections() {
	base := t.Base
	if base == nil {
		base = http.DefaultTransport
	}
	if c, ok := base.(interface{ CloseIdleConnections() }); ok {
		c.CloseIdleConnections()
	}
}

// clientTimeoutGrace bounds the wait of awaitClientTimeout.
const clientTimeoutGrace = 10 * time.Millisecond

// awaitClientTimeout gives a client's timeout the moment it needs to be
// recognized as one. For a transport that is not the standard library's, a
// client enforces its Timeout twice over: a deadline on the request's context,
// and a timer that marks the request timed out and then closes req.Cancel. The
// deadline can win by an instant, and the client then reports a bare context
// error where it would have named its timeout. Waiting for the timer here makes
// it report the same error either way.
func awaitClientTimeout(req *http.Request, err error) {
	//nolint:staticcheck // req.Cancel is how the client's timer is seen from a transport
	cancel := req.Cancel
	if cancel == nil || !errors.Is(err, context.DeadlineExceeded) {
		return
	}
	timer := time.NewTimer(clientTimeoutGrace)
	defer timer.Stop()
	select {
	case <-cancel:
	case <-timer.C:
	}
}

// Client returns a client that sends its requests as c does, through a
// Transport around c's own transport. c itself is left as it is, so a client
// the caller shares with other code keeps blocking for that code. A nil c
// stands for a zero http.Client. A c that already sends through a Transport
// is copied as it is.
func Client(c *http.Client) *http.Client {
	var out http.Client
	if c != nil {
		out = *c
	}
	if _, ok := out.Transport.(*Transport); !ok {
		out.Transport = &Transport{Base: out.Transport}
	}
	return &out
}

// Reader returns a reader of r whose every read lets go of the calling task's
// loop while it waits for r.
func Reader(r io.Reader) io.Reader { return reader{r: r} }

// reader is what Reader returns.
type reader struct{ r io.Reader }

func (a reader) Read(p []byte) (n int, err error) {
	tasks.Await(func() { n, err = a.r.Read(p) })
	return n, err
}

// body is a response body whose reads and close let go of the calling task's
// loop while they wait.
type body struct{ rc io.ReadCloser }

func (b *body) Read(p []byte) (n int, err error) {
	tasks.Await(func() { n, err = b.rc.Read(p) })
	return n, err
}

func (b *body) Close() error {
	var err error
	tasks.Await(func() { err = b.rc.Close() })
	return err
}
