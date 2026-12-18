// Package wsserver is a WebSocket media transport for telephony. It serves a
// WebSocket endpoint a phone provider (Twilio, Telnyx, Plivo) streams call audio
// over, and bridges that socket to a jargo pipeline: inbound messages become
// InputAudioRawFrames and outbound audio becomes provider media messages.
//
// The wire format is provider-specific, so it is supplied as a Serializer; the
// transport itself is provider-agnostic.
//
// Telephony audio is companded 8 kHz on the wire, but the pipeline does not have
// to run at that rate. A Serializer built on Codec converts between the two at
// each edge, so the pipeline can run at whatever rate suits its services: a
// transcriber handed 8 kHz and a voice asked for 8 kHz are both worse than
// converting once on the way in and once on the way out. Set the pipeline rate
// as usual and the serializer follows it.
package wsserver

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/audio"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/security"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/transport"
)

// readLimit bounds a single inbound WebSocket message, at the 16 MiB an ASGI
// server allows by default.
const readLimit = 16 << 20

// Serializer converts between jargo frames and a provider's WebSocket wire
// format. One Serializer serves one session; it is not safe for concurrent use
// across sessions.
type Serializer interface {
	// Setup captures pipeline configuration from the StartFrame.
	Setup(s processor.Setup) error
	// Serialize converts an outbound frame to the wire messages to send for
	// it, in order. It returns none when there is nothing to send for this
	// frame: the serializer does not send it at all, or it is holding the
	// frame's audio back and will emit it on a later call. The output hands
	// over every frame it writes, and the interruption, end and cancel frames
	// it acts on, so most frames have nothing to send. The interruption, end
	// and cancel frames let the serializer emit a "clear" message or hang up
	// the call; application messages are encoded for its own wire after
	// asking BaseSerializer.ShouldIgnoreFrame whether they belong on it.
	Serialize(f frames.Frame) ([]Message, error)
	// Deserialize converts an inbound wire message to the frames it carries,
	// which the transport pushes in order. It returns none when the message
	// carries no frame (handshake, marks, stop), cannot be parsed, or the
	// serializer is waiting for more of it, and several when it carries
	// several. A serializer that needs to know whether the message came as
	// text or as binary implements MessageDeserializer as well.
	Deserialize(data []byte) ([]frames.Frame, error)
}

// closableSerializer is a Serializer holding resources that have to be handed
// back when the session ends, a native resampler being the case here. It is
// optional, and separate from Serializer so that a serializer holding nothing
// does not have to say so.
type closableSerializer interface {
	Close()
}

// The events a WebSocket transport raises. Each carries nothing, because the
// session it concerns is this one:
//
//	event.On(tr.Events(), wsserver.EventClientDisconnected,
//	    func(ctx context.Context, _ struct{}) { … })
const (
	// EventClientConnected fires once the client is on the line and the
	// session can carry conversation. Register for it before running the
	// pipeline: the socket was accepted before the pipeline was built, so the
	// client is already there and this fires as the pipeline starts.
	EventClientConnected = transport.EventClientConnected
	// EventClientDisconnected fires when the client hangs up. It does not fire
	// for a session this side ended, which is a shutdown already under way
	// rather than news about the client.
	EventClientDisconnected = transport.EventClientDisconnected
	// EventSessionTimeout fires when a session has run for
	// Params.SessionTimeout without ending.
	EventSessionTimeout = "on_session_timeout"
)

// Transport bridges a WebSocket session to a pipeline.
type Transport struct {
	transport.BaseTransport
	sess   *Session
	ser    Serializer
	params Params

	// mu guards in and out, built when first asked for unless a transport built
	// on this one sets its own (see SetInput and SetOutput).
	mu  sync.Mutex
	in  *InputTransport
	out *OutputTransport
}

// Params configures a WebSocket server transport: the media parameters every
// transport takes, plus the ones only a server serving its own socket has.
type Params struct {
	transport.Params

	// AllowedOrigins are the origins a browser client may open the socket from.
	//
	// DefaultParams fills it from security.AllowedOriginsEnv, so a deployment
	// can set the policy once for every endpoint it serves.
	//
	// Empty, which is what an unset variable leaves, allows every origin, and is
	// what a telephony provider needs: it is not a browser and sends no Origin
	// header at all.
	// Naming origins allows only those, matched whole and without regard to
	// case, and turns away a request whose origin is missing.
	//
	// Set it for an endpoint a browser connects to. Without it, a page on any
	// other site can open this socket in a visitor's browser and hold a
	// conversation as them.
	AllowedOrigins []string

	// AddWAVHeader wraps every outgoing chunk of audio in a WAV container
	// before the serializer encodes it, for a client that plays whole blobs
	// rather than a raw PCM stream. Off by default, which is what a provider
	// streaming a call expects.
	AddWAVHeader bool

	// FixedAudioPacketSize frames outgoing binary payloads at exactly this many
	// bytes, holding back whatever does not fill a packet until the next one
	// completes it. Zero, the default, sends each payload as the serializer
	// produced it.
	//
	// Set it for a media endpoint that requires strict framing: 640 bytes is
	// 20 ms of 16 kHz mono 16-bit PCM. It applies only to binary payloads, since
	// a wire whose messages are text frames them itself.
	FixedAudioPacketSize int

	// SessionTimeout bounds how long one session may run. When it elapses with
	// the socket still open, EventSessionTimeout fires; zero, the default,
	// leaves a session to run as long as it likes.
	//
	// Nothing is closed by it. What to do about a session that has gone on too
	// long is the endpoint's call, and it usually wants to say something before
	// ending the pipeline rather than cutting the caller off mid-sentence.
	SessionTimeout time.Duration

	// CloseTimeout bounds how long closing a session waits for the client to
	// answer the close handshake. The close frame is sent first, so a client
	// sees the session end normally; a dead or half-closed peer then holds the
	// shutdown up for no longer than this. Nil waits half a second, and zero
	// does not wait.
	CloseTimeout *time.Duration
}

// defaultCloseTimeout is how long closing a session waits for the client's
// half of the close handshake, when Params.CloseTimeout is nil.
const defaultCloseTimeout = 500 * time.Millisecond

// DefaultParams returns the transport defaults, with the origins
// security.AllowedOriginsEnv names and no restriction when it is unset.
func DefaultParams() Params {
	return Params{
		Params:         transport.DefaultParams(),
		AllowedOrigins: security.DefaultAllowedOrigins(),
	}
}

// ErrOriginNotAllowed is returned by Accept when the request's Origin header is
// missing from, or absent against, the origins Params.AllowedOrigins names.
var ErrOriginNotAllowed = errors.New("wsserver: origin not allowed")

// Accept upgrades an HTTP request to a WebSocket and builds a Transport that
// uses ser for the wire format. Call it from an http.HandlerFunc; the returned
// Transport's Input and Output go at the head and tail of the pipeline, and
// Done reports when the call ends.
//
// A request whose origin params.AllowedOrigins does not name is refused before
// the upgrade, with ErrOriginNotAllowed and no reply written. The caller
// answers it, so that an endpoint can choose what to tell a rejected client.
func Accept(
	w http.ResponseWriter, r *http.Request, ser Serializer, params Params, opts ...transport.Option,
) (*Transport, error) {
	c, err := AcceptConn(w, r, params)
	if err != nil {
		return nil, err
	}
	return NewTransport(c, ser, params, opts...), nil
}

// AcceptConn is the upgrade Accept does, origin check included, for a transport
// built on this one that wants the accepted connection rather than a Transport.
// Hand the connection to NewTransport, or to that transport's own constructor.
func AcceptConn(w http.ResponseWriter, r *http.Request, params Params) (*websocket.Conn, error) {
	if !security.IsOriginAllowed(r.Header.Get("Origin"), params.AllowedOrigins) {
		return nil, fmt.Errorf("%w: %q", ErrOriginNotAllowed, r.Header.Get("Origin"))
	}
	// The origins are checked above rather than handed to the library, whose own
	// rule is a different one: it compares the origin's host against the request
	// host, which turns away a client legitimately served from elsewhere.
	return websocket.Accept(w, r, &websocket.AcceptOptions{OriginPatterns: []string{"*"}})
}

// NewTransport builds a Transport on a WebSocket that has already been
// accepted, using ser for the wire format. Messages a server read off the
// socket before, such as a provider's opening messages it told the provider
// from, are not handed to the transport. opts name the transport and its
// processors (see transport.WithInputName).
func NewTransport(c *websocket.Conn, ser Serializer, params Params, opts ...transport.Option) *Transport {
	c.SetReadLimit(readLimit)
	sess := &Session{conn: c, done: make(chan struct{}), closeTimeout: defaultCloseTimeout}
	sess.readCtx, sess.cancelRead = context.WithCancel(context.Background())
	if params.CloseTimeout != nil {
		sess.closeTimeout = *params.CloseTimeout
	}
	t := &Transport{
		Name:   "WebSocketServerTransport",
		sess:   sess,
		ser:    ser,
		params: params,
	}
	t.Apply(opts...)
	return t
}

// Input returns the input processor: the InputTransport, or the input built on
// it that SetInput gave the transport.
func (t *Transport) Input() processor.Processor { return t.inputTransport().Self() }

// Output returns the output processor: the OutputTransport, or the output built
// on it that SetOutput gave the transport.
func (t *Transport) Output() processor.Processor { return t.outputTransport().Self() }

// SetInput makes in the transport's input, for a transport built on this one
// whose input handles frames of its own (see NewInputTransport). Set it before
// the input or the events are first asked for.
func (t *Transport) SetInput(in *InputTransport) {
	t.mu.Lock()
	t.in = in
	t.mu.Unlock()
}

// SetOutput makes out the transport's output, for a transport built on this one
// whose output handles frames of its own (see NewOutputTransport). Set it before
// the output is first asked for.
func (t *Transport) SetOutput(out *OutputTransport) {
	t.mu.Lock()
	t.out = out
	t.mu.Unlock()
}

func (t *Transport) inputTransport() *InputTransport {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.in == nil {
		t.in = NewInputTransport(t, nil)
	}
	return t.in
}

func (t *Transport) outputTransport() *OutputTransport {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.out == nil {
		t.out = NewOutputTransport(t, nil)
	}
	return t.out
}

// Done is closed when the call ends: the client hung up, or the pipeline
// finished with the session and the connection was closed. Cancel the pipeline
// context on it.
//
// A shutdown the pipeline started itself reports only once the output has sent
// the last of its audio, so canceling on this cannot cut off a goodbye spoken
// on the way out.
func (t *Transport) Done() <-chan struct{} { return t.sess.done }

// Events is the registry of events this transport raises. See
// EventClientConnected, EventClientDisconnected and EventSessionTimeout.
func (t *Transport) Events() *event.Registry { return t.inputTransport().Events() }

// Serializer returns the serializer the transport encodes and decodes messages
// with.
func (t *Transport) Serializer() Serializer { return t.ser }

// Session owns one WebSocket connection and serializes writes, which
// coder/websocket requires.
//
// Both sides of the transport write to the same connection, and an EndFrame
// reaches the input before the output. Closing it as soon as the input was done
// would cut off whatever the output has still to send, which on a call that ends
// politely is the goodbye itself. So each side takes a hold while the pipeline
// is set up and gives it back when it stops, and the connection closes once
// neither side holds it.
type Session struct {
	conn    *websocket.Conn
	writeMu sync.Mutex
	// closing is set by the first Close or abort, which does the closing. It
	// is a flag rather than a sync.Once, so a later call returns at once
	// instead of waiting on a lock the first holds for as long as the close
	// takes: that wait would hold the session's loop, which the first needs
	// back to finish.
	closing  atomic.Bool
	doneOnce sync.Once
	done     chan struct{}

	mu sync.Mutex
	// holds counts the sides of the transport still using the connection.
	holds int
	// stopRead ends the receive task, registered by the input once it starts
	// reading. The read is ended here, as the connection closes, rather than
	// when the input stops: canceling a read closes the connection underneath,
	// and the output may still have audio to send.
	stopRead func()
	// closeTimeout bounds the wait for the client's half of the close
	// handshake.
	closeTimeout time.Duration

	// readCtx is the context the connection is read under, and cancelRead ends
	// it. It is the session's own and not the receive task's: canceling a read
	// closes the connection underneath, so a receive task canceled while the
	// close is still on its way out must not take the read with it.
	readCtx    context.Context
	cancelRead context.CancelFunc
	// reading is the read under way, nil when there is none.
	reading chan readResult
}

// readResult is what one read of the connection returned.
type readResult struct {
	msg Message
	err error
}

// read returns the next message, waiting for it off the loop. When ctx ends
// first it returns ctx's error and leaves the read under way: the next call
// picks it up, and closing the session ends it.
func (s *Session) read(ctx context.Context) (Message, error) {
	s.mu.Lock()
	pending := s.reading
	if pending == nil {
		pending = make(chan readResult, 1)
		s.reading = pending
		go func() {
			typ, data, err := s.conn.Read(s.readCtx)
			pending <- readResult{msg: Message{Data: data, Binary: typ == websocket.MessageBinary}, err: err}
		}()
	}
	s.mu.Unlock()

	var (
		res readResult
		got bool
	)
	tasks.Await(func() {
		select {
		case res = <-pending:
			got = true
		case <-ctx.Done():
		}
	})
	if !got {
		return Message{}, ctx.Err()
	}
	s.mu.Lock()
	s.reading = nil
	s.mu.Unlock()
	return res.msg, res.err
}

// write sends one message. The WebSocket library closes the whole connection
// when ctx ends while a write is under way, since the peer would otherwise be
// left with half a frame, so ctx has to be one whose end means the call is over:
// the output's lifetime, bounded by its write timeout. A barge-in must never
// cancel it. The base output keeps its audio task running through one for that
// reason, so a write it lands on is left to finish.
//
// The write waits off the loop, and so does the lock that keeps two writes
// from going out at once: it is never held by a task that holds the loop.
//
// A write that fails is logged as a warning and not returned: the peer can go
// at any point, including between the check that it is still there and the
// write itself, and the sends after it are skipped once the session sees it
// closed. Only the end of ctx is returned, so a write timeout still reaches
// the base output.
func (s *Session) write(ctx context.Context, m Message) error {
	typ := websocket.MessageText
	if m.Binary {
		typ = websocket.MessageBinary
	}
	var err error
	tasks.Await(func() {
		s.writeMu.Lock()
		defer s.writeMu.Unlock()
		err = s.conn.Write(ctx, typ, m.Data)
	})
	if err != nil {
		if cerr := ctx.Err(); cerr != nil {
			return cerr
		}
		slog.Warn("wsserver: exception sending data", "err", err, "closed", s.closed())
	}
	return nil
}

// hold registers one side of the transport as a user of the connection. Both
// sides take theirs while the pipeline is being set up, before any frame flows,
// so neither can find the connection already closed by the time it starts.
func (s *Session) hold() {
	s.mu.Lock()
	s.holds++
	s.mu.Unlock()
}

// release gives back one hold and closes the connection once none remain.
// Whichever side finishes last is the one that closes, which is what lets the
// output send the last of its audio after the input has stopped reading. A
// pipeline built without the output in it leaves the input holding it alone, and
// its release closes the connection as before.
func (s *Session) release() {
	s.mu.Lock()
	s.holds--
	last := s.holds <= 0
	s.mu.Unlock()
	if last {
		s.Close()
	}
}

// setStopRead registers how the receive task is ended, which only the input
// knows.
func (s *Session) setStopRead(stop func()) {
	s.mu.Lock()
	s.stopRead = stop
	s.mu.Unlock()
}

// endRead ends the receive task and the read under way, and waits for both, so
// nothing is still reading the connection by the time it is closed. It does
// nothing for a session that never started reading.
func (s *Session) endRead() {
	s.mu.Lock()
	stop := s.stopRead
	s.mu.Unlock()
	if stop != nil {
		stop()
	}
	s.cancelRead()
	s.mu.Lock()
	pending := s.reading
	s.reading = nil
	s.mu.Unlock()
	if pending != nil {
		<-pending
	}
}

// closed reports that the call is over, whether the peer hung up or this side
// finished with the session. Nothing more can be written to it.
func (s *Session) closed() bool {
	select {
	case <-s.done:
		return true
	default:
		return false
	}
}

// signalDone reports the call as over to whoever waits on Done. It is
// idempotent, and separate from Close because the peer hanging up ends the call
// before the connection is closed: the pipeline is still draining, and waiting
// for the close would mean waiting on the very shutdown this report is meant to
// start.
func (s *Session) signalDone() {
	s.doneOnce.Do(func() { close(s.done) })
}

// logCloseError reports how closing the connection failed: at debug level a
// peer already gone, which is the ordinary race on a hang-up, and as an error
// anything else. A close that went through logs nothing.
func logCloseError(err error) {
	if err == nil {
		return
	}
	if ce, ok := errors.AsType[websocket.CloseError](err); ok {
		slog.Debug(fmt.Sprintf("wsserver: peer already disconnected while closing the websocket: %T (code=%d)",
			ce, ce.Code))
		return
	}
	if errors.Is(err, net.ErrClosed) || errors.Is(err, io.EOF) {
		slog.Debug(fmt.Sprintf("wsserver: peer already disconnected while closing the websocket: %T (%v)", err, err))
		return
	}
	slog.Error(fmt.Sprintf("wsserver: exception while closing the websocket: %T (%v)", err, err))
}

// Close sends the client a normal close, ends the receive task, takes the
// socket down and signals Done. It is idempotent.
//
// The close frame goes out first, so the client sees the session end normally
// (1000) rather than the connection drop. The wait for the client's answer is
// bounded by the close timeout: a peer that has gone holds the frame handling
// up for no longer than that, rather than for the library's own five seconds.
// The close itself goes on past the timeout, and the receive task and the
// socket are taken down once it is over: cutting the socket when the timeout
// expires could cut the close frame before it has gone out.
//
// The close runs on a goroutine of its own and is waited for off the loop, so
// the rest of the session runs meanwhile, the receive task reading the
// client's answer included. A call made while another is closing returns at
// once.
func (s *Session) Close() {
	if !s.closing.CompareAndSwap(false, true) {
		return
	}
	s.signalDone()
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		logCloseError(s.conn.Close(websocket.StatusNormalClosure, ""))
		s.endRead()
		_ = s.conn.CloseNow()
	}()
	tasks.Await(func() {
		timer := time.NewTimer(s.closeTimeout)
		defer timer.Stop()
		select {
		case <-closed:
		case <-timer.C:
			slog.Debug("wsserver: the client did not answer the close in time; proceeding with shutdown",
				"timeout", s.closeTimeout)
		}
	})
}

func channels(n int) int {
	if n == 0 {
		return 1
	}
	return n
}

// InputTransport reads provider messages off the socket, deserializes them, and
// pushes the resulting frames into the pipeline.
type InputTransport struct {
	*transport.BaseInput
	sess *Session
	ser  Serializer
	// sessionTimeout bounds how long the session may run before the event fires.
	sessionTimeout time.Duration

	mu sync.Mutex
	// stopping records that the pipeline has stopped, so a message that arrives
	// after it is not delivered and the read ending is not mistaken for the
	// peer hanging up.
	stopping bool
	// monitorTask is the session timeout monitor while the input runs.
	monitorTask *tasks.Task

	holdOnce sync.Once
	// released is set by the first release of the input's hold. It is a flag
	// rather than a sync.Once for the reason Session.closing is.
	released atomic.Bool
}

// NewInputTransport builds the input of t, over its session and with its
// serializer. self is the input built on the returned one, which embeds it and
// is what the pipeline runs, so it can handle frames of its own around this
// one's; nil makes the input its own. Give the input to t with SetInput.
func NewInputTransport(t *Transport, self transport.InputDriver) *InputTransport {
	in := &InputTransport{sess: t.sess, ser: t.ser, sessionTimeout: t.params.SessionTimeout}
	if self == nil {
		self = in
	}
	in.BaseInput = transport.NewBaseInput("WSInput", t.params.Params, self, processor.WithName(t.InputName))
	in.Events().Register(EventClientConnected, false)
	in.Events().Register(EventClientDisconnected, false)
	in.Events().Register(EventSessionTimeout, false)
	return in
}

// monitorWebsocket raises EventSessionTimeout once the session has run for as
// long as it is allowed to, and does nothing for one that ends first. It is
// started with the receive task, so the clock runs from the point the session
// begins carrying conversation rather than from the socket being accepted.
func (in *InputTransport) monitorWebsocket(ctx context.Context) {
	if tasks.Sleep(ctx, in.sessionTimeout) != nil {
		return
	}
	in.Events().Call(ctx, EventSessionTimeout, in, struct{}{})
}

// Setup sets the input up and the serializer with it, so the serializer has
// the pipeline's configuration before the first message it must decode.
//
// The output sets the serializer up as well, so a pipeline without the input in
// it still has one. A serializer that cannot set itself up fails the setup,
// which the pipeline reports as a permanent error: the session cannot speak the
// provider's wire format, and the pipeline worker's ProcessorUnusablePolicy
// decides whether the pipeline ends with it.
func (in *InputTransport) Setup(ctx context.Context, s processor.Setup) error {
	// Taken here rather than when the reading starts, so the output cannot
	// find the connection closed before its own StartFrame has reached it.
	in.holdOnce.Do(in.sess.hold)

	if err := in.BaseInput.Setup(ctx, s); err != nil {
		return err
	}
	return in.ser.Setup(s)
}

// StartReading starts the receive task, once the StartFrame has reached the
// rest of the pipeline.
func (in *InputTransport) StartReading(ctx context.Context) error {
	// The read deliberately outlives the input. Canceling a read closes the
	// connection underneath, which would cut off audio the output has still to
	// send: on a call that ends politely, the goodbye. The read is ended by the
	// session instead, when the connection is closed.
	readCtx := context.WithoutCancel(ctx)
	// The session timeout only runs while the input does: stopping it stops
	// the monitor.
	var monitorTask *tasks.Task
	if in.sessionTimeout > 0 {
		monitorTask = in.CreateTask(ctx, "monitor_websocket", in.monitorWebsocket)
		in.mu.Lock()
		in.monitorTask = monitorTask
		in.mu.Unlock()
	}

	// The socket was accepted before the pipeline was built, so the client is
	// already there. It is reported before the first inbound message is read, so
	// the conversation starts with the connection already accounted for.
	in.Events().Call(ctx, EventClientConnected, in, struct{}{})
	in.PushClientConnected(ctx)

	receiveTask := in.CreateTask(readCtx, "receive_messages", in.receiveMessages)
	in.sess.setStopRead(func() {
		_ = in.CancelTask(context.Background(), monitorTask, processor.DefaultCancelTaskTimeout)
		_ = in.CancelTask(context.Background(), receiveTask, processor.DefaultCancelTaskTimeout)
	})
	return nil
}

// StopReading tears the input down on a graceful end (see teardown).
func (in *InputTransport) StopReading(ctx context.Context, _ *frames.EndFrame) error {
	in.teardown(ctx)
	return nil
}

// CancelReading tears the input down on a cancel (see teardown).
func (in *InputTransport) CancelReading(ctx context.Context, _ *frames.CancelFrame) error {
	in.teardown(ctx)
	return nil
}

// Cleanup cleans the input up, then tears it down for a pipeline that never
// delivered an end or cancel frame (see teardown).
func (in *InputTransport) Cleanup(ctx context.Context) error {
	err := in.BaseInput.Cleanup(ctx)
	in.EventLoop().Run(func() { in.teardown(ctx) })
	return err
}

// teardown stops delivering inbound frames, stops the session timeout and
// gives back the input's hold on the connection. It can be called more than
// once.
//
// It neither ends the read nor waits for it. The output may still have audio to
// send, and ending the read would close the connection out from under it, so
// that is left to whichever side releases its hold last. On a pipeline built
// without the output in it that is this call, and the connection closes here as
// it always did.
func (in *InputTransport) teardown(ctx context.Context) {
	in.mu.Lock()
	in.stopping = true
	monitorTask := in.monitorTask
	in.monitorTask = nil
	in.mu.Unlock()
	if monitorTask != nil {
		_ = in.CancelTask(ctx, monitorTask, processor.DefaultCancelTaskTimeout)
	}
	if in.released.CompareAndSwap(false, true) {
		in.sess.release()
	}
}

// stopped reports that the pipeline has stopped and the receive task is no
// longer to deliver what it reads.
func (in *InputTransport) stopped() bool {
	in.mu.Lock()
	defer in.mu.Unlock()
	return in.stopping
}

// receiveMessages reads the socket, deserializes each message and pushes what
// it carries into the pipeline: audio through the base's audio queue, a client
// message broadcast, and anything else downstream. Only the read waits off the
// loop; the rest is done holding it, as one step among the session's tasks.
//
// A message the serializer fails to deserialize ends the reading, and the
// client is reported disconnected: the serializer can no longer follow the
// call. The connection stays open, so whatever the pipeline does about it,
// such as hanging the call up, still reaches the client.
func (in *InputTransport) receiveMessages(ctx context.Context) {
	for {
		msg, err := in.sess.read(ctx)
		if err != nil {
			if !peerDisconnected(ctx, err) {
				slog.Error(fmt.Sprintf("wsserver: exception receiving data: %T (%v)", err, err), "processor", in.Name())
			}
			in.reportPeerGone(ctx)
			return
		}
		if in.stopped() {
			// The pipeline has stopped and is draining what it already has.
			// Whatever arrives now belongs to a call that is already over.
			return
		}
		fs, err := DeserializeMessage(in.ser, msg)
		if err != nil {
			slog.Error("wsserver: exception receiving data", "processor", in.Name(), "err", err)
			in.reportClientDisconnected(ctx)
			return
		}
		for _, f := range fs {
			in.pushReceived(ctx, f)
		}
	}
}

// pushReceived pushes a frame a message from the client carried.
func (in *InputTransport) pushReceived(ctx context.Context, f frames.Frame) {
	if af, ok := f.(frames.InputAudioFrame); ok {
		in.PushAudioFrame(ctx, af)
		return
	}
	if mf, ok := f.(*frames.InputTransportMessageFrame); ok {
		// Broadcast, so whatever handles client messages hears them whether it
		// sits ahead of this transport or behind it.
		in.PushTransportMessage(ctx, mf.Message)
		return
	}
	_ = in.PushFrame(ctx, f, processor.Downstream)
}

// peerDisconnected reports a read that ended because the connection did: the
// peer closing it, or going away without a word, or this side shutting the
// read down. Any other failure, a message over the read limit say, is worth
// logging.
func peerDisconnected(ctx context.Context, err error) bool {
	if ctx.Err() != nil {
		return true
	}
	if _, ok := errors.AsType[websocket.CloseError](err); ok {
		return true
	}
	if errors.Is(err, net.ErrClosed) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	_, isNetErr := errors.AsType[*net.OpError](err)
	return isNetErr
}

// reportPeerGone ends the call when the read stopped because the peer did. A
// read that ends because this side stopped it is a shutdown already under way,
// and reporting that would have the endpoint cancel the pipeline in the middle
// of its own drain, taking the goodbye with it.
func (in *InputTransport) reportPeerGone(ctx context.Context) {
	if in.stopped() {
		return
	}
	in.sess.signalDone()
	in.reportClientDisconnected(ctx)
}

// reportClientDisconnected raises EventClientDisconnected, unless this side is
// the one ending the session.
func (in *InputTransport) reportClientDisconnected(ctx context.Context) {
	if in.stopped() {
		return
	}
	in.Events().Call(ctx, EventClientDisconnected, in, struct{}{})
}

// OutputTransport serializes outbound audio and control frames and writes them
// to the socket.
type OutputTransport struct {
	*transport.BaseOutput
	sess   *Session
	ser    Serializer
	params Params

	// packetMu guards the buffer that holds back audio which does not fill a
	// whole packet. See Params.FixedAudioPacketSize.
	packetMu     sync.Mutex
	packetBuffer []byte

	// WriteAudio is called as soon as audio is produced, by the TTS say, and
	// this is only a network connection, so audio would otherwise go out far
	// faster than it plays. Blocking for as long as a chunk takes to play
	// emulates an audio device, keeping the provider's playout buffer shallow so
	// a barge-in cuts audio that has not been handed over yet.
	paceMu sync.Mutex
	// sendInterval is how long one chunk takes to play, set on the StartFrame.
	sendInterval time.Duration
	// nextSend is when the next chunk is due. The zero time means send now and
	// start the clock from there.
	nextSend time.Time

	holdOnce sync.Once
	// released is set by the first release of the output's hold. It is a flag
	// rather than a sync.Once for the reason Session.closing is.
	released atomic.Bool
}

// chunkDuration is how long one chunk of 16-bit PCM takes to play.
func chunkDuration(chunkSize, sampleRate, numChannels int) time.Duration {
	bytesPerSec := sampleRate * numChannels * 2
	if chunkSize <= 0 || bytesPerSec <= 0 {
		return 0
	}
	return time.Duration(chunkSize) * time.Second / time.Duration(bytesPerSec)
}

// NewOutputTransport builds the output of t, over its session and with its
// serializer. self is the output built on the returned one, which embeds it and
// is what the pipeline runs, so it can handle frames of its own around this
// one's; nil makes the output its own. Give the output to t with SetOutput.
func NewOutputTransport(t *Transport, self transport.OutputDriver) *OutputTransport {
	out := &OutputTransport{sess: t.sess, ser: t.ser, params: t.params}
	if self == nil {
		self = out
	}
	out.BaseOutput = transport.NewBaseOutput("WSOutput", t.params.Params, self, processor.WithName(t.OutputName))
	return out
}

// WriteFrame writes a frame to the WebSocket through the serializer. Audio is
// paced as if played by an audio device; any other frame is handed to the
// serializer as it arrives.
func (out *OutputTransport) WriteFrame(ctx context.Context, f frames.Frame) (bool, error) {
	if af, ok := f.(frames.OutputAudioFrame); ok {
		return out.writeAudioFrame(ctx, af)
	}
	return out.SendFrame(ctx, f), nil
}

// writeAudioFrame serializes a PCM chunk to a provider media message and sends
// it.
func (out *OutputTransport) writeAudioFrame(ctx context.Context, f frames.OutputAudioFrame) (bool, error) {
	if out.sess.closed() {
		return false, nil
	}
	// The audio goes out as a frame of its own, at the rate and channel count
	// the transport plays: the serializer sees the audio, not the frame that
	// carried it through the pipeline.
	frame := frames.NewOutputAudioRawFrame(f.AudioData().Audio, out.SampleRate(), channels(out.params.AudioOutChannels))
	if out.params.AddWAVHeader {
		frame = frames.NewOutputAudioRawFrame(
			audio.PCMToWAV(frame.Audio, frame.SampleRate, frame.NumChannels), frame.SampleRate, frame.NumChannels)
	}

	// A serializer that buffers audio across calls emits nothing on most of
	// them, and it has still taken the chunk it was given: the audio reaches the
	// client inside a later message. So the chunk is paced either way, and only
	// a chunk that failed to send is left unpaced.
	if !out.SendFrame(ctx, frame) {
		return false, nil
	}
	out.writeAudioSleep(ctx)
	return true, nil
}

// write sends one wire message, framing binary payloads at a fixed size when the
// endpoint asked for that. Whatever does not fill a packet is held back until
// the next payload completes it, so the endpoint never sees a short frame.
func (out *OutputTransport) write(ctx context.Context, msg Message) error {
	size := out.params.FixedAudioPacketSize
	if size <= 0 || !msg.Binary {
		return out.sess.write(ctx, msg)
	}

	out.packetMu.Lock()
	out.packetBuffer = append(out.packetBuffer, msg.Data...)
	var packets [][]byte
	for len(out.packetBuffer) >= size {
		p := make([]byte, size)
		copy(p, out.packetBuffer[:size])
		packets = append(packets, p)
		out.packetBuffer = out.packetBuffer[size:]
	}
	out.packetMu.Unlock()

	for _, p := range packets {
		if err := out.sess.write(ctx, Message{Data: p, Binary: true}); err != nil {
			return err
		}
	}
	return nil
}

// dropBufferedPacket throws away audio that has not filled a whole packet. A
// barge-in cuts what the bot was saying, and holding the tail of it would splice
// it onto the front of whatever is said next.
func (out *OutputTransport) dropBufferedPacket() {
	out.packetMu.Lock()
	out.packetBuffer = nil
	out.packetMu.Unlock()
}

// writeAudioSleep waits until the next chunk is due, so audio leaves at the
// rate it plays rather than the rate it is produced, unless pacing is skipped.
// The rest of the session runs meanwhile.
func (out *OutputTransport) writeAudioSleep(ctx context.Context) {
	if out.params.AudioOutSkipPacing {
		return
	}
	out.paceMu.Lock()
	interval, next := out.sendInterval, out.nextSend
	out.paceMu.Unlock()
	if interval <= 0 {
		return
	}

	if wait := time.Until(next); wait > 0 {
		if tasks.Sleep(ctx, wait) != nil {
			return
		}

		out.paceMu.Lock()
		// An interruption may have reset the clock while this waited. Leave the
		// reset alone if so, or the next chunk would wait on a stale schedule
		// instead of going out at once.
		if out.nextSend.Equal(next) {
			out.nextSend = next.Add(interval)
		}
		out.paceMu.Unlock()
		return
	}

	// At or behind schedule: send now and time the next chunk from here.
	out.paceMu.Lock()
	out.nextSend = time.Now().Add(interval)
	out.paceMu.Unlock()
}

// SendFrame serializes a frame and writes what the serializer produces. It
// reports whether the transport took the frame: a serializer that emits nothing
// for it has still taken it. A frame that fails to serialize or to send is
// logged and reported as not taken, never returned as an error: an error is
// reported to the client as a message, which a connection that failed to carry
// one would fail to carry too.
func (out *OutputTransport) SendFrame(ctx context.Context, f frames.Frame) bool {
	if out.sess.closed() {
		return false
	}
	payloads, err := out.ser.Serialize(f)
	for _, msg := range payloads {
		if err != nil {
			break
		}
		err = out.write(ctx, msg)
	}
	if err != nil {
		slog.Error("wsserver: exception sending data", "processor", out.Name(), "frame", f.Name(), "err", err)
		return false
	}
	return true
}

// release gives back the output's hold on the connection, once.
func (out *OutputTransport) release() {
	if out.released.CompareAndSwap(false, true) {
		out.sess.release()
	}
}

// Setup takes the output's hold on the connection, so that it is not closed
// under the output while there is still audio to send (see Session), and sets
// the serializer up, as the input does.
func (out *OutputTransport) Setup(ctx context.Context, s processor.Setup) error {
	out.holdOnce.Do(out.sess.hold)
	if err := out.BaseOutput.Setup(ctx, s); err != nil {
		return err
	}
	return out.ser.Setup(s)
}

// Cleanup gives back the output's hold for a teardown that never delivered an
// end or cancel frame. It is the backstop: the ordinary path releases as that
// frame arrives, so the connection closes once the last of the audio is out
// rather than waiting for the pipeline to be torn down.
func (out *OutputTransport) Cleanup(ctx context.Context) error {
	err := out.BaseOutput.Cleanup(ctx)
	out.release()
	return err
}

// StartWriting sets the playout clock. The base has sized the chunks by the time
// it calls this, so the interval can be derived from them.
func (out *OutputTransport) StartWriting(context.Context) error {
	out.paceMu.Lock()
	defer out.paceMu.Unlock()
	out.sendInterval = chunkDuration(out.ChunkSize(), out.SampleRate(), channels(out.Params().AudioOutChannels))
	out.nextSend = time.Time{}
	return nil
}

// ProcessFrame adds the control-frame handling the base output does not: an
// interruption becomes the provider's "clear" message (barge-in).
func (out *OutputTransport) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := out.BaseOutput.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	// An interruption is the output's to act on from either direction, as the
	// base does: a processor after the transport reaches it by pushing one
	// upstream.
	if _, ok := f.(*frames.InterruptionFrame); ok {
		out.dropBufferedPacket()
		out.sendControl(ctx, f)
		// Restart the playout clock on a barge-in so the next turn's audio goes
		// out at once rather than waiting on the cut-off turn's schedule.
		out.paceMu.Lock()
		out.nextSend = time.Time{}
		out.paceMu.Unlock()
	}
	return nil
}

// StopWriting sends the serializer's hang-up for the EndFrame and gives the
// output's hold on the connection back. The base has drained the outgoing audio
// before calling it, and pushes the EndFrame on only once it returns, so the
// hang-up goes out while the pipeline is still running.
func (out *OutputTransport) StopWriting(ctx context.Context, f *frames.EndFrame) error {
	out.finish(ctx, f)
	return nil
}

// CancelWriting sends the serializer's message for the CancelFrame and gives
// the output's hold on the connection back, before the base pushes the frame
// on.
func (out *OutputTransport) CancelWriting(ctx context.Context, f *frames.CancelFrame) error {
	out.finish(ctx, f)
	return nil
}

// finish writes f, an end or cancel frame, and lets the connection go.
func (out *OutputTransport) finish(ctx context.Context, f frames.Frame) {
	out.sendControl(ctx, f)
	// The last use of the serializer in either direction. The frame reached
	// the input first, which stopped delivering what it reads, and the base
	// has drained the outgoing audio, so nothing is still converting by the
	// time this releases what the serializer holds.
	if c, ok := out.ser.(closableSerializer); ok {
		c.Close()
	}
	// Everything the call had to say has been written. Give the hold back,
	// which closes the connection once the input has given up its own.
	out.release()
}

// sendControl serializes a control frame to the provider's own message, if the
// serializer has one for it, and sends it. A failure is logged: the frame goes
// on through the pipeline either way.
func (out *OutputTransport) sendControl(ctx context.Context, f frames.Frame) {
	out.SendFrame(ctx, f)
}
