// Package wsclient is a WebSocket client transport: it dials a WebSocket server
// and bridges the socket to a jargo pipeline, so a pipeline can talk to a remote
// peer in both directions.
//
// Inbound messages are deserialized into frames and pushed downstream; outgoing
// audio and messages are serialized and sent, with the audio paced to the rate
// it plays. The wire format is supplied as a wsserver.Serializer, the same one a
// server transport takes, and defaults to protobuf.
//
// RTVITransport speaks RTVI as a client to a bot over this transport.
package wsclient

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/audio"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/shared"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service/wsutil"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/transport"
	"github.com/gojargo/jargo/transport/wsserver"
	"github.com/gojargo/jargo/transport/wsserver/protobuf"
)

// The events a WebSocket client transport raises. Each carries the
// *websocket.Conn the event is about:
//
//	event.On(tr.Events(), wsclient.EventConnected,
//	    func(ctx context.Context, conn *websocket.Conn) { … })
const (
	// EventConnected fires once the connection to the server is established.
	EventConnected = "on_connected"
	// EventDisconnected fires when the connection to the server is closed by
	// the server or lost. It does not fire for a disconnect this side made.
	EventDisconnected = "on_disconnected"
)

const (
	// openTimeout bounds dialing the server.
	openTimeout = 10 * time.Second
	// readLimit bounds a single inbound WebSocket message.
	readLimit = 1 << 20
)

// Params configures a WebSocket client transport: the media parameters every
// transport takes, plus the ones a client dialing its own socket has.
type Params struct {
	transport.Params

	// AddWAVHeader wraps every outgoing chunk of audio in a WAV container
	// before the serializer encodes it. Nil adds it.
	AddWAVHeader *bool
	// AdditionalHeaders are sent with the request that opens the connection.
	AdditionalHeaders http.Header
	// Serializer encodes and decodes the wire format. Nil uses protobuf.
	Serializer wsserver.Serializer
}

// AddsWAVHeader reports whether outgoing audio is wrapped in a WAV container,
// which it is unless the parameter says otherwise.
func (p Params) AddsWAVHeader() bool {
	return p.AddWAVHeader == nil || *p.AddWAVHeader
}

// Callbacks are the functions a Session calls about its connection.
type Callbacks struct {
	// OnConnected is called when the connection is established.
	OnConnected func(ctx context.Context, conn *websocket.Conn)
	// OnDisconnected is called when the connection is closed by the server or
	// lost.
	OnDisconnected func(ctx context.Context, conn *websocket.Conn)
	// OnMessage is called for each message received on the connection, with
	// whether it came as text or as binary. An error it returns ends the
	// reading, which is then reported as the connection being gone.
	OnMessage func(ctx context.Context, conn *websocket.Conn, message wsserver.Message) error
}

// connState is where a Session's connection is in its life.
type connState int

const (
	stateNone connState = iota
	stateOpen
	stateClosing
	stateClosed
)

// Session manages one WebSocket client connection: its lifecycle, sending and
// receiving messages, and the callbacks reporting connection events.
//
// An input and an output transport share a Session and both connect it while
// they are set up, so only the first of them dials; and both disconnect it, so
// only the last of them closes it.
type Session struct {
	uri           string
	params        Params
	callbacks     Callbacks
	transportName string

	connection shared.Resource

	writeMu sync.Mutex

	mu sync.Mutex
	// taskManager creates the client task. It is the one the transports were
	// set up with.
	taskManager *tasks.Manager
	conn        *websocket.Conn
	state       connState
	// stopping records that this side is disconnecting, so the read ending is
	// not reported as the server going away.
	stopping bool
	// clientTask reads the connection.
	clientTask *tasks.Task
	// closeErr is the error the server ending the connection made the read
	// fail with, which carries its close code and reason when it sent them.
	closeErr error
}

// NewSession builds a Session that connects to uri. transportName names the
// transport that owns it, for logging.
func NewSession(uri string, params Params, callbacks Callbacks, transportName string) *Session {
	return &Session{uri: uri, params: params, callbacks: callbacks, transportName: transportName}
}

// String implements fmt.Stringer.
func (s *Session) String() string { return s.transportName + "::WebsocketClientSession" }

// Setup gives the session the task manager its client task is created with.
// The transports sharing the session both call it while they are set up; the
// first manager given is kept.
func (s *Session) Setup(tm *tasks.Manager) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.taskManager == nil {
		s.taskManager = tm
	}
}

// Connect connects to the WebSocket server.
//
// An input and an output transport share this session and both connect it
// while they are set up, concurrently, so only the first of them dials.
func (s *Session) Connect(ctx context.Context) error {
	return s.connection.Acquire(func() error { return s.connect(ctx) })
}

func (s *Session) connect(ctx context.Context) error {
	dialCtx, cancel := context.WithTimeout(ctx, openTimeout)
	defer cancel()
	var (
		conn *websocket.Conn
		resp *http.Response
		err  error
	)
	tasks.Await(func() {
		//nolint:bodyclose // closed below, outside the closure
		conn, resp, err = websocket.Dial(dialCtx, s.uri, &websocket.DialOptions{HTTPHeader: s.params.AdditionalHeaders})
	})
	if err != nil && resp != nil && resp.StatusCode != http.StatusSwitchingProtocols {
		// The server answered and refused the upgrade: a typed refusal, so a
		// caller can tell it from a bug on this side.
		err = handshakeError(resp, err)
	}
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
			slog.Error("timeout connecting", "session", s.String(), "uri", s.uri)
			return nil
		}
		return err
	}
	conn.SetReadLimit(readLimit)

	// The read outlives the context it was connected under, which belongs to
	// setting the pipeline up. It is ended by Disconnect.
	readCtx := context.WithoutCancel(ctx)
	s.mu.Lock()
	s.conn, s.state, s.stopping, s.closeErr = conn, stateOpen, false, nil
	tm := s.taskManager
	s.mu.Unlock()

	task := tm.CreateTask(readCtx, s.String()+"::client_task_handler", func(ctx context.Context) {
		s.clientTaskHandler(ctx, conn)
	})
	s.mu.Lock()
	s.clientTask = task
	s.mu.Unlock()
	if s.callbacks.OnConnected != nil {
		s.callbacks.OnConnected(ctx, conn)
	}
	return nil
}

// Disconnect disconnects from the WebSocket server.
//
// It runs once the last of the transports sharing this session has let go, so
// neither is left sending over a closed socket.
//
// The connection is closed once the release is over rather than inside it,
// since closing waits for the server and for the client task, and the release
// holds a lock the other transport may be waiting on.
func (s *Session) Disconnect(ctx context.Context) error {
	var conn *websocket.Conn
	var task *tasks.Task
	err := s.connection.Release(func() error {
		conn, task = s.beginDisconnect()
		return nil
	})
	if conn != nil {
		s.disconnect(ctx, conn, task)
	}
	return err
}

// beginDisconnect marks the connection as closing and returns it with its
// client task, or nil when there is none.
func (s *Session) beginDisconnect() (*websocket.Conn, *tasks.Task) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.conn == nil {
		return nil, nil
	}
	s.state, s.stopping = stateClosing, true
	return s.conn, s.clientTask
}

// disconnect closes conn and ends its client task. The waits are off the loop,
// so the rest of the session runs meanwhile, the client task reading the
// server's answer to the close included.
func (s *Session) disconnect(ctx context.Context, conn *websocket.Conn, task *tasks.Task) {
	// The close frame goes out first so the server sees the session end
	// normally. Canceling the read first would drop the connection under it.
	tasks.Await(func() { _ = conn.Close(websocket.StatusNormalClosure, "") })
	if task != nil {
		_ = s.taskManager.CancelTask(context.WithoutCancel(ctx), task, 0)
	}
	_ = conn.CloseNow()

	s.mu.Lock()
	s.conn, s.state, s.clientTask = nil, stateNone, nil
	s.mu.Unlock()
}

// Send sends a message on the connection, reporting whether it went out.
func (s *Session) Send(ctx context.Context, message wsserver.Message) bool {
	s.mu.Lock()
	conn := s.conn
	s.mu.Unlock()
	if conn == nil {
		return false
	}
	typ := websocket.MessageText
	if message.Binary {
		typ = websocket.MessageBinary
	}
	// The write waits off the loop, and so does the lock that keeps two writes
	// from going out at once: it is never held by a task that holds the loop.
	var err error
	tasks.Await(func() {
		s.writeMu.Lock()
		defer s.writeMu.Unlock()
		err = conn.Write(ctx, typ, message.Data)
	})
	if err != nil {
		slog.Error("exception sending data", "session", s.String(), "err", err)
		return false
	}
	return true
}

// CloseError is the error the read failed with when the server closed the
// connection or it was lost, or nil while it is open and after a disconnect
// this side made. websocket.CloseStatus reads the close code from it, and a
// websocket.CloseError carries the reason the server gave.
func (s *Session) CloseError() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closeErr
}

// IsConnected reports whether the connection is open.
func (s *Session) IsConnected() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state == stateOpen
}

// IsClosing reports whether the connection is being closed.
func (s *Session) IsClosing() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state == stateClosing
}

// clientTaskHandler reads the connection's messages until it closes, or until
// handling one fails, then reports the connection gone unless this side closed
// it. Only the read waits off the loop; each message is handled holding it.
func (s *Session) clientTaskHandler(ctx context.Context, conn *websocket.Conn) {
	for {
		var (
			typ  websocket.MessageType
			data []byte
			err  error
		)
		tasks.Await(func() { typ, data, err = conn.Read(ctx) })
		if err != nil {
			s.mu.Lock()
			stopping := s.stopping
			if !stopping {
				s.state, s.closeErr = stateClosed, err
			}
			s.mu.Unlock()
			if stopping {
				// Disconnect ended the read; nothing went away.
				return
			}
			if status := websocket.CloseStatus(err); status != websocket.StatusNormalClosure &&
				status != websocket.StatusGoingAway {
				slog.Error("exception receiving data", "session", s.String(), "err", err)
			}
			break
		}
		if s.callbacks.OnMessage != nil {
			message := wsserver.Message{Data: data, Binary: typ == websocket.MessageBinary}
			if err := s.callbacks.OnMessage(ctx, conn, message); err != nil {
				slog.Error("exception receiving data", "session", s.String(), "err", err)
				break
			}
		}
	}
	if s.callbacks.OnDisconnected != nil {
		s.callbacks.OnDisconnected(ctx, conn)
	}
}

// InputDriver is the input a WebSocket client transport dispatches to: the
// InputTransport itself, or an input built on it that reshapes what it receives
// by overriding how the audio and the frames are pushed.
type InputDriver interface {
	transport.InputDriver
	// PushAudioFrame pushes a chunk of the audio received on the connection.
	PushAudioFrame(ctx context.Context, f frames.InputAudioFrame)
	// PushMessageFrame hands a message received on the connection to the
	// pipeline, as the serializer deserialized it.
	PushMessageFrame(ctx context.Context, f *frames.InputTransportMessageFrame)
}

// InputTransport receives frames over a WebSocket client connection: it
// deserializes incoming messages and pushes the frames downstream.
type InputTransport struct {
	*transport.BaseInput
	transport *Transport
	session   *Session
	params    Params
	// self is the input dispatched to: this one, or the input built on it.
	self InputDriver
}

// NewInputTransport builds an input for t, over its session. self is the input
// built on the returned one, which embeds it and is what the pipeline runs and
// the received audio and frames are pushed through; nil makes the input its own.
// Give the input to t with SetInput.
func NewInputTransport(t *Transport, self InputDriver) *InputTransport {
	in := &InputTransport{transport: t, session: t.session, params: t.params}
	if self == nil {
		self = in
	}
	in.self = self
	in.BaseInput = transport.NewBaseInput(t.name+"::Input", t.params.Params, self)
	return in
}

// Session is the connection the input reads.
func (in *InputTransport) Session() *Session { return in.session }

// Setup sets the serializer up and connects the session.
func (in *InputTransport) Setup(ctx context.Context, s processor.Setup) error {
	if err := in.BaseInput.Setup(ctx, s); err != nil {
		return err
	}
	in.session.Setup(s.TaskManager)
	if in.params.Serializer != nil {
		if err := in.params.Serializer.Setup(s); err != nil {
			return err
		}
	}
	return in.session.Connect(ctx)
}

// Cleanup cleans the input up, disconnects the session and cleans the
// transport up.
func (in *InputTransport) Cleanup(ctx context.Context) error {
	err := in.BaseInput.Cleanup(ctx)
	in.EventLoop().Run(func() { _ = in.session.Disconnect(ctx) })
	in.transport.cleanup(ctx)
	return err
}

// StopReading disconnects the session once the EndFrame has gone on.
func (in *InputTransport) StopReading(ctx context.Context, _ *frames.EndFrame) error {
	return in.session.Disconnect(ctx)
}

// CancelReading disconnects the session before the CancelFrame goes on.
func (in *InputTransport) CancelReading(ctx context.Context, _ *frames.CancelFrame) error {
	return in.session.Disconnect(ctx)
}

// onMessage deserializes a message received on the connection and pushes its
// frames in order. A message the serializer fails to deserialize fails the
// call, which ends the reading.
func (in *InputTransport) onMessage(ctx context.Context, _ *websocket.Conn, message wsserver.Message) error {
	if in.params.Serializer == nil {
		return nil
	}
	fs, err := wsserver.DeserializeMessage(in.params.Serializer, message)
	if err != nil {
		return err
	}
	for _, f := range fs {
		in.pushReceived(ctx, f)
	}
	return nil
}

// pushReceived pushes a frame a message from the server carried.
func (in *InputTransport) pushReceived(ctx context.Context, f frames.Frame) {
	if af, ok := f.(frames.InputAudioFrame); ok && in.params.AudioInEnabled {
		in.self.PushAudioFrame(ctx, af)
		return
	}
	if mf, ok := f.(*frames.InputTransportMessageFrame); ok {
		in.self.PushMessageFrame(ctx, mf)
		return
	}
	_ = in.PushFrame(ctx, f, processor.Downstream)
}

// PushMessageFrame hands a message from the server to the pipeline, in both
// directions.
func (in *InputTransport) PushMessageFrame(ctx context.Context, f *frames.InputTransportMessageFrame) {
	in.PushTransportMessage(ctx, f.Message)
}

// OutputTransport sends frames over a WebSocket client connection: it
// serializes outgoing frames and paces audio to the rate it plays.
type OutputTransport struct {
	*transport.BaseOutput
	transport *Transport
	session   *Session
	params    Params

	// WriteAudio is called as soon as there is audio (from the TTS, say), and
	// this is only a network connection, so the audio would otherwise go out
	// far faster than it plays. Blocking for as long as a chunk takes to play
	// emulates an audio device; sendInterval is that time, computed during
	// setup.
	paceMu       sync.Mutex
	sendInterval time.Duration
	nextSendTime time.Time
}

// NewOutputTransport builds an output for t, over its session. self is the
// output built on the returned one, which embeds it and is what the pipeline
// runs and the audio is written through; nil makes the output its own. Give the
// output to t with SetOutput.
func NewOutputTransport(t *Transport, self transport.OutputDriver) *OutputTransport {
	out := &OutputTransport{transport: t, session: t.session, params: t.params}
	if self == nil {
		self = out
	}
	out.BaseOutput = transport.NewBaseOutput(t.name+"::Output", t.params.Params, self)
	return out
}

// Session is the connection the output writes.
func (out *OutputTransport) Session() *Session { return out.session }

// channels is how many channels the outgoing audio carries.
func (out *OutputTransport) channels() int {
	if out.params.AudioOutChannels == 0 {
		return 1
	}
	return out.params.AudioOutChannels
}

// Setup computes the playout interval, sets the serializer up and connects the
// session.
func (out *OutputTransport) Setup(ctx context.Context, s processor.Setup) error {
	if err := out.BaseOutput.Setup(ctx, s); err != nil {
		return err
	}
	out.session.Setup(s.TaskManager)

	bytesPerSecond := out.SampleRate() * out.channels() * 2
	out.paceMu.Lock()
	out.sendInterval = 0
	if bytesPerSecond > 0 {
		out.sendInterval = time.Duration(out.ChunkSize()) * time.Second / time.Duration(bytesPerSecond)
	}
	out.paceMu.Unlock()

	if out.params.Serializer != nil {
		if err := out.params.Serializer.Setup(s); err != nil {
			return err
		}
	}
	return out.session.Connect(ctx)
}

// StopWriting disconnects the session once the senders have delivered what was
// queued, before the base pushes the EndFrame on.
func (out *OutputTransport) StopWriting(ctx context.Context, _ *frames.EndFrame) error {
	return out.session.Disconnect(ctx)
}

// CancelWriting disconnects the session before the base pushes the CancelFrame
// on.
func (out *OutputTransport) CancelWriting(ctx context.Context, _ *frames.CancelFrame) error {
	return out.session.Disconnect(ctx)
}

// Cleanup disconnects the session and cleans the transport up.
func (out *OutputTransport) Cleanup(ctx context.Context) error {
	err := out.BaseOutput.Cleanup(ctx)
	_ = out.session.Disconnect(ctx)
	out.transport.cleanup(ctx)
	return err
}

// WriteFrame writes a frame to the connection through the serializer. Audio is
// paced as if played by an audio device; any other frame is handed to the
// serializer as it arrives.
func (out *OutputTransport) WriteFrame(ctx context.Context, f frames.Frame) (bool, error) {
	if af, ok := f.(frames.OutputAudioFrame); ok {
		return out.writeAudioFrame(ctx, af)
	}
	return out.SendFrame(ctx, f)
}

// writeAudioFrame writes an audio frame to the connection, with a WAV header
// when the transport adds one, and waits for it to play.
func (out *OutputTransport) writeAudioFrame(ctx context.Context, f frames.OutputAudioFrame) (bool, error) {
	if out.session.IsClosing() || !out.session.IsConnected() {
		return false, nil
	}

	pcm := f.AudioData().Audio
	frame := frames.NewOutputAudioRawFrame(pcm, out.SampleRate(), out.channels())
	if out.params.AddsWAVHeader() {
		frame = frames.NewOutputAudioRawFrame(
			audio.PCMToWAV(frame.Audio, frame.SampleRate, frame.NumChannels), frame.SampleRate, frame.NumChannels)
	}

	if ok, err := out.SendFrame(ctx, frame); !ok || err != nil {
		return false, err
	}

	// Simulate audio playback with a sleep.
	out.writeAudioSleep(ctx)
	return true, nil
}

// SendFrame serializes a frame and sends it. It reports whether the transport
// took the frame: a serializer that emits no payload has still taken it, see
// wsserver.Serializer.
func (out *OutputTransport) SendFrame(ctx context.Context, f frames.Frame) (bool, error) {
	if out.session.IsClosing() || !out.session.IsConnected() {
		return false, nil
	}
	if out.params.Serializer == nil {
		return false, nil
	}
	payloads, err := out.params.Serializer.Serialize(f)
	if err != nil {
		return false, err
	}
	for _, payload := range payloads {
		out.session.Send(ctx, payload)
	}
	return true, nil
}

// writeAudioSleep simulates audio playback timing, waiting until the next
// chunk is due while the rest of the session runs, unless pacing is skipped.
func (out *OutputTransport) writeAudioSleep(ctx context.Context) {
	if out.params.AudioOutSkipPacing {
		return
	}
	out.paceMu.Lock()
	interval, next := out.sendInterval, out.nextSendTime
	out.paceMu.Unlock()

	sleep := max(0, time.Until(next))
	if sleep > 0 {
		_ = tasks.Sleep(ctx, sleep)
	}

	out.paceMu.Lock()
	if sleep == 0 {
		out.nextSendTime = time.Now().Add(interval)
	} else {
		out.nextSendTime = out.nextSendTime.Add(interval)
	}
	out.paceMu.Unlock()
}

// connectionHandler is what a transport does about its connection. Transport
// implements it, and a transport built on Transport overrides what it adds to.
type connectionHandler interface {
	onConnected(ctx context.Context, conn *websocket.Conn)
	onDisconnected(ctx context.Context, conn *websocket.Conn)
	onMessage(ctx context.Context, conn *websocket.Conn, message wsserver.Message) error
}

// Transport is a WebSocket client transport for bidirectional communication:
// input and output processors over one connection, and the events reporting
// it. See EventConnected and EventDisconnected.
type Transport struct {
	name    string
	params  Params
	session *Session
	events  event.Registry
	// self is the transport handling connection events: this one, or the
	// transport built on it.
	self connectionHandler

	mu     sync.Mutex
	input  *InputTransport
	output *OutputTransport
}

// NewTransport builds a transport that connects to uri. The connection is made
// as the pipeline is set up.
func NewTransport(uri string, params Params) *Transport {
	return newTransport("WebsocketClientTransport", uri, params)
}

func newTransport(name, uri string, params Params) *Transport {
	if params.Serializer == nil {
		params.Serializer = protobuf.New()
	}
	t := &Transport{name: name, params: params}
	t.self = t

	callbacks := Callbacks{
		OnConnected:    func(ctx context.Context, conn *websocket.Conn) { t.self.onConnected(ctx, conn) },
		OnDisconnected: func(ctx context.Context, conn *websocket.Conn) { t.self.onDisconnected(ctx, conn) },
		OnMessage: func(ctx context.Context, conn *websocket.Conn, message wsserver.Message) error {
			return t.self.onMessage(ctx, conn, message)
		},
	}
	t.session = NewSession(uri, params, callbacks, name)

	// Register supported handlers. These are the only events a handler can be
	// attached to.
	t.events.Register(EventConnected, false)
	t.events.Register(EventDisconnected, false)
	return t
}

// Input returns the input processor, which receives frames.
func (t *Transport) Input() processor.Processor { return t.inputTransport().Self() }

// Output returns the output processor, which sends frames.
func (t *Transport) Output() processor.Processor { return t.outputTransport().Self() }

// SetInput makes in the transport's input, for a transport built on this one
// whose input reshapes what it receives (see NewInputTransport). Set it before
// the input is first asked for.
func (t *Transport) SetInput(in *InputTransport) {
	t.mu.Lock()
	t.input = in
	t.mu.Unlock()
}

// SetOutput makes out the transport's output, for a transport built on this
// one whose output reshapes what it sends (see NewOutputTransport). Set it
// before the output is first asked for.
func (t *Transport) SetOutput(out *OutputTransport) {
	t.mu.Lock()
	t.output = out
	t.mu.Unlock()
}

// Events is the registry of the events this transport raises. See
// EventConnected and EventDisconnected.
func (t *Transport) Events() *event.Registry { return &t.events }

// CloseError is how the server closed the connection, or nil while it is open
// (see Session.CloseError). A handler of EventDisconnected reads it to say how
// the server ended the session.
func (t *Transport) CloseError() error { return t.session.CloseError() }

func (t *Transport) inputTransport() *InputTransport {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.input == nil {
		t.input = NewInputTransport(t, nil)
	}
	return t.input
}

func (t *Transport) outputTransport() *OutputTransport {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.output == nil {
		t.output = NewOutputTransport(t, nil)
	}
	return t.output
}

// cleanup waits for the event handlers still running.
func (t *Transport) cleanup(ctx context.Context) { t.events.Cleanup(ctx) }

func (t *Transport) onConnected(ctx context.Context, conn *websocket.Conn) {
	t.events.Call(ctx, EventConnected, t.self, conn)
}

func (t *Transport) onDisconnected(ctx context.Context, conn *websocket.Conn) {
	t.events.Call(ctx, EventDisconnected, t.self, conn)
}

func (t *Transport) onMessage(ctx context.Context, conn *websocket.Conn, message wsserver.Message) error {
	t.mu.Lock()
	in := t.input
	t.mu.Unlock()
	if in != nil {
		return in.onMessage(ctx, conn, message)
	}
	return nil
}

// handshakeBodyLimit bounds how much of a refused handshake's body is kept.
const handshakeBodyLimit = 1 << 10

// handshakeError is the refusal resp answered the upgrade with, the start of its
// body included, where the server may explain it.
func handshakeError(resp *http.Response, err error) *wsutil.HandshakeError {
	var body []byte
	if resp.Body != nil {
		body, _ = io.ReadAll(io.LimitReader(resp.Body, handshakeBodyLimit))
	}
	return &wsutil.HandshakeError{StatusCode: resp.StatusCode, Header: resp.Header, Body: body, Err: err}
}
