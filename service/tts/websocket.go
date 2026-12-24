package tts

import (
	"context"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service/wsservice"
	"github.com/gojargo/jargo/service/wsutil"
	"github.com/gojargo/jargo/tasks"
)

// receiveTaskStopTimeout bounds the wait for the receive task to end when the
// service disconnects. A task that is still handing audio to a context the
// output has stopped draining would otherwise hold the disconnect up.
const receiveTaskStopTimeout = processor.DefaultCancelTaskTimeout

// WebsocketHandler is the connection half of a TTS service that speaks over a
// WebSocket held open for the call: what the base needs to open the connection,
// close it, read from it and know it is still there. The connection itself is
// held by the base (see Websocket.SetWebsocket).
type WebsocketHandler interface {
	// ConnectWebsocket opens the connection, doing nothing when one is open,
	// and hands it to the base with SetWebsocket. It is called for the redial
	// of every reconnect attempt, so it must be safe to call repeatedly.
	ConnectWebsocket(ctx context.Context) error
	// DisconnectWebsocket closes the connection and clears it with
	// SetWebsocket(nil), even when the close fails or is given up on. It is
	// called before every redial, so it must tolerate there being nothing to
	// close.
	DisconnectWebsocket(ctx context.Context) error
	// ReceiveMessages reads from the connection until it ends, handling each
	// message. Returning nil means the peer closed the connection gracefully;
	// returning an error means it failed. Either way the base decides whether
	// to reconnect.
	ReceiveMessages(ctx context.Context) error
	// Connected reports whether there is a live connection.
	Connected() bool
}

// WebsocketService is a Synthesizer that speaks over a WebSocket held open for
// the call, driven by a Websocket.
//
// Connect and Disconnect are the service's whole connect and disconnect. The
// base calls Disconnect when the pipeline ends, is canceled or is torn down,
// and an interruptible service both when an interruption has to reset the
// connection. A service writes them from the base's steps, in this order:
//
//	func (s *synthesizer) Connect(ctx context.Context) {
//		s.ws.Connect()
//		_ = s.ConnectWebsocket(ctx)
//		if s.Connected() {
//			s.ws.StartReceiveTask(ctx)
//		}
//	}
//
//	func (s *synthesizer) Disconnect(ctx context.Context) {
//		s.ws.Disconnect()
//		s.ws.CancelReceiveTask()
//		_ = s.DisconnectWebsocket(ctx)
//	}
//
// adding what its provider needs on top, such as a keepalive.
//
// RunTTS only sends: the base has the connection open before the text's context
// is chosen. It waits while the receive loop reopens one that dropped, and
// connects when no loop runs to do it. A connection may still be missing when
// that failed, so RunTTS reports text it could not send.
type WebsocketService interface {
	Synthesizer
	WebsocketHandler
	Connect(ctx context.Context)
	Disconnect(ctx context.Context)
}

// WebsocketReconnectPreparer is an optional interface a WebsocketService
// implements when it has something to do before each redial, ahead of the base
// ending the audio contexts of the connection replaced: waiting as long as the
// provider asked before it is dialed again, say.
type WebsocketReconnectPreparer interface {
	PrepareReconnectWebsocket(ctx context.Context)
}

// ConnectionContextsCloser is an optional interface a WebsocketService
// implements when it keeps bookkeeping of its own for the audio contexts of a
// connection. The base calls it whenever it ends those contexts, on a redial
// and on a disconnect, just before it does.
type ConnectionContextsCloser interface {
	CloseConnectionContexts()
}

// Websocket gives a TTS service the connection lifecycle of one that speaks over
// a WebSocket held open for the call.
//
// The service connects when the pipeline starts, and the base disconnects it
// when the pipeline ends or is canceled, and when the service is torn down. A
// receive loop reads the provider's messages for as long as the service is
// connected. When the connection fails it is restored with an exponential
// backoff, each failed attempt reported without ending the call; running out of
// attempts, or a connection that keeps dying the moment it is made, is reported
// as a permanent error, which makes the service unusable so a service switcher
// moves off it (see service/wsservice). Every error is reported as a connection
// error, which raises the service's on-connection-error event.
//
// A provider keeps its context state per connection, so replacing the
// connection, or closing it, ends every open audio context: the audio already
// received still plays, and the rest of a turn in progress moves to a new
// context ID the next connection opens fresh.
//
// The text is handed off and its audio arrives later on the receive loop, so a
// websocket service reports no processing time: there is no synthesis inside
// the call it would be measured around. Time to first byte and to first audio
// carry the latency.
type Websocket struct {
	tts  *Base
	svc  WebsocketService
	opts wsservice.Options
	ws   *wsservice.Base

	// interruptible says the service resets its connection on an interruption
	// while the bot is speaking. See NewInterruptibleWebsocket.
	interruptible bool
	// keepsContexts says replacing or closing the connection leaves the open
	// audio contexts alone. See NewWebsocketConnection.
	keepsContexts bool

	mu sync.Mutex
	// receiveTask reads the provider's messages. It is nil while none runs.
	receiveTask *tasks.Task
	// botSpeaking is whether the bot is speaking, as BotStartedSpeakingFrame
	// and BotStoppedSpeakingFrame report it.
	botSpeaking bool
	// ttsStarted is set once a TTSStartedFrame has been pushed for the current
	// turn, before a BotStartedSpeakingFrame confirms playback: the window in
	// which botSpeaking, which only reflects confirmed playback, cannot yet tell
	// that a reconnect is needed. It is kept apart from botSpeaking so this
	// early, unconfirmed marker never makes a turn that produces no audio look
	// like one that played.
	ttsStarted bool

	keepalive Keepalive
}

// NewWebsocket builds the connection lifecycle for the TTS service b, whose
// connection svc opens and closes, configured by opts. It attaches itself to b,
// which from then on disconnects svc when the pipeline ends.
func NewWebsocket(b *Base, svc WebsocketService, opts wsservice.Options) *Websocket {
	w := &Websocket{tts: b, svc: svc, opts: opts}
	w.ws = wsservice.New(wsHandler{w}, opts.Config())
	b.websocket = w
	return w
}

// NewInterruptibleWebsocket builds the connection lifecycle of a websocket TTS
// service whose provider cannot be told to drop the audio of one request: it
// does not tag its audio with the context it belongs to, or offers no way to
// cancel one. Audio still coming for a reply the user cut off could then only
// be told apart from the next reply's by the connection it arrives on, so an
// interruption while the bot is speaking, or about to, resets the connection.
//
// The connection is kept when the only contexts still open are uninterruptible
// speech, which the interruption leaves playing.
func NewInterruptibleWebsocket(b *Base, svc WebsocketService, opts wsservice.Options) *Websocket {
	w := NewWebsocket(b, svc, opts)
	w.interruptible = true
	return w
}

// NewWebsocketConnection builds the connection lifecycle of a TTS service that
// holds a websocket open for the call but keeps no provider state per audio
// context: the connection carries one session, and the audio it delivers is
// labeled with the context playing. Everything else is as NewWebsocket, but
// replacing or closing the connection leaves the open audio contexts alone, to
// end as they would on their own.
func NewWebsocketConnection(b *Base, svc WebsocketService, opts wsservice.Options) *Websocket {
	w := NewWebsocket(b, svc, opts)
	w.keepsContexts = true
	return w
}

// Options are the websocket options the service was configured with.
func (w *Websocket) Options() wsservice.Options { return w.opts }

// Websocket is the connection the service is using, nil when it has none,
// which a nil Websocket never has.
func (w *Websocket) Websocket() wsservice.Connection {
	if w == nil {
		return nil
	}
	return w.ws.Websocket()
}

// SetWebsocket makes conn the connection the service is using; nil clears it.
// A connection replaced or cleared while still open is aborted (see
// wsservice.Base.SetWebsocket), so a service closes its connection gracefully
// first, then clears it.
func (w *Websocket) SetWebsocket(conn wsservice.Connection) { w.ws.SetWebsocket(conn) }

// Dial opens a connection with the service's timeouts applied: how long a
// close waits for the peer, and how long a send may wait on one that has
// stopped reading. Failed handshakes hold back the next ones (see
// wsservice.Base.WebsocketConnect): while they do, it fails with
// wsservice.ErrConnectDeferred without a handshake.
func (w *Websocket) Dial(ctx context.Context, url string, header http.Header, readLimit int64) (*wsutil.Conn, error) {
	var conn *wsutil.Conn
	err := w.WebsocketConnect(ctx, func(ctx context.Context) (err error) {
		conn, err = w.opts.Dial(ctx, url, header, readLimit)
		return err
	})
	return conn, err
}

// DialSubprotocols opens a connection as Dial does, offering subprotocols in
// the handshake, most preferred first. The one the server selected is the
// connection's Subprotocol.
func (w *Websocket) DialSubprotocols(
	ctx context.Context, url string, header http.Header, readLimit int64, subprotocols []string,
) (*wsutil.Conn, error) {
	var conn *wsutil.Conn
	err := w.WebsocketConnect(ctx, func(ctx context.Context) (err error) {
		conn, err = w.opts.DialSubprotocols(ctx, url, header, readLimit, subprotocols)
		return err
	})
	return conn, err
}

// WebsocketConnect makes a handshake with a dial of the service's own, held
// back after failed handshakes as Dial is (see
// wsservice.Base.WebsocketConnect).
func (w *Websocket) WebsocketConnect(ctx context.Context, dial func(ctx context.Context) error) error {
	return w.ws.WebsocketConnect(ctx, w.ReportError, dial)
}

// ConnectHeldBack reports whether failed handshakes hold back a new one. The
// base checks it before it connects for a text to speak, to skip connecting
// quietly.
func (w *Websocket) ConnectHeldBack() bool { return w.ws.ConnectHeldBack() }

// Connect readies the base for a fresh connection: reconnection is allowed
// again, and the streak of instant failures starts over. A service calls it
// first thing in its own Connect, before opening the socket.
func (w *Websocket) Connect() {
	w.ws.Connect()
}

// Disconnect ends the audio contexts of the connection about to be closed
// (unless the service keeps none, see NewWebsocketConnection) and marks the
// disconnect as deliberate, so the receive loop ending is read as the shutdown
// it is rather than as a connection to restore. A service calls it first thing
// in its own Disconnect, before closing the socket.
func (w *Websocket) Disconnect() {
	w.closeConnectionContexts()
	w.ws.Disconnect()
}

// closeConnectionContexts ends the audio contexts of a connection that is being
// replaced or closed.
//
// A provider keeps context state per connection and does not resume it on a
// new one, so audio still due on the old connection never arrives. Every open
// context is closed (audio already received still plays), and a turn in
// progress moves to a new context ID so its remaining sentences open a fresh
// provider context. Reopening a connection that was already closed, to send
// the text at hand, does not come through here, so the context it sends to
// stays open.
func (w *Websocket) closeConnectionContexts() {
	if w.keepsContexts {
		return
	}
	if c, ok := w.svc.(ConnectionContextsCloser); ok {
		c.CloseConnectionContexts()
	}
	w.tts.ReplaceConnection()
}

// prepareToSpeak readies the connection for a piece of text, before its context
// is chosen. It reports false when the text was canceled as it waited.
func (w *Websocket) prepareToSpeak(ctx context.Context) bool {
	// A dropped connection is the receive loop's to reopen, and reopening it
	// closes the audio contexts open at the time.
	if !w.ws.WaitForReceiveLoop(ctx) {
		return false
	}
	// With no receive loop to reopen it, the text connects. While failed
	// handshakes hold back another, it goes unsent without one.
	if w.svc.Connected() || !w.tts.Usable() || w.ws.ConnectHeldBack() {
		return true
	}
	w.tts.callProvider(func() { w.svc.Connect(ctx) })
	return ctx.Err() == nil
}

// StartReceiveTask starts the receive task, unless one is running. One that
// ended, after giving up reconnecting or after the server closed the connection,
// is replaced, so the new connection is read.
//
// The task reads the provider's messages, and when the connection fails it
// reconnects with backoff and goes on reading. It runs until CancelReceiveTask,
// or until reconnecting has stopped being worth trying. ctx is the connection's,
// so the task is not tied to the call that opened it.
//
// The task runs on the session's loop, and lets go of it only while it waits on
// the connection, which a wsutil connection does on its own.
func (w *Websocket) StartReceiveTask(ctx context.Context) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.receiveTask != nil {
		return
	}
	var task *tasks.Task
	task = w.tts.CreateTask(context.WithoutCancel(ctx), "receive", func(ctx context.Context) {
		w.ws.ReceiveTaskHandler(ctx, w.ReportError)
		w.mu.Lock()
		if w.receiveTask == task {
			w.receiveTask = nil
		}
		w.mu.Unlock()
	})
	w.receiveTask = task
}

// CancelReceiveTask stops the receive task, if one runs, and waits a moment for
// it to end. Called from the receive task itself, as a provider disconnecting
// on a message it read does, it stops the task without waiting for it.
func (w *Websocket) CancelReceiveTask() {
	w.mu.Lock()
	task := w.receiveTask
	w.receiveTask = nil
	w.mu.Unlock()
	if task == nil {
		return
	}
	if tasks.Current() == task {
		task.Cancel()
		return
	}
	if err := w.tts.CancelTask(context.Background(), task, receiveTaskStopTimeout); err != nil {
		slog.Debug("tts receive task did not stop", "service", w.tts.Name(), "err", err)
	}
}

// ReceiveTaskRunning reports whether the receive task is running.
func (w *Websocket) ReceiveTaskRunning() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.receiveTask != nil
}

// CreateKeepaliveTask starts the keepalive loop if it isn't running, for a
// provider that closes an idle connection: every interval it sends h's
// keepalive while the websocket is open. A service calls it from its Connect.
func (w *Websocket) CreateKeepaliveTask(ctx context.Context, interval time.Duration, h KeepaliveHandler) {
	w.keepalive.Start(context.WithoutCancel(ctx), w.tts.TaskManager(), interval, h)
}

// CancelKeepaliveTask stops the keepalive loop, if running. A service calls it
// from its Disconnect.
func (w *Websocket) CancelKeepaliveTask() {
	w.keepalive.Stop()
}

// KeepaliveRunning reports whether the keepalive loop is running.
func (w *Websocket) KeepaliveRunning() bool { return w.keepalive.Running() }

// TryReconnect replaces the connection, retrying with backoff, and reports
// whether there is a live one at the end. The audio contexts of the connection
// replaced are ended first. Every failed attempt is reported, and running out
// of them is reported as permanent.
func (w *Websocket) TryReconnect(ctx context.Context) bool {
	return w.ws.TryReconnect(ctx, w.ReportError)
}

// ReconnectInProgress reports whether the receive loop is redialing. The
// connection is the loop's until it is back.
func (w *Websocket) ReconnectInProgress() bool { return w.ws.ReconnectInProgress() }

// Disconnecting reports whether a deliberate disconnect is under way.
func (w *Websocket) Disconnecting() bool { return w.ws.Disconnecting() }

// ReportError reports a connection error: it raises the service's
// on-connection-error event and pushes the error, as permanent when
// forceTreatAsPermanent is set.
func (w *Websocket) ReportError(ctx context.Context, ef *frames.ErrorFrame, forceTreatAsPermanent bool) {
	w.tts.ReportConnectionError(ctx, ef, forceTreatAsPermanent)
}

// disconnect runs the service's own disconnect, for the end of the pipeline.
func (w *Websocket) disconnect(ctx context.Context) {
	w.svc.Disconnect(ctx)
}

// trackFrame follows the frames an interruptible service needs to tell whether
// an interruption has to reset the connection. It runs once the base has
// processed the frame.
func (w *Websocket) trackFrame(f frames.Frame) {
	if !w.interruptible {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	switch f.(type) {
	case *frames.BotStartedSpeakingFrame:
		w.botSpeaking = true
	case *frames.BotStoppedSpeakingFrame:
		// The turn ended normally, so there is nothing left to reconnect for.
		w.botSpeaking = false
		w.ttsStarted = false
	case frames.AnyLLMFullResponseStartFrame:
		// A safety net for a previous turn that never produced audio, which
		// BotStoppedSpeakingFrame then never came to clear.
		w.ttsStarted = false
	}
}

// trackPush notes a TTSStartedFrame being pushed, which closes the window
// between the synthesis starting and the BotStartedSpeakingFrame confirming
// playback, in which stale audio could otherwise leak through an interruption.
func (w *Websocket) trackPush(f frames.Frame) {
	if !w.interruptible {
		return
	}
	if _, ok := f.(*frames.TTSStartedFrame); !ok {
		return
	}
	w.mu.Lock()
	w.ttsStarted = true
	w.mu.Unlock()
}

// beginInterruption reports whether the interruption about to be handled has to
// reset the connection, and clears what made it so. It is read before the base
// handles the interruption, which drops the contexts it is decided on.
//
// The connection is reset when the bot was speaking, or about to. Without
// context IDs, audio still coming for an interrupted context would be labeled
// with an uninterruptible one, so the connection is kept only when
// uninterruptible speech is all that is open.
func (w *Websocket) beginInterruption() bool {
	if !w.interruptible {
		return false
	}
	keepConnection := w.tts.onlyUninterruptibleAudioContextsOpen()
	w.mu.Lock()
	shouldReconnect := w.botSpeaking || w.ttsStarted
	w.botSpeaking = false
	w.ttsStarted = false
	w.mu.Unlock()
	return shouldReconnect && !keepConnection
}

// connectionSettled reports whether the connection is open and not being redialed.
//
// Only a settled connection can still deliver audio of an interrupted turn.
// Otherwise the receive loop, or the next text, opens a new one, and an
// interruption that connected as well would replace it.
func (w *Websocket) connectionSettled() bool {
	return w.svc.Connected() && !w.ws.ReconnectInProgress()
}

// resetConnection disconnects and connects again, for an interruption that cut
// off speech the provider is still generating.
func (w *Websocket) resetConnection(ctx context.Context) {
	w.svc.Disconnect(ctx)
	w.svc.Connect(ctx)
}

// wsHandler adapts the service to the wsservice base.
type wsHandler struct{ w *Websocket }

func (h wsHandler) ConnectWebsocket(ctx context.Context) error {
	return h.w.svc.ConnectWebsocket(ctx)
}

// PrepareReconnect begins a redial: it gives the service its chance to prepare,
// then ends the audio contexts of the connection being replaced. It comes ahead
// of any wait before the new handshake, so a reply cut off by the drop does not
// stay open through it, and what is spoken next opens a context of its own.
func (h wsHandler) PrepareReconnect(ctx context.Context) {
	if p, ok := h.w.svc.(WebsocketReconnectPreparer); ok {
		p.PrepareReconnectWebsocket(ctx)
		if ctx.Err() != nil {
			// Canceled as the service waited: the redial goes no further.
			return
		}
	}
	h.w.closeConnectionContexts()
}

func (h wsHandler) DisconnectWebsocket(ctx context.Context) error {
	return h.w.svc.DisconnectWebsocket(ctx)
}

func (h wsHandler) ReceiveMessages(ctx context.Context) error {
	return h.w.svc.ReceiveMessages(ctx)
}

func (h wsHandler) Connected() bool { return h.w.svc.Connected() }

func (h wsHandler) Usable() bool { return h.w.tts.Usable() }
