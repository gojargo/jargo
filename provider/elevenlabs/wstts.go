package elevenlabs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/tts"
	"github.com/gojargo/jargo/service/wsservice"
	"github.com/gojargo/jargo/service/wsutil"
	"github.com/gojargo/jargo/text/align"
)

// wsProtocol is what one ElevenLabs multi-context WebSocket endpoint supplies to
// wsTTS: the endpoint URL and the wire protocol, which is how text, keepalives,
// flushes and context closes are framed and how server messages are read.
type wsProtocol interface {
	// endpoint builds the URL, query parameters included, for a new connection.
	endpoint() string
	// language is the language the settings name, as ElevenLabs names it.
	language() string
	// onConnected runs once a connection is open.
	onConnected(ctx context.Context)
	// clearConnectionState drops the per-connection context bookkeeping once
	// the connection has closed.
	clearConnectionState()
	// handleMessage handles one server message.
	handleMessage(data []byte) error
	// sendContextInit sends the message that opens a server-side context.
	sendContextInit(ctx context.Context, contextID string) error
	// sendText sends text for synthesis.
	sendText(ctx context.Context, text, contextID string) error
	// sendKeepalive resets the server's inactivity timer on the connection.
	sendKeepalive(ctx context.Context) error
	// closeContext closes a server-side context to free it.
	closeContext(ctx context.Context, contextID string)
	// resetAlignmentState drops everything kept for a context's alignment.
	resetAlignmentState(contextID string)
	// urlFields are the settings carried in the connection URL, and
	// voiceSettingsFields those carried in a context's opening message.
	urlFields() []string
	voiceSettingsFields() []string
}

// wsTTS is what the ElevenLabs multi-context WebSocket TTS services share: the
// connection with its receive and keepalive tasks, the settings-change dispatch,
// the word-timestamp clock, and the shape of a synthesis request. A service
// supplies the endpoint and the wire protocol through proto.
//
// The base's receive loop reads the connection and attributes each message to
// the context id it carries. Sending a sentence is therefore just a write: it
// does not wait for the audio of the sentence before it, so the server
// generates the next while the current is still playing. The audio goes into
// the base's audio context for that id, which is what pushes it downstream in
// order.
type wsTTS struct {
	proto wsProtocol
	// name names the endpoint in log lines.
	name   string
	apiKey string
	// OutputRate is the rate the service runs at: the configured one, or the
	// pipeline's.
	tts.OutputRate
	// synthesis is the output format asked of ElevenLabs for that rate, and
	// the rate the audio comes at and is stamped with.
	synthesis synthesisFormat

	host tts.AudioContextHost
	svc  realtimeService
	ws   *tts.Websocket

	// mu guards everything below. It is never held across a call into the
	// host or a write.
	mu sync.Mutex
	// connURL is the endpoint the next connection dials, and spaceless whether
	// the language set is written without spaces between words.
	connURL   string
	spaceless bool
	// wordClocks holds each context's word timing state. The server
	// interleaves the alignment of concurrent contexts on one connection.
	wordClocks map[string]*wordClock
}

// wordClock is the word timing state of one context's alignment stream.
type wordClock struct {
	// acc carries a word split across alignment messages until it ends.
	acc align.CharAccumulator
	// cumulative is how much of this context's audio earlier messages accounted
	// for, in seconds. ElevenLabs times each message from the start of the audio
	// it carries, so the offsets have to be rebased onto the context's timeline;
	// without that every message after the first reports its words as starting
	// near zero.
	cumulative float64
}

// SetAudioContextHost records the host this provider appends its audio to,
// implementing tts.ContextSynthesizer.
func (b *wsTTS) SetAudioContextHost(h tts.AudioContextHost) { b.host = h }

// SetSampleRate records the rate the service resolved and settles the output
// format for it, implementing tts.SampleRateSetter.
func (b *wsTTS) SetSampleRate(rate int) {
	b.OutputRate.SetSampleRate(rate)
	b.synthesis.set(rate)
}

// outputFormat is the output format asked of ElevenLabs.
func (b *wsTTS) outputFormat() string {
	format, _ := b.synthesis.get(b.Rate())
	return format
}

// audioRate is the rate the audio ElevenLabs sends comes at, which the base
// resamples to the service's rate.
func (b *wsTTS) audioRate() int {
	_, rate := b.synthesis.get(b.Rate())
	return rate
}

// refreshConnectionSettings copies what the connection needs from the settings
// store. It runs on the frame goroutine, which is where the store is written.
func (b *wsTTS) refreshConnectionSettings() {
	endpoint := b.proto.endpoint()
	spaceless := wordTimestampsIncludeInterFrameSpaces(b.proto.language())
	b.mu.Lock()
	b.connURL, b.spaceless = endpoint, spaceless
	b.mu.Unlock()
}

// ServiceLanguage names a language the way ElevenLabs does, implementing
// tts.LanguageNamer. Without it a neutral name and the stored code would be in
// different vocabularies, and the same language would read as a change.
func (b *wsTTS) ServiceLanguage(l language.Language) string {
	return elevenlabsLanguage(l)
}

// Start connects when the pipeline starts, implementing tts.Starter. The
// handshake to the vendor is the slowest part of a call's first sentence, so
// leaving it to the first sentence puts it in front of the bot's opening words.
func (b *wsTTS) Start(ctx context.Context) {
	b.refreshConnectionSettings()
	b.Connect(ctx)
}

// Connect opens the connection, then starts the receive loop and the keepalive,
// implementing tts.WebsocketService.
func (b *wsTTS) Connect(ctx context.Context) {
	b.ws.Connect()
	_ = b.ConnectWebsocket(ctx)
	if b.Connected() {
		b.ws.StartReceiveTask(ctx)
		b.ws.CreateKeepaliveTask(ctx, keepaliveInterval, b)
	}
}

// Disconnect stops the receive loop and the keepalive and closes the
// connection, implementing tts.WebsocketService.
func (b *wsTTS) Disconnect(ctx context.Context) {
	b.ws.Disconnect()
	b.ws.CancelReceiveTask()
	b.ws.CancelKeepaliveTask()
	_ = b.DisconnectWebsocket(ctx)
}

// ConnectWebsocket opens the connection unless one is open, implementing
// tts.WebsocketHandler. A failure is reported here and leaves no connection
// behind, which a redial reads as a failed attempt.
func (b *wsTTS) ConnectWebsocket(ctx context.Context) error {
	if b.Connected() {
		return nil
	}
	slog.Debug("connecting to " + b.name)
	b.mu.Lock()
	endpoint := b.connURL
	b.mu.Unlock()
	header := http.Header{}
	header.Set("xi-api-key", b.apiKey)
	conn, err := b.ws.Dial(ctx, endpoint, header, wsutil.DefaultReadLimit)
	if err != nil {
		ef := frames.NewErrorFrame(fmt.Sprintf("Unknown error occurred: %v", err))
		ef.Err = err
		b.ws.ReportError(ctx, ef, false)
		return nil
	}
	b.ws.SetWebsocket(conn)
	b.proto.onConnected(ctx)
	if b.svc != nil {
		b.svc.Events().Call(ctx, service.EventConnected, b.svc.Self())
	}
	return nil
}

// DisconnectWebsocket closes the connection, implementing tts.WebsocketHandler.
//
// The protocol tears down in two steps: the service asks ElevenLabs to close,
// then ElevenLabs closes. The close is sent after that request and waits for
// the server's own close, up to the close timeout, so the closing handshake is
// not raced. The server having closed first is the ordinary end of a session
// and is not an error.
func (b *wsTTS) DisconnectWebsocket(ctx context.Context) error {
	defer func() {
		if b.svc != nil {
			b.svc.Events().Call(ctx, service.EventDisconnected, b.svc.Self())
		}
	}()
	if b.svc != nil {
		b.svc.StopAllMetrics(ctx)
	}
	defer b.ws.SetWebsocket(nil)
	c := b.ws.Websocket()
	if c != nil {
		slog.Debug("disconnecting from " + b.name)
		err := b.writeTo(ctx, c, map[string]any{keyCloseSocket: true})
		switch {
		case err == nil, closedConnection(err):
			if err != nil {
				slog.Debug(b.name+" websocket already closed during disconnect", "err", err)
			}
		case b.host != nil:
			b.host.PushError(ctx, "Unknown error occurred", err)
		}
		_ = c.Close(websocket.StatusNormalClosure, "")
		slog.Debug("disconnected from " + b.name)
	}
	b.proto.clearConnectionState()
	return nil
}

// closedConnection reports whether err is a send failing because the
// connection was already closed.
func closedConnection(err error) bool {
	return websocket.CloseStatus(err) != -1 || errors.Is(err, net.ErrClosed)
}

// Connected reports whether a connection is open, implementing
// tts.WebsocketHandler.
func (b *wsTTS) Connected() bool {
	c := b.ws.Websocket()
	return c != nil && !c.Closed()
}

// ReceiveMessages handles the connection's messages until it ends, implementing
// tts.WebsocketHandler.
func (b *wsTTS) ReceiveMessages(ctx context.Context) error {
	c := b.ws.Websocket()
	if c == nil {
		return errNotConnected
	}
	for {
		_, data, err := c.Read(ctx)
		if err != nil {
			return err
		}
		if err := b.proto.handleMessage(data); err != nil {
			return err
		}
	}
}

// finishContext closes a context out once the server has marked it final.
func (b *wsTTS) finishContext(id string) {
	// The closing word ends on the utterance, not on a space.
	b.mu.Lock()
	var last align.WordTiming
	var ok bool
	if clock := b.wordClocks[id]; clock != nil {
		last, ok = clock.acc.Flush()
	}
	spaceless := b.spaceless
	b.mu.Unlock()
	if ok {
		b.host.AddWordTimestamps(id, []align.WordTiming{last}, tts.WordTimingOptions{IncludesInterFrameSpaces: spaceless})
	}
	// The stop frame rides the queue behind the audio, so it is pushed only once
	// the last of that audio has been.
	stopped := frames.NewTTSStoppedFrame()
	stopped.ContextID = id
	b.host.AppendToAudioContext(id, stopped)
	b.host.RemoveAudioContext(id)
}

// addWordTimestamps reports the words an alignment message completes.
func (b *wsTTS) addWordTimestamps(id string, words []align.WordTiming) {
	if len(words) == 0 {
		return
	}
	b.mu.Lock()
	spaceless := b.spaceless
	b.mu.Unlock()
	b.host.AddWordTimestamps(id, words, tts.WordTimingOptions{IncludesInterFrameSpaces: spaceless})
}

// wordTimesFromAlignment folds one alignment message into the words it
// completes, on its context's own clock. With audioTags a bracketed audio tag
// is one word.
func (b *wsTTS) wordTimesFromAlignment(id string, a *charAlignment, audioTags bool) []align.WordTiming {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.wordClocks == nil {
		b.wordClocks = map[string]*wordClock{}
	}
	clock := b.wordClocks[id]
	if clock == nil {
		// Each word reports where it ends, so the context after this one is
		// timed from there rather than from where its last word starts.
		clock = &wordClock{acc: align.CharAccumulator{WordEnds: true}}
		b.wordClocks[id] = clock
	}
	clock.acc.AudioTags = audioTags
	starts := make([]float64, len(a.CharStartTimesMs))
	for i, ms := range a.CharStartTimesMs {
		starts[i] = clock.cumulative + ms/1000
	}
	lengths := make([]float64, len(a.CharDurationsMs))
	for i, ms := range a.CharDurationsMs {
		lengths[i] = ms / 1000
	}
	words, err := clock.acc.AddWithDurations(a.Chars, starts, lengths)
	if err != nil {
		// The message cannot be timed, but its span still counts below.
		slog.Error(b.name+": character timings do not line up", "err", err)
	}
	// Alignment times restart at zero in every message, so the clock advances by
	// each message's span. It has to advance for messages that complete no word
	// too (trailing punctuation arrives on its own), or every later word is
	// timestamped early by the shortfall.
	starts, durations := a.CharStartTimesMs, a.CharDurationsMs
	switch {
	case len(starts) > 0 && len(durations) > 0:
		clock.cumulative += (starts[len(starts)-1] + durations[len(durations)-1]) / 1000
	case len(words) > 0:
		clock.cumulative = words[len(words)-1].Offset
	}
	return words
}

// resetWordClock drops a context's word timing state.
func (b *wsTTS) resetWordClock(id string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.wordClocks, id)
}

// KeepaliveReady reports whether the connection is open, implementing
// tts.KeepaliveHandler.
func (b *wsTTS) KeepaliveReady() bool { return b.Connected() }

// SendKeepalive resets the server's inactivity timer, implementing
// tts.KeepaliveHandler.
func (b *wsTTS) SendKeepalive(ctx context.Context) error {
	if !b.Connected() {
		return nil
	}
	return b.proto.sendKeepalive(ctx)
}

// send writes one JSON message on the open connection.
func (b *wsTTS) send(ctx context.Context, msg any) error {
	c := b.ws.Websocket()
	if c == nil {
		return errNotConnected
	}
	return b.writeTo(ctx, c, msg)
}

// writeTo writes one JSON message on c.
func (b *wsTTS) writeTo(ctx context.Context, c wsservice.Connection, msg any) error {
	payload, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	return c.Write(ctx, websocket.MessageText, payload)
}

// RunTTS sends one sentence on the turn's context, opening the context the
// first time it is used: the audio context with its started frame, and the
// context on the wire. It yields nothing else: the call returns once the text
// is sent, and the audio arrives on the receive loop, which appends it to the
// context it belongs to.
//
// A connection that has closed is opened again first. A send that fails ends
// the context's synthesis with a stop frame and is reported.
func (b *wsTTS) RunTTS(
	ctx context.Context, text, contextID string, yield func(f frames.Frame) error,
) error {
	if !b.Connected() {
		b.Connect(ctx)
	}
	if !b.Connected() {
		slog.Warn(b.name + ": websocket unavailable after reconnect, skipping TTS")
		return errWebsocketUnavailable
	}
	if err := b.sendSentence(ctx, text, contextID, yield); err != nil {
		if ctx.Err() != nil {
			// Interrupted, which says nothing about the connection.
			return err
		}
		if yield != nil {
			stopped := frames.NewTTSStoppedFrame()
			stopped.ContextID = contextID
			_ = yield(stopped)
		}
		return fmt.Errorf("%w: %w", errRealtimeTTS, err)
	}
	return nil
}

// sendSentence sends text on the context, opening the context first if it is
// not open.
func (b *wsTTS) sendSentence(
	ctx context.Context, text, contextID string, yield func(f frames.Frame) error,
) error {
	if !b.host.AudioContextAvailable(contextID) {
		b.host.CreateAudioContext(contextID)
		b.host.StartTTFBMetrics(time.Time{})
		if yield != nil {
			started := frames.NewTTSStartedFrame()
			started.ContextID = contextID
			_ = yield(started)
		}
		b.resetWordClock(contextID)
		if err := b.proto.sendContextInit(ctx, contextID); err != nil {
			return err
		}
	}
	if err := b.proto.sendText(ctx, text, contextID); err != nil {
		return err
	}
	tts.StartUsageMetrics(ctx, text)
	return nil
}

// OnTurnContextCompleted closes the server-side context once the turn's text has
// all been sent, implementing tts.TurnContextCompleter. Closing is what makes the
// final marker arrive immediately after the last audio byte rather than after the
// server waits to see whether more text is coming.
func (b *wsTTS) OnTurnContextCompleted(ctx context.Context, contextID string, complete func()) {
	complete()
	if contextID != "" {
		b.proto.closeContext(ctx, contextID)
	}
}

// OnAudioContextInterrupted stops the server generating into a context nobody is
// listening to, implementing tts.AudioContextInterrupter.
func (b *wsTTS) OnAudioContextInterrupted(ctx context.Context, contextID string) {
	b.proto.closeContext(context.WithoutCancel(ctx), contextID)
	b.proto.resetAlignmentState(contextID)
}

// OnAudioContextCompleted releases the state kept for a context that has
// finished playing, implementing tts.AudioContextCompleter.
func (b *wsTTS) OnAudioContextCompleted(_ context.Context, contextID string) {
	b.proto.resetAlignmentState(contextID)
}

// UpdateSettings acts on a change, implementing tts.SettingsUpdater.
//
// A setting carried in the connection URL only takes effect on a new
// connection, so the service disconnects and connects again. A voice control
// is sent when a context opens, so every open context is closed and the next
// one opens with the new values. A reconnect applies every setting; otherwise
// the fields neither path applies are reported as not taking effect.
func (b *wsTTS) UpdateSettings(ctx context.Context, changed settings.Changed) error {
	if len(changed) == 0 {
		return nil
	}
	b.refreshConnectionSettings()

	urlFields, voiceFields := b.proto.urlFields(), b.proto.voiceSettingsFields()
	urlChanged := changedAny(changed, urlFields)
	voiceSettingsChanged := changedAny(changed, voiceFields)

	switch {
	case urlChanged:
		slog.Debug(b.name+": a URL setting changed, reconnecting", "fields", changed.String())
		b.Disconnect(ctx)
		b.Connect(ctx)
	case voiceSettingsChanged:
		slog.Debug(b.name+": voice settings changed, closing the open contexts to apply them",
			"fields", changed.String())
		for _, id := range b.svc.AudioContextIDs() {
			b.proto.closeContext(ctx, id)
			b.proto.resetAlignmentState(id)
		}
	}

	if !urlChanged {
		handled := append(append([]string(nil), urlFields...), voiceFields...)
		b.svc.WarnUnhandledUpdatedSettings(ctx, changed.Except(handled...))
	}
	return nil
}

// changedAny reports whether any of fields changed.
func changedAny(changed settings.Changed, fields []string) bool {
	return slices.ContainsFunc(fields, changed.Has)
}

var (
	_ tts.WebsocketService        = (*wsTTS)(nil)
	_ tts.KeepaliveHandler        = (*wsTTS)(nil)
	_ tts.Starter                 = (*wsTTS)(nil)
	_ tts.TurnContextCompleter    = (*wsTTS)(nil)
	_ tts.AudioContextInterrupter = (*wsTTS)(nil)
	_ tts.AudioContextCompleter   = (*wsTTS)(nil)
	_ tts.LanguageNamer           = (*wsTTS)(nil)
)
