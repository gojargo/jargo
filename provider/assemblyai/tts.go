package assemblyai

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"net/url"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service"
	"github.com/gojargo/jargo/service/tts"
	"github.com/gojargo/jargo/service/wsservice"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/text/align"
)

const (
	// ttsURL is the Streaming TTS WebSocket in the US.
	ttsURL = "wss://tts.us.assemblyai.com/v1/ws"
	// defaultTTSVoiceID is Montgomery, a voice from AssemblyAI's public voice
	// library. It is spoken when no voice is set and the language is English
	// or not set; in another language the server picks that language's
	// default voice.
	defaultTTSVoiceID = "aai-montgomery"
	// ttsLanguageEnglish is English as the Streaming TTS API names it.
	ttsLanguageEnglish = "english"
	// errorCodeVoiceNotPaired refuses a voice that is not ready on the
	// session's model.
	errorCodeVoiceNotPaired = 3014
	// notPairedHint is added to a voice_not_paired refusal when no model was
	// named.
	notPairedHint = "No model was set, so the session ran the server's default model; for a " +
		"custom voice ready only on assemblyai-tts-1, set Model: \"assemblyai-tts-1\""
	// ttsUserAgent identifies the client to AssemblyAI on the handshake.
	ttsUserAgent = "AssemblyAI/1.0 (integration=jargo)"

	// maxGenerateChars is the longest text one Generate message accepts, when
	// Begin doesn't report a limit.
	maxGenerateChars = 2000

	// sessionRenewalMargin is how long before a session's expires_at to replace
	// it between requests, at most half the session's length. The server stops
	// reading text at expires_at, which would cut off a reply that straddles it.
	sessionRenewalMargin = 120 * time.Second

	// keepaliveInterval is how often to send KeepAlive. Every session closes
	// after 120 s without a frame either way, and a bot can be silent that long
	// while the user speaks.
	keepaliveInterval = 30 * time.Second

	// wordBoundariesGrace is how long to wait, after a turn's last FlushDone, for
	// the WordBoundaries frame that trails it. It is best-effort, so the turn
	// closes without it after this.
	wordBoundariesGrace = time.Second

	// cancelWriteTimeout bounds the write that cancels the synthesis an
	// interruption cut off. It runs off the frame's context, which the
	// interruption may already have canceled.
	cancelWriteTimeout = 2 * time.Second

	// Error codes the service tells apart.
	errorCodeUnauthorized = 1008
	errorCodeRateLimited  = 3009
)

// The message types the Streaming TTS protocol carries, under fieldType.
const (
	fieldType = "type"

	ttsMsgBegin          = "Begin"
	ttsMsgAudio          = "Audio"
	ttsMsgFlushDone      = "FlushDone"
	ttsMsgCancelled      = "Cancelled" //nolint:misspell // AssemblyAI's message type
	ttsMsgWordBoundaries = "WordBoundaries"
	ttsMsgError          = "Error"
	ttsMsgGenerate       = "Generate"
	ttsMsgFlush          = "Flush"
	ttsMsgCancel         = "Cancel"
	ttsMsgKeepAlive      = "KeepAlive"
)

// routineErrorTypes are the retryable errors that end a session in the normal
// course of things.
//
//nolint:gochecknoglobals // fixed table
var routineErrorTypes = map[string]bool{
	"inactivity_timeout": true,
	"session_expired":    true,
	"service_restart":    true,
}

// errReconnecting is returned for text sent while the receive loop is
// redialing, and so owns the connection.
//
//nolint:gochecknoglobals // sentinel error
var errReconnecting = errors.New("assemblyai tts: reconnecting; text not spoken")

// TTSConfig configures the AssemblyAI streaming TTS service.
type TTSConfig struct {
	// APIKey is the AssemblyAI API key. Required. A temporary token opens a
	// single session, so it can't carry the service's reconnects and session
	// renewals.
	APIKey string `validate:"required"`
	// URL overrides the Streaming TTS WebSocket; empty uses the US host. Use
	// wss://tts.eu.assemblyai.com/v1/ws to process text and audio in the EU. A
	// cloned voice works only on the host of the zone it was created in.
	URL string
	// VoiceID is the voice: any voice by its ID, an AssemblyAI voice by its
	// library slug, such as "aai-jane", or a cloned voice by the slug the
	// AssemblyAI dashboard shows. Empty uses Montgomery when Language is
	// English or unset, and otherwise the server's default voice for that
	// language.
	VoiceID string
	// Model names the model: "assemblyai-tts-1-1", which speaks 25 languages,
	// or "assemblyai-tts-1", which speaks English, Spanish, German, French,
	// Italian and Portuguese. Empty runs the server's default model,
	// assemblyai-tts-1-1. A custom voice works only on a model it is ready on,
	// so one ready only on assemblyai-tts-1 needs that model named.
	Model string
	// Language is the language the session speaks. Set it to the language of
	// the text, as the server does not detect it; the zero value leaves it to
	// the server, which speaks the voice's own language.
	Language language.Language
	// SampleRate is the PCM rate requested and emitted downstream; 0 uses the
	// pipeline's output rate.
	SampleRate int
	// TextAggregationMode is how incoming text is aggregated before synthesis:
	// tts.TextAggregationModeSentence (the default) sends each sentence as its
	// own request, tts.TextAggregationModeToken streams the turn's text as it is
	// generated and flushes it when the turn ends.
	TextAggregationMode tts.TextAggregationMode
	// Websocket configures the connection: whether and how it reconnects, and
	// how long it waits on a peer that has stopped answering.
	Websocket wsservice.Options
}

// Validate reports whether the configuration is usable.
func (c TTSConfig) Validate() error { return validate.Struct(c) }

// withDefaults fills in what the caller left unset.
func (c TTSConfig) withDefaults() TTSConfig {
	if c.URL == "" {
		c.URL = ttsURL
	}
	return c
}

// TTSService is the AssemblyAI text-to-speech service NewTTS builds.
type TTSService struct {
	*tts.Base
}

// NewTTS builds an AssemblyAI streaming TTS service.
//
// It streams text to AssemblyAI over a single WebSocket session and plays the
// audio as it arrives. Each sentence is sent as its own request (a Generate
// followed by a Flush). With tts.TextAggregationModeToken the turn's text streams as it
// is generated and is flushed when the turn ends. Interruptions send Cancel,
// which keeps the session open, and per-word timings drive word-level
// TTSTextFrame output. In Japanese, Chinese and Cantonese the timings are per
// character, and the word frames keep the text's own spacing.
//
// The session is configured at connect time, so changing the voice, language or
// model reconnects. A session lasts at most an hour; the service replaces it
// between requests before it expires.
func NewTTS(cfg TTSConfig) *TTSService {
	s := &TTSService{}
	s.Base = buildTTS(cfg, tts.WithSelf(s))
	return s
}

// buildTTS builds the service NewTTS returns, registering the
// service opts names as the processor the pipeline runs.
func buildTTS(cfg TTSConfig, opts ...tts.Option) *tts.Base {
	b, _ := newTTS(cfg, opts...)
	return b
}

// newTTS builds the service and returns the synthesizer driving it.
func newTTS(cfg TTSConfig, opts ...tts.Option) (*tts.Base, *synthesizer) {
	cfg = cfg.withDefaults()
	s := &synthesizer{
		OutputRate:           tts.NewOutputRate(cfg.SampleRate),
		cfg:                  cfg,
		live:                 newTTSSettings(cfg),
		maxGenerateChars:     maxGenerateChars,
		requests:             map[int]string{},
		contexts:             map[string]*ttsContextState{},
		wordContexts:         map[int]string{},
		keepaliveInterval:    keepaliveInterval,
		wordBoundariesGrace:  wordBoundariesGrace,
		sessionRenewalMargin: sessionRenewalMargin,
		now:                  time.Now,
	}
	opts = append([]tts.Option{tts.WithTextAggregationMode(cfg.TextAggregationMode)}, opts...)
	opts = append([]tts.Option{
		tts.WithPushStartFrame(true),
		tts.WithPushStopFrames(true),
		tts.WithPushTextFrames(false),
	}, opts...)
	b := tts.New("AssemblyAITTS", s, opts...)
	s.svc = b
	s.ws = tts.NewWebsocket(b, s, cfg.Websocket)
	// Frames are held behind a reply until its audio has all arrived.
	b.SetPauseFrameProcessing(tts.PauseOptions{Enabled: true})
	return b, s
}

// ttsContextState is the bookkeeping for one audio context.
type ttsContextState struct {
	// audioMs is the playback length of the context's finished requests, where
	// the next request's audio starts within the context.
	audioMs float64
	// turnDone reports whether the turn has ended, so no more text will be sent.
	turnDone bool
	// awaitingWords maps the flush IDs whose WordBoundaries frame is still due to
	// where each request's audio starts within the context.
	awaitingWords map[int]float64
	// grace is the task that closes the context if WordBoundaries never come.
	// It is compared by identity, so one that ends its wait after being
	// replaced finds it is stale.
	grace *tasks.Task
}

// synthesizer speaks over one WebSocket session at a time. The receive loop is
// run by the service's websocket base, which reconnects when the session
// closes.
type synthesizer struct {
	// OutputRate is the rate asked of the provider and stamped on the audio:
	// the configured one, or the pipeline's.
	tts.OutputRate
	cfg  TTSConfig
	live *TTSSettings
	// svc is the service this synthesizer drives, for reporting errors. It is
	// also the host audio is appended to.
	svc  *tts.Base
	host tts.AudioContextHost
	// ws is the connection lifecycle: the receive loop, reconnects, error
	// reports and the keepalive.
	ws *tts.Websocket

	// The waits, held here so a test can shorten them.
	keepaliveInterval    time.Duration
	wordBoundariesGrace  time.Duration
	sessionRenewalMargin time.Duration
	now                  func() time.Time

	// mu guards everything below. It is never held across a call into the
	// host or the service.
	mu sync.Mutex

	// Session state reported by Begin. A session ID means Begin arrived.
	sessionID        string
	renewAt          time.Time
	maxGenerateChars int
	wordBoundaries   bool
	// sessionLanguage is the language Begin reports the session speaks.
	sessionLanguage string
	// reconnectDelay is the wait an Error asked for before the next connection
	// attempt.
	reconnectDelay time.Duration

	// nextFlushID is the number of the request text is being written to now.
	// It starts at 0. The IDs after a Cancel are provisional until an Audio or
	// FlushDone establishes the server's next ID.
	nextFlushID int
	// cancelsPending counts the Cancels not yet acknowledged.
	cancelsPending int
	// rebaseFlushID is set once a Cancel is acknowledged, until the next Audio or
	// FlushDone gives the server's ID for the oldest request sent since.
	rebaseFlushID bool
	// requests maps flush ID to context, for requests whose FlushDone is still
	// due.
	requests map[int]string
	contexts map[string]*ttsContextState
	// wordContexts maps flush ID to context, for the WordBoundaries that follows
	// a FlushDone.
	wordContexts map[int]string
}

// SetAudioContextHost records the host this provider appends its audio to,
// implementing tts.ContextSynthesizer.
func (s *synthesizer) SetAudioContextHost(h tts.AudioContextHost) { s.host = h }

// Metadata reports the model and voice synthesis is billed against.
func (s *synthesizer) Metadata() tts.Metadata {
	return tts.Metadata{Model: s.live.Model.Or(""), VoiceID: s.live.Voice.Or("")}
}

// Start connects when the pipeline starts, implementing tts.Starter. Connecting
// here, rather than on the first sentence, keeps the connection setup off the
// first response's latency.
func (s *synthesizer) Start(ctx context.Context) {
	s.Connect(ctx)
}

// buildURL builds the connect URL, which carries the whole session
// configuration.
func (s *synthesizer) buildURL() string {
	q := url.Values{}
	q.Set("sample_rate", strconv.Itoa(s.Rate()))
	q.Set("encoding", defaultEncoding)
	q.Set("word_boundaries", "true")
	// Unset values are left to the server's defaults, but for the voice: in
	// English, or with no language set, it is Montgomery.
	lang := s.live.Language.Or("")
	voice := s.live.Voice.Or("")
	if voice == "" && (lang == "" || lang == ttsLanguageEnglish) {
		voice = defaultTTSVoiceID
	}
	if voice != "" {
		q.Set("voice_id", voice)
	}
	if lang != "" {
		q.Set("language", lang)
	}
	if model := s.live.Model.Or(""); model != "" {
		q.Set("model_id", model)
	}
	return s.cfg.URL + "?" + q.Encode()
}

// Connect connects to AssemblyAI and starts the receive and keepalive loops,
// implementing tts.WebsocketService.
func (s *synthesizer) Connect(ctx context.Context) {
	s.ws.Connect()
	s.mu.Lock()
	s.reconnectDelay = 0
	s.mu.Unlock()
	s.openSession(ctx)
	s.ws.CreateKeepaliveTask(ctx, s.keepaliveInterval, s)
}

// Disconnect disconnects from AssemblyAI and stops the receive and keepalive
// loops, implementing tts.WebsocketService. The contexts of the connection
// are ended (their bookkeeping first, see CloseConnectionContexts), and what
// the service was timing is reported as far as it got.
func (s *synthesizer) Disconnect(ctx context.Context) {
	s.ws.Disconnect()
	s.svc.StopAllMetrics(ctx)
	s.ws.CancelKeepaliveTask()
	s.closeSession(ctx)
}

// openSession opens the WebSocket session and starts the receive loop on it.
func (s *synthesizer) openSession(ctx context.Context) {
	_ = s.ConnectWebsocket(ctx)
	if s.Connected() {
		s.ws.StartReceiveTask(ctx)
	}
}

// closeSession stops the receive loop and closes the session.
func (s *synthesizer) closeSession(ctx context.Context) {
	s.ws.CancelReceiveTask()
	s.disconnectWebsocket(ctx)
	s.svc.Events().Call(ctx, service.EventDisconnected, s.svc.Self())
}

// renewSessionIfExpiring replaces the session ahead of its expiry, while
// nothing is in flight. Audio contexts stay open, so a turn in progress carries
// on in the new session.
func (s *synthesizer) renewSessionIfExpiring(ctx context.Context) {
	s.mu.Lock()
	due := !s.renewAt.IsZero() && !s.now().Before(s.renewAt)
	idle := len(s.requests) == 0 && len(s.wordContexts) == 0
	session := s.sessionID
	s.mu.Unlock()
	if !due || !idle {
		return
	}
	slog.Debug("assemblyai tts session expires soon; opening a new one", "session", session)
	s.closeSession(ctx)
	s.openSession(ctx)
}

// ConnectWebsocket opens the WebSocket session, implementing
// tts.WebsocketHandler. A failure is reported here and leaves no connection
// behind, which the receive loop reads as a failed attempt.
func (s *synthesizer) ConnectWebsocket(ctx context.Context) error {
	if s.Connected() {
		return nil
	}
	endpoint := s.buildURL()
	slog.Debug("connecting to assemblyai tts", "url", endpoint)
	header := authHeader(s.cfg.APIKey)
	header.Set("User-Agent", ttsUserAgent)
	conn, err := s.ws.Dial(ctx, endpoint, header, readLimit)
	if err != nil {
		s.ws.SetWebsocket(nil)
		ef := frames.NewErrorFrame(fmt.Sprintf("Error connecting to AssemblyAI TTS: %v", err))
		ef.Err = err
		s.ws.ReportError(ctx, ef, false)
		return nil
	}
	s.ws.SetWebsocket(conn)
	s.svc.Events().Call(ctx, service.EventConnected, s.svc.Self())
	return nil
}

// PrepareReconnectWebsocket waits as long as the last Error asked before the
// session is dialed again, implementing tts.WebsocketReconnectPreparer. The
// receive loop calls it before every reconnect attempt, ahead of the base
// ending the contexts of the connection being replaced.
func (s *synthesizer) PrepareReconnectWebsocket(ctx context.Context) {
	s.mu.Lock()
	delay := s.reconnectDelay
	s.reconnectDelay = 0
	s.mu.Unlock()
	if delay <= 0 {
		return
	}
	slog.Debug("waiting before reconnecting to assemblyai tts, as the server asked", "delay", delay)
	_ = tasks.Sleep(ctx, delay)
}

// DisconnectWebsocket closes the socket, implementing tts.WebsocketHandler.
// The receive loop calls it before every reconnect attempt, once the base has
// ended the audio contexts of the connection being replaced.
func (s *synthesizer) DisconnectWebsocket(ctx context.Context) error {
	defer s.svc.Events().Call(ctx, service.EventDisconnected, s.svc.Self())
	s.disconnectWebsocket(ctx)
	return nil
}

// disconnectWebsocket closes the WebSocket session and forgets its state.
//
// Closing discards synthesis still in flight, which is what a disconnect wants;
// by the end of a pipeline every reply has already been played.
func (s *synthesizer) disconnectWebsocket(ctx context.Context) {
	defer s.ws.SetWebsocket(nil)
	conn := s.ws.Websocket()
	s.mu.Lock()
	s.resetSessionState()
	s.mu.Unlock()
	if conn == nil || conn.Closed() {
		// Nothing to close, or a connection that is gone already.
		return
	}
	slog.Debug("disconnecting from assemblyai tts")
	if err := conn.Close(websocket.StatusNormalClosure, ""); err != nil {
		s.svc.PushError(ctx, fmt.Sprintf("Error disconnecting: %v", err), err)
	}
}

// resetSessionState forgets per-session state, which a new session doesn't
// carry over. Callers hold mu.
func (s *synthesizer) resetSessionState() {
	s.nextFlushID = 0
	s.cancelsPending = 0
	s.rebaseFlushID = false
	clear(s.requests)
	clear(s.wordContexts)
	s.sessionID = ""
	s.renewAt = time.Time{}
	s.maxGenerateChars = maxGenerateChars
	s.wordBoundaries = false
	s.sessionLanguage = ""
}

// CloseConnectionContexts forgets the bookkeeping of the contexts a replaced
// or closed connection ends, implementing tts.ConnectionContextsCloser. The
// base ends the contexts themselves, right after.
func (s *synthesizer) CloseConnectionContexts() {
	s.mu.Lock()
	ids := make([]string, 0, len(s.contexts))
	for id := range s.contexts {
		ids = append(ids, id)
	}
	s.mu.Unlock()
	for _, id := range ids {
		s.forgetContext(id)
	}
}

// ReceiveMessages receives and dispatches server frames until the session
// ends, implementing tts.WebsocketHandler.
func (s *synthesizer) ReceiveMessages(ctx context.Context) error {
	conn := s.ws.Websocket()
	if conn == nil {
		return wsservice.ErrNotConnected
	}
	for {
		// A read given up on, as the receive task is canceled, leaves the
		// connection open for the disconnect to close.
		_, data, err := conn.Read(ctx)
		if err != nil {
			return err
		}
		var m ttsServerMessage
		if err := json.Unmarshal(data, &m); err != nil {
			slog.Warn("assemblyai tts sent an invalid JSON message", "message", string(data))
			continue
		}
		if (m.Type == ttsMsgAudio || m.Type == ttsMsgFlushDone) && !s.followServerFlushID(&m) {
			continue
		}
		switch m.Type {
		case ttsMsgAudio:
			s.handleAudio(&m)
		case ttsMsgFlushDone:
			s.handleFlushDone(&m)
		case ttsMsgWordBoundaries:
			s.handleWordBoundaries(&m)
		case ttsMsgBegin:
			s.handleBegin(&m)
		case ttsMsgCancelled:
			s.handleCancelled()
		case ttsMsgError:
			s.handleError(ctx, &m)
		default:
			// The protocol may add frame types, which are safe to ignore.
			slog.Debug("assemblyai tts sent an unhandled message", "message", string(data))
		}
	}
}

// handleCancelled takes the server's acknowledgement of a Cancel: the frames
// after it are for the requests sent since, whose IDs the next one rebases.
func (s *synthesizer) handleCancelled() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cancelsPending > 0 {
		s.cancelsPending--
		s.rebaseFlushID = true
	}
}

// followServerFlushID reports whether an Audio or FlushDone is for a request
// still due.
//
// Frames before the last acknowledged Cancel are for canceled requests. The
// acknowledgement carries no ID, so each one is paired with its Cancel by order. Cancel may
// skip IDs, so the first frame after it gives the ID of the oldest request sent
// since, and the provisional IDs shift to match.
func (s *synthesizer) followServerFlushID(m *ttsServerMessage) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cancelsPending > 0 {
		return false
	}
	if s.rebaseFlushID && len(s.requests) > 0 {
		shift := m.FlushID - slices.Min(slices.Collect(maps.Keys(s.requests)))
		rebased := make(map[int]string, len(s.requests))
		for flushID, owner := range s.requests {
			rebased[flushID+shift] = owner
		}
		s.requests = rebased
		s.nextFlushID += shift
		s.rebaseFlushID = false
	}
	return true
}

// Connected reports whether there is a live session, implementing
// tts.WebsocketHandler.
func (s *synthesizer) Connected() bool {
	conn := s.ws.Websocket()
	return conn != nil && !conn.Closed()
}

// send writes one JSON message.
func (s *synthesizer) send(ctx context.Context, msg map[string]any) error {
	return s.sendMessage(ctx, msg)
}

// sendMessage writes one JSON message. Writes go out in the order they are
// made (see wsutil.Conn.Write), so a Flush or Cancel numbered just before it
// is written takes its number in the order it goes out.
func (s *synthesizer) sendMessage(ctx context.Context, msg map[string]any) error {
	conn := s.ws.Websocket()
	if conn == nil {
		return wsservice.ErrNotConnected
	}
	payload, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	return conn.Write(ctx, websocket.MessageText, payload)
}

// sendFlush concludes the request text is being written to, which takes the
// next number.
func (s *synthesizer) sendFlush(ctx context.Context) error {
	s.mu.Lock()
	s.nextFlushID++
	s.mu.Unlock()
	return s.sendMessage(ctx, map[string]any{fieldType: ttsMsgFlush})
}

// KeepaliveReady reports whether the session is connected, implementing
// tts.KeepaliveHandler.
func (s *synthesizer) KeepaliveReady() bool {
	return s.Connected()
}

// SendKeepalive sends KeepAlive so an idle session stays open, implementing
// tts.KeepaliveHandler.
func (s *synthesizer) SendKeepalive(ctx context.Context) error {
	return s.send(ctx, map[string]any{fieldType: ttsMsgKeepAlive})
}

// contextState returns a context's bookkeeping, creating it on first use.
// Callers hold mu.
func (s *synthesizer) contextState(contextID string) *ttsContextState {
	st, ok := s.contexts[contextID]
	if !ok {
		st = &ttsContextState{awaitingWords: map[int]float64{}}
		s.contexts[contextID] = st
	}
	return st
}

// requestsFor reports whether a request for the context still awaits its
// FlushDone. Callers hold mu.
func (s *synthesizer) requestsFor(contextID string) bool {
	for _, owner := range s.requests {
		if owner == contextID {
			return true
		}
	}
	return false
}

// maybeCloseContext closes a context once its turn has ended and the server
// owes it nothing. That is: every Flush answered with FlushDone, and every
// WordBoundaries frame due arrived, or the grace period for one ran out.
func (s *synthesizer) maybeCloseContext(contextID string) {
	s.mu.Lock()
	st := s.contexts[contextID]
	if st == nil || !st.turnDone || s.requestsFor(contextID) {
		s.mu.Unlock()
		return
	}
	if len(st.awaitingWords) > 0 {
		if st.grace == nil {
			st.grace = s.svc.CreateTask(context.Background(), "word_boundaries_grace",
				func(ctx context.Context) { s.wordBoundariesGraceTaskHandler(ctx, contextID) })
		}
		s.mu.Unlock()
		return
	}
	s.mu.Unlock()
	s.closeContext(contextID)
}

// wordBoundariesGraceTaskHandler closes a context whose WordBoundaries never
// came within the grace period.
func (s *synthesizer) wordBoundariesGraceTaskHandler(ctx context.Context, contextID string) {
	if tasks.Sleep(ctx, s.wordBoundariesGrace) != nil {
		return
	}
	s.mu.Lock()
	st := s.contexts[contextID]
	if st == nil || st.grace != tasks.Current() {
		s.mu.Unlock()
		return
	}
	st.grace = nil
	awaiting := maps.Clone(st.awaitingWords)
	s.mu.Unlock()
	slog.Debug("assemblyai tts sent no WordBoundaries", "flushes", awaiting)
	s.closeContext(contextID)
}

// forgetContext drops a context's bookkeeping, including WordBoundaries still
// due for it. It reports whether there was any.
func (s *synthesizer) forgetContext(contextID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, ok := s.contexts[contextID]
	delete(s.contexts, contextID)
	if ok && st.grace != nil {
		// Canceled without waiting for it, since the lock is held: a grace task
		// that still gets to run finds it has been replaced.
		st.grace.Cancel()
		st.grace = nil
	}
	maps.DeleteFunc(s.wordContexts, func(_ int, owner string) bool { return owner == contextID })
	return ok
}

// closeContext ends a context: its stop frame rides the queue behind its
// audio. A context already forgotten was closed by whoever forgot it.
func (s *synthesizer) closeContext(contextID string) {
	if !s.forgetContext(contextID) {
		return
	}
	if s.host != nil && s.host.AudioContextAvailable(contextID) {
		stopped := frames.NewTTSStoppedFrame()
		stopped.ContextID = contextID
		s.host.AppendToAudioContext(contextID, stopped)
		s.host.RemoveAudioContext(contextID)
	}
}

// FlushAudio concludes the turn's text so the context can close once it is
// spoken, implementing tts.AudioFlusher. In sentence aggregation each sentence
// is already flushed by RunTTS. When streaming tokens, the turn's text is
// flushed here. With no context named it concludes the one playing, or the
// turn's.
func (s *synthesizer) FlushAudio(ctx context.Context, contextID string) {
	if contextID == "" {
		contextID = s.svc.ActiveAudioContextID()
	}
	if contextID == "" {
		return
	}
	s.mu.Lock()
	pending := s.requests[s.nextFlushID] == contextID
	s.mu.Unlock()
	if pending {
		if err := s.sendFlush(ctx); err != nil {
			slog.Warn("assemblyai tts flush failed", "err", err)
		}
	}
	s.mu.Lock()
	s.contextState(contextID).turnDone = true
	s.mu.Unlock()
	s.maybeCloseContext(contextID)
}

// OnAudioContextInterrupted cancels the server's in-flight synthesis when the
// bot is interrupted, implementing tts.AudioContextInterrupter. Cancel discards
// everything the server has not yet delivered and keeps the session open, so
// the next response needs no reconnect.
func (s *synthesizer) OnAudioContextInterrupted(_ context.Context, contextID string) {
	s.mu.Lock()
	inFlight := len(s.requests) > 0
	// Audio still in transit for these requests is dropped until the Cancel is
	// acknowledged.
	clear(s.requests)
	s.mu.Unlock()
	if inFlight {
		ctx, cancel := context.WithTimeout(context.Background(), cancelWriteTimeout)
		if err := s.sendCancel(ctx); err != nil {
			slog.Warn("assemblyai tts cancel failed", "err", err)
		}
		cancel()
	}
	s.forgetContext(contextID)
}

// sendCancel discards the synthesis in flight, which takes the next number.
// Nothing is sent without a session.
func (s *synthesizer) sendCancel(ctx context.Context) error {
	if !s.Connected() {
		return nil
	}
	s.mu.Lock()
	s.nextFlushID++
	s.cancelsPending++
	s.mu.Unlock()
	return s.sendMessage(ctx, map[string]any{fieldType: ttsMsgCancel})
}

// OnAudioContextCompleted forgets a context's bookkeeping once it has finished
// playing, implementing tts.AudioContextCompleter.
//
// A context that goes quiet mid-turn ends on the base's timeout and is
// recreated when more audio arrives, with word times measured from its new
// first audio, so its offset starts again from zero.
func (s *synthesizer) OnAudioContextCompleted(_ context.Context, contextID string) {
	s.forgetContext(contextID)
}

// handleBegin records the session Begin describes.
func (s *synthesizer) handleBegin(m *ttsServerMessage) {
	s.mu.Lock()
	s.sessionID = m.ID
	if m.ExpiresAt > 0 {
		sec, frac := math.Modf(m.ExpiresAt)
		expires := time.Unix(int64(sec), int64(frac*float64(time.Second)))
		margin := min(s.sessionRenewalMargin, expires.Sub(s.now())/2)
		s.renewAt = expires.Add(-margin)
	}
	s.maxGenerateChars = maxGenerateChars
	s.wordBoundaries = false
	s.sessionLanguage = ""
	if c := m.Configuration; c != nil {
		if c.Limits != nil && c.Limits.MaxGenerateTextLength > 0 {
			s.maxGenerateChars = c.Limits.MaxGenerateTextLength
		}
		s.wordBoundaries = c.WordBoundaries
		s.sessionLanguage = c.Language
	}
	s.mu.Unlock()
	slog.Debug("assemblyai tts session started", "session", m.ID, "configuration", m.Configuration)
}

// handleAudio appends a request's audio to the context it belongs to.
func (s *synthesizer) handleAudio(m *ttsServerMessage) {
	s.mu.Lock()
	contextID := s.requests[m.FlushID]
	s.mu.Unlock()
	if contextID == "" || s.host == nil || !s.host.AudioContextAvailable(contextID) {
		return
	}
	pcm, err := base64.StdEncoding.DecodeString(m.Audio)
	if err != nil {
		slog.Warn("assemblyai tts sent audio that could not be decoded", "err", err)
		return
	}
	f := frames.NewTTSAudioRawFrame(pcm, s.Rate(), 1)
	f.ContextID = contextID
	s.host.AppendToAudioContext(contextID, f)
}

// handleFlushDone settles a request: its audio is all in, and its words follow
// when the session reports them.
func (s *synthesizer) handleFlushDone(m *ttsServerMessage) {
	s.mu.Lock()
	contextID, ok := s.requests[m.FlushID]
	delete(s.requests, m.FlushID)
	if !ok || contextID == "" {
		s.mu.Unlock()
		return
	}
	st := s.contextState(contextID)
	if s.wordBoundaries && m.AudioDurationMs != 0 {
		s.wordContexts[m.FlushID] = contextID
		st.awaitingWords[m.FlushID] = st.audioMs
	}
	st.audioMs += m.AudioDurationMs
	s.mu.Unlock()
	s.maybeCloseContext(contextID)
}

// handleWordBoundaries reports a request's words, placed on the context's
// timeline.
func (s *synthesizer) handleWordBoundaries(m *ttsServerMessage) {
	s.mu.Lock()
	contextID, ok := s.wordContexts[m.FlushID]
	delete(s.wordContexts, m.FlushID)
	st := s.contexts[contextID]
	if !ok || st == nil {
		s.mu.Unlock()
		return
	}
	start, due := st.awaitingWords[m.FlushID]
	if !due {
		s.mu.Unlock()
		return
	}
	delete(st.awaitingWords, m.FlushID)
	s.mu.Unlock()

	// Word times are on the session's timeline; audio_start_ms is where this
	// request's audio starts on it.
	offsetMs := start - m.AudioStartMs
	words := make([]align.WordTiming, 0, len(m.Words))
	for _, w := range m.Words {
		words = append(words, align.WordTiming{Word: w.Word, Offset: (offsetMs + w.Start) / 1000})
	}
	if len(words) > 0 && s.host != nil {
		s.host.AddWordTimestamps(contextID, words, tts.WordTimingOptions{IncludesInterFrameSpaces: s.isUnspacedLanguage()})
	}
	s.maybeCloseContext(contextID)
}

// isUnspacedLanguage reports whether the session speaks a language written
// without spaces between words. Its WordBoundaries list a unit per Han or kana
// character, so the word frames carry the text's own spacing.
//
// The session's language is the one Begin reports, which is the voice's own
// when no language is set.
func (s *synthesizer) isUnspacedLanguage() bool {
	s.mu.Lock()
	lang := s.sessionLanguage
	s.mu.Unlock()
	if lang == "" {
		lang = s.live.Language.Or("")
	}
	return unspacedTTSLanguages[lang]
}

// handleError reports an Error frame. The server closes the session right
// after it.
//
// A refusal before Begin that isn't retryable is in the session's own
// configuration (the credential, voice, model or a parameter), so it leaves the
// service unusable. Retryable errors are retried by the receive loop's
// reconnect, after any wait the server asks for, and other errors after Begin
// concern the text sent.
func (s *synthesizer) handleError(ctx context.Context, m *ttsServerMessage) {
	label := strconv.Itoa(m.ErrorCode)
	if m.ErrorType != "" {
		label += " " + m.ErrorType
	}
	text := fmt.Sprintf("AssemblyAI TTS error %s: %s", label, m.Error)
	if m.ErrorCode == errorCodeVoiceNotPaired && s.live.Model.Or("") == "" {
		text += " (" + notPairedHint + ")"
	}

	s.mu.Lock()
	begun := s.sessionID != ""
	if m.Retryable {
		s.reconnectDelay = time.Duration(m.RetryAfterSeconds * float64(time.Second))
	}
	s.mu.Unlock()

	var category errclass.Category
	switch {
	case m.Retryable:
		if routineErrorTypes[m.ErrorType] {
			slog.Debug(text)
			return
		}
		category = errclass.Server
		if m.ErrorCode == errorCodeRateLimited {
			category = errclass.RateLimit
		}
	case !begun:
		category = errclass.InvalidRequest
		if m.ErrorCode == errorCodeUnauthorized {
			category = errclass.Authentication
		}
	default:
		category = errclass.Unknown
	}
	s.svc.PushError(ctx, text, nil, processor.WithErrorCategory(category))
}

// RunTTS sends text to AssemblyAI for synthesis. It yields nothing: the audio
// arrives on the receive loop, which appends it to the context it belongs to.
// In sentence aggregation each call is flushed as its own request, since only a
// flush guarantees the server speaks all of the text.
func (s *synthesizer) RunTTS(
	ctx context.Context, text, contextID string, yield func(f frames.Frame) error,
) error {
	if s.ws.ReconnectInProgress() {
		// The receive loop owns the connection until it reconnects.
		s.yieldStopped(contextID, yield)
		return errReconnecting
	}

	if err := s.sendText(ctx, text, contextID); err != nil {
		if ctx.Err() != nil {
			// Interrupted, which says nothing about the connection.
			return err
		}
		s.yieldStopped(contextID, yield)
		s.Disconnect(ctx)
		s.Connect(ctx)
		return fmt.Errorf("assemblyai tts: %w", err)
	}
	tts.StartUsageMetrics(ctx, text)
	return nil
}

// sendText sends one request's text, connecting first if there is no session
// and renewing the session if it is about to expire.
func (s *synthesizer) sendText(ctx context.Context, text, contextID string) error {
	if s.Connected() {
		s.renewSessionIfExpiring(ctx)
	} else {
		// A connection that is gone already is dropped first, along with the
		// state of the session it carried.
		s.disconnectWebsocket(ctx)
		s.Connect(ctx)
	}

	s.mu.Lock()
	owner := s.requests[s.nextFlushID]
	takesOver := owner != "" && owner != contextID
	if takesOver {
		s.nextFlushID++
	}
	s.mu.Unlock()
	if takesOver {
		// A separate utterance must not take over unflushed token text.
		if err := s.sendMessage(ctx, map[string]any{fieldType: ttsMsgFlush}); err != nil {
			return err
		}
	}
	// Recorded before sending, so audio that arrives while the messages are
	// still being sent is attributed to this context.
	s.mu.Lock()
	s.requests[s.nextFlushID] = contextID
	size := s.maxGenerateChars
	s.mu.Unlock()
	// Consecutive Generate texts are joined exactly as sent.
	for _, part := range splitRunes(text, size) {
		if err := s.sendMessage(ctx, map[string]any{fieldType: ttsMsgGenerate, "text": part}); err != nil {
			return err
		}
	}
	if s.svc.IsStreamingTokens() {
		return nil
	}
	s.mu.Lock()
	s.nextFlushID++
	s.mu.Unlock()
	return s.sendMessage(ctx, map[string]any{fieldType: ttsMsgFlush})
}

// yieldStopped ends the context of text that will not be spoken.
func (s *synthesizer) yieldStopped(contextID string, yield func(f frames.Frame) error) {
	if yield == nil {
		return
	}
	stopped := frames.NewTTSStoppedFrame()
	stopped.ContextID = contextID
	_ = yield(stopped)
}

// splitRunes cuts text into pieces of at most size characters.
func splitRunes(text string, size int) []string {
	runes := []rune(text)
	if size <= 0 || len(runes) <= size {
		return []string{text}
	}
	parts := make([]string, 0, (len(runes)+size-1)/size)
	for start := 0; start < len(runes); start += size {
		parts = append(parts, string(runes[start:min(start+size, len(runes))]))
	}
	return parts
}

// ttsServerMessage is the subset of a Streaming TTS server message we read.
type ttsServerMessage struct {
	Type string `json:"type"`

	// Begin.
	ID            string            `json:"id"`
	ExpiresAt     float64           `json:"expires_at"`
	Configuration *ttsConfiguration `json:"configuration"`

	// Audio, FlushDone and WordBoundaries.
	FlushID         int       `json:"flush_id"`
	Audio           string    `json:"audio"`
	AudioDurationMs float64   `json:"audio_duration_ms"`
	AudioStartMs    float64   `json:"audio_start_ms"`
	Words           []ttsWord `json:"words"`

	// Error.
	ErrorCode         int     `json:"error_code"`
	ErrorType         string  `json:"error_type"`
	Error             string  `json:"error"`
	Retryable         bool    `json:"retryable"`
	RetryAfterSeconds float64 `json:"retry_after_seconds"`
}

// ttsConfiguration is the part of a session's configuration Begin reports that
// the service reads.
type ttsConfiguration struct {
	WordBoundaries bool   `json:"word_boundaries"`
	Language       string `json:"language"`
	Limits         *struct {
		MaxGenerateTextLength int `json:"max_generate_text_length"`
	} `json:"limits"`
}

// ttsWord is one word a WordBoundaries frame places on the session timeline,
// with its start in milliseconds.
type ttsWord struct {
	Word  string  `json:"word"`
	Start float64 `json:"start"`
}

// assemblyaiTTSLanguages are the languages the Streaming TTS API speaks, each
// under the full English name it takes, unlike the STT APIs, which take short
// codes. assemblyai-tts-1 speaks the first six, and assemblyai-tts-1-1 all 25.
//
// Hong Kong Chinese (zh-HK) is read as Cantonese, which the API names apart
// from Mandarin ("chinese"). The API's Norwegian is Bokmål, the closest it has
// to Nynorsk as well.
//
//nolint:gochecknoglobals // lookup table, read-only
var assemblyaiTTSLanguages = map[language.Language]string{
	language.German:              "german",
	language.English:             ttsLanguageEnglish,
	language.Spanish:             "spanish",
	language.French:              "french",
	language.Italian:             "italian",
	language.Portuguese:          "portuguese",
	language.Afrikaans:           "afrikaans",
	language.Arabic:              "arabic",
	language.Catalan:             "catalan",
	language.MandarinChinese:     ttsLanguageChinese,
	language.Danish:              "danish",
	language.Finnish:             "finnish",
	language.Hebrew:              "hebrew",
	language.Hindi:               "hindi",
	language.Japanese:            ttsLanguageJapanese,
	language.Korean:              "korean",
	language.NorwegianBokmal:     ttsLanguageNorwegian,
	language.Dutch:               "dutch",
	language.NorwegianNynorsk:    ttsLanguageNorwegian,
	language.Norwegian:           ttsLanguageNorwegian,
	language.Romanian:            "romanian",
	language.Russian:             "russian",
	language.Swedish:             "swedish",
	language.Turkish:             "turkish",
	language.Urdu:                "urdu",
	language.Vietnamese:          "vietnamese",
	language.YueChineseCantonese: ttsLanguageCantonese,
	language.Chinese:             ttsLanguageChinese,
	language.ChineseHK:           ttsLanguageCantonese,
}

// The language names the API takes more than once, or that are looked up.
const (
	ttsLanguageChinese   = "chinese"
	ttsLanguageCantonese = "cantonese"
	ttsLanguageJapanese  = "japanese"
	ttsLanguageNorwegian = "norwegian"
)

// unspacedTTSLanguages are the languages written without spaces between words.
// Their WordBoundaries list a unit per Han or kana character.
//
//nolint:gochecknoglobals // lookup table, read-only
var unspacedTTSLanguages = map[string]bool{
	ttsLanguageJapanese:  true,
	ttsLanguageChinese:   true,
	ttsLanguageCantonese: true,
}

// assemblyaiTTSLanguage maps a Language to the name the Streaming TTS API
// takes for it. The zero value maps to "", which leaves the language to the
// server.
func assemblyaiTTSLanguage(l language.Language) string {
	if l == "" {
		return ""
	}
	return language.Resolve(l, assemblyaiTTSLanguages, true)
}

// Compile-time checks that the synthesizer answers to everything the base asks
// of a provider whose audio arrives on a receive loop of its own.
var (
	_ tts.ContextSynthesizer         = (*synthesizer)(nil)
	_ tts.AudioFlusher               = (*synthesizer)(nil)
	_ tts.AudioContextInterrupter    = (*synthesizer)(nil)
	_ tts.AudioContextCompleter      = (*synthesizer)(nil)
	_ tts.Starter                    = (*synthesizer)(nil)
	_ tts.Describer                  = (*synthesizer)(nil)
	_ tts.WebsocketService           = (*synthesizer)(nil)
	_ tts.KeepaliveHandler           = (*synthesizer)(nil)
	_ tts.WebsocketReconnectPreparer = (*synthesizer)(nil)
	_ tts.ConnectionContextsCloser   = (*synthesizer)(nil)
)
