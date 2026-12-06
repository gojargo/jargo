package plivo

import (
	"cmp"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/pytext"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/tts"
	"github.com/gojargo/jargo/service/wsservice"
	"github.com/gojargo/jargo/service/wsutil"
	ttstext "github.com/gojargo/jargo/text"
	"github.com/gojargo/jargo/text/align"
)

// defaultURL is the base URL of the Realtime API.
const defaultURL = "wss://api.plivo.com"

// errNotConnected is the failure of a message sent with no connection to send
// it on.
//
//nolint:gochecknoglobals // sentinel error
var errNotConnected = errors.New("plivo: not connected")

// TTSConfig configures the Plivo TTS service for the Realtime API.
type TTSConfig struct {
	// AuthID is the Plivo auth ID. Required.
	AuthID string `validate:"required"`
	// AuthToken is the Plivo auth token. Required.
	AuthToken string `validate:"required"`
	// URL is the base URL of the Realtime API; empty uses
	// "wss://api.plivo.com".
	URL string
	// ClientRef is a label of 1 to 64 letters, digits, "_" or "-". The API ID
	// of each request starts with it. Empty leaves it out.
	ClientRef string
	// SampleRate is the rate of the audio in Hz: 8000, 16000, 22050, 24000,
	// 32000, 44100 or 48000. Zero uses the pipeline's output rate.
	SampleRate int
	// Model is the TTS model; empty uses "koyal-v1".
	Model string
	// Voice is the ID of the voice; empty uses Hailey (US English).
	Voice string
	// Language is the language of the text; the zero value lets the TTS model
	// find the language of each sentence among the voice's.
	Language language.Language
	// Speed is the speaking rate, from 0.7 to 1.2. Nil leaves it to Plivo.
	Speed *float64
	// Volume is the volume of the speech, from 0.5 to 2.0. Nil leaves it to
	// Plivo.
	Volume *float64
	// PronunciationDictionaryID is the ID of a pronunciation dictionary. Empty
	// leaves it out.
	PronunciationDictionaryID string
	// Seed is the seed of the speech. Nil uses the voice's default seed.
	Seed *int
	// Continuation says whether the speech of a context continues from the
	// previous context's. Nil leaves it to Plivo, which continues.
	Continuation *bool
	// TextNormalization says whether the TTS model spells out numbers, dates
	// and similar text. Nil leaves it to Plivo, which does.
	TextNormalization *bool
	// TextAggregation is how streamed text is grouped before synthesis.
	// frames.TextTypeToken, the zero value's default, sends the text as it
	// arrives and the TTS model cuts the sentences: a text transform sees one
	// token at a time, and the time to first byte starts at the turn's first
	// token. frames.TextTypeSentence cuts the sentences here, and the TTS
	// model speaks each one as it arrives.
	TextAggregation frames.TextType
	// Websocket configures the connection: whether and how it reconnects, and
	// how long it waits on a peer that has stopped answering.
	Websocket wsservice.Options
}

// Validate reports whether the configuration is usable.
func (c TTSConfig) Validate() error { return validate.Struct(c) }

// withDefaults fills in what the caller left unset.
func (c TTSConfig) withDefaults() TTSConfig {
	c.URL = strings.TrimRight(cmp.Or(c.URL, defaultURL), "/")
	if c.TextAggregation == "" {
		c.TextAggregation = frames.TextTypeToken
	}
	return c
}

func (c TTSConfig) voice() voiceOptions {
	return voiceOptions{
		model: c.Model, voice: c.Voice, language: c.Language, speed: c.Speed, volume: c.Volume,
		pronunciationDictionaryID: c.PronunciationDictionaryID, seed: c.Seed,
		continuation: c.Continuation, textNormalization: c.TextNormalization,
	}
}

// TTSService is the Plivo text-to-speech service NewTTS builds.
type TTSService struct {
	*tts.Base
}

// NewTTS builds a Plivo TTS service for the Realtime API, with word
// timestamps.
//
// It synthesizes streamed text over one WebSocket connection, opened when the
// pipeline starts, which the turns of the service share: each turn is one
// context on it. A new model, voice or language inside a turn gives the rest
// of the turn a new context; any other setting applies from the next context.
// An interruption cancels the turn's context and keeps the connection.
func NewTTS(cfg TTSConfig) *TTSService {
	s := &TTSService{}
	s.Base = buildTTS(cfg, tts.WithSelf(s))
	return s
}

// buildTTS builds the service NewTTS returns, registering the service opts
// names as the processor the pipeline runs.
func buildTTS(cfg TTSConfig, opts ...tts.Option) *tts.Base {
	b, _ := newTTS(cfg, opts...)
	return b
}

// dialFunc opens a connection, returning the header of the response that
// accepted it.
type dialFunc func(ctx context.Context, url string, header http.Header) (wsservice.Connection, http.Header, error)

// newTTS builds the service and returns the synthesizer driving it.
func newTTS(cfg TTSConfig, opts ...tts.Option) (*tts.Base, *synthesizer) {
	cfg = cfg.withDefaults()
	s := &synthesizer{
		OutputRate: tts.NewOutputRate(cfg.SampleRate),
		cfg:        cfg,
		url:        cfg.URL + "/v1/Account/" + cfg.AuthID + "/TTS/Realtime",
		headers:    headers(cfg.AuthID, cfg.AuthToken, cfg.ClientRef),
		live:       newTTSSettings(cfg.voice()),
		opened:     map[string]bool{},
	}
	b := tts.New("PlivoTTS", s, opts...)
	s.svc = b
	s.ws = tts.NewWebsocket(b, s, cfg.Websocket)
	s.dial = func(ctx context.Context, url string, header http.Header) (wsservice.Connection, http.Header, error) {
		conn, err := s.ws.Dial(ctx, url, header, wsutil.DefaultReadLimit)
		if err != nil {
			return nil, nil, err
		}
		return conn, conn.ResponseHeader(), nil
	}
	if cfg.TextAggregation == frames.TextTypeToken {
		b.SetTextAggregator(ttstext.NewTokenAggregator())
	}
	return b, s
}

// synthesizer speaks over one connection the turns of the service share, with
// one Plivo context per turn. The receive loop is run by the service's
// websocket base, which reconnects when the connection drops.
type synthesizer struct {
	// OutputRate is the rate asked of the provider and stamped on the audio:
	// the configured one, or the pipeline's.
	tts.OutputRate
	cfg     TTSConfig
	url     string
	headers http.Header
	live    *TTSSettings
	// svc is the service this synthesizer drives.
	svc  *tts.Base
	host tts.AudioContextHost
	ws   *tts.Websocket
	dial dialFunc

	// mu guards everything below. It is never held across a call into the host
	// or a write.
	mu sync.Mutex
	// opened holds the contexts opened on this connection. A context takes its
	// settings from the text that opens it, so only that first text carries
	// them.
	opened map[string]bool
	// connectNotBefore is a refused handshake's Retry-After: a text starts no
	// handshake before this time.
	connectNotBefore time.Time
}

// SetAudioContextHost records the host this provider appends its audio to,
// implementing tts.ContextSynthesizer.
func (s *synthesizer) SetAudioContextHost(h tts.AudioContextHost) { s.host = h }

// Metadata reports the Plivo model and voice synthesis is billed against.
func (s *synthesizer) Metadata() tts.Metadata {
	return tts.Metadata{Model: s.live.Model.Or(""), VoiceID: s.live.Voice.Or("")}
}

// RequiresTrailingSpace reports that text sent ends in a space, implementing
// tts.TrailingSpaceRequirer: the text messages of a context are joined without
// a separator.
func (s *synthesizer) RequiresTrailingSpace() bool { return true }

// Settings is the configuration a caller may change while the pipeline runs,
// implementing tts.SettingsHolder.
func (s *synthesizer) Settings() any { return s.live }

// ServiceLanguage names a language the way Plivo does, implementing
// tts.LanguageNamer.
func (s *synthesizer) ServiceLanguage(l language.Language) string { return LanguageCode(l) }

// FormatPronunciation implements tts.PronunciationFormatter.
func (s *synthesizer) FormatPronunciation(word, ipa string) (string, bool) {
	return FormatPronunciation(word, ipa)
}

// UpdateSettings acts on a change, implementing tts.SettingsUpdater. A new
// model, voice or language gives the rest of the turn a new context: the
// context takes its settings from the text that opens it. Any other setting
// applies from the next context.
func (s *synthesizer) UpdateSettings(ctx context.Context, changed settings.Changed) error {
	if (changed.Has("voice") || changed.Has("model") || changed.Has("language")) && s.host != nil {
		s.host.RotateTurnContext(ctx)
	}
	return nil
}

// Start connects when the pipeline starts, implementing tts.Starter.
func (s *synthesizer) Start(ctx context.Context) {
	s.Connect(ctx)
}

// Connect opens the connection and starts the receive loop, implementing
// tts.WebsocketService. A receive loop that gave up reconnecting has ended: a
// new connection starts another.
func (s *synthesizer) Connect(ctx context.Context) {
	s.ws.Connect()
	_ = s.ConnectWebsocket(ctx)
	if s.ws.Websocket() != nil && !s.ws.ReceiveTaskRunning() {
		s.ws.StartReceiveTask(ctx)
	}
}

// Disconnect stops the receive loop and closes the connection, implementing
// tts.WebsocketService.
func (s *synthesizer) Disconnect(ctx context.Context) {
	s.ws.Disconnect()
	s.ws.CancelReceiveTask()
	_ = s.DisconnectWebsocket(ctx)
}

// ConnectWebsocket opens the connection unless one is open, and logs its API
// ID, implementing tts.WebsocketHandler. A failure is reported here and leaves
// no connection behind. A refused handshake reports Plivo's reason, and the
// wait it asks for in Retry-After holds off the handshake a text starts.
func (s *synthesizer) ConnectWebsocket(ctx context.Context) error {
	if s.Connected() {
		return nil
	}
	slog.Debug("connecting to plivo tts")
	conn, header, err := s.dial(ctx, s.url, s.headers.Clone())
	if err != nil {
		s.ws.SetWebsocket(nil)
		ef := frames.NewErrorFrame("Error connecting to Plivo: " + s.refusal(err))
		ef.Err = err
		s.ws.ReportError(ctx, ef, false)
		return nil
	}
	s.ws.SetWebsocket(conn)
	s.mu.Lock()
	clear(s.opened)
	s.mu.Unlock()
	slog.Debug(fmt.Sprintf("%s: Plivo API ID %s", s.svc.Name(), header.Get(headerAPIID)))
	return nil
}

// refusal is why a dial failed. A refused handshake carries its reason in its
// body, and the wait it asks for in Retry-After is recorded.
func (s *synthesizer) refusal(err error) string {
	reason := err.Error()
	refused, ok := errors.AsType[*wsutil.HandshakeError](err)
	if !ok {
		return reason
	}
	if len(refused.Body) > 0 {
		reason += ": " + strings.ToValidUTF8(string(refused.Body), "�")
	}
	retryAfter := refused.Header.Get("Retry-After")
	if retryAfter != "" && strings.Trim(retryAfter, "0123456789") == "" {
		if seconds, convErr := strconv.Atoi(retryAfter); convErr == nil {
			s.mu.Lock()
			s.connectNotBefore = time.Now().Add(time.Duration(seconds) * time.Second)
			s.mu.Unlock()
		}
	}
	return reason
}

// DisconnectWebsocket closes the connection, which ends every context opened on
// it, implementing tts.WebsocketHandler.
func (s *synthesizer) DisconnectWebsocket(ctx context.Context) error {
	defer s.ws.SetWebsocket(nil)
	s.svc.StopAllMetrics(ctx)
	conn := s.ws.Websocket()
	if conn == nil {
		return nil
	}
	slog.Debug("disconnecting from plivo tts")
	_ = conn.Close(websocket.StatusNormalClosure, "")
	return nil
}

// Connected reports whether a connection is open, implementing
// tts.WebsocketHandler.
func (s *synthesizer) Connected() bool {
	conn := s.ws.Websocket()
	return conn != nil && !conn.Closed()
}

// write sends one message on the connection, failing with errNotConnected when
// there is none.
func (s *synthesizer) write(ctx context.Context, msg map[string]any) error {
	conn := s.ws.Websocket()
	if conn == nil {
		return errNotConnected
	}
	payload, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	return conn.Write(ctx, websocket.MessageText, payload)
}

// send sends a control message for a context. A lost connection is not
// reported: the receive loop reconnects, and the contexts of the old
// connection end with it.
func (s *synthesizer) send(ctx context.Context, kind, contextID string, fields map[string]any) {
	msg := map[string]any{keyType: kind, keyContextID: contextID}
	maps.Copy(msg, fields)
	if err := s.write(ctx, msg); err != nil {
		slog.Debug("plivo tts: message not sent", "type", kind, "context", contextID, "err", err)
	}
}

// OnAudioContextInterrupted cancels the context when the bot is interrupted,
// keeping the connection, implementing tts.AudioContextInterrupter.
func (s *synthesizer) OnAudioContextInterrupted(ctx context.Context, contextID string) {
	s.send(context.WithoutCancel(ctx), "cancel", contextID, nil)
}

// FlushAudio finishes the context, so that the TTS model speaks the text it
// still buffers, implementing tts.AudioFlusher. With no context named it
// finishes the active one.
func (s *synthesizer) FlushAudio(ctx context.Context, contextID string) {
	if contextID == "" {
		contextID = s.svc.ActiveAudioContextID()
	}
	s.mu.Lock()
	opened := s.opened[contextID]
	s.mu.Unlock()
	if opened {
		s.send(ctx, keyText, contextID, map[string]any{"finish": true})
	}
}

// ReceiveMessages routes each message to its context until the connection
// ends, implementing tts.WebsocketHandler.
func (s *synthesizer) ReceiveMessages(ctx context.Context) error {
	conn := s.ws.Websocket()
	if conn == nil {
		return errNotConnected
	}
	for {
		typ, data, err := conn.Read(ctx)
		if err != nil {
			return err
		}
		if typ == websocket.MessageBinary {
			s.handleAudio(data)
			continue
		}
		if err := s.handleEvent(ctx, data); err != nil {
			return err
		}
	}
}

// handleAudio appends a chunk of audio to its context. A chunk is the 2-byte
// little-endian length of the context ID, the context ID, then the audio.
// Audio for a context whose audio context has ended, by an interruption or
// after the stop-frame timeout, is dropped, so that it is not recreated.
func (s *synthesizer) handleAudio(data []byte) {
	if len(data) < 2 || s.host == nil {
		return
	}
	audioStart := 2 + int(binary.LittleEndian.Uint16(data[:2]))
	if audioStart > len(data) {
		return
	}
	contextID := string(data[2:audioStart])
	if !s.host.AudioContextAvailable(contextID) {
		return
	}
	f := frames.NewTTSAudioRawFrame(data[audioStart:], s.Rate(), 1)
	f.ContextID = contextID
	s.host.AppendToAudioContext(contextID, f)
}

// serverEvent is one JSON message Plivo sends.
type serverEvent struct {
	Type       string    `json:"type"`
	ContextID  string    `json:"context_id"`
	Code       string    `json:"code"`
	Message    string    `json:"message"`
	APIID      string    `json:"api_id"`
	Chars      []string  `json:"chars"`
	StartMs    []float64 `json:"start_ms"`
	DurationMs []float64 `json:"duration_ms"`
}

// handleEvent handles one JSON message.
func (s *synthesizer) handleEvent(ctx context.Context, data []byte) error {
	var e serverEvent
	if err := json.Unmarshal(data, &e); err != nil {
		return fmt.Errorf("plivo tts: decode message: %w", err)
	}
	if e.Type == "warning" {
		slog.Warn(fmt.Sprintf("%s: Plivo warning %s: %s", s.svc.Name(), e.Code, e.Message))
		return nil
	}
	// An interrupted context, or one that went quiet, has no audio context
	// left. Its late events are skipped, so that its error is not reported. An
	// error with no context is the connection's own, such as an account with no
	// credit: it is reported.
	if e.ContextID != "" && (s.host == nil || !s.host.AudioContextAvailable(e.ContextID)) {
		return nil
	}
	switch e.Type {
	case "timestamps":
		if words := wordTimes(e); len(words) > 0 {
			s.host.AddWordTimestamps(e.ContextID, words, tts.WordTimingOptions{})
		}
	case "done":
		s.host.RemoveAudioContext(e.ContextID)
	case "error":
		s.svc.StopAllMetrics(ctx)
		s.svc.PushError(ctx, fmt.Sprintf("Plivo error %s: %s (API ID %s)", e.Code, e.Message, e.APIID), nil)
	}
	return nil
}

// wordTimes joins a timestamps event's timed characters into words: a word
// runs from the start of its first character to the end of its last.
func wordTimes(e serverEvent) []align.WordTiming {
	chars := []rune(strings.Join(e.Chars, ""))
	var words []align.WordTiming
	for i := 0; i < len(chars); {
		if pytext.IsSpace(chars[i]) {
			i++
			continue
		}
		start := i
		for i < len(chars) && !pytext.IsSpace(chars[i]) {
			i++
		}
		last := i - 1
		if last >= len(e.StartMs) || last >= len(e.DurationMs) {
			break
		}
		words = append(words, align.WordTiming{
			Word:   string(chars[start:i]),
			Offset: e.StartMs[start] / 1000,
			End:    (e.StartMs[last] + e.DurationMs[last]) / 1000,
		})
	}
	return words
}

// RunTTS sends text to its context, and yields nothing: the audio arrives on
// the receive loop. A connection that has closed is opened again first,
// unless a refused handshake's Retry-After asks for no handshake yet.
//
// Text outside a turn is a context of its own, so its message finishes it. The
// text that opens a context carries the settings. In sentence mode the
// sentence is cut here, so a flush has it spoken now; a finish already does
// that. Text that cannot be sent is reported, rather than yielded: a reconnect
// during the send ends the text's audio context, which a yielded error goes
// through.
func (s *synthesizer) RunTTS(ctx context.Context, text, contextID string, _ func(f frames.Frame) error) error {
	s.mu.Lock()
	waiting := time.Now().Before(s.connectNotBefore)
	s.mu.Unlock()
	if !s.Connected() && !waiting {
		s.Connect(ctx)
	}

	finish := contextID != s.svc.TurnContextID()
	msg := map[string]any{keyType: keyText, keyContextID: contextID, keyText: text, "finish": finish}
	s.mu.Lock()
	opened := s.opened[contextID]
	s.mu.Unlock()
	if !opened {
		maps.Copy(msg, requestFields(s.live, s.Rate(), true))
	}

	err := s.write(ctx, msg)
	if err == nil {
		s.mu.Lock()
		s.opened[contextID] = true
		s.mu.Unlock()
		if !finish && s.cfg.TextAggregation != frames.TextTypeToken {
			err = s.write(ctx, map[string]any{keyType: "flush", keyContextID: contextID})
		}
	}
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		s.svc.PushError(ctx, "Plivo connection unavailable: message not sent", err)
		return nil
	}
	tts.StartUsageMetrics(ctx, text)
	return nil
}

// RunTTSTimed sends the text like RunTTS, implementing tts.WordTimestamps. The
// timings arrive on the receive loop with the audio, so neither callback is
// used here; implementing the interface is what puts the base on the
// word-aligned path.
func (s *synthesizer) RunTTSTimed(
	ctx context.Context,
	text, contextID string,
	yield func(f frames.Frame) error,
	_ func(words []align.WordTiming, opts tts.WordTimingOptions) error,
) error {
	return s.RunTTS(ctx, text, contextID, yield)
}

// AwaitsIO reports that everything the synthesizer waits on is its websocket
// connection, which lets go of the session's loop, implementing tts.IOAwaiter.
func (s *synthesizer) AwaitsIO() bool { return true }

// Compile-time checks that the synthesizer answers to everything the base asks
// of a provider whose audio arrives on a receive loop of its own.
var (
	_ tts.ContextSynthesizer      = (*synthesizer)(nil)
	_ tts.WordTimestamps          = (*synthesizer)(nil)
	_ tts.AudioFlusher            = (*synthesizer)(nil)
	_ tts.AudioContextInterrupter = (*synthesizer)(nil)
	_ tts.Starter                 = (*synthesizer)(nil)
	_ tts.Describer               = (*synthesizer)(nil)
	_ tts.TrailingSpaceRequirer   = (*synthesizer)(nil)
	_ tts.SettingsHolder          = (*synthesizer)(nil)
	_ tts.SettingsUpdater         = (*synthesizer)(nil)
	_ tts.LanguageNamer           = (*synthesizer)(nil)
	_ tts.PronunciationFormatter  = (*synthesizer)(nil)
	_ tts.IOAwaiter               = (*synthesizer)(nil)
)
