package elevenlabs

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/tts"
	"github.com/gojargo/jargo/service/wsservice"
	"github.com/gojargo/jargo/text/align"
)

// realtimeTTSPath is the multi-stream-input endpoint. Multi-stream is what
// carries a context id on every message, which is how audio is attributed to the
// synthesis that asked for it.
const realtimeTTSPath = "/v1/text-to-speech/%s/multi-stream-input"

// defaultRealtimeTTSHost is the ElevenLabs WebSocket host.
const defaultRealtimeTTSHost = "wss://api.elevenlabs.io"

// keepaliveInterval is how often an idle connection is sent empty text. The
// server drops a stream that has gone quiet, and between turns nothing is sent
// for as long as the user talks.
const keepaliveInterval = 10 * time.Second

// Message keys on the multi-stream-input protocol.
const (
	keyText         = "text"
	keyContextID    = "context_id"
	keyCloseContext = "close_context"
	keyCloseSocket  = "close_socket"
	keyFlush        = "flush"
)

// errRealtimeTTS wraps an error reading or writing the stream.
//
//nolint:gochecknoglobals // sentinel error
var errRealtimeTTS = errors.New("elevenlabs realtime tts")

// errWebsocketUnavailable is returned for a sentence when there is still no
// connection after connecting again.
//
//nolint:gochecknoglobals // sentinel error
var errWebsocketUnavailable = errors.New("elevenlabs realtime tts: websocket unavailable")

// errNotConnected is returned when there is no connection to use.
//
//nolint:gochecknoglobals // sentinel error
var errNotConnected = errors.New("elevenlabs realtime tts: websocket not connected")

// RealtimeTTSConfig configures the streaming WebSocket TTS service.
type RealtimeTTSConfig struct {
	// APIKey is the ElevenLabs API key, sent as the xi-api-key header. Required.
	APIKey string `validate:"required"`
	// Host overrides the WebSocket host; empty uses the hosted API.
	Host string
	// VoiceID is the ElevenLabs voice; empty uses a default public voice.
	VoiceID string
	// Model is the ElevenLabs model; empty uses the low-latency flash model.
	Model string
	// SampleRate is the PCM rate requested and emitted downstream; 0 uses the
	// pipeline's output rate. Must be a rate ElevenLabs supports.
	SampleRate int
	// Language for multilingual models; the zero value leaves it unset.
	Language language.Language
	// VoiceSettings overrides the voice's default settings when non-nil.
	VoiceSettings *VoiceSettings
	// AutoMode lets ElevenLabs decide when it has enough text to start
	// generating, rather than waiting to be told. Nil derives it from
	// TextAggregationMode: on for sentences, off for tokens.
	AutoMode *bool
	// ApplyTextNormalization controls spoken-form normalization ("auto", "on",
	// "off"); empty leaves it unset.
	ApplyTextNormalization string
	// EnableLogging toggles server-side logging; nil leaves it unset.
	EnableLogging *bool
	// EnableSSMLParsing has ElevenLabs parse SSML tags in the text, which is
	// what lets it read <phoneme> tags; nil leaves it unset.
	EnableSSMLParsing *bool
	// PronunciationDictionaryLocators applies the given dictionaries.
	PronunciationDictionaryLocators []PronunciationDictionaryLocator
	// WordTimestamps reports per-word timing alongside the audio, which lets the
	// assistant context record what was actually spoken before an interruption.
	// ElevenLabs times every character, so the words are assembled from those.
	WordTimestamps bool
	// PauseFrameProcessing holds incoming frames after a turn until its audio
	// has played. By default contexts synthesize concurrently on the one
	// connection (two speak frames pushed at once, or back-to-back turns) and
	// still play in order.
	PauseFrameProcessing bool
	// TextAggregationMode is how incoming text is aggregated before synthesis.
	// tts.TextAggregationModeSentence, the default, waits for the end of a
	// sentence, which adds about 200 to 300 ms per sentence.
	// tts.TextAggregationModeToken streams tokens directly; it needs AutoMode
	// off, which is its default, and slows ElevenLabs down.
	TextAggregationMode tts.TextAggregationMode
	// Websocket configures the connection: whether and how it reconnects, and
	// how long it waits on a peer that has stopped answering.
	Websocket wsservice.Options
}

// Validate reports whether the configuration is usable.
func (c RealtimeTTSConfig) Validate() error { return validate.Struct(c) }

func (c RealtimeTTSConfig) withDefaults() RealtimeTTSConfig {
	if c.Host == "" {
		c.Host = defaultRealtimeTTSHost
	}
	if c.VoiceID == "" {
		c.VoiceID = defaultVoiceID
	}
	if c.Model == "" {
		c.Model = defaultModel
	}
	if c.AutoMode == nil {
		// Auto mode reduces latency by disabling server-side chunk scheduling
		// and buffering: it is designed for inputs that are already complete
		// sentences or phrases. Streaming tokens, the server-side scheduler has
		// to accumulate enough text for natural-sounding synthesis, and auto
		// mode would hurt quality there. Unset, it follows the aggregation mode.
		c.AutoMode = new(c.TextAggregationMode != tts.TextAggregationModeToken)
	}
	return c
}

// RealtimeTTSService is the ElevenLabs text-to-speech service NewRealtimeTTS builds.
type RealtimeTTSService struct {
	*tts.Base
}

// NewRealtimeTTS builds an ElevenLabs TTS service over the streaming WebSocket
// API. Unlike NewTTS, which issues one HTTP request per sentence, this holds a
// single connection open for the call and one synthesis context open for each
// turn, so neither a sentence nor a turn pays for setup before its audio starts.
//
// The connection is opened when the pipeline starts. When it drops it is
// restored with backoff, and when that keeps failing the service reports a
// permanent error and becomes unusable. See tts.Websocket.
func NewRealtimeTTS(cfg RealtimeTTSConfig) *RealtimeTTSService {
	s := &RealtimeTTSService{}
	s.Base = buildRealtimeTTS(cfg, tts.WithSelf(s))
	return s
}

// buildRealtimeTTS builds the service NewRealtimeTTS returns, registering the
// service opts names as the processor the pipeline runs.
func buildRealtimeTTS(cfg RealtimeTTSConfig, opts ...tts.Option) *tts.Base {
	b, _ := newRealtimeTTS(cfg, opts...)
	return b
}

// newRealtimeTTS builds the service and returns its synthesizer alongside it.
func newRealtimeTTS(cfg RealtimeTTSConfig, opts ...tts.Option) (*tts.Base, *realtimeSynthesizer) {
	s := newRealtimeSynthesizer(cfg)
	// The multi-stream endpoint serves no Eleven v3 or v4 model: the connection
	// is rejected with a 400 at the handshake, which surfaces as an opaque error
	// that leaves the service unusable. Say so up front, with a pointer to the
	// services that do serve them.
	if model := s.cfg.Model; strings.HasPrefix(model, "eleven_v3") || strings.HasPrefix(model, "eleven_v4") {
		slog.Warn("elevenlabs: this is an Eleven v3/v4 model, which the text-to-speech WebSocket "+
			"endpoint does not serve; use NewDialogueTTS (real-time) or NewTTS for HTTP streaming",
			"model", model)
	}
	var b *tts.Base
	opts = append([]tts.Option{tts.WithTextAggregationMode(s.cfg.TextAggregationMode)}, opts...)
	if s.cfg.WordTimestamps {
		// Only the timestamp-aware type implements tts.WordTimestamps, so the
		// base takes the word-aligned path solely when timings were requested.
		b = tts.New("ElevenLabsRealtimeTTS", &timedRealtimeSynthesizer{realtimeSynthesizer: s}, opts...)
	} else {
		b = tts.New("ElevenLabsRealtimeTTS", s, opts...)
	}
	b.SetPauseFrameProcessing(tts.PauseOptions{Enabled: s.cfg.PauseFrameProcessing})
	s.svc = b
	s.ws = tts.NewWebsocket(b, s, s.cfg.Websocket)
	return b, s
}

// newRealtimeSynthesizer builds the synthesizer, with its settings taken from
// cfg.
func newRealtimeSynthesizer(cfg RealtimeTTSConfig) *realtimeSynthesizer {
	s := &realtimeSynthesizer{cfg: cfg.withDefaults()}
	s.wsTTS = &wsTTS{
		proto: s, name: "elevenlabs realtime tts", apiKey: s.cfg.APIKey,
		OutputRate: tts.NewOutputRate(s.cfg.SampleRate), wordTimestamps: s.cfg.WordTimestamps,
	}
	s.live = newRealtimeTTSSettings(s.cfg)
	s.refreshConnectionSettings()
	return s
}

// realtimeService is the part of the TTS service the synthesizer asks about
// the audio contexts, and reports through. tts.Base implements it.
type realtimeService interface {
	ActiveAudioContextID() string
	AudioContextIDs() []string
	StopAllMetrics(ctx context.Context)
	WarnUnhandledUpdatedSettings(ctx context.Context, unhandled []string)
}

// realtimeSynthesizer speaks the text-to-speech multi-stream-input protocol over
// one connection held open for the call, with one synthesis context per turn.
type realtimeSynthesizer struct {
	*wsTTS
	cfg RealtimeTTSConfig

	// live is the settings store, which the base updates on the frame
	// goroutine. It is read only there; what the connection needs of it is
	// copied into the base under mu, since a redial reads those from the
	// receive loop.
	live *RealtimeTTSSettings

	// The maps below are guarded by the base's mu.
	//
	// contextInitSent holds the contexts whose opening message has gone out on
	// this connection, which are the only ones a keepalive may name.
	contextInitSent map[string]bool
	// alignmentStarted holds the contexts that have been given an alignment
	// yet, which is what makes the next one utterance-leading or not.
	alignmentStarted map[string]bool
}

// timedRealtimeSynthesizer adds word-timestamp streaming on top of
// realtimeSynthesizer. It implements tts.WordTimestamps.
type timedRealtimeSynthesizer struct {
	*realtimeSynthesizer
}

// Metadata reports the ElevenLabs model and voice synthesis is billed against.
func (s *realtimeSynthesizer) Metadata() tts.Metadata {
	return tts.Metadata{Model: s.cfg.Model, VoiceID: s.cfg.VoiceID}
}

// model is the model the settings name.
func (s *realtimeSynthesizer) model() string { return s.live.Model.Or(s.cfg.Model) }

// language is the language the settings name.
func (s *realtimeSynthesizer) language() string { return s.live.Language.Or("") }

// wordTimestampsIncludeInterFrameSpaces reports whether the language is written
// without spaces between words. Chinese (Cantonese included) and Japanese are,
// so the tokens this provider times already read as continuous text and a
// consumer joining them must add no spacing of its own.
func wordTimestampsIncludeInterFrameSpaces(lang string) bool {
	base, _, _ := strings.Cut(lang, "-")
	switch strings.ToLower(base) {
	case "zh", langYue, "ja":
		return true
	default:
		return false
	}
}

// endpoint builds the multi-stream-input URL. The voice, model and output format
// are fixed for the connection; only the text varies per message.
func (s *realtimeSynthesizer) endpoint() string {
	q := url.Values{}
	q.Set("model_id", s.model())
	q.Set("output_format", outputFormat(s.Rate()))
	if s.cfg.AutoMode != nil {
		q.Set("auto_mode", strconv.FormatBool(*s.cfg.AutoMode))
	}
	if s.cfg.EnableSSMLParsing != nil {
		q.Set("enable_ssml_parsing", strconv.FormatBool(*s.cfg.EnableSSMLParsing))
	}
	if s.cfg.EnableLogging != nil {
		q.Set("enable_logging", strconv.FormatBool(*s.cfg.EnableLogging))
	}
	if normalization, ok := s.live.ApplyTextNormalization.Value(); ok && normalization != "" {
		q.Set("apply_text_normalization", normalization)
	}
	if code := elevenlabsLanguageCode(s.model(), s.live.Language.Or("")); code != "" {
		q.Set("language_code", code)
	}
	path := fmt.Sprintf(realtimeTTSPath, s.live.Voice.Or(s.cfg.VoiceID))
	return s.cfg.Host + path + "?" + q.Encode()
}

// onConnected has nothing to set up on a new connection.
func (s *realtimeSynthesizer) onConnected(context.Context) {}

// clearConnectionState drops what the service knew of the contexts on a
// connection that has closed.
func (s *realtimeSynthesizer) clearConnectionState() {
	s.mu.Lock()
	defer s.mu.Unlock()
	clear(s.contextInitSent)
}

// handleMessage handles one server message.
//
// A message for a context that is no longer open is dropped: an interruption
// abandons a turn mid-flight, and audio the server had already generated for it
// arrives afterwards. Attributing by context id keeps that audio out of the next
// turn, which is what the ids are for.
func (s *realtimeSynthesizer) handleMessage(data []byte) error {
	var msg realtimeTTSMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return fmt.Errorf("%w: decode message: %w", errRealtimeTTS, err)
	}
	if msg.Error != "" {
		slog.Warn("elevenlabs realtime tts error", "context", msg.ContextID, "error", msg.Error)
	}
	id := msg.ContextID

	// The final message is handled first, whatever else it carries. An
	// interrupted context is no longer open, and there is nothing to do for it.
	if msg.IsFinal {
		if s.host != nil && s.host.AudioContextAvailable(id) {
			s.finishContext(id)
		}
		return nil
	}

	if msg.Audio != "" {
		pcm, err := base64.StdEncoding.DecodeString(msg.Audio)
		if err != nil {
			return fmt.Errorf("%w: decode audio: %w", errRealtimeTTS, err)
		}
		if s.host != nil {
			f := frames.NewTTSAudioRawFrame(pcm, s.Rate(), 1)
			f.ContextID = id
			s.host.AppendToAudioContext(id, f)
		}
	}

	// The alignment of an interrupted context keeps arriving after its clock was
	// dropped; handling it would start a clock nothing removes.
	if s.host == nil || !s.host.AudioContextAvailable(id) || !s.cfg.WordTimestamps {
		return nil
	}
	alignment := selectRealtimeAlignment(&msg, len(s.cfg.PronunciationDictionaryLocators) > 0)
	if alignment == nil {
		return nil
	}
	s.mu.Lock()
	started := s.alignmentStarted[id]
	if s.alignmentStarted == nil {
		s.alignmentStarted = map[string]bool{}
	}
	s.alignmentStarted[id] = true
	s.mu.Unlock()
	s.addWordTimestamps(id, s.wordTimesFromAlignment(id, alignment.stripLeadingSpaces(!started), false))
	return nil
}

// resetAlignmentState drops everything the service tracks for a context.
func (s *realtimeSynthesizer) resetAlignmentState(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.wordClocks, id)
	delete(s.alignmentStarted, id)
	delete(s.contextInitSent, id)
}

// sendKeepalive sends empty text.
//
// It names the active context only once that context's opening message, which
// carries the voice settings, has gone out. Otherwise the keepalive would be
// the context's first message, with no voice settings, and ElevenLabs would
// reject the opening message that follows. A keepalive naming no context keeps
// the connection open just as well until then.
func (s *realtimeSynthesizer) sendKeepalive(ctx context.Context) error {
	msg := map[string]any{keyText: ""}
	if id := s.svc.ActiveAudioContextID(); id != "" {
		s.mu.Lock()
		sent := s.contextInitSent[id]
		s.mu.Unlock()
		if sent {
			msg[keyContextID] = id
		}
	}
	return s.send(ctx, msg)
}

// contextOpened reports whether the context's opening message has gone out on
// this connection.
func (s *realtimeSynthesizer) contextOpened(contextID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.contextInitSent[contextID]
}

// sendText sends text on the context.
func (s *realtimeSynthesizer) sendText(ctx context.Context, text, contextID string) error {
	if contextID == "" {
		return nil
	}
	return s.send(ctx, map[string]any{keyText: text, keyContextID: contextID})
}

// sendContextInit opens a context. The opening message carries the voice
// settings and the pronunciation dictionaries, and a single space rather than
// the first sentence: it initializes the context without committing text.
func (s *realtimeSynthesizer) sendContextInit(ctx context.Context, contextID string) error {
	// Recorded before the send, so the keepalive may name the context from now
	// on.
	s.mu.Lock()
	if s.contextInitSent == nil {
		s.contextInitSent = map[string]bool{}
	}
	s.contextInitSent[contextID] = true
	s.mu.Unlock()
	msg := map[string]any{keyText: " ", keyContextID: contextID}
	if v := s.live.voiceSettings(); v != nil {
		msg["voice_settings"] = v
	}
	if len(s.cfg.PronunciationDictionaryLocators) > 0 {
		msg["pronunciation_dictionary_locators"] = s.cfg.PronunciationDictionaryLocators
	}
	return s.send(ctx, msg)
}

// FlushAudio tells the server to generate whatever text it is still holding for
// the context, or for the active one when none is named, implementing
// tts.AudioFlusher.
func (s *realtimeSynthesizer) FlushAudio(ctx context.Context, contextID string) {
	if contextID == "" {
		contextID = s.svc.ActiveAudioContextID()
	}
	if contextID == "" || !s.Connected() {
		return
	}
	_ = s.send(ctx, map[string]any{keyContextID: contextID, keyFlush: true})
}

// closeContext closes a server-side context to free it. ElevenLabs leaves
// closing contexts to the client, both on an interruption and once a turn is
// done.
func (s *realtimeSynthesizer) closeContext(ctx context.Context, contextID string) {
	if contextID == "" {
		return
	}
	c := s.ws.Websocket()
	if c == nil {
		return
	}
	err := s.writeTo(ctx, c, map[string]any{keyContextID: contextID, keyCloseContext: true})
	if err != nil && s.host != nil {
		s.host.PushError(ctx, "Unknown error occurred", err)
	}
}

// charAlignment times each character of a message's audio, relative to the start
// of that audio rather than of the context.
type charAlignment struct {
	Chars            []string  `json:"chars"`
	CharStartTimesMs []float64 `json:"charStartTimesMs"` //nolint:tagliatelle // ElevenLabs wire keys are camelCase
	CharDurationsMs  []float64 `json:"charDurationsMs"`  //nolint:tagliatelle // ElevenLabs wire keys are camelCase
}

// stripLeadingSpaces drops the spaces this alignment opens with, but only when
// it is the first of an utterance. It is the WebSocket schema's counterpart to
// the same trim on the HTTP one, which names its three parallel arrays
// differently.
func (a *charAlignment) stripLeadingSpaces(shouldStrip bool) *charAlignment {
	if !shouldStrip || len(a.Chars) == 0 || a.Chars[0] != " " {
		return a
	}
	n := 0
	for n < len(a.Chars) && a.Chars[n] == " " {
		n++
	}
	return &charAlignment{
		Chars:            a.Chars[n:],
		CharStartTimesMs: cutFrom(a.CharStartTimesMs, n),
		CharDurationsMs:  cutFrom(a.CharDurationsMs, n),
	}
}

// selectRealtimeAlignment picks which of a message's two alignments to time the
// words with, the WebSocket schema's counterpart to selectAlignment. The
// normalized one is preferred only with a pronunciation dictionary, and either
// falls back to the other when it is missing.
func selectRealtimeAlignment(m *realtimeTTSMessage, preferNormalized bool) *charAlignment {
	if preferNormalized {
		if m.NormalizedAlignment != nil {
			return m.NormalizedAlignment
		}
		return m.Alignment
	}
	if m.Alignment != nil {
		return m.Alignment
	}
	return m.NormalizedAlignment
}

// realtimeTTSMessage is one server message. Audio arrives base64-encoded, and
// alignment times every character rather than every word.
//
//nolint:tagliatelle // ElevenLabs wire keys are camelCase
type realtimeTTSMessage struct {
	ContextID           string         `json:"contextId"`
	Audio               string         `json:"audio"`
	IsFinal             bool           `json:"isFinal"`
	Alignment           *charAlignment `json:"alignment"`
	NormalizedAlignment *charAlignment `json:"normalizedAlignment"`
	Error               string         `json:"error"`
}

var (
	_ tts.Synthesizer             = (*realtimeSynthesizer)(nil)
	_ tts.ContextSynthesizer      = (*realtimeSynthesizer)(nil)
	_ tts.WebsocketService        = (*realtimeSynthesizer)(nil)
	_ tts.KeepaliveHandler        = (*realtimeSynthesizer)(nil)
	_ tts.Starter                 = (*realtimeSynthesizer)(nil)
	_ tts.AudioFlusher            = (*realtimeSynthesizer)(nil)
	_ tts.TurnContextCompleter    = (*realtimeSynthesizer)(nil)
	_ tts.AudioContextInterrupter = (*realtimeSynthesizer)(nil)
	_ tts.AudioContextCompleter   = (*realtimeSynthesizer)(nil)
	_ tts.WordTimestamps          = (*timedRealtimeSynthesizer)(nil)
	_ tts.ContextSynthesizer      = (*timedRealtimeSynthesizer)(nil)
)

// RunTTSTimed sends the sentence like RunTTS, implementing tts.WordTimestamps.
// The timings arrive on the receive loop with the audio, so neither callback is
// used here.
func (s *timedRealtimeSynthesizer) RunTTSTimed(
	ctx context.Context,
	text, contextID string,
	yield func(f frames.Frame) error,
	_ func(words []align.WordTiming, opts tts.WordTimingOptions) error,
) error {
	return s.RunTTS(ctx, text, contextID, yield)
}
