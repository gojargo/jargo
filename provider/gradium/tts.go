package gradium

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"sync"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/service"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/tts"
	"github.com/gojargo/jargo/service/wsservice"
	"github.com/gojargo/jargo/service/wsutil"
	"github.com/gojargo/jargo/text/align"
)

// errTTSNotConnected is returned by a send that found no connection to send
// on, the dial having failed and been reported.
//
//nolint:gochecknoglobals // sentinel error
var errTTSNotConnected = errors.New("gradium tts: websocket not connected")

const (
	defaultTTSURL = "wss://api.gradium.ai/api/speech/tts"
	// defaultVoiceID is Gradium's default voice.
	defaultVoiceID = "_6Aslh2DxfmnRLmP"
	// defaultTTSModel is the model a request asks for.
	defaultTTSModel = "default"
	// ttsSampleRate is the fixed PCM rate of Gradium's TTS output.
	ttsSampleRate = 48000
	// ttsAPISource names the integration to Gradium.
	ttsAPISource = "jargo"
)

// The Gradium TTS message types this service sends and reads, beyond the ones
// it shares with the STT service.
const (
	msgSetup = "setup"
	msgReady = "ready"
)

// TTSConfig configures the Gradium TTS service.
type TTSConfig struct {
	// APIKey is the Gradium API key, sent as the x-api-key header. Required.
	APIKey string `validate:"required"`
	// URL overrides the TTS WebSocket endpoint; empty uses the hosted endpoint.
	URL string
	// VoiceID is the voice identifier; empty uses a default voice.
	VoiceID string
	// Model is the model a request asks for; empty uses "default".
	Model string
	// Temp is the sampling temperature. Lower is more deterministic, 0.0 fully
	// so. Nil leaves it to the server, whose default is 0.7.
	Temp *float64
	// PaddingBonus is how much the voice pauses, from -5 to 5: negative pauses
	// less, positive more. Nil leaves it to the server, whose default is 0.0.
	PaddingBonus *float64
	// RewriteRules is the text rewriting applied before synthesis: a language
	// ("en", "fr", "fr-be", "fr-ch", "de", "es", "pt") enables all of its
	// rules, "none" disables rewriting. Empty leaves it to the server, whose
	// default is the voice's language.
	RewriteRules string
	// JSONConfig is model settings that have no setting of their own, as the
	// JSON text of an object, sent with every request. Settings take
	// precedence over the same keys here. Empty sends none.
	JSONConfig string
	// LogLevel opts in to the server's log messages, such as a warning about an
	// unknown or deprecated JSONConfig key: the lowest level to receive. They
	// are logged at their own level. Empty asks for none, the default.
	LogLevel LogLevel `validate:"omitempty,oneof=debug info warning error"`
	// Websocket configures the connection: whether and how it reconnects, and
	// how long it waits on a peer that has stopped answering.
	Websocket wsservice.Options
}

// Validate reports whether the configuration is usable.
func (c TTSConfig) Validate() error {
	if err := validate.Struct(c); err != nil {
		return err
	}
	_, err := parseJSONConfig(c.JSONConfig)
	return err
}

// TTSSettings is the part of the synthesis configuration that can change while
// the pipeline runs. The model settings are sent with each request, so a
// change applies from the next one; a new voice reconnects, so every context
// opened after it is set up with it. The language is not sent to Gradium, so a
// change to it is stored and warned about.
type TTSSettings struct {
	settings.TTS

	// Temp is the sampling temperature, from 0.0, fully deterministic. With no
	// value the server's default, 0.7, applies.
	Temp settings.Opt[float64] `settings:"temp"`
	// PaddingBonus is how much the voice pauses, from -5 to 5: negative pauses
	// less, positive more. With no value the server's default, 0.0, applies.
	PaddingBonus settings.Opt[float64] `settings:"padding_bonus"`
	// RewriteRules is the text rewriting applied before synthesis: a language
	// enables all of its rules, "none" disables rewriting. With no value the
	// server's default, the voice's language, applies.
	RewriteRules settings.Opt[string] `settings:"rewrite_rules"`
}

// newTTSSettings is the starting state, taken from what the service was built
// with.
func newTTSSettings(cfg TTSConfig) *TTSSettings {
	s := &TTSSettings{}
	s.Model = settings.Set(cfg.Model)
	s.Voice = settings.Set(cfg.VoiceID)
	s.Temp = optional(cfg.Temp)
	s.PaddingBonus = optional(cfg.PaddingBonus)
	s.RewriteRules = optionalString(cfg.RewriteRules)
	return s
}

// singleSetupFields is the settings the single-speaker service sends in the
// setup message of each request, so a change to them is acted on.
func singleSetupFields() []string {
	return []string{"model", "voice", keyTemp, keyPaddingBonus, keyRewriteRules}
}

// The names of the model settings sent in json_config.
const (
	keyTemp         = "temp"
	keyPaddingBonus = "padding_bonus"
	keyRewriteRules = "rewrite_rules"
	keyTurnGap      = "turn_gap"
)

// TTSService is the Gradium text-to-speech service NewTTS builds.
type TTSService struct {
	*tts.Base
}

// NewTTS builds a Gradium TTS service. It holds one connection open for the
// call, restoring it with backoff if it fails, and speaks each turn on a
// request of its own on that connection.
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

// newTTS builds the service and the synthesizer behind it.
func newTTS(cfg TTSConfig, opts ...tts.Option) (*tts.Base, *ttsSynthesizer) {
	if cfg.URL == "" {
		cfg.URL = defaultTTSURL
	}
	if cfg.VoiceID == "" {
		cfg.VoiceID = defaultVoiceID
	}
	if cfg.Model == "" {
		cfg.Model = defaultTTSModel
	}
	s := &ttsSynthesizer{cfg: cfg, live: newTTSSettings(cfg)}
	s.ttsConn = newTTSConn(connConfig{
		apiKey: cfg.APIKey, url: cfg.URL, jsonConfig: cfg.JSONConfig, logLevel: cfg.LogLevel, websocket: cfg.Websocket,
	}, s)
	b := s.build("GradiumTTS", s, opts)
	return b, s
}

// ttsSynthesizer is the single-speaker synthesizer: one voice, over the
// connection the Gradium TTS services share.
type ttsSynthesizer struct {
	*ttsConn

	cfg TTSConfig
	// live is what a caller may change while the pipeline runs. It is seeded
	// from cfg, and is what every request is set up with.
	live *TTSSettings
}

// ttsVariant is what tells the Gradium TTS services apart, over the connection
// they share: how a request is set up, how text is sent to it, and how a
// spoken word is reported.
type ttsVariant interface {
	// setupMessage is the setup message that opens a request.
	setupMessage(contextID string) map[string]any
	// textMessages is the text messages that send a piece of text to a request.
	textMessages(text, contextID string, req *ttsRequest) []map[string]any
	// reportWord reports a word the server says was spoken.
	reportWord(ctx context.Context, m ttsMessage, contextID string)
}

// ttsRequest is the state of an open Gradium request.
type ttsRequest struct {
	// voices is how many voices the request was opened with.
	voices int
	// sentSpeaker is the speaker of the last text message sent, for a
	// multi-speaker request; -1 before the first.
	sentSpeaker int
	// expected is the tokens of the text sent and not yet heard, for a
	// multi-speaker request.
	expected []*speakerToken
}

// connConfig is the configuration the Gradium TTS services share.
type connConfig struct {
	apiKey     string
	url        string
	jsonConfig string
	logLevel   LogLevel
	websocket  wsservice.Options
}

// ttsConn speaks over one Gradium WebSocket held open for the call, for the
// Gradium TTS services.
//
// Every audio context is a request of its own, multiplexed on the connection:
// it opens with a setup message carrying the context id as client_req_id,
// which the server echoes on everything it sends back for that request, and
// ends with end_of_stream. Audio still coming for a turn the user cut off is
// dropped once its context is gone. The variant builds the setup and text
// messages.
type ttsConn struct {
	cfg     connConfig
	variant ttsVariant
	// jsonConfig is the model settings cfg.jsonConfig holds, sent with every
	// request.
	jsonConfig map[string]any

	// base is the service this synthesizes for, and host the audio contexts
	// its audio is appended to.
	base *tts.Base
	host tts.AudioContextHost
	// ws is the connection lifecycle: it runs the receive loop, restores a lost
	// connection with backoff, and reports what fails.
	ws *tts.Websocket

	// mu guards the requests open on the connection. It is never held across a
	// call into the host: appending blocks while the audio plays out.
	mu sync.Mutex
	// requests are the requests open on this connection, by context id.
	requests map[string]*ttsRequest
}

// newTTSConn builds the connection a variant speaks over.
func newTTSConn(cfg connConfig, variant ttsVariant) *ttsConn {
	if cfg.url == "" {
		cfg.url = defaultTTSURL
	}
	jsonConfig, _ := parseJSONConfig(cfg.jsonConfig)
	return &ttsConn{cfg: cfg, variant: variant, jsonConfig: jsonConfig, requests: map[string]*ttsRequest{}}
}

// gradiumSynthesizer is a Gradium TTS synthesizer, which embeds the connection
// and so runs it.
type gradiumSynthesizer interface {
	tts.Synthesizer
	tts.WebsocketService
}

// build builds the service around syn, which embeds this connection.
func (s *ttsConn) build(name string, syn gradiumSynthesizer, opts []tts.Option) *tts.Base {
	opts = append([]tts.Option{
		tts.WithPushStartFrame(true),
		tts.WithPushStopFrames(true),
		tts.WithPushTextFrames(false),
	}, opts...)
	b := tts.New(name, syn, opts...)
	s.base = b
	s.ws = tts.NewWebsocket(b, syn, s.cfg.websocket)
	// A reply waits until the one before it has all its audio.
	b.SetPauseFrameProcessing(tts.PauseOptions{Enabled: true})
	return b
}

// errJSONConfigNotObject is reported for a JSONConfig that is not a JSON
// object.
//
//nolint:gochecknoglobals // sentinel error
var errJSONConfigNotObject = errors.New("gradium tts: JSONConfig must be a JSON object")

// parseJSONConfig reads the model settings a JSONConfig holds, empty for none.
func parseJSONConfig(text string) (map[string]any, error) {
	if text == "" {
		return map[string]any{}, nil
	}
	var config map[string]any
	if err := json.Unmarshal([]byte(text), &config); err != nil || config == nil {
		return nil, errJSONConfigNotObject
	}
	return config, nil
}

// optional is a setting given v's value, or cleared for nil.
func optional[T any](v *T) settings.Opt[T] {
	if v == nil {
		return settings.Cleared[T]()
	}
	return settings.Set(*v)
}

// optionalString is a setting given s, or cleared for "".
func optionalString(s string) settings.Opt[string] {
	if s == "" {
		return settings.Cleared[string]()
	}
	return settings.Set(s)
}

// SetAudioContextHost records the host this provider appends its audio to,
// implementing tts.ContextSynthesizer.
func (s *ttsConn) SetAudioContextHost(h tts.AudioContextHost) { s.host = h }

// SampleRate reports Gradium's fixed 48 kHz PCM output rate.
func (s *ttsConn) SampleRate() int { return ttsSampleRate }

// Metadata reports the model and voice synthesis is billed against.
func (s *ttsSynthesizer) Metadata() tts.Metadata {
	return tts.Metadata{Model: s.live.Model.Or(defaultTTSModel), VoiceID: s.live.Voice.Or(s.cfg.VoiceID)}
}

// Settings is the configuration a caller may change while the pipeline runs,
// implementing tts.SettingsHolder.
func (s *ttsSynthesizer) Settings() any { return s.live }

// UpdateSettings acts on a change, implementing tts.SettingsUpdater. The model
// settings apply from the next request, and a new voice reconnects; any other
// change is stored and warned about, since Gradium is never sent it.
func (s *ttsSynthesizer) UpdateSettings(ctx context.Context, changed settings.Changed) error {
	s.warnUnhandled(ctx, changed, singleSetupFields())
	if changed.Has("voice") {
		s.Disconnect(ctx)
		s.Connect(ctx)
	}
	return nil
}

// warnUnhandled warns about the changed settings a request is not set up
// with.
func (s *ttsConn) warnUnhandled(ctx context.Context, changed settings.Changed, setupFields []string) {
	var unhandled []string
	for _, name := range changed.Names() {
		if !slices.Contains(setupFields, name) {
			unhandled = append(unhandled, name)
		}
	}
	if len(unhandled) > 0 {
		s.base.WarnUnhandledUpdatedSettings(ctx, unhandled)
	}
}

// Start connects when the pipeline starts, so the handshake is paid while the
// transport is still negotiating rather than in front of the first thing the
// bot says. It implements tts.Starter.
func (s *ttsConn) Start(ctx context.Context) {
	s.Connect(ctx)
}

// Connect readies a fresh connection, opens it, and starts the receive loop on
// it, implementing tts.WebsocketService. A receive loop left over from a
// connection the server closed is stopped first, so a new one starts on the
// new connection.
func (s *ttsConn) Connect(ctx context.Context) {
	s.ws.Connect()
	slog.Debug("connecting to gradium tts")
	if !s.Connected() {
		s.ws.CancelReceiveTask()
	}
	_ = s.ConnectWebsocket(ctx)
	if s.Connected() {
		s.ws.StartReceiveTask(ctx)
	}
}

// Disconnect ends the audio contexts of the connection, stops the receive loop
// and closes the connection, implementing tts.WebsocketService.
func (s *ttsConn) Disconnect(ctx context.Context) {
	s.ws.Disconnect()
	slog.Debug("disconnecting from gradium tts")
	s.ws.CancelReceiveTask()
	_ = s.DisconnectWebsocket(ctx)
}

// ConnectWebsocket opens the connection, implementing tts.WebsocketHandler. A
// failure is reported here and leaves no connection behind, which the receive
// loop reads as a failed attempt.
func (s *ttsConn) ConnectWebsocket(ctx context.Context) error {
	if s.Connected() {
		return nil
	}
	header := http.Header{}
	header.Set("x-api-key", s.cfg.apiKey)
	header.Set("x-api-source", ttsAPISource)
	conn, err := s.ws.Dial(ctx, s.cfg.url, header, wsutil.DefaultReadLimit)
	if err != nil {
		s.ws.SetWebsocket(nil)
		ef := frames.NewErrorFrame(fmt.Sprintf("Unknown error occurred: %v", err))
		ef.Err = err
		s.ws.ReportError(ctx, ef, false)
		return nil
	}
	s.ws.SetWebsocket(conn)
	s.mu.Lock()
	clear(s.requests)
	s.mu.Unlock()
	s.base.Events().Call(ctx, service.EventConnected, s.base.Self())
	return nil
}

// DisconnectWebsocket closes the connection and forgets the requests open on
// it, implementing tts.WebsocketHandler. What the service was timing is
// reported as far as it got first: the audio it was waiting for will not come
// on this connection.
func (s *ttsConn) DisconnectWebsocket(ctx context.Context) error {
	defer s.base.Events().Call(ctx, service.EventDisconnected, s.base.Self())
	defer s.ws.SetWebsocket(nil)
	s.base.StopAllMetrics(ctx)
	conn := s.ws.Websocket()
	s.mu.Lock()
	clear(s.requests)
	s.mu.Unlock()
	if conn == nil || conn.Closed() {
		return nil
	}
	if err := conn.Close(websocket.StatusNormalClosure, ""); err != nil {
		s.host.PushError(ctx, fmt.Sprintf("Unknown error occurred: %v", err), err)
	}
	return nil
}

// Connected reports whether there is a live connection, implementing
// tts.WebsocketHandler.
func (s *ttsConn) Connected() bool {
	conn := s.ws.Websocket()
	return conn != nil && !conn.Closed()
}

// send sends one JSON message on the connection, serialized against the other
// writers, failing with errTTSNotConnected when there is none.
func (s *ttsConn) send(ctx context.Context, msg map[string]any) error {
	conn := s.ws.Websocket()
	if conn == nil {
		return errTTSNotConnected
	}
	payload, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	return conn.Write(ctx, websocket.MessageText, payload)
}

// setupMessage builds the setup message that opens the request of one
// context: the output format, the connection kept open when the request ends,
// the model, and the model settings, those set taking precedence over
// JSONConfig. fields is the settings carried in json_config, by name.
func (s *ttsConn) setupMessage(contextID, model string, fields map[string]any) map[string]any {
	msg := map[string]any{
		msgType:           msgSetup,
		"output_format":   encPCM,
		"close_ws_on_eos": false,
		keyClientReqID:    contextID,
	}
	if model != "" {
		msg["model_name"] = model
	}
	jsonConfig := maps.Clone(s.jsonConfig)
	if jsonConfig == nil {
		jsonConfig = map[string]any{}
	}
	for name, value := range fields {
		if value != nil {
			jsonConfig[name] = value
		}
	}
	if len(jsonConfig) > 0 {
		msg["json_config"] = jsonConfig
	}
	if s.cfg.logLevel != "" {
		msg[keyLogLevel] = s.cfg.logLevel
	}
	return msg
}

// setupMessage implements ttsVariant: the request is set up with the voice.
func (s *ttsSynthesizer) setupMessage(contextID string) map[string]any {
	msg := s.ttsConn.setupMessage(contextID, s.live.Model.Or(""), map[string]any{
		keyTemp:         s.live.Temp.AsAny(),
		keyPaddingBonus: s.live.PaddingBonus.AsAny(),
		keyRewriteRules: s.live.RewriteRules.AsAny(),
	})
	msg["voice_id"] = s.live.Voice.Or(s.cfg.VoiceID)
	return msg
}

// textMessages implements ttsVariant: the text, in one message.
func (s *ttsSynthesizer) textMessages(text, contextID string, _ *ttsRequest) []map[string]any {
	return []map[string]any{textMessage(text, contextID)}
}

// reportWord implements ttsVariant: the word, with its start time.
func (s *ttsSynthesizer) reportWord(_ context.Context, m ttsMessage, contextID string) {
	s.reportSpokenWord(m, contextID)
}

// reportSpokenWord reports a word the server says was spoken, with its start
// time.
func (s *ttsConn) reportSpokenWord(m ttsMessage, contextID string) {
	s.host.AddWordTimestamps(contextID, []align.WordTiming{{Word: m.Text, Offset: m.StartS}}, tts.WordTimingOptions{})
}

// textMessage adds text to the request of one context.
func textMessage(text, contextID string) map[string]any {
	return map[string]any{msgText: text, msgType: msgText, keyClientReqID: contextID}
}

// ttsMessage is the subset of a Gradium TTS WebSocket message we read.
type ttsMessage struct {
	Type        string  `json:"type"`
	ClientReqID string  `json:"client_req_id"`
	Audio       string  `json:"audio"`
	Text        string  `json:"text"`
	StartS      float64 `json:"start_s"`
	// StreamID is the speaker who spoke a word, for a multi-speaker request.
	StreamID int    `json:"stream_id"`
	Message  string `json:"message"`
	// Level is the level of a server log message.
	Level string `json:"level"`
}

// ReceiveMessages reads and handles messages until the connection ends,
// implementing tts.WebsocketHandler. Each message is delivered to the context
// its request id names. A message that cannot be read ends the connection,
// which the receive loop restores.
func (s *ttsConn) ReceiveMessages(ctx context.Context) error {
	conn := s.ws.Websocket()
	if conn == nil || conn.Closed() {
		return errTTSNotConnected
	}
	for {
		// A read given up on, as the receive task is canceled, leaves the
		// connection open for the disconnect to close.
		_, data, err := conn.Read(ctx)
		if err == nil {
			err = s.handleMessage(ctx, data)
		}
		if err != nil {
			return err
		}
	}
}

// handleMessage acts on one message from Gradium.
func (s *ttsConn) handleMessage(ctx context.Context, data []byte) error {
	var m ttsMessage
	if err := json.Unmarshal(data, &m); err != nil {
		return fmt.Errorf("gradium tts: reading a message: %w", err)
	}
	contextID := m.ClientReqID
	available := contextID != "" && s.host.AudioContextAvailable(contextID)

	switch m.Type {
	case msgAudio:
		if !available {
			return nil
		}
		pcm, err := base64.StdEncoding.DecodeString(m.Audio)
		if err != nil {
			return fmt.Errorf("gradium tts: decoding audio: %w", err)
		}
		f := frames.NewTTSAudioRawFrame(pcm, s.SampleRate(), 1)
		f.ContextID = contextID
		s.host.AppendToAudioContext(contextID, f)
	case msgText:
		if available {
			s.variant.reportWord(ctx, m, contextID)
		}
	case msgReady:
	case msgEndStream:
		s.endRequest(ctx, contextID, available)
	case msgLog:
		logServerMessage(ctx, m.Level, m.Message)
	case msgError:
		// The server closes the request, and the socket, after an error.
		s.endRequest(ctx, contextID, available)
		reason := m.Message
		if reason == "" {
			reason = string(data)
		}
		s.host.PushError(ctx, "Error: "+reason, nil)
	}
	return nil
}

// endRequest ends the request of a context the server has closed: its audio
// context, when it is still there, and what the service was timing.
func (s *ttsConn) endRequest(ctx context.Context, contextID string, available bool) {
	if available {
		stopped := frames.NewTTSStoppedFrame()
		stopped.ContextID = contextID
		s.host.AppendToAudioContext(contextID, stopped)
		s.host.RemoveAudioContext(contextID)
	}
	if contextID != "" {
		s.mu.Lock()
		delete(s.requests, contextID)
		s.mu.Unlock()
	}
	s.base.StopAllMetrics(ctx)
}

// RunTTS sends the text on the request of its context and returns: the audio
// arrives on the receive loop, which appends it to the context it names. The
// request is set up before its first text.
//
// A sentence that finds the connection closed opens a new one. A send that
// fails stops the sentence's speech and has the connection dropped and dialed
// again.
func (s *ttsConn) RunTTS(ctx context.Context, text, contextID string, yield func(f frames.Frame) error) error {
	if !s.Connected() {
		s.Connect(ctx)
	}
	err := s.sendText(ctx, text, contextID)
	if err == nil {
		tts.StartUsageMetrics(ctx, text)
		return nil
	}
	if ctx.Err() != nil {
		// Interrupted, which says nothing about the connection.
		return err
	}
	if yield != nil {
		stopped := frames.NewTTSStoppedFrame()
		stopped.ContextID = contextID
		_ = yield(stopped)
	}
	s.Disconnect(ctx)
	s.Connect(ctx)
	return fmt.Errorf("gradium tts: unknown error occurred: %w", err)
}

// sendText opens the context's request if it is new on this connection, and
// sends the text on it.
func (s *ttsConn) sendText(ctx context.Context, text, contextID string) error {
	if !s.Connected() {
		return errTTSNotConnected
	}
	s.mu.Lock()
	req := s.requests[contextID]
	s.mu.Unlock()
	if req == nil {
		setup := s.variant.setupMessage(contextID)
		if err := s.send(ctx, setup); err != nil {
			return err
		}
		additional, _ := setup["additional_voice_ids"].([]string)
		req = &ttsRequest{voices: 1 + len(additional), sentSpeaker: -1}
		s.mu.Lock()
		s.requests[contextID] = req
		s.mu.Unlock()
	}
	s.mu.Lock()
	msgs := s.variant.textMessages(text, contextID, req)
	s.mu.Unlock()
	for _, msg := range msgs {
		if err := s.send(ctx, msg); err != nil {
			return err
		}
	}
	return nil
}

// FlushAudio ends the request of the context, implementing tts.AudioFlusher:
// Gradium generates what it is still holding and closes the request with an
// end_of_stream. With no context named it ends the one playing, or the
// turn's.
func (s *ttsConn) FlushAudio(ctx context.Context, contextID string) {
	flushID := contextID
	if flushID == "" {
		flushID = s.base.ActiveAudioContextID()
	}
	if flushID == "" || s.ws.Websocket() == nil {
		return
	}
	err := s.send(ctx, map[string]any{msgType: msgEndStream, keyClientReqID: flushID})
	switch {
	case err == nil:
	case websocket.CloseStatus(err) == websocket.StatusNormalClosure:
		slog.Debug("gradium tts connection closed normally during flush")
	default:
		slog.Error("gradium tts: ending the request failed", "context", flushID, "err", err)
	}
}

// OnAudioContextInterrupted reports what the service was timing as far as it
// got, implementing tts.AudioContextInterrupter. Gradium is told nothing: the
// audio still coming for the interrupted request is dropped once its context
// is gone.
func (s *ttsConn) OnAudioContextInterrupted(ctx context.Context, _ string) {
	s.base.StopAllMetrics(ctx)
}

// Compile-time checks that the synthesizer answers to everything the base asks
// of a provider whose audio arrives on a receive loop of its own.
var (
	_ tts.ContextSynthesizer      = (*ttsSynthesizer)(nil)
	_ tts.AudioFlusher            = (*ttsSynthesizer)(nil)
	_ tts.AudioContextInterrupter = (*ttsSynthesizer)(nil)
	_ tts.Starter                 = (*ttsSynthesizer)(nil)
	_ tts.Describer               = (*ttsSynthesizer)(nil)
	_ tts.SettingsUpdater         = (*ttsSynthesizer)(nil)
	_ tts.WebsocketService        = (*ttsSynthesizer)(nil)
	_ ttsVariant                  = (*ttsSynthesizer)(nil)
)
