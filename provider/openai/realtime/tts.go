package realtime

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/tts"
	"github.com/gojargo/jargo/service/wsservice"
)

const (
	// defaultTTSModel is the Realtime model the TTS service speaks with.
	defaultTTSModel = "gpt-realtime-2.1-mini"
	// defaultTTSVoice is the voice the TTS service speaks in.
	defaultTTSVoice = "marin"
	// defaultTTSReasoningEffort is the reasoning effort asked of a reasoning
	// model, which reading text aloud needs little of.
	defaultTTSReasoningEffort = "minimal"

	// ttsInstructions keep the model reading the text it is given, and nothing
	// else.
	ttsInstructions = "You are a text-to-speech engine. Read the user's message aloud exactly as written, " +
		"word for word, in the language it is written in. Do not answer it, comment on it, " +
		"translate it, or add or leave out any words."

	// errorCodeCancelNotActive is the error a cancel gets when its response
	// ended before the cancel arrived.
	errorCodeCancelNotActive = "response_cancel_not_active"
)

// TTSConfig configures the OpenAI Realtime TTS service.
type TTSConfig struct {
	// APIKey is the OpenAI API key. Required.
	APIKey string `validate:"required"`
	// BaseURL is the Realtime API's WebSocket base URL; empty uses
	// "wss://api.openai.com/v1/realtime".
	BaseURL string
	// SampleRate is the rate the audio is emitted at; 0 uses the pipeline's
	// output rate. The Realtime API's 24 kHz audio is resampled to it.
	SampleRate int
	// Settings overrides the starting settings, field by field: the model
	// (gpt-realtime-2.1-mini by default), the voice (marin), the delivery
	// instructions, the speed and the reasoning effort (minimal).
	Settings *TTSSettings
	// TextAggregationMode is how incoming text is aggregated before synthesis:
	// tts.TextAggregationModeSentence (the default) speaks a sentence at a time.
	// Each piece of text is its own response, so tts.TextAggregationModeToken
	// makes every token a separate utterance.
	TextAggregationMode tts.TextAggregationMode
	// Websocket configures the connection: whether and how it reconnects, and
	// how long it waits on a peer that has stopped answering.
	Websocket wsservice.Options
}

// Validate reports whether the configuration is usable.
func (c TTSConfig) Validate() error { return validate.Struct(c) }

// TTSService is the OpenAI Realtime text-to-speech service NewTTS builds.
type TTSService struct {
	*tts.Base
}

// NewTTS builds an OpenAI text-to-speech service on the Realtime API.
//
// Each sentence is sent as an out-of-band response (conversation "none") with
// instructions to read it aloud word for word, so the text never becomes part
// of a conversation and the model sees nothing but the text it is reading.
// Every sentence gets an audio context of its own, named in its response's
// metadata, so responses run in parallel and their 24 kHz PCM audio still plays
// in order.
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

// newTTS builds the service and returns its synthesizer alongside it.
func newTTS(cfg TTSConfig, opts ...tts.Option) (*tts.Base, *ttsSynthesizer) {
	if cfg.BaseURL == "" {
		cfg.BaseURL = defaultBaseURL
	}
	s := &ttsSynthesizer{
		OutputRate:       tts.NewOutputRate(cfg.SampleRate),
		cfg:              cfg,
		live:             newTTSSettings(cfg),
		responseContexts: map[string]string{},
	}
	s.write = func(ctx context.Context, conn wsservice.Connection, payload []byte) error {
		return conn.Write(ctx, websocket.MessageText, payload)
	}
	opts = append([]tts.Option{tts.WithTextAggregationMode(cfg.TextAggregationMode)}, opts...)
	opts = append([]tts.Option{tts.WithPushStartFrame(true)}, opts...)
	b := tts.New("OpenAIRealtimeTTS", s, opts...)
	s.svc = b
	s.ws = tts.NewWebsocket(b, s, cfg.Websocket)
	// Responses run in parallel, so each sentence needs its own audio context
	// to keep its audio from interleaving with the others.
	b.SetReuseContextIDWithinTurn(false)
	if b.IsStreamingTokens() {
		slog.Warn(b.Name() + " speaks each piece of text as its own response, so streaming tokens " +
			"makes every token a separate utterance. Use tts.TextAggregationModeSentence.")
	}
	return b, s
}

// ttsService is the part of the TTS service the synthesizer asks about. tts.Base
// implements it.
type ttsService interface {
	Name() string
	StopAllMetrics(ctx context.Context)
	// Events and Self fire the connection events on the service.
	Events() *event.Registry
	Self() processor.Processor
}

// ttsSynthesizer speaks over one Realtime session held open for the call, one
// out-of-band response per sentence.
type ttsSynthesizer struct {
	// OutputRate is the rate the service outputs: the configured one, or the
	// pipeline's. The session's 24 kHz audio is resampled to it.
	tts.OutputRate
	cfg  TTSConfig
	live *TTSSettings
	host tts.AudioContextHost
	svc  ttsService
	ws   *tts.Websocket

	// write sends one message on a connection.
	write func(ctx context.Context, conn wsservice.Connection, payload []byte) error

	// mu guards responseContexts. It is never held across a call into the host
	// or a write.
	mu sync.Mutex
	// responseContexts is the audio context each response in flight speaks
	// into.
	responseContexts map[string]string
}

// SetAudioContextHost records the host this provider appends its audio to,
// implementing tts.ContextSynthesizer.
func (s *ttsSynthesizer) SetAudioContextHost(h tts.AudioContextHost) { s.host = h }

// Metadata reports the model and voice synthesis is billed against.
func (s *ttsSynthesizer) Metadata() tts.Metadata {
	return tts.Metadata{Model: s.live.Model.Or(""), VoiceID: s.live.Voice.Or("")}
}

// UpdateSettings acts on a change, implementing tts.SettingsUpdater. The model
// is part of the connection URL, so changing it reconnects. The speed is a
// session setting, sent with a session update. The rest apply to the next
// response.
func (s *ttsSynthesizer) UpdateSettings(ctx context.Context, changed settings.Changed) error {
	switch {
	case changed.Has("model"):
		s.Disconnect(ctx)
		s.Connect(ctx)
	case changed.Has("speed"):
		s.sendSessionUpdate(ctx)
	}
	return nil
}

// Start connects when the pipeline starts, implementing tts.Starter.
func (s *ttsSynthesizer) Start(ctx context.Context) {
	s.Connect(ctx)
}

// Connect opens the connection, then starts the receive loop, implementing
// tts.WebsocketService.
func (s *ttsSynthesizer) Connect(ctx context.Context) {
	s.ws.Connect()
	_ = s.ConnectWebsocket(ctx)
	if s.ws.Websocket() != nil && !s.ws.ReceiveTaskRunning() {
		s.ws.StartReceiveTask(ctx)
	}
}

// Disconnect stops the receive loop and closes the connection, implementing
// tts.WebsocketService.
func (s *ttsSynthesizer) Disconnect(ctx context.Context) {
	s.ws.Disconnect()
	s.ws.CancelReceiveTask()
	_ = s.DisconnectWebsocket(ctx)
}

// ConnectWebsocket opens the connection to the Realtime API unless one is
// open, and configures the session, implementing tts.WebsocketHandler. A
// failure is reported here and leaves no connection behind, which a redial
// reads as a failed attempt.
func (s *ttsSynthesizer) ConnectWebsocket(ctx context.Context) error {
	if s.Connected() {
		return nil
	}
	s.mu.Lock()
	clear(s.responseContexts)
	s.mu.Unlock()
	header := http.Header{}
	header.Set("Authorization", "Bearer "+s.cfg.APIKey)
	endpoint := s.cfg.BaseURL + "?model=" + url.QueryEscape(s.live.Model.Or(""))
	conn, err := s.ws.Dial(ctx, endpoint, header, readLimit)
	if err != nil {
		s.ws.SetWebsocket(nil)
		ef := frames.NewErrorFrame(fmt.Sprintf("Error connecting to OpenAI Realtime TTS: %v", err))
		ef.Err = err
		s.ws.ReportError(ctx, ef, false)
		return nil
	}
	s.ws.SetWebsocket(conn)
	// The server handles events in order, so responses requested from here on
	// use this configuration.
	s.sendSessionUpdate(ctx)
	s.svc.Events().Call(ctx, service.EventConnected, s.svc.Self())
	return nil
}

// DisconnectWebsocket closes the connection, implementing
// tts.WebsocketHandler.
func (s *ttsSynthesizer) DisconnectWebsocket(ctx context.Context) error {
	defer s.svc.Events().Call(ctx, service.EventDisconnected, s.svc.Self())
	defer s.ws.SetWebsocket(nil)
	s.svc.StopAllMetrics(ctx)
	s.mu.Lock()
	clear(s.responseContexts)
	s.mu.Unlock()
	if conn := s.ws.Websocket(); conn != nil {
		if err := conn.Close(websocket.StatusNormalClosure, ""); err != nil && websocket.CloseStatus(err) == -1 {
			s.host.PushError(ctx, fmt.Sprintf("Error disconnecting: %v", err), err)
		}
	}
	return nil
}

// Connected reports whether a connection is open, implementing
// tts.WebsocketHandler.
func (s *ttsSynthesizer) Connected() bool {
	conn := s.ws.Websocket()
	return conn != nil && !conn.Closed()
}

// send writes one JSON message on the connection. Nothing is sent while the
// service disconnects or has no connection, and a write that fails then is not
// reported either.
func (s *ttsSynthesizer) send(ctx context.Context, msg map[string]any) {
	conn := s.ws.Websocket()
	if s.ws.Disconnecting() || conn == nil {
		return
	}
	payload, err := json.Marshal(msg)
	if err == nil {
		err = s.write(ctx, conn, payload)
	}
	if err != nil {
		if s.ws.Disconnecting() || s.ws.Websocket() == nil {
			return
		}
		s.host.PushError(ctx, fmt.Sprintf("Error sending message: %v", err), err)
	}
}

// sendSessionUpdate configures the session for audio-only output.
func (s *ttsSynthesizer) sendSessionUpdate(ctx context.Context) {
	// session.update keeps any field it leaves out, so the speed is always
	// sent: clearing it has to reset the server to its default.
	output := map[string]any{
		"format": map[string]any{keyType: "audio/pcm", "rate": sampleRate},
		"speed":  s.live.Speed.Or(1.0),
	}
	s.send(ctx, map[string]any{
		keyType: msgSessionUpdate,
		"session": map[string]any{
			keyType:             "realtime",
			"output_modalities": []string{"audio"},
			"instructions":      ttsInstructions,
			keyAudio:            map[string]any{keyInput: map[string]any{"turn_detection": nil}, "output": output},
		},
	})
}

// responseInstructions are the instructions for a response, with any delivery
// instructions.
func (s *ttsSynthesizer) responseInstructions() string {
	if instructions := s.live.Instructions.Or(""); instructions != "" {
		return ttsInstructions + "\n\nDelivery instructions: " + instructions
	}
	return ttsInstructions
}

// isReasoningModel reports whether a Realtime model takes a reasoning effort
// (gpt-realtime-2 and later). It is matched by prefix, since the dated
// gpt-realtime-2025-08-28 snapshot of the original gpt-realtime contains
// gpt-realtime-2 too.
func isReasoningModel(model string) bool {
	return model == "gpt-realtime-2" ||
		strings.HasPrefix(model, "gpt-realtime-2.") || strings.HasPrefix(model, "gpt-realtime-2-")
}

// sendResponseCreate requests speech for a sentence, to be spoken into its
// audio context.
func (s *ttsSynthesizer) sendResponseCreate(ctx context.Context, text, contextID string) {
	response := map[string]any{
		"conversation":      "none",
		"output_modalities": []string{"audio"},
		"instructions":      s.responseInstructions(),
		keyAudio:            map[string]any{"output": map[string]any{"voice": s.live.Voice.AsAny()}},
		keyInput: []any{map[string]any{
			keyType: "message",
			"role":  roleUser,
			"content": []any{map[string]any{
				keyType: "input_text",
				"text":  text,
			}},
		}},
		"metadata": map[string]any{"context_id": contextID},
	}
	if effort := s.live.ReasoningEffort.Or(""); effort != "" && isReasoningModel(s.live.Model.Or("")) {
		response["reasoning"] = map[string]any{"effort": effort}
	}
	s.send(ctx, map[string]any{keyType: "response.create", "response": response})
}

// cancelResponse cancels a response and forgets its context.
func (s *ttsSynthesizer) cancelResponse(ctx context.Context, responseID string) {
	s.mu.Lock()
	delete(s.responseContexts, responseID)
	s.mu.Unlock()
	s.send(ctx, map[string]any{keyType: "response.cancel", "response_id": responseID})
}

// ReceiveMessages handles the connection's server events until it ends,
// implementing tts.WebsocketHandler.
func (s *ttsSynthesizer) ReceiveMessages(ctx context.Context) error {
	conn := s.ws.Websocket()
	if conn == nil {
		return errNotConnected
	}
	for {
		_, data, err := conn.Read(ctx)
		if err != nil {
			return err
		}
		s.handleMessage(ctx, data)
	}
}

// ttsEvent is the subset of a server event the service reads.
type ttsEvent struct {
	Type       string `json:"type"`
	ResponseID string `json:"response_id"`
	Delta      string `json:"delta"`
	Response   struct {
		ID       string `json:"id"`
		Status   string `json:"status"`
		Metadata struct {
			ContextID string `json:"context_id"`
		} `json:"metadata"`
		StatusDetails json.RawMessage `json:"status_details"`
	} `json:"response"`
	Error struct {
		Message string `json:"message"`
		Code    string `json:"code"`
	} `json:"error"`
}

// handleMessage dispatches one server event.
func (s *ttsSynthesizer) handleMessage(ctx context.Context, data []byte) {
	var evt ttsEvent
	if err := json.Unmarshal(data, &evt); err != nil {
		slog.Warn(s.svc.Name() + " failed to parse WebSocket message")
		return
	}
	switch evt.Type {
	case "response.created":
		s.handleResponseCreated(ctx, &evt)
	case "response.output_audio.delta":
		s.handleAudioDelta(&evt)
	case "response.done":
		s.handleResponseDone(ctx, &evt)
	case "error":
		s.handleError(ctx, &evt)
	}
}

// handleResponseCreated maps a new response to the audio context named in its
// metadata. A response whose context was interrupted before the response
// existed is canceled here.
func (s *ttsSynthesizer) handleResponseCreated(ctx context.Context, evt *ttsEvent) {
	responseID, contextID := evt.Response.ID, evt.Response.Metadata.ContextID
	if responseID == "" || contextID == "" {
		return
	}
	s.mu.Lock()
	s.responseContexts[responseID] = contextID
	s.mu.Unlock()
	if !s.host.AudioContextAvailable(contextID) {
		s.cancelResponse(ctx, responseID)
	}
}

// handleAudioDelta appends a chunk of a response's audio to its audio context.
func (s *ttsSynthesizer) handleAudioDelta(evt *ttsEvent) {
	s.mu.Lock()
	contextID := s.responseContexts[evt.ResponseID]
	s.mu.Unlock()
	if contextID == "" || evt.Delta == "" || !s.host.AudioContextAvailable(contextID) {
		return
	}
	audio, err := base64.StdEncoding.DecodeString(evt.Delta)
	if err != nil {
		slog.Warn(s.svc.Name()+" sent audio that could not be decoded", "err", err)
		return
	}
	// The session's audio is always 24 kHz, and the base resamples it to the
	// service's rate.
	f := frames.NewTTSAudioRawFrame(audio, sampleRate, 1)
	f.ContextID = contextID
	s.host.AppendToAudioContext(contextID, f)
}

// handleResponseDone closes the audio context of a finished response.
func (s *ttsSynthesizer) handleResponseDone(ctx context.Context, evt *ttsEvent) {
	s.mu.Lock()
	contextID, ok := s.responseContexts[evt.Response.ID]
	delete(s.responseContexts, evt.Response.ID)
	s.mu.Unlock()
	if !ok || contextID == "" {
		return
	}
	if status := evt.Response.Status; status == "failed" || status == "incomplete" {
		details := string(evt.Response.StatusDetails)
		if details == "" || details == "null" {
			details = "{}"
		}
		s.host.PushError(ctx, fmt.Sprintf("OpenAI Realtime TTS response %s: %s", status, details), nil)
	}
	if s.host.AudioContextAvailable(contextID) {
		stopped := frames.NewTTSStoppedFrame()
		stopped.ContextID = contextID
		s.host.AppendToAudioContext(contextID, stopped)
		s.host.RemoveAudioContext(contextID)
	}
}

// handleError reports an error event. Error events leave the session open, so
// the service keeps going. A rejected request produces no audio, and its audio
// context ends once it has been quiet for the stop frame timeout.
func (s *ttsSynthesizer) handleError(ctx context.Context, evt *ttsEvent) {
	msg := evt.Error.Message
	if msg == "" {
		msg = "Unknown error"
	}
	if evt.Error.Code == errorCodeCancelNotActive {
		// The response ended before its cancel arrived.
		slog.Debug(s.svc.Name() + " " + msg)
		return
	}
	s.host.PushError(ctx, fmt.Sprintf("OpenAI Realtime TTS error [%s]: %s", evt.Error.Code, msg), nil)
}

// OnAudioContextInterrupted cancels the response speaking into an interrupted
// audio context, implementing tts.AudioContextInterrupter.
func (s *ttsSynthesizer) OnAudioContextInterrupted(ctx context.Context, contextID string) {
	ctx = context.WithoutCancel(ctx)
	s.svc.StopAllMetrics(ctx)
	s.mu.Lock()
	var responses []string
	for responseID, responseContextID := range s.responseContexts {
		if responseContextID == contextID {
			responses = append(responses, responseID)
		}
	}
	s.mu.Unlock()
	for _, responseID := range responses {
		s.cancelResponse(ctx, responseID)
	}
}

// RunTTS requests speech for text. It yields nothing: the audio arrives on the
// receive loop, which appends it to the text's audio context.
func (s *ttsSynthesizer) RunTTS(ctx context.Context, text, contextID string, _ func(f frames.Frame) error) error {
	if !s.Connected() {
		s.Connect(ctx)
	}
	s.sendResponseCreate(ctx, text, contextID)
	tts.StartUsageMetrics(ctx, text)
	return nil
}

// Compile-time checks that the synthesizer answers to everything the base asks
// of a provider whose audio arrives on a receive loop of its own.
var (
	_ tts.ContextSynthesizer      = (*ttsSynthesizer)(nil)
	_ tts.WebsocketService        = (*ttsSynthesizer)(nil)
	_ tts.Starter                 = (*ttsSynthesizer)(nil)
	_ tts.AudioContextInterrupter = (*ttsSynthesizer)(nil)
	_ tts.SettingsUpdater         = (*ttsSynthesizer)(nil)
	_ tts.Describer               = (*ttsSynthesizer)(nil)
)
