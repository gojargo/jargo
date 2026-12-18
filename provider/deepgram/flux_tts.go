package deepgram

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/query"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/tts"
	"github.com/gojargo/jargo/service/wsservice"
	"github.com/gojargo/jargo/tasks"
)

const (
	// fluxSpeakURL is the streaming synthesis WebSocket.
	fluxSpeakURL = "wss://api.deepgram.com/v2/speak"
	// defaultFluxVoice is a current English Flux voice. Deepgram passes the
	// voice identifier as its "model" query parameter.
	defaultFluxVoice = "flux-heather-en"
	// fluxTTSReadLimit bounds a single incoming message. Audio frames can be
	// larger than the library's default, so raise the ceiling.
	fluxTTSReadLimit = 1 << 24
	// fluxDefaultSpeed is the rate Flux speaks at when no speed is set. A
	// Configure cannot ask Flux to forget a speed, so clearing the setting
	// sends this rate explicitly.
	fluxDefaultSpeed = 1.0
)

// The Flux synthesis messages the service sends and reads.
const (
	fluxTTSMsgSpeak             = "Speak"
	fluxTTSMsgFlush             = "Flush"
	fluxTTSMsgInterrupt         = "Interrupt"
	fluxTTSMsgConfigure         = "Configure"
	fluxTTSMsgConnected         = "Connected"
	fluxTTSMsgSpeechStarted     = "SpeechStarted"
	fluxTTSMsgFlushed           = "Flushed"
	fluxTTSMsgSpeechMetadata    = "SpeechMetadata"
	fluxTTSMsgSpeechInterrupted = "SpeechInterrupted"
	fluxTTSMsgSessionMetadata   = "SessionMetadata"
	fluxTTSMsgConfigureSuccess  = "ConfigureSuccess"
	fluxTTSMsgConfigureFailure  = "ConfigureFailure"
	fluxTTSMsgWarning           = "Warning"
	// fluxTTSWarningNoActiveSpeech is the warning code for an Interrupt the
	// server had no turn left to cancel.
	fluxTTSWarningNoActiveSpeech = "NO_ACTIVE_SPEECH"
	// fluxPlaybackOffsetTimeMs is the unit of an Interrupt's playback offset.
	fluxPlaybackOffsetTimeMs = "time_ms"
	// fluxFlushHoldTimeout is how long a pipeline flush waits for Flux to say
	// which words of an interrupted turn were played. Flux answers in about a
	// network round trip.
	fluxFlushHoldTimeout = 500 * time.Millisecond
)

// fluxIgnoredInterruptWarnings are the warnings for an Interrupt the server
// ignored, so no SpeechInterrupted answers it.
//
//nolint:gochecknoglobals // lookup table, read-only
var fluxIgnoredInterruptWarnings = []string{
	fluxTTSWarningNoActiveSpeech, "NO_AUDIO_GENERATED", "INTERRUPT_IN_PROGRESS", "INVALID_INTERRUPT_OFFSET",
}

// fluxTTSConfigureFields are the settings Flux can change on an open
// connection, with a Configure message. Every other setting is a query
// parameter, fixed for the life of the connection.
//
//nolint:gochecknoglobals // lookup table, read-only
var fluxTTSConfigureFields = []string{"speed"}

// errFluxUnsupportedRate is returned when a configured sample rate is not one
// Flux accepts.
//
//nolint:gochecknoglobals // sentinel error
var errFluxUnsupportedRate = errors.New("deepgram flux tts: unsupported sample rate")

// errFluxTTSNotConnected is returned by a send that found no connection to
// send on.
//
//nolint:gochecknoglobals // sentinel error
var errFluxTTSNotConnected = errors.New("deepgram flux tts: websocket not connected")

// fluxTTSSampleRates lists the sample rates Flux synthesis accepts.
func fluxTTSSampleRates() []int { return []int{8000, 16000, 24000, 32000, 44100, 48000} }

// FluxTTSConfig configures the Flux streaming TTS service. The audio is always
// linear16 (raw 16-bit little-endian mono PCM), the format the pipeline uses.
type FluxTTSConfig struct {
	// APIKey is the Deepgram API key. Required.
	APIKey string `validate:"required"`
	// SpeakURL overrides the synthesis WebSocket endpoint; empty uses the hosted
	// endpoint.
	SpeakURL string
	// Voice is the Flux voice identifier (e.g. "flux-heather-en"); empty uses
	// "flux-heather-en". It is sent as Deepgram's "model" query parameter, and
	// is the model the synthesis is reported against.
	Voice string
	// SampleRate is the PCM rate requested and emitted downstream; 0 uses the
	// pipeline's output rate. Flux synthesizes at 8000, 16000, 24000, 32000,
	// 44100 and 48000: a non-zero rate must be one of them.
	SampleRate int
	// Speed multiplies the speaking rate, from 0.5 to 1.5 in steps of 0.05. Nil
	// leaves Flux at its default rate. A change while the pipeline runs is
	// applied to the open connection, so it keeps the acoustic state Flux holds
	// across turns.
	Speed *float64 `validate:"omitempty,gte=0.5,lte=1.5"`
	// Expressivity is the expressive range, on a calm (-2) to animated (2)
	// axis. Nil leaves Flux at its default range. Flux fixes it when the
	// connection opens, so a change while the pipeline runs reconnects.
	Expressivity *int `validate:"omitempty,gte=-2,lte=2"`
	// NormalizeVolume says whether Flux levels the loudness of the speech
	// across voices and turns. Nil leaves Flux at its default, which levels it.
	// Fixed when the connection opens, so a change while the pipeline runs
	// reconnects.
	NormalizeVolume *bool
	// MipOptOut opts out of Deepgram's model-improvement program.
	MipOptOut *bool
	// Tag attaches billing tags to the request.
	Tag []string
	// ExtraQuery sets arbitrary additional query parameters; values override any
	// param of the same name set from other fields.
	ExtraQuery map[string]string
	// TextAggregationMode is how incoming text is aggregated before synthesis.
	// tts.TextAggregationModeToken, the default, streams the model's tokens to
	// Flux as they arrive: Flux is built to take raw LLM output and places
	// synthesis boundaries itself, so buffering for sentence punctuation only
	// adds latency. tts.TextAggregationModeSentence aggregates text into
	// sentences before synthesis instead.
	TextAggregationMode tts.TextAggregationMode
	// Websocket configures the connection: whether and how it reconnects, and
	// how long it waits on a peer that has stopped answering.
	Websocket wsservice.Options
}

// Validate reports whether the configuration is usable.
func (c FluxTTSConfig) Validate() error {
	if err := validate.Struct(c); err != nil {
		return err
	}
	if c.SampleRate == 0 || slices.Contains(fluxTTSSampleRates(), c.SampleRate) {
		return nil
	}
	return fmt.Errorf("%w: %d", errFluxUnsupportedRate, c.SampleRate)
}

// withDefaults returns a copy of the config with empty fields filled in.
func (c FluxTTSConfig) withDefaults() FluxTTSConfig {
	if c.Voice == "" {
		c.Voice = defaultFluxVoice
	}
	if c.SpeakURL == "" {
		c.SpeakURL = fluxSpeakURL
	}
	if c.TextAggregationMode == "" {
		c.TextAggregationMode = tts.TextAggregationModeToken
	}
	return c
}

// FluxTTSSettings is the part of the Flux synthesis configuration that can
// change while the pipeline runs.
//
// The Flux voice is a single identifier (e.g. "flux-heather-en") carried by
// Voice. Deepgram takes it as its "model" query parameter, so Model follows
// Voice: it is what the synthesis is reported and priced against.
//
// Speed is applied to the open connection with a Configure message. Every
// other setting is a query parameter fixed for the life of the connection, so
// a change to one reconnects.
type FluxTTSSettings struct {
	settings.TTS

	// Speed multiplies the speaking rate, from 0.5 to 1.5. No value leaves
	// Flux at its default rate.
	Speed settings.Opt[float64] `settings:"speed"`
	// Expressivity is the expressive range, from -2 (calm) to 2 (animated). No
	// value leaves Flux at its default range.
	Expressivity settings.Opt[int] `settings:"expressivity"`
	// NormalizeVolume says whether Flux levels the loudness of the speech. No
	// value leaves Flux at its default, which levels it.
	NormalizeVolume settings.Opt[bool] `settings:"normalize_volume"`
}

// newFluxTTSSettings is the starting state, taken from what the service was
// built with.
func newFluxTTSSettings(cfg FluxTTSConfig) *FluxTTSSettings {
	s := &FluxTTSSettings{}
	s.Voice = settings.Set(cfg.Voice)
	s.Model = settings.Set(cfg.Voice)
	if cfg.Speed != nil {
		s.Speed = settings.Set(*cfg.Speed)
	}
	if cfg.Expressivity != nil {
		s.Expressivity = settings.Set(*cfg.Expressivity)
	}
	if cfg.NormalizeVolume != nil {
		s.NormalizeVolume = settings.Set(*cfg.NormalizeVolume)
	}
	return s
}

// ApplyUpdate merges an update and keeps the model in step with the voice,
// implementing settings.Updater. Deepgram takes the voice as the model, so a
// voice change is also reported as a model change, which relabels the
// synthesis the service reports from then on.
func (s *FluxTTSSettings) ApplyUpdate(delta any) (settings.Changed, error) {
	changed, err := settings.ApplyFields(s, delta)
	if err != nil {
		return nil, err
	}
	if !changed.Has("voice") {
		return changed, nil
	}
	old := s.Model.AsAny()
	s.Model = s.Voice
	if _, had := changed["model"]; !had && old != s.Model.AsAny() {
		changed["model"] = old
	}
	return changed, nil
}

// FluxTTSService is the Deepgram text-to-speech service NewFluxTTS builds.
type FluxTTSService struct {
	*tts.Base
}

// NewFluxTTS builds a Deepgram Flux streaming WebSocket TTS service.
//
// Flux keeps acoustic state across turns on a single connection, so prosody
// and pacing stay consistent throughout a conversation: the service opens one
// connection when the pipeline starts and speaks every turn on it, restoring it
// with backoff if it fails.
//
// By default the model's tokens are streamed straight through rather than
// grouped into sentences first, which is what Flux is for: synthesis starts on
// the first token instead of waiting for the sentence to finish. Set
// FluxTTSConfig.TextAggregationMode to tts.TextAggregationModeSentence to group
// them into sentences instead.
//
// Flux's inline pronunciation markup is early access and is refused with a
// fatal error on any connection whose speed is not 1.0, so the service formats
// no pronunciations: words given a pronunciation are spoken as written.
func NewFluxTTS(cfg FluxTTSConfig) *FluxTTSService {
	s := &FluxTTSService{}
	s.Base = buildFluxTTS(cfg, tts.WithSelf(s))
	return s
}

// buildFluxTTS builds the service NewFluxTTS returns, registering the
// service opts names as the processor the pipeline runs.
func buildFluxTTS(cfg FluxTTSConfig, opts ...tts.Option) *tts.Base {
	b, _ := newFluxTTS(cfg, opts...)
	return b
}

// newFluxTTS builds the service and the synthesizer behind it.
func newFluxTTS(cfg FluxTTSConfig, opts ...tts.Option) (*tts.Base, *fluxSynth) {
	cfg = cfg.withDefaults()
	s := &fluxSynth{OutputRate: tts.NewOutputRate(cfg.SampleRate), cfg: cfg, live: newFluxTTSSettings(cfg), now: time.Now}
	opts = append([]tts.Option{tts.WithTextAggregationMode(cfg.TextAggregationMode)}, opts...)
	opts = append([]tts.Option{tts.WithPushStartFrame(true)}, opts...)
	b := tts.New("DeepgramFluxTTS", s, opts...)
	s.base = b
	s.pushDownstream = func(ctx context.Context, f frames.Frame) error {
		return b.PushFrame(ctx, f, processor.Downstream)
	}
	// The connection carries one Flux session, whose audio names no turn: it
	// is labeled with the context playing, so replacing the connection leaves
	// the open contexts to end as they would on their own.
	s.ws = tts.NewWebsocketConnection(b, s, cfg.Websocket)
	// The audio names no turn, so turns are taken one at a time: a reply waits
	// until the one before it has all its audio.
	b.SetPauseFrameProcessing(tts.PauseOptions{Enabled: true})
	return b, s
}

// fluxTTSQuery builds the synthesis query string, from the settings as they
// stand rather than as the service was built: a connection opened after a
// change to a connection-only setting is where that change takes effect.
func fluxTTSQuery(cfg FluxTTSConfig, live *FluxTTSSettings, sampleRate int) url.Values {
	q := url.Values{}
	q.Set("model", live.Voice.Or(cfg.Voice))
	q.Set("encoding", fluxEncoding)
	q.Set("sample_rate", strconv.Itoa(sampleRate))
	if v, ok := live.Speed.Value(); ok {
		q.Set("speed", strconv.FormatFloat(v, 'f', -1, 64))
	}
	if v, ok := live.Expressivity.Value(); ok {
		q.Set("expressivity", strconv.Itoa(v))
	}
	if v, ok := live.NormalizeVolume.Value(); ok {
		q.Set("normalize_volume", strconv.FormatBool(v))
	}
	query.SetBoolOpt(q, "mip_opt_out", cfg.MipOptOut)
	query.AddAll(q, "tag", cfg.Tag)
	for k, v := range cfg.ExtraQuery {
		q.Set(k, v)
	}
	return q
}

// fluxSpeak is the message that sends text to synthesize.
type fluxSpeak struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

// fluxTTSControl is a control message: a Flush, an Interrupt, possibly with
// how much audio has played, or a Configure carrying the speed.
type fluxTTSControl struct {
	Type           string              `json:"type"`
	Speed          *float64            `json:"speed,omitempty"`
	PlaybackOffset *fluxPlaybackOffset `json:"playback_offset,omitempty"`
}

// fluxPlaybackOffset is how much of the audio Flux sent the user has heard.
type fluxPlaybackOffset struct {
	Type  string `json:"type"`
	Value int64  `json:"value"`
}

// fluxTTSMessage is the subset of a Flux synthesis control message we read.
type fluxTTSMessage struct {
	Type                   string          `json:"type"`
	RequestID              string          `json:"request_id"`
	ModelName              string          `json:"model_name"`
	SpeechID               string          `json:"speech_id"`
	AudioDurationMs        any             `json:"audio_duration_ms"`
	AudioPlayedMs          any             `json:"audio_played_ms"`
	TextSpoken             any             `json:"text_spoken"`
	BillableCharacterCount any             `json:"billable_character_count"`
	Applied                json.RawMessage `json:"applied"`
	Code                   any             `json:"code"`
	Field                  any             `json:"field"`
	Value                  any             `json:"value"`
	Description            string          `json:"description"`
}

// describe is the message's description, or fallback when it has none.
func (m fluxTTSMessage) describe(fallback string) string {
	if m.Description != "" {
		return m.Description
	}
	return fallback
}

// fluxSynth speaks over one Flux WebSocket held open for the call.
//
// Flux keeps one turn in flight per connection and labels nothing it sends
// with the turn it belongs to: audio arrives as bare binary frames, and the
// turn ends with a SpeechMetadata message. Both are attributed to the context
// playing, which is safe because frame handling pauses while a turn's audio is
// generated, so turns never overlap, and an interruption leaves no context
// playing, so audio the server had already generated for an abandoned turn is
// dropped.
type fluxSynth struct {
	// OutputRate is the rate asked of the provider and stamped on the audio:
	// the configured one, or the pipeline's.
	tts.OutputRate
	cfg FluxTTSConfig
	// live is what a caller may change while the pipeline runs. It is seeded
	// from cfg, and is what every connection is opened with.
	live *FluxTTSSettings

	// base is the service this synthesizes for, and host the audio contexts
	// its audio is appended to.
	base *tts.Base
	host tts.AudioContextHost
	// ws is the connection lifecycle: it holds the connection, runs the receive
	// loop, restores a lost connection with backoff, and reports what fails.
	ws *tts.Websocket

	// now reads the clock the playout of the audio pushed is timed on.
	now func() time.Time
	// pushDownstream pushes a frame on from the service.
	pushDownstream func(ctx context.Context, f frames.Frame) error

	// mu guards the playback state below, which the frames pushed, the
	// interruptions and the receive loop all read and change.
	mu sync.Mutex
	// interruptSent reports that an Interrupt went out during the
	// interruption being handled.
	interruptSent bool
	// pendingInterrupts are the Interrupts Flux has not answered yet, oldest
	// first, each with the prefix of the message its answer corrects, or ""
	// for one whose answer corrects nothing.
	pendingInterrupts []string
	// heldFlushProbes are the pipeline flushes held until Flux says which
	// words of an interrupted turn were played.
	heldFlushProbes []*frames.PipelineFlushFrame
	// flushHoldTask lets the held flushes go if Flux does not answer in time.
	flushHoldTask *tasks.Task
	// audioPushed is how much audio has been pushed on the connection, and
	// playoutEndsAt when the audio pushed so far will have played.
	audioPushed   time.Duration
	playoutEndsAt time.Time
	// lastInterruptOffset is the playback offset of the last Interrupt sent.
	lastInterruptOffset time.Duration
	// played is the context whose audio or text was pushed last.
	played *fluxPlayedContext
}

// fluxPlayedContext is the audio context whose audio or text was pushed
// downstream last.
type fluxPlayedContext struct {
	contextID string
	// interruptible reports whether an interruption may discard the context.
	interruptible bool
	// prefix is the first words of the context's text, when that text goes
	// into the conversation; they identify the message to correct.
	prefix string
}

// resetPlaybackState forgets the audio played and the Interrupts sent on the
// connection. The caller holds mu.
func (s *fluxSynth) resetPlaybackState() {
	s.audioPushed = 0
	s.playoutEndsAt = time.Time{}
	s.lastInterruptOffset = 0
	s.played = nil
	s.pendingInterrupts = nil
}

// SetAudioContextHost records the host this provider appends its audio to,
// implementing tts.ContextSynthesizer.
func (s *fluxSynth) SetAudioContextHost(h tts.AudioContextHost) { s.host = h }

// RequiresTrailingSpace reports that Flux neither inserts nor strips whitespace
// between the units it is sent, so consecutive sentences would otherwise run
// together into one word. When tokens are streamed their own whitespace is
// used as it is.
func (s *fluxSynth) RequiresTrailingSpace() bool { return true }

// Metadata reports the voice synthesis is billed against, which Deepgram takes
// as the model.
func (s *fluxSynth) Metadata() tts.Metadata {
	return tts.Metadata{Model: s.live.Model.Or(s.cfg.Voice), VoiceID: s.live.Voice.Or(s.cfg.Voice)}
}

// Settings is the configuration a caller may change while the pipeline runs,
// implementing tts.SettingsHolder.
func (s *fluxSynth) Settings() any { return s.live }

// UpdateSettings acts on a change, implementing tts.SettingsUpdater. A speed
// change is sent to Flux with a Configure message. Every other setting is a
// query parameter, so a change to one reconnects.
func (s *fluxSynth) UpdateSettings(ctx context.Context, changed settings.Changed) error {
	if len(changed.Except(fluxTTSConfigureFields...)) > 0 {
		s.Disconnect(ctx)
		s.Connect(ctx)
	} else if len(changed) > 0 {
		s.sendConfigure(ctx)
	}
	return nil
}

// sendConfigure applies the current speed to the open connection.
func (s *fluxSynth) sendConfigure(ctx context.Context) {
	if !s.Connected() {
		return
	}
	speed := s.live.Speed.Or(fluxDefaultSpeed)
	if err := s.send(ctx, fluxTTSControl{Type: fluxTTSMsgConfigure, Speed: &speed}); err != nil {
		slog.Error("deepgram flux tts: sending the Configure message failed", "service", s.base.Name(), "err", err)
	}
}

// Start connects when the pipeline starts, so the handshake is paid while the
// transport is still negotiating rather than in front of the first thing the
// bot says. It implements tts.Starter.
func (s *fluxSynth) Start(ctx context.Context) {
	s.Connect(ctx)
}

// Connect readies a fresh connection, opens it, and starts the receive loop on
// it, implementing tts.WebsocketService.
func (s *fluxSynth) Connect(ctx context.Context) {
	s.ws.Connect()
	_ = s.ConnectWebsocket(ctx)
	if s.Connected() {
		s.ws.StartReceiveTask(ctx)
	}
}

// Disconnect stops the receive loop and closes the connection, implementing
// tts.WebsocketService.
func (s *fluxSynth) Disconnect(ctx context.Context) {
	s.ws.Disconnect()
	s.ws.CancelReceiveTask()
	_ = s.DisconnectWebsocket(ctx)
}

// ConnectWebsocket opens the connection with the settings as they stand,
// implementing tts.WebsocketHandler. A failure is reported here, with
// Deepgram's reason when it refused the handshake, and leaves no connection
// behind, which the receive loop reads as a failed attempt.
func (s *fluxSynth) ConnectWebsocket(ctx context.Context) error {
	if s.Connected() {
		return nil
	}
	slog.Debug("connecting to deepgram flux tts")
	s.validateSampleRate()

	header := http.Header{}
	header.Set("Authorization", authToken(s.cfg.APIKey))
	header.Set("User-Agent", jargo.UserAgent())
	endpoint := s.cfg.SpeakURL + "?" + fluxTTSQuery(s.cfg, s.live, s.Rate()).Encode()
	conn, err := s.ws.Dial(ctx, endpoint, header, fluxTTSReadLimit)
	if err != nil {
		s.ws.SetWebsocket(nil)
		msg := describeRefusal(err)
		if msg == "" {
			msg = fmt.Sprintf("%s error: %v", s.base.Name(), err)
		}
		ef := frames.NewErrorFrame(msg)
		ef.Err = err
		s.ws.ReportError(ctx, ef, false)
		return nil
	}
	s.ws.SetWebsocket(conn)
	s.base.Events().Call(ctx, service.EventConnected, s.base.Self())
	return nil
}

// validateSampleRate warns when the rate is one Flux does not synthesize. The
// connection is still attempted, so Deepgram's own answer is what decides.
func (s *fluxSynth) validateSampleRate() {
	if !slices.Contains(fluxTTSSampleRates(), s.Rate()) {
		slog.Warn("deepgram flux tts: sample rate is not supported",
			"service", s.base.Name(), "sample_rate", s.Rate(), "supported", fluxTTSSampleRates())
	}
}

// DisconnectWebsocket closes the connection, implementing
// tts.WebsocketHandler. What the service was timing is reported as far as it
// got first: the audio it was waiting for will not come on this connection.
//
// No Close message is sent: Close asks Flux to generate the rest of the
// active turn, which a teardown has no use for. Closing the socket ends the
// session outright.
func (s *fluxSynth) DisconnectWebsocket(ctx context.Context) error {
	defer s.base.Events().Call(ctx, service.EventDisconnected, s.base.Self())
	defer s.ws.SetWebsocket(nil)
	s.base.StopAllMetrics(ctx)
	conn := s.ws.Websocket()
	if conn == nil || conn.Closed() {
		return nil
	}
	slog.Debug("disconnecting from deepgram flux tts")
	if err := conn.Close(websocket.StatusNormalClosure, ""); err != nil {
		s.host.PushError(ctx, fmt.Sprintf("%s error: %v", s.base.Name(), err), err)
	}
	return nil
}

// Connected reports whether there is a live connection, implementing
// tts.WebsocketHandler.
func (s *fluxSynth) Connected() bool {
	conn := s.ws.Websocket()
	return conn != nil && !conn.Closed()
}

// send sends one JSON message on the connection, serialized against the other
// writers, failing with errFluxTTSNotConnected when there is none.
func (s *fluxSynth) send(ctx context.Context, msg any) error {
	conn := s.ws.Websocket()
	if conn == nil {
		return errFluxTTSNotConnected
	}
	payload, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	return conn.Write(ctx, websocket.MessageText, payload)
}

// ReceiveMessages reads and handles messages until the connection ends,
// implementing tts.WebsocketHandler: binary frames are audio, text frames
// control messages.
func (s *fluxSynth) ReceiveMessages(ctx context.Context) error {
	conn := s.ws.Websocket()
	if conn == nil {
		return errFluxTTSNotConnected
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
		var m fluxTTSMessage
		if err := json.Unmarshal(data, &m); err != nil {
			slog.Error("deepgram flux tts sent an invalid JSON message", "message", string(data))
			continue
		}
		s.handleMessage(ctx, &m, data)
	}
}

// handleAudio appends a chunk of audio to the context playing.
//
// Audio carries no speech id, so it is attributed to the context playing. Turns
// are taken one at a time, and an interruption leaves no context playing, so
// audio the server had already generated for an abandoned turn is dropped.
func (s *fluxSynth) handleAudio(pcm []byte) {
	contextID := s.base.ActiveAudioContextID()
	f := frames.NewTTSAudioRawFrame(pcm, s.Rate(), 1)
	f.ContextID = contextID
	s.host.AppendToAudioContext(contextID, f)
}

// handleMessage acts on one control message from Flux.
func (s *fluxSynth) handleMessage(ctx context.Context, m *fluxTTSMessage, raw []byte) {
	name := s.base.Name()
	switch m.Type {
	case fluxTTSMsgConnected:
		s.mu.Lock()
		s.resetPlaybackState()
		s.mu.Unlock()
		s.releaseFlushProbes(ctx)
		slog.Debug("deepgram flux tts connected", "service", name,
			"request_id", m.RequestID, "model", m.ModelName)
	case fluxTTSMsgSpeechStarted:
		slog.Debug("deepgram flux tts speech started", "service", name, "speech_id", m.SpeechID)
	case fluxTTSMsgFlushed:
		// Not the end of the turn: Flux acknowledges the flush and may still
		// send audio afterwards. SpeechMetadata is what ends the turn.
		slog.Debug("deepgram flux tts flushed", "service", name, "speech_id", m.SpeechID)
	case fluxTTSMsgSpeechMetadata:
		// Sent once per turn, after all of its audio.
		slog.Debug("deepgram flux tts speech complete", "service", name, "speech_id", m.SpeechID,
			"duration_ms", m.AudioDurationMs, "billable_characters", m.BillableCharacterCount)
		contextID := s.base.ActiveAudioContextID()
		stopped := frames.NewTTSStoppedFrame()
		stopped.ContextID = contextID
		s.host.AppendToAudioContext(contextID, stopped)
		s.host.RemoveAudioContext(contextID)
	case fluxTTSMsgSpeechInterrupted:
		s.handleSpeechInterrupted(ctx, m)
		s.releaseSettledFlushProbes(ctx)
	case fluxTTSMsgSessionMetadata:
		slog.Debug("deepgram flux tts session totals", "service", name, "message", string(raw))
	case fluxTTSMsgConfigureSuccess:
		slog.Debug("deepgram flux tts configuration applied", "service", name, "applied", string(m.Applied))
	case fluxTTSMsgConfigureFailure:
		// Not fatal: synthesis carries on with the previous configuration, so
		// the application decides what a rejected settings update means for
		// the conversation.
		s.host.PushError(ctx, fmt.Sprintf("%s configuration rejected %v (%v=%v): %s",
			name, m.Code, m.Field, m.Value, m.describe("Unknown failure")), nil)
	case fluxTTSMsgWarning:
		code := fmt.Sprint(m.Code)
		if slices.Contains(fluxIgnoredInterruptWarnings, code) {
			s.mu.Lock()
			if len(s.pendingInterrupts) > 0 {
				s.pendingInterrupts = s.pendingInterrupts[1:]
			}
			s.mu.Unlock()
			s.releaseSettledFlushProbes(ctx)
		}
		if code == fluxTTSWarningNoActiveSpeech {
			// Routine: a context outlives the turn that filled it, so an
			// interruption late in playback sends an Interrupt the server has
			// nothing left to cancel.
			slog.Debug("deepgram flux tts had no active turn to interrupt", "service", name)
			return
		}
		slog.Warn("deepgram flux tts warning", "service", name,
			"code", m.Code, "description", m.describe("Unknown warning"))
	case fluxMsgError:
		msg := fmt.Sprintf("%s error %v: %s", name, m.Code, m.describe("Unknown error"))
		slog.Error(msg)
		s.host.PushError(ctx, msg, nil)
	default:
		slog.Debug("deepgram flux tts sent an unknown message type", "message", string(raw))
	}
}

// RunTTS sends the text on the connection and returns: the audio arrives on
// the receive loop, which appends it to the context playing.
//
// A connection the server has closed (Flux caps a session at an hour) is
// dropped and dialed again in full, which restarts the receive loop.
func (s *fluxSynth) RunTTS(ctx context.Context, text, _ string, _ func(f frames.Frame) error) error {
	if !s.Connected() {
		s.Disconnect(ctx)
		s.Connect(ctx)
		if !s.Connected() {
			return fmt.Errorf("%s: %w", s.base.Name(), errFluxTTSNotConnected)
		}
	}
	if err := s.send(ctx, fluxSpeak{Type: fluxTTSMsgSpeak, Text: text}); err != nil {
		return fmt.Errorf("deepgram flux tts: unknown error occurred: %w", err)
	}
	tts.StartUsageMetrics(ctx, text)
	return nil
}

// FlushAudio sends a Flush, implementing tts.AudioFlusher. It ends the turn:
// Flux generates the rest of its audio and then reports the turn's
// SpeechMetadata. A connection carries one turn at a time, so no context is
// named.
func (s *fluxSynth) FlushAudio(ctx context.Context, _ string) {
	if !s.Connected() {
		return
	}
	if err := s.send(ctx, fluxTTSControl{Type: fluxTTSMsgFlush}); err != nil {
		slog.Error("deepgram flux tts: sending the Flush message failed", "service", s.base.Name(), "err", err)
	}
}

// InterceptPushFrame follows the audio and assistant text sent downstream, for
// an interruption to say how much of it was heard, implementing
// tts.FramePushInterceptor.
//
// A pipeline flush started after an interruption is held here until Flux says
// which words were played and the conversation is corrected, so whoever
// flushes before running the LLM (a client's typed message, say) sees only the
// words the user heard.
func (s *fluxSynth) InterceptPushFrame(ctx context.Context, f frames.Frame, dir processor.Direction) bool {
	if dir != processor.Downstream {
		return false
	}
	switch fr := f.(type) {
	case *frames.TTSAudioRawFrame:
		s.notePlayed(fr.ContextID)
		duration := time.Duration(float64(fr.NumFrames()) / float64(fr.SampleRate) * float64(time.Second))
		s.mu.Lock()
		s.audioPushed += duration
		s.playoutEndsAt = later(s.now(), s.playoutEndsAt).Add(duration)
		s.mu.Unlock()
	case *frames.TTSTextFrame:
		s.notePlayed(fr.ContextID)
		s.mu.Lock()
		if s.played != nil && fr.AppendToContext && s.played.prefix == "" {
			s.played.prefix = strings.Join(strings.Fields(fr.Text), " ")
		}
		s.mu.Unlock()
	case *frames.PipelineFlushFrame:
		s.mu.Lock()
		defer s.mu.Unlock()
		if !fr.Returning && s.correctionPending() {
			s.holdFlushProbe(ctx, fr)
			return true
		}
	}
	return false
}

// later is the later of two times.
func later(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

// notePlayed records contextID as the context pushed last, when it is a new
// one.
func (s *fluxSynth) notePlayed(contextID string) {
	if contextID == "" {
		return
	}
	s.mu.Lock()
	same := s.played != nil && s.played.contextID == contextID
	s.mu.Unlock()
	if same {
		return
	}
	interruptible := s.base.AudioContextInterruptible(contextID)
	s.mu.Lock()
	s.played = &fluxPlayedContext{contextID: contextID, interruptible: interruptible}
	s.mu.Unlock()
}

// correctionPending reports whether an Interrupt Flux has not answered owes
// the conversation a correction. The caller holds mu.
func (s *fluxSynth) correctionPending() bool {
	return slices.ContainsFunc(s.pendingInterrupts, func(prefix string) bool { return prefix != "" })
}

// holdFlushProbe holds a flush probe until Flux's correction is on its way to
// the conversation. The caller holds mu.
//
// Flux reports no word timestamps, so each sentence reaches the conversation
// whole, when its audio starts playing. After a barge-in the conversation
// still holds the words the user never heard, until Flux says which were
// played, about a network round trip later. (Services with word timestamps
// need none of this: their words reach the conversation only as they play, so
// it is right as soon as the interruption happens.)
//
// A spoken barge-in gives Flux that time: the LLM runs only once the user stops
// talking. A typed message does not: the RTVI processor interrupts the bot,
// flushes the pipeline, which returns once a PipelineFlushFrame has come out
// the end, and then adds the user's text to the conversation and runs the
// LLM. Without the hold, the LLM runs on the unheard words before Flux
// answers.
//
// Holding that frame here until Flux answers, and pushing it right after the
// correction, makes the flush return only once the conversation holds just the
// words that were played. Only its first trip down is held; by its trip back
// there is nothing left to wait for.
func (s *fluxSynth) holdFlushProbe(ctx context.Context, probe *frames.PipelineFlushFrame) {
	s.heldFlushProbes = append(s.heldFlushProbes, probe)
	if s.flushHoldTask == nil {
		s.flushHoldTask = s.base.CreateTask(context.WithoutCancel(ctx), "flush_hold", s.releaseFlushProbesOnTimeout)
	}
}

// releaseFlushProbesOnTimeout lets the held probes go if Flux has not answered
// in time.
func (s *fluxSynth) releaseFlushProbesOnTimeout(ctx context.Context) {
	if tasks.Sleep(ctx, fluxFlushHoldTimeout) != nil {
		return
	}
	s.mu.Lock()
	s.flushHoldTask = nil
	// A correction this late would land after the turn that needed it.
	for i := range s.pendingInterrupts {
		s.pendingInterrupts[i] = ""
	}
	s.mu.Unlock()
	s.releaseFlushProbes(ctx)
}

// releaseFlushProbes pushes the held probes on.
func (s *fluxSynth) releaseFlushProbes(ctx context.Context) {
	// Taken before waiting, so a probe held meanwhile waits for its own
	// release.
	s.mu.Lock()
	probes, task := s.heldFlushProbes, s.flushHoldTask
	s.heldFlushProbes, s.flushHoldTask = nil, nil
	s.mu.Unlock()
	if task != nil {
		_ = s.base.CancelTask(ctx, task, processor.DefaultCancelTaskTimeout)
	}
	for _, probe := range probes {
		_ = s.pushDownstream(ctx, probe)
	}
}

// releaseSettledFlushProbes lets the held probes go once Flux has answered
// every Interrupt that owed a correction.
func (s *fluxSynth) releaseSettledFlushProbes(ctx context.Context) {
	s.mu.Lock()
	settled := len(s.heldFlushProbes) > 0 && !s.correctionPending()
	s.mu.Unlock()
	if settled {
		s.releaseFlushProbes(ctx)
	}
}

// OnAudioContextInterrupted ends the turn on the connection when the user cuts
// in, implementing tts.AudioContextInterrupter. An Interrupt ends the active
// turn without closing the connection, so the acoustic state Flux keeps across
// turns survives the interruption.
func (s *fluxSynth) OnAudioContextInterrupted(ctx context.Context, contextID string) {
	s.mu.Lock()
	var prefix string
	if s.played != nil && s.played.contextID == contextID {
		prefix = s.played.prefix
	}
	s.mu.Unlock()
	s.sendInterrupt(ctx, prefix)
}

// OnInterruption interrupts a turn Flux has finished that is still playing,
// implementing tts.InterruptionHandler. Flux generates faster than real time,
// so a turn it has finished can still be playing, and it still reports which of
// its words were played. Speech that must not be interrupted is left to play
// out.
func (s *fluxSynth) OnInterruption(ctx context.Context) {
	s.mu.Lock()
	sent := s.interruptSent
	s.interruptSent = false
	played := s.played
	var prefix string
	interrupt := !sent && played != nil && played.interruptible && s.playbackBacklog() > 0
	if interrupt {
		prefix = played.prefix
	}
	s.mu.Unlock()
	if interrupt {
		s.sendInterrupt(ctx, prefix)
		s.mu.Lock()
		s.interruptSent = false
		s.mu.Unlock()
	}
}

// playbackBacklog is how much of the audio pushed is still to play. The caller
// holds mu.
func (s *fluxSynth) playbackBacklog() time.Duration {
	return max(0, s.playoutEndsAt.Sub(s.now()))
}

// sendInterrupt sends an Interrupt with how much audio has played, to learn
// which words were heard. spokenPrefix names the message Flux's answer
// corrects, "" for none.
func (s *fluxSynth) sendInterrupt(ctx context.Context, spokenPrefix string) {
	s.mu.Lock()
	s.interruptSent = true
	s.mu.Unlock()
	if !s.Connected() {
		return
	}
	s.mu.Lock()
	offset := (s.audioPushed - s.playbackBacklog()).Truncate(time.Millisecond)
	msg := fluxTTSControl{Type: fluxTTSMsgInterrupt}
	// Flux ignores an offset that does not advance, but a bare Interrupt still
	// cancels the speech.
	advances := offset > s.lastInterruptOffset
	if advances {
		msg.PlaybackOffset = &fluxPlaybackOffset{Type: fluxPlaybackOffsetTimeMs, Value: offset.Milliseconds()}
		slog.Debug("deepgram flux tts: interrupt with a playback offset", "service", s.base.Name(), "offset", offset)
	} else {
		spokenPrefix = ""
	}
	s.pendingInterrupts = append(s.pendingInterrupts, spokenPrefix)
	s.mu.Unlock()

	if err := s.send(context.WithoutCancel(ctx), msg); err != nil {
		s.mu.Lock()
		if n := len(s.pendingInterrupts); n > 0 {
			s.pendingInterrupts = s.pendingInterrupts[:n-1]
		}
		s.mu.Unlock()
		slog.Error("deepgram flux tts: sending the Interrupt message failed", "service", s.base.Name(), "err", err)
		return
	}
	if advances {
		s.mu.Lock()
		s.lastInterruptOffset = offset
		s.mu.Unlock()
	}
}

// handleSpeechInterrupted rebases the playout clock on what Flux says was
// played, and corrects the assistant's interrupted message to the words Flux
// says were spoken.
func (s *fluxSynth) handleSpeechInterrupted(ctx context.Context, m *fluxTTSMessage) {
	s.mu.Lock()
	var prefix string
	if len(s.pendingInterrupts) > 0 {
		prefix = s.pendingInterrupts[0]
		s.pendingInterrupts = s.pendingInterrupts[1:]
	}
	slog.Debug("deepgram flux tts speech interrupted", "service", s.base.Name(),
		"speech_id", m.SpeechID, "audio_played_ms", m.AudioPlayedMs, "text_spoken", m.TextSpoken)
	if played, ok := m.AudioPlayedMs.(float64); ok {
		s.audioPushed = time.Duration(played * float64(time.Millisecond))
		s.playoutEndsAt = time.Time{}
	}
	s.mu.Unlock()
	textSpoken, ok := m.TextSpoken.(string)
	if prefix == "" || !ok {
		return
	}
	spoken := strings.TrimSpace(textSpoken)
	// Flux reports whole words only, so nothing reported does not mean nothing
	// was heard (a long token without spaces partly played, say).
	if spoken == "" {
		return
	}
	_ = s.pushDownstream(ctx, frames.NewLLMMessagesTransformFrame(correctInterruptedMessage(prefix, spoken)))
}

// correctInterruptedMessage is the rewrite that replaces the text of the
// interrupted assistant message, the one starting with prefix, with what was
// spoken of it. Only the latest assistant message is a candidate: a reply
// after it means the interrupted one is no longer the one to correct.
func correctInterruptedMessage(prefix, spoken string) func([]frames.Message) []frames.Message {
	return func(messages []frames.Message) []frames.Message {
		for i := len(messages) - 1; i >= 0; i-- {
			m := messages[i]
			if m.Role != frames.RoleAssistant || m.LLM != "" || !plainText(m) {
				continue
			}
			if strings.HasPrefix(strings.Join(strings.Fields(m.Text), " "), prefix) {
				out := slices.Clone(messages)
				out[i].Text = spoken
				return out
			}
			break
		}
		return messages
	}
}

// plainText reports whether a message's content is plain text.
func plainText(m frames.Message) bool {
	return len(m.Content) == 0 && (m.Text != "" || len(m.ToolCalls) == 0)
}

// Compile-time checks that the synthesizer answers to everything the base asks
// of a provider whose audio arrives on a receive loop of its own.
var (
	_ tts.ContextSynthesizer      = (*fluxSynth)(nil)
	_ tts.AudioFlusher            = (*fluxSynth)(nil)
	_ tts.AudioContextInterrupter = (*fluxSynth)(nil)
	_ tts.InterruptionHandler     = (*fluxSynth)(nil)
	_ tts.FramePushInterceptor    = (*fluxSynth)(nil)
	_ tts.Starter                 = (*fluxSynth)(nil)
	_ tts.Describer               = (*fluxSynth)(nil)
	_ tts.TrailingSpaceRequirer   = (*fluxSynth)(nil)
	_ tts.SettingsUpdater         = (*fluxSynth)(nil)
	_ tts.WebsocketService        = (*fluxSynth)(nil)
	_ settings.Updater            = (*FluxTTSSettings)(nil)
)
