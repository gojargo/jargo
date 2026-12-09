// Package genesys is the wsserver.Serializer for the AudioHook protocol
// (https://developer.genesys.cloud/devapps/audiohook), over which Genesys Cloud
// Contact Center streams a call's audio to a WebSocket server and takes audio
// back.
//
// AudioHook differs from the other telephony wires in three ways:
//
//   - Text and audio share the socket. Control messages are JSON in text
//     messages, and audio is raw PCMU (μ-law) in binary messages, mono for the
//     external channel (the customer) or stereo with the external channel on
//     the left and the internal one (the agent) on the right. Only the external
//     channel is passed to the pipeline.
//   - The server answers the protocol itself. Genesys opens the session with
//     open, keeps it alive with ping and ends it with close, and each needs a
//     reply (opened, pong, closed). Deserialize builds the reply and returns it
//     as a frames.OutputTransportMessageUrgentFrame, which travels down the
//     pipeline to the output transport and goes back out through Serialize, so
//     it is sent ahead of any audio queued for the caller.
//   - Genesys can pause the stream, for a hold or when asked with
//     CreatePauseRequest, and resume it. While it is paused, audio is dropped
//     both ways.
//
// Every message the serializer sends carries the protocol envelope: the
// version, a sequence number of its own, the last sequence number Genesys
// sent, the session id and the stream position Genesys last reported.
//
// The serializer raises an event for each control message Genesys sends (see
// EventOpen and the rest), carrying the message as a map[string]any. Numbers in
// it are json.Number. Register the handlers before the pipeline runs:
//
//	ser, err := genesys.New(genesys.Config{SupportedLanguages: []string{"en-US", "es-ES"}})
//	if err != nil {
//	    return err
//	}
//	event.On(ser.Events(), genesys.EventOpen, func(ctx context.Context, msg map[string]any) {
//	    slog.Info("call opened", "participant", ser.Participant())
//	})
//
// What the bot learns can be handed back to the Architect flow with
// SetOutputVariables, which the closed reply and the disconnect message carry.
// A session opened with Config.StartPaused starts once the pipeline asks for
// it:
//
//	worker.QueueFrame(frames.NewOutputTransportMessageUrgentFrame(ser.CreateResumeRequest()))
//
// Genesys limits how many messages it accepts, so send the audio in 200 ms
// messages: set the transport's AudioOut10msChunks to 20.
package genesys

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math"
	"strconv"
	"strings"
	"sync"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/jsonmsg"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/transport/wsserver"
	"github.com/google/uuid"
)

// Serializer implements wsserver.Serializer, and wsserver.MessageDeserializer
// to tell the audio, which comes as binary, from the control messages, which
// come as text.
var (
	_ wsserver.Serializer          = (*Serializer)(nil)
	_ wsserver.MessageDeserializer = (*Serializer)(nil)
)

// ProtocolVersion is the AudioHook protocol version the serializer speaks.
const ProtocolVersion = "2"

// sampleRate is the rate Genesys streams at, both ways, unless the
// configuration names another.
const sampleRate = 8000

// levelTrace is the level below debug that the most verbose logs go out at.
const levelTrace = slog.LevelDebug - 4

// keyType is the key naming what a message, a media entry or an entity is.
const keyType = "type"

// errTrailingData reports a text message holding more than one JSON value.
var errTrailingData = errors.New("invalid JSON: data after the value")

// MessageType is the type of an AudioHook message.
//
// The server sends pause and resume to ask Genesys to pause or resume the audio
// stream. Genesys sends paused and resumed when the stream actually pauses or
// resumes, whether the server asked or Genesys decided on its own.
type MessageType string

// The AudioHook message types.
const (
	MessageOpen       MessageType = "open"
	MessageOpened     MessageType = "opened"
	MessageClose      MessageType = "close"
	MessageClosed     MessageType = "closed"
	MessagePause      MessageType = "pause"
	MessagePaused     MessageType = "paused"
	MessageResume     MessageType = "resume"
	MessageResumed    MessageType = "resumed"
	MessageDiscarded  MessageType = "discarded"
	MessagePing       MessageType = "ping"
	MessagePong       MessageType = "pong"
	MessageUpdate     MessageType = "update"
	MessageEvent      MessageType = "event"
	MessageError      MessageType = "error"
	MessageDisconnect MessageType = "disconnect"
)

// Channel is the audio channel layout of a session.
type Channel string

// The channel layouts.
const (
	// ChannelExternal is the customer's audio alone, mono.
	ChannelExternal Channel = "external"
	// ChannelInternal is the agent's audio alone, mono.
	ChannelInternal Channel = "internal"
	// ChannelBoth is stereo: the external channel on the left and the internal
	// one on the right.
	ChannelBoth Channel = "both"
)

// MediaFormat is the encoding of the audio on the wire.
type MediaFormat string

// The media formats.
const (
	// MediaFormatPCMU is G.711 μ-law.
	MediaFormatPCMU MediaFormat = "PCMU"
	// MediaFormatL16 is 16-bit linear PCM. The session can be opened with it,
	// but its audio is not handled yet: it is dropped both ways with a warning.
	MediaFormatL16 MediaFormat = "L16"
)

// The events a Serializer raises, one per control message Genesys sends. Each
// carries the message, a map[string]any, and runs its handlers as tasks of
// their own:
//
//	event.On(ser.Events(), genesys.EventPaused,
//	    func(ctx context.Context, msg map[string]any) { … })
const (
	// EventOpen fires when Genesys opens the session.
	EventOpen = "on_open"
	// EventClose fires when Genesys closes the session.
	EventClose = "on_close"
	// EventPing fires when Genesys sends a ping.
	EventPing = "on_ping"
	// EventPaused fires when Genesys pauses the audio stream.
	EventPaused = "on_paused"
	// EventResumed fires when Genesys resumes the audio stream.
	EventResumed = "on_resumed"
	// EventUpdate fires when Genesys sends an update.
	EventUpdate = "on_update"
	// EventError fires when Genesys reports an error.
	EventError = "on_error"
	// EventDTMF fires when Genesys sends a DTMF digit.
	EventDTMF = "on_dtmf"
	// EventPause fires when Genesys pauses the audio stream, after EventPaused.
	//
	// Deprecated: Use EventPaused instead.
	EventPause = "on_pause"
)

// ErrMalformedMessage reports a control message that is JSON but not shaped as
// Genesys sends it.
var ErrMalformedMessage = errors.New("genesys: malformed message")

// ErrInvalidConfig reports a Config naming a channel layout or media format the
// protocol does not have.
var ErrInvalidConfig = errors.New("genesys: invalid config")

// Config configures the Genesys AudioHook serializer.
type Config struct {
	// Audio configures the conversion between the audio on the wire and the
	// rate the pipeline runs at. AudioInSampleRate is the rate of the audio
	// Genesys sends, and the rate the session is opened with; AudioOutSampleRate
	// is the rate of the audio sent to it. Both default to 8000 Hz.
	Audio wsserver.AudioConfig
	// Channel is the channel layout the session is opened with. Empty means
	// ChannelExternal. The open message Genesys sends replaces it with the
	// layout it actually streams.
	Channel Channel
	// MediaFormat is the audio format the session is opened with. Empty means
	// MediaFormatPCMU.
	MediaFormat MediaFormat
	// SupportedLanguages are the language codes the bot supports, such as
	// "en-US" and "es-ES", stated in the opened reply.
	SupportedLanguages []string
	// SelectedLanguage is the language code the bot uses by default, stated in
	// the opened reply.
	SelectedLanguage string
	// StartPaused asks Genesys to start the audio stream paused. Send
	// CreateResumeRequest to start it.
	StartPaused bool
}

// Serializer implements wsserver.Serializer for the Genesys AudioHook protocol,
// for one connection.
type Serializer struct {
	wsserver.BaseSerializer

	cfg    Config
	codec  *wsserver.Codec
	events event.Registry

	// mu guards the protocol state and the session metadata, which a caller
	// may read or set from outside the session's tasks.
	mu sync.Mutex
	// sessionID is the id every message carries: a random one until the open
	// message replaces it with its own.
	sessionID any
	// clientSeq is the last sequence number Genesys sent, as it sent it.
	clientSeq any
	serverSeq int
	isOpen    bool
	isPaused  bool
	// positionMicros is the stream position Genesys last reported, in whole
	// microseconds.
	positionMicros float64
	// channel is the channel layout, configured or read from the open message.
	channel Channel

	conversationID  string
	participant     map[string]any
	inputVariables  map[string]any
	outputVariables map[string]any
}

// New builds a Genesys AudioHook serializer. It fails with ErrInvalidConfig
// for a channel layout or media format the protocol does not have.
func New(cfg Config) (*Serializer, error) {
	if cfg.Channel == "" {
		cfg.Channel = ChannelExternal
	}
	if cfg.MediaFormat == "" {
		cfg.MediaFormat = MediaFormatPCMU
	}
	switch cfg.Channel {
	case ChannelExternal, ChannelInternal, ChannelBoth:
	default:
		return nil, fmt.Errorf("%w: channel %q", ErrInvalidConfig, cfg.Channel)
	}
	switch cfg.MediaFormat {
	case MediaFormatPCMU, MediaFormatL16:
	default:
		return nil, fmt.Errorf("%w: media format %q", ErrInvalidConfig, cfg.MediaFormat)
	}
	s := &Serializer{
		cfg:       cfg,
		codec:     wsserver.NewCodec(cfg.Audio, sampleRate),
		sessionID: uuid.NewString(),
		clientSeq: 0,
		channel:   cfg.Channel,
	}
	s.events.Register(EventOpen, false)
	s.events.Register(EventClose, false)
	s.events.Register(EventPing, false)
	s.events.Register(EventPaused, false)
	s.events.Register(EventResumed, false)
	s.events.Register(EventPause, false)
	s.events.Deprecate(EventPause, "genesys: on_pause is deprecated and will be removed. Use on_paused instead.")
	s.events.Register(EventUpdate, false)
	s.events.Register(EventError, false)
	s.events.Register(EventDTMF, false)
	return s, nil
}

// Events is the registry of events this serializer raises. See EventOpen and
// the events after it.
func (s *Serializer) Events() *event.Registry { return &s.events }

// Setup learns the pipeline's sample rate, so the audio Genesys sends can be
// converted to it and back.
func (s *Serializer) Setup(st processor.Setup) error {
	s.codec.Setup(st)
	return nil
}

// AudioInSampleRate is the sample rate of the audio Genesys sends, and the rate
// the session is opened with.
func (s *Serializer) AudioInSampleRate() int { return s.codec.AudioInSampleRate() }

// AudioOutSampleRate is the sample rate of the audio sent to Genesys.
func (s *Serializer) AudioOutSampleRate() int { return s.codec.AudioOutSampleRate() }

// Close releases the resamplers.
func (s *Serializer) Close() { s.codec.Close() }

// SessionID is the AudioHook session id: a random UUID until Genesys opens the
// session, and the id of its open message after.
func (s *Serializer) SessionID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if id, ok := s.sessionID.(string); ok {
		return id
	}
	return fmt.Sprint(s.sessionID)
}

// ConversationID is the Genesys conversation id from the open message, or empty
// before it.
func (s *Serializer) ConversationID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.conversationID
}

// IsOpen reports whether the AudioHook session is open.
func (s *Serializer) IsOpen() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.isOpen
}

// IsPaused reports whether Genesys has paused the audio stream.
func (s *Serializer) IsPaused() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.isPaused
}

// Participant is the caller's information (ani, dnis and so on) from the open
// message, as an update last replaced it, or nil before it.
func (s *Serializer) Participant() map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	return maps.Clone(s.participant)
}

// InputVariables are the custom variables the Architect flow passed in the open
// message, or nil when it passed none.
func (s *Serializer) InputVariables() map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	return maps.Clone(s.inputVariables)
}

// OutputVariables are the custom variables to send back to Genesys, or nil
// when none were set.
func (s *Serializer) OutputVariables() map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	return maps.Clone(s.outputVariables)
}

// SetOutputVariables sets the custom variables sent back to Genesys, replacing
// any set before. The closed reply and the disconnect message carry them, which
// makes them available to the Architect flow once the AudioHook action
// completes:
//
//	ser.SetOutputVariables(map[string]any{
//	    "intent":            "billing_inquiry",
//	    "customer_verified": true,
//	})
func (s *Serializer) SetOutputVariables(variables map[string]any) {
	s.mu.Lock()
	s.outputVariables = variables
	s.mu.Unlock()
	slog.Debug("genesys: output variables set", "variables", variables)
}

// formatPosition writes a stream position as an ISO 8601 duration, such as
// "PT1.500S".
func formatPosition(micros float64) string {
	return fmt.Sprintf("PT%.3fS", micros/1e6)
}

// maxPositionMicros bounds the stream position, in microseconds, to what a
// duration of up to 999999999 days holds.
const maxPositionMicros = 999999999 * 86400 * 1e6

// parsePosition reads an ISO 8601 duration of the form "PT<seconds>S" as whole
// microseconds. Any other form reads as zero. It fails for a position that is
// not a string, or that no duration can hold.
func parsePosition(position any) (float64, error) {
	text, ok := position.(string)
	if !ok {
		return 0, fmt.Errorf("%w: position is a %T, not a string", ErrMalformedMessage, position)
	}
	if len(text) < 3 || !strings.HasPrefix(text, "PT") || !strings.HasSuffix(text, "S") {
		return 0, nil
	}
	number := strings.TrimSpace(text[2 : len(text)-1])
	// A seconds value is decimal: hexadecimal reads as zero like any other
	// form that is not a number.
	if strings.ContainsAny(number, "xX") {
		return 0, nil
	}
	seconds, err := strconv.ParseFloat(number, 64)
	if err != nil && !errors.Is(err, strconv.ErrRange) {
		return 0, nil
	}
	if math.IsNaN(seconds) {
		return 0, nil
	}
	micros := math.RoundToEven(seconds * 1e6)
	if math.IsInf(micros, 0) || micros >= maxPositionMicros+86400*1e6 || micros < -maxPositionMicros {
		return 0, fmt.Errorf("%w: position %q is out of range", ErrMalformedMessage, text)
	}
	return micros, nil
}

// message builds a protocol message with the envelope every message carries,
// taking the next sequence number. Called with mu held.
func (s *Serializer) message(t MessageType, parameters map[string]any, includePosition bool) map[string]any {
	s.serverSeq++
	msg := map[string]any{
		"version":   ProtocolVersion,
		keyType:     string(t),
		"seq":       s.serverSeq,
		"clientseq": s.clientSeq,
		"id":        s.sessionID,
	}
	if includePosition {
		msg["position"] = formatPosition(s.positionMicros)
	}
	if parameters == nil {
		parameters = map[string]any{}
	}
	msg["parameters"] = parameters
	return msg
}

// CreateOpenedResponse builds the opened reply to the open message, stating
// the audio the session carries and, when given, the languages the bot
// supports and the one it selected. It opens the session, paused when
// startPaused asks Genesys to hold the stream until a resume.
//
// Deserialize sends it on its own when Genesys opens the session.
func (s *Serializer) CreateOpenedResponse(
	startPaused bool, supportedLanguages []string, selectedLanguage string,
) map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.openedResponse(startPaused, supportedLanguages, selectedLanguage)
}

// openedResponse is CreateOpenedResponse with mu held.
func (s *Serializer) openedResponse(
	startPaused bool, supportedLanguages []string, selectedLanguage string,
) map[string]any {
	var channels []string
	switch s.channel {
	case ChannelExternal:
		channels = []string{string(ChannelExternal)}
	case ChannelInternal:
		channels = []string{string(ChannelInternal)}
	case ChannelBoth:
		channels = []string{string(ChannelExternal), string(ChannelInternal)}
	}
	parameters := map[string]any{
		"startPaused": startPaused,
		"media": []map[string]any{{
			keyType:    "audio",
			"format":   string(s.cfg.MediaFormat),
			"channels": channels,
			"rate":     s.codec.AudioInSampleRate(),
		}},
	}
	if len(supportedLanguages) > 0 {
		parameters["supportedLanguages"] = supportedLanguages
	}
	if selectedLanguage != "" {
		parameters["selectedLanguage"] = selectedLanguage
	}

	// The opened reply carries no position.
	msg := s.message(MessageOpened, parameters, false)

	s.isOpen = true
	// Genesys holds the stream until a resume, then confirms with resumed.
	s.isPaused = startPaused

	slog.Debug("genesys: AudioHook session opened", "session_id", s.sessionID)
	return msg
}

// CreateClosedResponse builds the closed reply to the close message, carrying
// outputVariables, when there are any, back to the Architect flow. It closes
// the session.
//
// Deserialize sends it on its own when Genesys closes the session, with the
// variables SetOutputVariables set.
func (s *Serializer) CreateClosedResponse(outputVariables map[string]any) map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closedResponse(outputVariables)
}

// closedResponse is CreateClosedResponse with mu held.
func (s *Serializer) closedResponse(outputVariables map[string]any) map[string]any {
	var parameters map[string]any
	if len(outputVariables) > 0 {
		parameters = map[string]any{"outputVariables": outputVariables}
	}
	msg := s.message(MessageClosed, parameters, true)
	s.isOpen = false
	slog.Debug("genesys: AudioHook session closed", "session_id", s.sessionID)
	return msg
}

// CreatePongResponse builds the pong reply to a ping. Deserialize sends it on
// its own when Genesys pings.
func (s *Serializer) CreatePongResponse() map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.message(MessagePong, nil, true)
}

// CreatePauseRequest builds a pause message asking Genesys to pause the audio
// stream. Genesys answers with paused, which pauses the session.
func (s *Serializer) CreatePauseRequest() map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.message(MessagePause, nil, true)
}

// CreateResumeRequest builds a resume message asking Genesys to resume the
// audio stream. Genesys answers with resumed, which resumes the session. Send
// it to start a session opened with Config.StartPaused.
func (s *Serializer) CreateResumeRequest() map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.message(MessageResume, nil, true)
}

// CreateResumedResponse builds a resume message asking Genesys to resume the
// audio stream.
//
// Deprecated: Use CreateResumeRequest instead.
func (s *Serializer) CreateResumedResponse() map[string]any {
	slog.Warn("genesys: `Serializer.CreateResumedResponse` is deprecated and will be removed. " +
		"Use `Serializer.CreateResumeRequest` instead.")
	return s.CreateResumeRequest()
}

// CreateBargeInEvent builds the event telling Genesys the caller interrupted
// the bot, so it stops the audio it has queued. Serialize sends it on an
// interruption.
func (s *Serializer) CreateBargeInEvent() map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.bargeInEvent()
}

// bargeInEvent is CreateBargeInEvent with mu held.
func (s *Serializer) bargeInEvent() map[string]any {
	msg := s.message(MessageEvent, map[string]any{
		"entities": []map[string]any{{keyType: "barge_in", "data": map[string]any{}}},
	}, true)
	slog.Debug("genesys: barge-in event sent to Genesys")
	return msg
}

// CreateDisconnectMessage builds a disconnect message, which ends the session
// from this side. reason says why ("completed", "error"), and action what the
// flow does next ("transfer" to an agent, "finished"); outputVariables are
// carried after the action, and info, when given, is added.
//
// Serialize sends one with the reason "completed", the action "transfer" and
// the variables SetOutputVariables set when the pipeline ends.
func (s *Serializer) CreateDisconnectMessage(
	reason, action string, outputVariables map[string]any, info string,
) map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.disconnectMessage(reason, action, outputVariables, info)
}

// disconnectMessage is CreateDisconnectMessage with mu held.
func (s *Serializer) disconnectMessage(
	reason, action string, outputVariables map[string]any, info string,
) map[string]any {
	parameters := map[string]any{"reason": reason}
	out := map[string]any{"action": action}
	maps.Copy(out, outputVariables)
	parameters["outputVariables"] = out
	if info != "" {
		parameters["info"] = info
	}
	msg := s.message(MessageDisconnect, parameters, true)
	slog.Debug("genesys: AudioHook disconnect", "reason", reason, "action", action)
	return msg
}

// CreateErrorMessage builds an error message reporting code and message to
// Genesys, and whether the operation can be retried. It logs the error.
func (s *Serializer) CreateErrorMessage(code int, message string, retryable bool) map[string]any {
	s.mu.Lock()
	msg := s.message(MessageError, map[string]any{
		"code":      code,
		"message":   message,
		"retryable": retryable,
	}, true)
	s.mu.Unlock()
	slog.Error(fmt.Sprintf("genesys: AudioHook error: %d - %s", code, message))
	return msg
}

// Serialize converts an outbound frame to an AudioHook message. The end of the
// pipeline sends a disconnect message, every time it is asked; audio goes out as
// PCMU in a binary message, while the session is open and not paused; an
// interruption sends a barge-in event; and an application message goes out as
// JSON text when it is an AudioHook message, a map with a "version" key, and is
// dropped otherwise, RTVI included.
func (s *Serializer) Serialize(f frames.Frame) (wsserver.Message, error) {
	switch f.(type) {
	case *frames.EndFrame, *frames.CancelFrame:
		s.mu.Lock()
		msg := s.disconnectMessage("completed", "transfer", s.outputVariables, "")
		s.mu.Unlock()
		return wsserver.TextMessage(json.Marshal(msg))
	}
	switch fr := f.(type) {
	// Every kind of audio is sent the same way, so match the family rather
	// than each concrete frame.
	case frames.AudioFrame:
		return s.media(fr.AudioData())
	case *frames.InterruptionFrame:
		s.codec.ResetOut()
		s.mu.Lock()
		msg := s.bargeInEvent()
		s.mu.Unlock()
		return wsserver.TextMessage(json.Marshal(msg))
	case frames.OutputTransportMessage:
		if s.ShouldIgnoreFrame(f) {
			return wsserver.Message{}, nil
		}
		// Only an AudioHook message, which states the protocol version, goes on
		// this wire.
		if m, ok := fr.TransportMessage().(map[string]any); ok {
			if _, ok := m["version"]; ok {
				return wsserver.TextMessage(json.Marshal(m))
			}
		}
		return wsserver.Message{}, nil
	default:
		return wsserver.Message{}, nil
	}
}

// media converts outgoing audio to the wire rate and sends it as PCMU in a
// binary message. Audio is dropped while the session is closed or paused.
func (s *Serializer) media(a *frames.AudioRawData) (wsserver.Message, error) {
	s.mu.Lock()
	live := s.isOpen && !s.isPaused
	s.mu.Unlock()
	if !live {
		return wsserver.Message{}, nil
	}
	if s.cfg.MediaFormat != MediaFormatPCMU {
		slog.Warn("genesys: L16 format not yet fully implemented")
		return wsserver.Message{}, nil
	}
	ulaw, err := s.codec.Encode(a.Audio, a.SampleRate, wsserver.EncodingULaw)
	if err != nil {
		return wsserver.Message{}, err
	}
	if len(ulaw) == 0 {
		// The conversion has nothing to emit yet; no audio, no message.
		return wsserver.Message{}, nil
	}
	return wsserver.BinaryMessage(ulaw, nil)
}

// DeserializeMessage converts an AudioHook message to a frame: a binary message
// is audio, and a text message is a control message (see Deserialize).
//
// Audio becomes mono input audio at the pipeline's rate, from the external
// channel alone when the session is stereo. It is dropped while the session is
// closed or paused.
func (s *Serializer) DeserializeMessage(m wsserver.Message) (frames.Frame, error) {
	if m.Binary {
		return s.deserializeAudio(m.Data)
	}
	return s.Deserialize(m.Data)
}

// Deserialize converts an AudioHook text message, a JSON control message, to a
// frame. Audio comes as binary messages, which the transport hands to
// DeserializeMessage.
//
// The open, close and ping messages yield the reply to send back (opened,
// closed, pong) as a frames.OutputTransportMessageUrgentFrame. A dtmf message
// yields the keypress. Every other message yields no frame: paused and resumed
// pause and resume the session, update replaces the participant, and error is
// logged. Each raises its event. A message that is not JSON is logged and
// yields no frame. It fails with ErrMalformedMessage on a message whose fields
// are not the shape Genesys sends.
func (s *Serializer) Deserialize(data []byte) (frames.Frame, error) {
	parsed, err := decode(data)
	if err != nil {
		slog.Error("genesys: failed to parse AudioHook message", "err", err)
		return nil, nil //nolint:nilnil,nilerr // not a message, no frame
	}
	message, ok := parsed.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("%w: not a JSON object: %s", ErrMalformedMessage, data)
	}
	return s.handleControlMessage(message)
}

// deserializeAudio converts a binary message, which is the call's audio, to an
// audio frame at the pipeline's rate.
func (s *Serializer) deserializeAudio(data []byte) (frames.Frame, error) {
	s.mu.Lock()
	live, channel := s.isOpen && !s.isPaused, s.channel
	s.mu.Unlock()
	if !live {
		return nil, nil //nolint:nilnil // no audio while the session is not live
	}

	audio := data
	// Stereo interleaves the channels a byte each, external (left) first: keep
	// the external channel alone.
	if channel == ChannelBoth && len(data) > 0 {
		audio = make([]byte, 0, (len(data)+1)/2)
		for i := 0; i < len(data); i += 2 {
			audio = append(audio, data[i])
		}
	}

	if s.cfg.MediaFormat != MediaFormatPCMU {
		slog.Warn("genesys: L16 format not yet fully implemented")
		return nil, nil //nolint:nilnil // a format not handled yet
	}
	if len(audio) == 0 {
		return nil, nil //nolint:nilnil // no audio to carry
	}

	pcm, err := s.codec.Decode(audio, wsserver.EncodingULaw)
	if err != nil {
		return nil, err
	}
	if len(pcm) == 0 {
		// The conversion has nothing to emit yet: no frame.
		return nil, nil //nolint:nilnil // no audio to carry
	}
	return frames.NewInputAudioRawFrame(pcm, s.codec.SampleRate(), 1), nil
}

// handleControlMessage reads a control message, keeping its sequence number and
// position for the envelope of the messages sent after it, and dispatches it by
// type.
func (s *Serializer) handleControlMessage(message map[string]any) (frames.Frame, error) {
	msgType, present := message[keyType]
	if !present {
		msgType = ""
	}
	if err := s.trackClient(message); err != nil {
		return nil, err
	}

	switch msgType {
	case string(MessageOpen):
		return s.handleOpen(message)
	case string(MessageClose):
		return s.handleClose(message)
	case string(MessagePing):
		return s.handlePing(message)
	case string(MessagePaused):
		return s.handlePaused(message)
	case string(MessageResumed):
		return s.handleResumed(message)
	case string(MessageUpdate):
		return s.handleUpdate(message)
	case string(MessageError):
		return s.handleError(message)
	case "dtmf":
		return s.handleDTMF(message)
	default:
		logUnhandled(msgType, message)
		return nil, nil //nolint:nilnil // message carries no frame
	}
}

// trackClient keeps the sequence number and the stream position a control
// message carries, which the envelope of every message sent after it echoes.
// It fails for a position that cannot be read.
func (s *Serializer) trackClient(message map[string]any) error {
	s.mu.Lock()
	if seq, ok := message["seq"]; ok {
		s.clientSeq = seq
	} else {
		s.clientSeq = 0
	}
	s.mu.Unlock()

	position, ok := message["position"]
	if !ok {
		return nil
	}
	micros, err := parsePosition(position)
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.positionMicros = micros
	s.mu.Unlock()
	return nil
}

// logUnhandled logs a control message that yields nothing and changes
// nothing: discarded and the playback notices at debug, and a type the
// protocol does not have at warning.
func logUnhandled(msgType any, message map[string]any) {
	switch msgType {
	case string(MessageDiscarded):
		parameters, present := message["parameters"]
		if !present {
			parameters = map[string]any{}
		}
		slog.Debug("genesys: AudioHook discarded audio", "parameters", parameters)
	case "playback_started":
		slog.Debug("genesys: playback started (from Genesys)")
	case "playback_completed":
		slog.Debug("genesys: playback completed (from Genesys)")
	default:
		slog.Warn(fmt.Sprintf("genesys: unknown AudioHook message type: %v", msgType))
	}
}

// call raises an event carrying message.
func (s *Serializer) call(name string, message map[string]any) {
	s.events.Call(context.Background(), name, s, message)
}

// handleOpen reads the session's metadata from the open message (the session
// and conversation ids, the participant, the input variables and the channel
// layout Genesys streams) and answers with opened, built from the
// configuration.
func (s *Serializer) handleOpen(message map[string]any) (frames.Frame, error) {
	s.mu.Lock()
	if id, ok := message["id"]; ok {
		s.sessionID = id
	} else {
		s.sessionID = uuid.NewString()
	}
	sessionID := s.sessionID
	s.mu.Unlock()

	params, err := jsonmsg.Object(message, "parameters", ErrMalformedMessage)
	if err != nil {
		return nil, err
	}
	conversationID := params["conversationId"]

	s.mu.Lock()
	s.conversationID, _ = conversationID.(string)
	s.participant, _ = params["participant"].(map[string]any)
	s.inputVariables, _ = params["inputVariables"].(map[string]any)
	s.mu.Unlock()

	channel, err := mediaChannel(params["media"])
	if err != nil {
		return nil, err
	}
	if channel != "" {
		s.mu.Lock()
		s.channel = channel
		s.mu.Unlock()
	}

	ani := any("unknown")
	switch p := params["participant"].(type) {
	case map[string]any:
		if v, ok := p["ani"]; ok {
			ani = v
		}
	default:
		if jsonmsg.Truthy(p) {
			return nil, fmt.Errorf("%w: participant is a %T, not an object", ErrMalformedMessage, p)
		}
	}

	slog.Info(fmt.Sprintf("genesys: AudioHook open request: session=%v, conversation=%v, ani=%v",
		sessionID, conversationID, ani))

	s.call(EventOpen, message)

	s.mu.Lock()
	reply := s.openedResponse(s.cfg.StartPaused, s.cfg.SupportedLanguages, s.cfg.SelectedLanguage)
	s.mu.Unlock()
	return frames.NewOutputTransportMessageUrgentFrame(reply), nil
}

// mediaChannel reads the channel layout from the open message's media, a list
// whose first entry describes the audio, such as
// [{"type":"audio","format":"PCMU","channels":["external"],"rate":8000}]. It
// returns empty when the media states no layout.
func mediaChannel(media any) (Channel, error) {
	list, ok := media.([]any)
	if !ok || len(list) == 0 {
		return "", nil
	}
	audio, ok := list[0].(map[string]any)
	if !ok {
		return "", fmt.Errorf("%w: media entry is a %T, not an object", ErrMalformedMessage, list[0])
	}
	channels, present := audio["channels"]
	if !present {
		channels = []any{}
	}
	slog.Debug(fmt.Sprintf("genesys: audio config: format=%v, channels=%v, rate=%v",
		audio["format"], channels, audio["rate"]))
	names, ok := channels.([]any)
	if !ok {
		return "", nil
	}
	external, internal := false, false
	for _, name := range names {
		switch name {
		case string(ChannelExternal):
			external = true
		case string(ChannelInternal):
			internal = true
		}
	}
	switch {
	case external && internal:
		slog.Debug("genesys: stereo mode: extracting external channel")
		return ChannelBoth, nil
	case external:
		slog.Debug("genesys: mono mode: external channel")
		return ChannelExternal, nil
	case internal:
		slog.Debug("genesys: mono mode: internal channel")
		return ChannelInternal, nil
	default:
		return "", nil
	}
}

// handleClose closes the session and answers with closed, carrying the
// variables SetOutputVariables set.
func (s *Serializer) handleClose(message map[string]any) (frames.Frame, error) {
	params, err := jsonmsg.Object(message, "parameters", ErrMalformedMessage)
	if err != nil {
		return nil, err
	}
	reason, present := params["reason"]
	if !present {
		reason = "unknown"
	}
	slog.Info(fmt.Sprintf("genesys: Genesys closed the connection: %v", reason))

	s.mu.Lock()
	s.isOpen = false
	s.mu.Unlock()

	slog.Debug("genesys: sending closed response to Genesys")

	s.call(EventClose, message)

	s.mu.Lock()
	reply := s.closedResponse(s.outputVariables)
	s.mu.Unlock()
	return frames.NewOutputTransportMessageUrgentFrame(reply), nil
}

// handlePing answers a ping with pong, which keeps the connection alive.
func (s *Serializer) handlePing(message map[string]any) (frames.Frame, error) {
	slog.Log(context.Background(), levelTrace, "genesys: sending pong response to Genesys")

	s.call(EventPing, message)

	return frames.NewOutputTransportMessageUrgentFrame(s.CreatePongResponse()), nil
}

// handlePaused pauses the session: Genesys has paused the audio stream.
func (s *Serializer) handlePaused(message map[string]any) (frames.Frame, error) {
	s.mu.Lock()
	sessionID := s.sessionID
	s.isPaused = true
	s.mu.Unlock()
	slog.Info(fmt.Sprintf("genesys: AudioHook session paused: %v", sessionID))

	// Audio is dropped while paused, so what the resampler holds never plays.
	s.codec.ResetOut()

	s.call(EventPaused, message)
	s.call(EventPause, message)
	return nil, nil //nolint:nilnil // message carries no frame
}

// handleResumed resumes the session: Genesys has resumed the audio stream. Its
// parameters give the position where audio resumed (start) and how much audio
// Genesys discarded while paused (discarded).
func (s *Serializer) handleResumed(message map[string]any) (frames.Frame, error) {
	params, err := jsonmsg.Object(message, "parameters", ErrMalformedMessage)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	sessionID := s.sessionID
	s.isPaused = false
	s.mu.Unlock()
	slog.Info(fmt.Sprintf("genesys: AudioHook session resumed: %v, start=%v, discarded=%v",
		sessionID, params["start"], params["discarded"]))

	s.call(EventResumed, message)
	return nil, nil //nolint:nilnil // message carries no frame
}

// handleUpdate takes the participant an update carries, which replaces the one
// the open message gave.
func (s *Serializer) handleUpdate(message map[string]any) (frames.Frame, error) {
	params, err := jsonmsg.Object(message, "parameters", ErrMalformedMessage)
	if err != nil {
		return nil, err
	}
	if p, ok := params["participant"]; ok {
		participant, _ := p.(map[string]any)
		s.mu.Lock()
		s.participant = participant
		s.mu.Unlock()
	}
	slog.Debug("genesys: AudioHook update received", "parameters", params)

	s.call(EventUpdate, message)
	return nil, nil //nolint:nilnil // message carries no frame
}

// handleError logs the error Genesys reports.
func (s *Serializer) handleError(message map[string]any) (frames.Frame, error) {
	params, err := jsonmsg.Object(message, "parameters", ErrMalformedMessage)
	if err != nil {
		return nil, err
	}
	code, present := params["code"]
	if !present {
		code = 0
	}
	text, present := params["message"]
	if !present {
		text = "Unknown error"
	}
	slog.Error(fmt.Sprintf("genesys: AudioHook error from Genesys: %v - %v", code, text))

	s.call(EventError, message)
	return nil, nil //nolint:nilnil // message carries no frame
}

// handleDTMF converts a keypress to a frame. A message without a digit is
// logged and yields no frame, as does a digit that is not a keypad key.
func (s *Serializer) handleDTMF(message map[string]any) (frames.Frame, error) {
	params, err := jsonmsg.Object(message, "parameters", ErrMalformedMessage)
	if err != nil {
		return nil, err
	}
	digit := params["digit"]
	if !jsonmsg.Truthy(digit) {
		slog.Warn("genesys: DTMF message received without digit")
		return nil, nil //nolint:nilnil // not a keypress
	}
	slog.Info(fmt.Sprintf("genesys: DTMF received: %v", digit))

	s.call(EventDTMF, message)

	if text, ok := digit.(string); ok {
		if key := frames.KeypadEntry(text); key.Valid() {
			return frames.NewInputDTMFFrame(key), nil
		}
	}
	slog.Warn(fmt.Sprintf("genesys: invalid DTMF digit: %v", digit))
	return nil, nil //nolint:nilnil // not a keypress
}

// decode parses a whole text message as one JSON value, numbers kept as
// json.Number so that each is echoed and handed on as Genesys wrote it.
func decode(data []byte) (any, error) {
	var parsed any
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := decoder.Decode(&parsed); err != nil {
		return nil, err
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return nil, errTrailingData
	}
	return parsed, nil
}
