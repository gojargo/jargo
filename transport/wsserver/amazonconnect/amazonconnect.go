// Package amazonconnect is the wsserver.Serializer for Amazon Connect's
// agent-to-agent (A2A) protocol, which lets a pipeline act as an external AI
// agent that Amazon Connect hands a contact to. It supports voice contacts,
// with audio streaming, and chat contacts.
//
// Amazon Connect opens a WebSocket to the agent's server and exchanges A2A
// JSON-RPC frames over it. On voice, caller audio arrives as base64 linear PCM
// and the agent streams its spoken response back as audio artifacts. On chat,
// Connect opens a new connection for each customer message, sends the
// conversation history again in INIT_SESSION, and the agent replies with text
// artifacts. Every response is a task: an artifact, a tracing span, then a
// terminal status update.
//
// An agent can also work for Connect's own AI agent instead of talking to the
// customer (interaction mode "DELEGATE"): Connect sends one text request, with
// no readiness event, and the agent's reply is the result it returns to the
// orchestrator.
//
// To serve Connect from a WebSocket server:
//
//   - Reject the upgrade unless the bearer token Connect sends matches your API
//     key, and echo the A2A-Extensions header (ExtensionURI) on accept.
//   - Build a Serializer with New and feed it the first message, which is
//     INIT_SESSION, yourself. Send the reply TakeRawReply finds on the socket.
//     IsAudioSession then tells you whether to build a voice or a chat
//     pipeline.
//   - Give the serializer to a wsserver transport. It follows each response
//     from the frames the transport writes, so the pipeline needs no extra
//     processor. The traces record the customer's words from the
//     frames.LLMContextUserTurnFrame that the user aggregator broadcasts.
//   - Output is dropped until Connect reports the channel ready
//     (CHANNEL_STATE READY), so start the conversation, for example the
//     greeting, from an EventReady handler.
//   - On voice, turn the transport's AudioOutAutoSilence off: its silence
//     filler would otherwise open response tasks that never close. Connect
//     also requires cumulative audio to be delivered at or ahead of realtime,
//     so send audio faster than the transport's realtime pacing (for example
//     with AudioOutSkipPacing). TTS services that timestamp their words write
//     them at playback time, so the faster the audio is sent, the more of the
//     end of a response's words arrive after its stop and are left out of its
//     trace.
//   - To end the conversation, push FinishMessage (FinishComplete or
//     FinishEscalate); to fail it, push ErrorMessage. Close the socket with
//     code 1012 when restarting the server so Connect reconnects a voice
//     session once, and never close it mid-session to end a conversation.
//
// For example, in an HTTP handler, once the bearer token is checked:
//
//	conn, err := wsserver.AcceptConn(w, r, params)
//	if err != nil {
//	    return err
//	}
//	ser, err := amazonconnect.New(amazonconnect.Config{AgentName: "booking-agent"})
//	if err != nil {
//	    return err
//	}
//	_, first, err := conn.Read(ctx) // INIT_SESSION
//	if err != nil {
//	    return err
//	}
//	fs, err := ser.Deserialize(first)
//	if err != nil {
//	    return err
//	}
//	if err := conn.Write(ctx, websocket.MessageText, []byte(amazonconnect.TakeRawReply(fs))); err != nil {
//	    return err
//	}
//	event.OnSignal(ser.Events(), amazonconnect.EventReady, func(ctx context.Context) {
//	    worker.QueueFrame(frames.NewTTSSpeakFrame("Hello, how can I help?"))
//	})
//	t := wsserver.NewTransport(conn, ser, params)
//	// Build a voice pipeline around t when ser.IsAudioSession(), a chat one
//	// otherwise.
//
// The audio is linear PCM, 16-bit, mono, at 8, 16 or 24 kHz. The rates are
// negotiated in INIT_SESSION, and the serializer converts to and from the
// pipeline's rates.
//
// Protocol reference:
//   - https://docs.aws.amazon.com/connect/latest/devguide/a2a-developer-guide.html
//   - https://docs.aws.amazon.com/connect/latest/adminguide/a2a-external-server.html
package amazonconnect

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/jsonmsg"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/transport/wsserver"
	"github.com/google/uuid"
)

// Serializer implements wsserver.Serializer.
var _ wsserver.Serializer = (*Serializer)(nil)

// ExtensionURI is the value of the A2A-Extensions header. Echo it on the
// WebSocket upgrade.
const ExtensionURI = "https://docs.aws.amazon.com/connect/a2a/ext/v1"

// eventTypeKey is the metadata key naming the event a message carries.
const eventTypeKey = ExtensionURI + "/eventType"

// The interaction modes INIT_SESSION names.
const (
	// InteractionHandoff is the mode in which the agent talks to the customer.
	InteractionHandoff = "HANDOFF"
	// InteractionDelegate is the mode in which the agent handles actions behind
	// the scenes for Connect's own AI agent.
	InteractionDelegate = "DELEGATE"
)

// The finish types of FinishMessage that Connect routes on.
const (
	// FinishComplete finishes a conversation whose request is fulfilled.
	FinishComplete = "COMPLETE"
	// FinishEscalate finishes a conversation that needs a human.
	FinishEscalate = "ESCALATE"
)

// The error categories of ErrorMessage.
const (
	// ErrorCategoryDependencyFailure reports a dependency that failed.
	ErrorCategoryDependencyFailure = "DEPENDENCY_FAILURE"
	// ErrorCategoryInternalError reports a failure of the agent itself.
	ErrorCategoryInternalError = "INTERNAL_ERROR"
	// ErrorCategoryTimeout reports an operation that timed out.
	ErrorCategoryTimeout = "TIMEOUT"
	// ErrorCategoryBadRequest reports a request the agent cannot handle.
	ErrorCategoryBadRequest = "BAD_REQUEST"
)

// The defaults of Config.
const (
	// DefaultAgentName is the agent name reported in tracing spans when
	// Config.AgentName is empty.
	DefaultAgentName = "jargo-agent"
	// DefaultSilenceMessage is the user message added on chat when Connect
	// reports extended silence and Config.SilenceMessage is empty.
	DefaultSilenceMessage = "(The customer has been silent. Check whether they are still there.)"
	// DefaultMaxAudioChunkBytes is the largest audio payload per frame when
	// Config.MaxAudioChunkBytes is zero.
	DefaultMaxAudioChunkBytes = 8000
)

// supportedRates are the audio sample rates Connect streams at.
var supportedRates = []int{8000, 16000, 24000} //nolint:gochecknoglobals // a constant list

// emptyUserInput is the text Connect sends when the customer said nothing.
const emptyUserInput = "<EMPTY_USER_INPUT>"

// The keys of transport messages that carry serializer commands through the
// pipeline.
const (
	keyRaw    = "connect_a2a_raw"
	keyFinish = "connect_a2a_finish"
	keyFail   = "connect_a2a_fail"
)

// The names of the protocol's fields that several frames carry.
const (
	fieldAttributes = "attributes"
	fieldCode       = "code"
	fieldContextID  = "contextId"
	fieldData       = "data"
	fieldMediaType  = "mediaType"
	fieldMessage    = "message"
	fieldMetadata   = "metadata"
	fieldName       = "name"
	fieldParts      = "parts"
	fieldReason     = "reason"
	fieldStatus     = "status"
	fieldType       = "type"
	// mediaTypeJSON is the media type of a part carrying JSON data.
	mediaTypeJSON = "application/json"
)

// traceScope is the instrumentation scope the tracing spans are reported under.
const traceScope = "jargo.amazonconnect"

// The events a Serializer raises. Each runs its handlers as tasks of their own.
// Register the handlers before the pipeline runs:
//
//	event.On(ser.Events(), amazonconnect.EventText,
//	    func(ctx context.Context, text amazonconnect.Text) { … })
const (
	// EventInitSession fires when Connect sends INIT_SESSION. It carries the
	// initSession payload, a map[string]any whose numbers are json.Number.
	EventInitSession = "on_init_session"
	// EventReady fires when the customer channel is live and the agent may
	// start speaking. It carries nothing.
	EventReady = "on_ready"
	// EventText fires when the customer sends a chat message, or says nothing.
	// It carries a Text.
	EventText = "on_text"
	// EventInterruption fires when Connect reports a barge-in or a keypress. It
	// carries the interruption as Connect sent it, usually a map[string]any.
	EventInterruption = "on_interruption"
	// EventError fires when Connect sends an informational error. It carries
	// the error's data as Connect sent it, usually a map[string]any.
	EventError = "on_error"
)

// Text is what EventText carries.
type Text struct {
	// Text is the customer's chat message, or Connect's empty-input marker
	// when Silence is set.
	Text string
	// Silence reports that the customer said nothing.
	Silence bool
}

// ErrInvalidConfig reports a Config the serializer cannot work with.
var ErrInvalidConfig = errors.New("amazonconnect: invalid config")

// ErrUnsupportedSampleRate reports an audio output rate, proposed by Connect or
// preferred by the configuration, that Connect does not stream at.
var ErrUnsupportedSampleRate = errors.New("amazonconnect: unsupported audio sample rate")

// ErrMalformedMessage reports a message whose fields are not the shape the
// protocol sends. A request from Connect shaped so is answered with a JSON-RPC
// error rather than failing; a serializer command shaped so fails Serialize.
var ErrMalformedMessage = errors.New("amazonconnect: malformed message")

// Config configures the Amazon Connect serializer.
type Config struct {
	// AgentName is the agent name reported in tracing spans. Empty means
	// DefaultAgentName.
	AgentName string
	// Model is the model name reported in tracing spans, if any.
	Model string
	// PreferredOutputRate counter-proposes this sample rate (8000, 16000 or
	// 24000 Hz) for the audio sent to Connect. Zero accepts the rate Connect
	// proposes.
	PreferredOutputRate int
	// SilenceMessage is the user message added when Connect reports extended
	// silence on chat, so the agent can prompt the customer again. Empty means
	// DefaultSilenceMessage.
	SilenceMessage string
	// MaxAudioChunkBytes is the largest audio payload per frame. Audio is not
	// fragmented, so each chunk must fit one WebSocket frame. It must be a
	// positive even number of bytes, so a chunk holds whole samples; zero
	// means DefaultMaxAudioChunkBytes.
	MaxAudioChunkBytes int
	// Audio configures the conversion between the audio on the wire and the
	// rates the pipeline runs at. INIT_SESSION negotiates the wire rates and
	// replaces the ones given here; until it does, a rate left at zero passes
	// the audio through unconverted.
	Audio wsserver.AudioConfig
}

// FinishMessage builds a frame that hands the conversation back to the
// orchestrating Connect AI agent. Push it downstream to the transport output.
// finishType must be one of the session's SupportedFinishTypes, typically
// FinishComplete when the request is fulfilled or FinishEscalate when a human
// is needed; reason says why the agent is finishing, which the orchestrator
// uses to continue the contact. The serializer sends nothing else on the
// session afterwards.
func FinishMessage(finishType, reason string) *frames.OutputTransportMessageFrame {
	return frames.NewOutputTransportMessageFrame(map[string]any{
		keyFinish: map[string]any{fieldType: finishType, fieldReason: reason},
	})
}

// ErrorMessage builds a frame that fails the current task with a structured
// error. A failed task ends the collaboration, and the contact returns to the
// error branch of the contact flow.
//
// code is an HTTP-style code (408 timeout, 424 dependency failure, 400 bad
// request, 500 internal), reason a human-readable reason, and category one of
// the ErrorCategory constants.
func ErrorMessage(code int, reason, category string) *frames.OutputTransportMessageFrame {
	return frames.NewOutputTransportMessageFrame(map[string]any{
		keyFail: map[string]any{"errorCode": code, "errorReason": reason, "errorCategory": category},
	})
}

// IsInitSession reports whether a decoded JSON-RPC message is Connect's
// INIT_SESSION request.
func IsInitSession(message map[string]any) bool {
	params, err := path(message, "params", fieldMessage)
	if err != nil {
		return false
	}
	method, err := path(message, "method")
	if err != nil || method != "SendMessage" {
		return false
	}
	event, err := path(params, fieldMetadata, eventTypeKey)
	if err != nil || event != "INIT_SESSION" {
		return false
	}
	parts, err := path(params, fieldParts)
	if err != nil {
		return false
	}
	first, ok := index(parts, 0)
	if !ok {
		return false
	}
	init, err := path(first, fieldData, "initSession")
	if err != nil {
		return false
	}
	_, ok = init.(map[string]any)
	return ok
}

// HistoryToMessages converts the conversation history from INIT_SESSION, a
// Serializer's History, to LLM context messages: a user or assistant message
// with the text of each A2A message, oldest first. A message with no text is
// left out.
func HistoryToMessages(history []map[string]any) []frames.Message {
	var messages []frames.Message
	for _, item := range history {
		var text strings.Builder
		parts, _ := item[fieldParts].([]any)
		for _, p := range parts {
			part, _ := p.(map[string]any)
			t, _ := part["text"].(string)
			text.WriteString(t)
		}
		if text.Len() == 0 {
			continue
		}
		role := frames.RoleAssistant
		if item["role"] == "ROLE_USER" {
			role = frames.RoleUser
		}
		messages = append(messages, frames.Message{Role: role, Text: text.String()})
	}
	return messages
}

// TakeRawReply returns the JSON text of the protocol reply among the frames
// Deserialize returned, or "" when none of them is one.
//
// Deserialize answers INIT_SESSION with a frames.OutputTransportMessageUrgentFrame
// in its list. When the application feeds the first message itself, it sends
// this text on the socket directly.
func TakeRawReply(fs []frames.Frame) string {
	for _, f := range fs {
		urgent, ok := f.(*frames.OutputTransportMessageUrgentFrame)
		if !ok {
			continue
		}
		message, ok := urgent.Message.(map[string]any)
		if !ok {
			continue
		}
		if raw, ok := message[keyRaw].(string); ok && raw != "" {
			return raw
		}
	}
	return ""
}

// firing is an event raised while the serializer's lock was held, fired once
// it is released.
type firing struct {
	name string
	args []any
}

// Serializer implements wsserver.Serializer for Amazon Connect's A2A protocol,
// for one session, voice or chat.
//
// It handles session initialization and audio-format negotiation, drops output
// until Connect reports the channel ready, converts audio in both directions,
// closes interrupted and completed responses, and emits the tracing span that
// Connect requires for each response, with a child span for every tool call
// the response made.
type Serializer struct {
	wsserver.BaseSerializer

	cfg    Config
	codec  *wsserver.Codec
	events event.Registry

	// mu guards everything below, which a caller may read from outside the
	// session's tasks.
	mu sync.Mutex
	// fired holds the events raised during the call holding mu.
	fired []firing

	contextID            any
	instanceARN          string
	contactARN           string
	supportedFinishTypes []string
	interactionMode      string
	contactContext       map[string]any
	history              []map[string]any
	audioSession         bool
	ready                bool
	finished             bool
	traceparent          string
	userText             string
	// cancelledThrough is the id of the newest withdrawn eager turn's cancel
	// frame.
	cancelledThrough uint64
	runningTools     map[string]*tool
	response         *response
	// playbackEnd is when the caller finishes hearing the audio sent.
	playbackEnd time.Time
	fragments   map[any]map[any]any
}

// New builds an Amazon Connect serializer. It fails with ErrInvalidConfig for a
// MaxAudioChunkBytes that is negative or odd.
func New(cfg Config) (*Serializer, error) {
	if cfg.MaxAudioChunkBytes == 0 {
		cfg.MaxAudioChunkBytes = DefaultMaxAudioChunkBytes
	}
	if cfg.MaxAudioChunkBytes <= 0 || cfg.MaxAudioChunkBytes%2 != 0 {
		return nil, fmt.Errorf("%w: MaxAudioChunkBytes must be a positive even number of bytes, got %d",
			ErrInvalidConfig, cfg.MaxAudioChunkBytes)
	}
	if cfg.AgentName == "" {
		cfg.AgentName = DefaultAgentName
	}
	if cfg.SilenceMessage == "" {
		cfg.SilenceMessage = DefaultSilenceMessage
	}
	s := &Serializer{
		cfg:             cfg,
		codec:           wsserver.NewCodec(cfg.Audio, 0),
		interactionMode: InteractionHandoff,
		runningTools:    map[string]*tool{},
		fragments:       map[any]map[any]any{},
	}
	s.events.Register(EventInitSession, false)
	s.events.Register(EventReady, false)
	s.events.Register(EventText, false)
	s.events.Register(EventInterruption, false)
	s.events.Register(EventError, false)
	return s, nil
}

// Events is the registry of events this serializer raises. See
// EventInitSession and the events after it.
func (s *Serializer) Events() *event.Registry { return &s.events }

// Setup learns the pipeline's sample rate, which the audio Connect sends is
// converted to.
func (s *Serializer) Setup(st processor.Setup) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.codec.Setup(st)
	return nil
}

// Close releases the resamplers.
func (s *Serializer) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.codec.Close()
}

// AudioInSampleRate is the sample rate of the audio Connect sends, as
// INIT_SESSION negotiated it, or zero before it.
func (s *Serializer) AudioInSampleRate() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.codec.AudioInSampleRate()
}

// AudioOutSampleRate is the sample rate of the audio sent to Connect, as
// INIT_SESSION negotiated it, or zero before it.
func (s *Serializer) AudioOutSampleRate() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.codec.AudioOutSampleRate()
}

// ContextID is the A2A session (context) id, set by INIT_SESSION, or "" before
// it.
func (s *Serializer) ContextID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch id := s.contextID.(type) {
	case nil:
		return ""
	case string:
		return id
	default:
		return fmt.Sprint(id)
	}
}

// InstanceARN is the ARN of the Connect instance the session belongs to.
func (s *Serializer) InstanceARN() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.instanceARN
}

// ContactARN is the ARN of the Connect contact the session belongs to.
func (s *Serializer) ContactARN() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.contactARN
}

// ContactContext is the customer address, system address and channel, when
// Connect shares them, or nil.
func (s *Serializer) ContactContext() map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.contactContext
}

// History is the prior conversation turns sent in INIT_SESSION, oldest first,
// as A2A messages. HistoryToMessages converts them for an LLM context.
func (s *Serializer) History() []map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.history
}

// SupportedFinishTypes is the finish types the orchestrator can route on.
func (s *Serializer) SupportedFinishTypes() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.supportedFinishTypes)
}

// InteractionMode is InteractionHandoff when the agent talks to the customer,
// and InteractionDelegate when it works for the orchestrator.
func (s *Serializer) InteractionMode() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.interactionMode
}

// IsDelegated reports whether the agent handles actions behind the scenes for
// Connect's own AI agent. The customer then never reaches the agent: each
// request is one text message, and the reply is the result returned to the
// orchestrator.
func (s *Serializer) IsDelegated() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.isDelegated()
}

// isDelegated is IsDelegated with mu held.
func (s *Serializer) isDelegated() bool { return s.interactionMode == InteractionDelegate }

// IsAudioSession reports whether Connect negotiated audio streaming (voice)
// rather than text (chat).
func (s *Serializer) IsAudioSession() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.audioSession
}

// IsReady reports whether Connect reported the customer channel live.
func (s *Serializer) IsReady() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ready
}

// SetTraceContext sets the W3C traceparent header Connect sent on the WebSocket
// upgrade, which the tracing spans are parented to. Empty generates trace ids
// locally.
func (s *Serializer) SetTraceContext(traceparent string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.traceparent = traceparent
}

// fire raises an event once mu is released. Called with mu held.
func (s *Serializer) fire(name string, args ...any) {
	s.fired = append(s.fired, firing{name: name, args: args})
}

// unlock releases mu and fires the events raised while it was held.
func (s *Serializer) unlock() {
	fired := s.fired
	s.fired = nil
	s.mu.Unlock()
	for _, f := range fired {
		s.events.Call(context.Background(), f.name, s, f.args...)
	}
}

// ------------------------------------------------------------------- inbound

// Deserialize converts an A2A JSON-RPC frame from Connect to the frames it
// carries: input audio for caller audio, a frames.LLMMessagesAppendFrame that
// runs the LLM for a chat customer message, one frames.InputDTMFFrame per key
// of a keypad entry, a frames.OutputTransportMessageUrgentFrame carrying a
// protocol reply, or none for the events handled internally.
//
// A frame that is not a JSON object, names a method other than SendMessage, or
// whose fields are malformed is answered with a JSON-RPC error reply. It fails
// with ErrUnsupportedSampleRate when INIT_SESSION negotiates an output rate
// Connect does not stream at.
func (s *Serializer) Deserialize(data []byte) ([]frames.Frame, error) {
	s.mu.Lock()
	defer s.unlock()
	return s.deserialize(data)
}

// deserialize is Deserialize with mu held.
func (s *Serializer) deserialize(data []byte) ([]frames.Frame, error) {
	parsed, err := decode(data)
	request, ok := parsed.(map[string]any)
	if err != nil || !ok {
		return oneFrame(errorReply(nil, -32700, "PARSE_ERROR", "Frame is not a JSON object"))
	}
	if method, ok := request["method"]; ok && method != "SendMessage" {
		return oneFrame(errorReply(request["id"], -32601, "METHOD_NOT_FOUND",
			"Unknown method "+valueText(method)))
	}
	fs, err := s.handle(request)
	if errors.Is(err, ErrMalformedMessage) {
		slog.Warn("amazonconnect: malformed request from Connect", "err", err)
		return oneFrame(errorReply(request["id"], -32602, "INVALID_PARAMS", "Request fields are malformed"))
	}
	return fs, err
}

// handle dispatches a SendMessage request by the event its message carries.
func (s *Serializer) handle(request map[string]any) ([]frames.Frame, error) {
	var message any
	if params := request["params"]; jsonmsg.Truthy(params) {
		p, ok := params.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("%w: params is a %T, not an object", ErrMalformedMessage, params)
		}
		message = p[fieldMessage]
	}
	if message == nil {
		if e, ok := request["error"]; ok {
			slog.Error(fmt.Sprintf("amazonconnect: JSON-RPC error from Connect: %v", e))
		}
		return nil, nil
	}
	msg, ok := message.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("%w: message is a %T, not an object", ErrMalformedMessage, message)
	}
	if contextID := msg[fieldContextID]; jsonmsg.Truthy(contextID) {
		s.contextID = contextID
	}
	var eventType any
	if metadata := msg[fieldMetadata]; jsonmsg.Truthy(metadata) {
		m, ok := metadata.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("%w: metadata is a %T, not an object", ErrMalformedMessage, metadata)
		}
		eventType = m[eventTypeKey]
	}
	var part any = map[string]any{}
	if parts := msg[fieldParts]; jsonmsg.Truthy(parts) {
		list, ok := parts.([]any)
		if !ok {
			return nil, fmt.Errorf("%w: parts is a %T, not a list", ErrMalformedMessage, parts)
		}
		part = list[0]
	}
	return s.handleEvent(eventType, part, request["id"])
}

// handleEvent handles the event a message names, or its content when it names
// none of them.
func (s *Serializer) handleEvent(eventType, part, rpcID any) ([]frames.Frame, error) {
	switch eventType {
	case "FRAGMENT":
		fragment, err := path(part, fieldData, "fragment")
		if err != nil {
			return nil, err
		}
		return s.handleFragment(fragment)
	case "INIT_SESSION":
		init, err := object(path(part, fieldData, "initSession"))
		if err != nil {
			return nil, err
		}
		return s.handleInit(init, rpcID)
	case "CHANNEL_STATE":
		state, err := object(path(part, fieldData, "channelState"))
		if err != nil {
			return nil, err
		}
		if state["state"] == "READY" {
			s.ready = true
			s.fire(EventReady)
		}
		return nil, nil
	case "INTERRUPTION":
		interruption, err := path(part, fieldData, "interruption")
		if err != nil {
			return nil, err
		}
		s.fire(EventInterruption, interruption)
		return nil, nil
	case "DTMF_INPUT_COMPLETE":
		return s.handleDTMF(part)
	case "ERROR":
		p, err := object(part, nil)
		if err != nil {
			return nil, err
		}
		slog.Warn(fmt.Sprintf("amazonconnect: informational error from Connect: %v", p[fieldData]))
		s.fire(EventError, p[fieldData])
		return nil, nil
	default:
		return s.handleContent(part, rpcID)
	}
}

// handleDTMF converts a keypad entry to one keypress per key, and records it as
// what the customer said.
func (s *Serializer) handleDTMF(part any) ([]frames.Frame, error) {
	v, err := path(part, fieldData, "dtmfInputComplete", "inputString")
	if err != nil {
		return nil, err
	}
	digits, ok := v.(string)
	if !ok {
		return nil, fmt.Errorf("%w: inputString is a %T, not a string", ErrMalformedMessage, v)
	}
	s.userText = digits
	var fs []frames.Frame
	for _, digit := range digits {
		if key := frames.KeypadEntry(string(digit)); key.Valid() {
			fs = append(fs, frames.NewInputDTMFFrame(key))
		}
	}
	return fs, nil
}

// handleContent converts the content of a message that names no event: caller
// audio, or a customer's chat message.
func (s *Serializer) handleContent(part, rpcID any) ([]frames.Frame, error) {
	p, err := object(part, nil)
	if err != nil {
		return nil, err
	}
	if raw, ok := p["raw"]; ok {
		mediaType := ""
		if v, ok := p[fieldMediaType]; ok {
			if mediaType, ok = v.(string); !ok {
				return nil, fmt.Errorf("%w: mediaType is a %T, not a string", ErrMalformedMessage, v)
			}
		}
		if strings.HasPrefix(mediaType, "audio/") {
			return s.handleAudio(raw, rpcID)
		}
	}
	if v, ok := p["text"]; ok {
		text, ok := v.(string)
		if !ok {
			return nil, fmt.Errorf("%w: text is a %T, not a string", ErrMalformedMessage, v)
		}
		// A silence event starts a turn with no customer words.
		silence := text == emptyUserInput
		content := text
		s.userText = text
		if silence {
			s.userText = ""
			content = s.cfg.SilenceMessage
		}
		s.fire(EventText, Text{Text: text, Silence: silence})
		f := frames.NewLLMMessagesAppendFrame([]frames.Message{{Role: frames.RoleUser, Text: content}})
		f.RunLLM = true
		return []frames.Frame{f}, nil
	}
	return nil, nil
}

// handleAudio converts caller audio to input audio at the pipeline's rate.
func (s *Serializer) handleAudio(raw, rpcID any) ([]frames.Frame, error) {
	encoded, ok := raw.(string)
	if !ok {
		return nil, fmt.Errorf("%w: raw is a %T, not a string", ErrMalformedMessage, raw)
	}
	pcm, err := decodeLenientBase64(encoded)
	if err != nil {
		return oneFrame(errorReply(rpcID, -32602, "INVALID_PARAMS", "Audio is not valid base64"))
	}
	audio, err := s.codec.Decode(pcm, wsserver.EncodingLinear)
	if err != nil {
		return nil, err
	}
	if len(audio) == 0 {
		return nil, nil
	}
	return []frames.Frame{frames.NewInputAudioRawFrame(audio, s.codec.SampleRate(), 1)}, nil
}

// handleInit reads the session from INIT_SESSION, negotiates the audio format,
// and answers with the INIT_SESSION_RESPONSE reply.
func (s *Serializer) handleInit(init map[string]any, rpcID any) ([]frames.Frame, error) {
	s.instanceARN, _ = init["instanceArn"].(string)
	s.contactARN, _ = init["contactArn"].(string)
	s.supportedFinishTypes = stringsOf(init["supportedFinishTypes"])
	s.contactContext, _ = init["contactContext"].(map[string]any)
	s.history = objectsOf(init["history"])
	s.interactionMode = InteractionHandoff
	if mode, ok := init["interactionMode"]; ok {
		s.interactionMode, _ = mode.(string)
	}
	// A reconnect initializes the session again and is followed by a new
	// READY. A delegated session has no customer channel, so Connect never
	// sends one.
	s.ready = s.isDelegated()

	response := map[string]any{"statusCode": "200"}
	inputConfig, outputConfig := init["audioInputConfiguration"], init["audioOutputConfiguration"]
	s.audioSession = jsonmsg.Truthy(inputConfig) || jsonmsg.Truthy(outputConfig)
	if jsonmsg.Truthy(inputConfig) {
		v, err := path(inputConfig, "sampleRateHertz")
		if err != nil {
			return nil, err
		}
		rate, ok := intOf(v)
		if !ok {
			return nil, fmt.Errorf("%w: input sampleRateHertz is %v", ErrMalformedMessage, v)
		}
		// A stream resampler converts between one pair of rates, so a changed
		// rate starts a new one.
		s.codec.SetAudioInSampleRate(rate)
	}
	if jsonmsg.Truthy(outputConfig) {
		counter, err := s.negotiateOutput(outputConfig)
		if err != nil {
			return nil, err
		}
		if counter != nil {
			// A counter-proposal declares the whole configuration again.
			response["audioOutputConfiguration"] = counter
		}
	}

	s.fire(EventInitSession, init)
	reply, err := s.rpcResult(map[string]any{
		fieldMessage: s.message(map[string]any{"initSessionResponse": response}, "INIT_SESSION_RESPONSE"),
	}, rpcID)
	if err != nil {
		return nil, err
	}
	return []frames.Frame{rawFrame(reply)}, nil
}

// negotiateOutput takes the rate of the audio sent to Connect: the preferred
// one, or the one Connect proposes. It returns the counter-proposal to reply
// with when that rate is not the one proposed, and nil when it is.
func (s *Serializer) negotiateOutput(outputConfig any) (map[string]any, error) {
	config, ok := outputConfig.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("%w: audioOutputConfiguration is a %T, not an object", ErrMalformedMessage, outputConfig)
	}
	var proposed any = s.cfg.PreferredOutputRate
	if s.cfg.PreferredOutputRate == 0 {
		var err error
		if proposed, err = path(config, "sampleRateHertz"); err != nil {
			return nil, err
		}
	}
	rate, ok := intOf(proposed)
	if !ok || !slices.Contains(supportedRates, rate) {
		return nil, fmt.Errorf("%w %v; use one of %v", ErrUnsupportedSampleRate, proposed, supportedRates)
	}
	s.codec.SetAudioOutSampleRate(rate)
	proposal, err := path(config, "sampleRateHertz")
	if err != nil {
		return nil, err
	}
	if p, ok := intOf(proposal); ok && p == rate {
		return nil, nil //nolint:nilnil // the proposal stands, no counter-proposal
	}
	counter := maps.Clone(config)
	counter["sampleRateHertz"] = rate
	return counter, nil
}

// handleFragment collects the parts of a request Connect split across frames,
// and handles the request once the last of them arrives.
func (s *Serializer) handleFragment(fragment any) ([]frames.Frame, error) {
	id, err := hashable(path(fragment, "fragmentId"))
	if err != nil {
		return nil, err
	}
	parts, ok := s.fragments[id]
	if !ok {
		parts = map[any]any{}
		s.fragments[id] = parts
	}
	number, err := hashable(path(fragment, "partNumber"))
	if err != nil {
		return nil, err
	}
	payload, err := path(fragment, "payload")
	if err != nil {
		return nil, err
	}
	parts[number] = payload
	v, err := path(fragment, "totalParts")
	if err != nil {
		return nil, err
	}
	total, ok := intOf(v)
	if !ok {
		return nil, fmt.Errorf("%w: totalParts is %v", ErrMalformedMessage, v)
	}
	if len(parts) < total {
		return nil, nil
	}
	delete(s.fragments, id)
	var joined strings.Builder
	for i := range total {
		p, ok := parts[i].(string)
		if !ok {
			return nil, fmt.Errorf("%w: fragment part %d is missing or not a string", ErrMalformedMessage, i)
		}
		joined.WriteString(p)
	}
	request, err := decodeStrictBase64(joined.String())
	if err != nil {
		return oneFrame(errorReply(nil, -32700, "PARSE_ERROR", "Fragments are not base64"))
	}
	// The reassembled request is validated and dispatched like any other.
	return s.deserialize(request)
}

// ------------------------------------------------------------------- helpers

// decode parses a whole frame as one JSON value, numbers kept as json.Number so
// that each is echoed and handed on as Connect wrote it.
func decode(data []byte) (any, error) {
	var parsed any
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := decoder.Decode(&parsed); err != nil {
		return nil, err
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("%w: data after the JSON value", ErrMalformedMessage)
	}
	return parsed, nil
}

// path reads the value under keys, each one into an object. It fails with
// ErrMalformedMessage when a value on the way is not an object, or a key is
// missing.
func path(v any, keys ...string) (any, error) {
	for _, key := range keys {
		m, ok := v.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("%w: %T holding %q is not an object", ErrMalformedMessage, v, key)
		}
		if v, ok = m[key]; !ok {
			return nil, fmt.Errorf("%w: missing %q", ErrMalformedMessage, key)
		}
	}
	return v, nil
}

// object reads a value as an object. It takes an error alongside the value so
// that it can wrap a call to path whole.
func object(v any, err error) (map[string]any, error) {
	if err != nil {
		return nil, err
	}
	m, ok := v.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("%w: %T is not an object", ErrMalformedMessage, v)
	}
	return m, nil
}

// hashable reads a value used as a key: an integer number as an int, so that
// it matches the part indexes, and any other value but an object or a list as
// it is. It takes an error alongside the value so that it can wrap a call to
// path whole.
func hashable(v any, err error) (any, error) {
	if err != nil {
		return nil, err
	}
	switch x := v.(type) {
	case map[string]any, []any:
		return nil, fmt.Errorf("%w: a %T cannot be a key", ErrMalformedMessage, v)
	case json.Number:
		if n, ok := intOf(x); ok {
			return n, nil
		}
	}
	return v, nil
}

// index returns the i-th item of a list.
func index(v any, i int) (any, bool) {
	list, ok := v.([]any)
	if !ok || i >= len(list) {
		return nil, false
	}
	return list[i], true
}

// intOf reads a decoded JSON number, or an int, as an int when it is a whole
// number.
func intOf(v any) (int, bool) {
	switch x := v.(type) {
	case int:
		return x, true
	case json.Number:
		if n, err := x.Int64(); err == nil {
			return int(n), true
		}
		f, err := x.Float64()
		if err != nil || f != math.Trunc(f) || math.IsInf(f, 0) {
			return 0, false
		}
		return int(f), true
	case float64:
		if x != math.Trunc(x) || math.IsInf(x, 0) {
			return 0, false
		}
		return int(x), true
	default:
		return 0, false
	}
}

// stringsOf reads a list of strings, leaving out any item that is not one.
func stringsOf(v any) []string {
	list, _ := v.([]any)
	out := []string{}
	for _, item := range list {
		if s, ok := item.(string); ok {
			out = append(out, s)
		}
	}
	return out
}

// objectsOf reads a list of objects, leaving out any item that is not one.
func objectsOf(v any) []map[string]any {
	list, _ := v.([]any)
	out := []map[string]any{}
	for _, item := range list {
		if m, ok := item.(map[string]any); ok {
			out = append(out, m)
		}
	}
	return out
}

// valueText formats a decoded JSON value for a message: a string as it is, null as
// None, anything else as Go prints it.
func valueText(v any) string {
	switch x := v.(type) {
	case nil:
		return "None"
	case string:
		return x
	default:
		return fmt.Sprint(x)
	}
}

// decodeStrictBase64 decodes standard base64, refusing any character outside
// the alphabet, line breaks included.
func decodeStrictBase64(s string) ([]byte, error) {
	if strings.ContainsAny(s, "\r\n") {
		return nil, fmt.Errorf("%w: line break in base64", ErrMalformedMessage)
	}
	return base64.StdEncoding.DecodeString(s)
}

// decodeLenientBase64 decodes standard base64 the forgiving way: characters
// outside the alphabet are discarded before the padding is checked. Text that
// is not ASCII is refused.
func decodeLenientBase64(s string) ([]byte, error) {
	var kept strings.Builder
	for i := range len(s) {
		c := s[i]
		switch {
		case c >= 0x80:
			return nil, fmt.Errorf("%w: base64 is not ASCII", ErrMalformedMessage)
		case c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c >= '0' && c <= '9', c == '+', c == '/', c == '=':
			kept.WriteByte(c)
		}
	}
	return base64.StdEncoding.DecodeString(kept.String())
}

// shortID is the first n hex digits of a random UUID.
func shortID(n int) string {
	return strings.ReplaceAll(uuid.NewString(), "-", "")[:n]
}

// rawFrame carries a protocol reply through the pipeline to the output, which
// sends it as it is.
func rawFrame(reply string) *frames.OutputTransportMessageUrgentFrame {
	return frames.NewOutputTransportMessageUrgentFrame(map[string]any{keyRaw: reply})
}

// oneFrame is the frames of a message answered with one reply. It takes an
// error alongside the reply so that it can wrap a builder call whole.
func oneFrame(reply string, err error) ([]frames.Frame, error) {
	if err != nil {
		return nil, err
	}
	return []frames.Frame{rawFrame(reply)}, nil
}

// errorReply builds a JSON-RPC error reply.
func errorReply(rpcID any, code int, reason, message string) (string, error) {
	return marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      rpcID,
		"error": map[string]any{
			fieldCode:    code,
			fieldMessage: message,
			fieldData: []any{map[string]any{
				"@type":     "type.googleapis.com/google.rpc.ErrorInfo",
				fieldReason: reason,
				"domain":    "a2a-protocol.org",
			}},
		},
	})
}

// marshal encodes a protocol frame as JSON text.
func marshal(v any) (string, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	return string(b), nil
}
