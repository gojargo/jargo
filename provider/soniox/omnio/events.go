package omnio

// The messages of the Interactions WebSocket API.
//
// The client opens an interaction with create, streams the user's audio as
// binary messages, plays Omnio's outputs and reports how much of each the user
// has heard with position. Everything else is JSON in both directions.
//
// Server messages are parsed leniently: a message keeps the fields this
// package does not model in its Raw form, and a message type it does not model
// becomes an UnknownServerEvent rather than an error, so an addition to the API
// does not break the receive loop.
//
// See https://docs.soniox.com/api-reference/interactions/websocket-api

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

// The names the messages share: their type field, the fields more than one
// message has, and the message types the history uses too.
const (
	keyType        = "type"
	keyText        = "text"
	keyContent     = "content"
	keyOutputIndex = "output_index"
	keyArguments   = "arguments"
	keyCallID      = "call_id"
	keyName        = "name"
	typeEvent      = "event"
	typeToolResult = "tool_result"
	typeToolCall   = "tool_call"
	keyOutput      = "output"
)

// The sources of an event message.
const (
	// SourceUser is something the user did besides speaking.
	SourceUser = "user"
	// SourceSystem is something that happened elsewhere.
	SourceSystem = "system"
)

// ClientEvent is a message sent to the Interactions API. Each one encodes its
// own type, and leaves out the optional fields it was not given, so the
// server applies its defaults.
type ClientEvent interface {
	// ClientEventType is the message type.
	ClientEventType() string
}

// CreateEvent opens an interaction. It is the first message on the socket.
type CreateEvent struct {
	// Model is the interaction model.
	Model string `json:"model"`
	// Voice is the voice Omnio speaks with.
	Voice string `json:"voice"`
	// Instructions define Omnio for the application.
	Instructions string `json:"instructions"`
	// Speed is the speech rate, 0.7 to 1.3.
	Speed *float64 `json:"speed,omitzero"`
	// LanguageHints are the languages the user is expected to speak.
	LanguageHints []string `json:"language_hints,omitzero"`
	// InitialLanguage is the language Omnio starts in.
	InitialLanguage *string `json:"initial_language,omitzero"`
	// SingleLanguage keeps the whole interaction in one language.
	SingleLanguage *bool `json:"single_language,omitzero"`
	// Timezone is the IANA time zone of the user.
	Timezone *string `json:"timezone,omitzero"`
	// RecognitionContext is the domain, names and terms the user may say.
	RecognitionContext map[string]any `json:"recognition_context,omitzero"`
	// VoiceIsolationEnabled has Omnio hear only the user.
	VoiceIsolationEnabled *bool `json:"voice_isolation_enabled,omitzero"`
	// Opening is who speaks first: {"mode": "user" | "agent", "text": ...}.
	Opening map[string]any `json:"opening,omitzero"`
	// Tools are the tool definitions.
	Tools []map[string]any `json:"tools,omitzero"`
	// TypingEnabled accepts user_text messages.
	TypingEnabled *bool `json:"typing_enabled,omitzero"`
	// UserEventsEnabled accepts event messages with source user.
	UserEventsEnabled *bool `json:"user_events_enabled,omitzero"`
	// SystemEventsEnabled accepts event messages with source system.
	SystemEventsEnabled *bool `json:"system_events_enabled,omitzero"`
	// InputAudioFormat is the encoding of the audio the client sends.
	InputAudioFormat *string `json:"input_audio_format,omitzero"`
	// InputSampleRate is the sample rate of the audio the client sends.
	InputSampleRate *int `json:"input_sample_rate,omitzero"`
	// OutputAudioFormat is the encoding of Omnio's audio.
	OutputAudioFormat *string `json:"output_audio_format,omitzero"`
	// OutputSampleRate is the sample rate of Omnio's audio.
	OutputSampleRate *int `json:"output_sample_rate,omitzero"`
	// MaxDurationMs is the longest time the interaction can stay connected.
	MaxDurationMs *int `json:"max_duration_ms,omitzero"`
	// ReturnTimestamps has Omnio's audio carry the timing of its characters.
	ReturnTimestamps *bool `json:"return_timestamps,omitzero"`
	// ClientReferenceID is an identifier the client chooses for the
	// interaction.
	ClientReferenceID *string `json:"client_reference_id,omitzero"`
	// History is the earlier conversation, in transcript form.
	History []map[string]any `json:"history,omitzero"`
	// InitialState is the application state as the interaction starts.
	InitialState map[string]*string `json:"initial_state,omitzero"`
}

// ClientEventType implements ClientEvent.
func (CreateEvent) ClientEventType() string { return "create" }

// MarshalJSON encodes the message with its type.
func (e CreateEvent) MarshalJSON() ([]byte, error) {
	type fields CreateEvent
	return json.Marshal(struct {
		Type string `json:"type"`
		fields
	}{e.ClientEventType(), fields(e)})
}

// PositionEvent reports how much of an output the user has heard.
type PositionEvent struct {
	// OutputIndex is the output reported on.
	OutputIndex int `json:"output_index"`
	// PlayedS is the seconds of the output heard, from its start.
	PlayedS float64 `json:"played_s"`
	// Done reports that the user has heard the output to its end, or that it
	// was canceled.
	Done bool `json:"done"`
}

// ClientEventType implements ClientEvent.
func (PositionEvent) ClientEventType() string { return "position" }

// MarshalJSON encodes the message with its type.
func (e PositionEvent) MarshalJSON() ([]byte, error) {
	type fields PositionEvent
	return json.Marshal(struct {
		Type string `json:"type"`
		fields
	}{e.ClientEventType(), fields(e)})
}

// UserTextEvent is text the user typed.
type UserTextEvent struct {
	// Text is the text.
	Text string `json:"text"`
}

// ClientEventType implements ClientEvent.
func (UserTextEvent) ClientEventType() string { return "user_text" }

// MarshalJSON encodes the message with its type.
func (e UserTextEvent) MarshalJSON() ([]byte, error) {
	type fields UserTextEvent
	return json.Marshal(struct {
		Type string `json:"type"`
		fields
	}{e.ClientEventType(), fields(e)})
}

// EventReportEvent is an event message: something the user did besides
// speaking, or that happened elsewhere.
type EventReportEvent struct {
	// Content is what happened.
	Content string `json:"content"`
	// Source is SourceUser or SourceSystem.
	Source string `json:"source"`
	// AllowInterruptingUser lets Omnio act on it while the user speaks.
	AllowInterruptingUser *bool `json:"allow_interrupting_user,omitzero"`
}

// ClientEventType implements ClientEvent.
func (EventReportEvent) ClientEventType() string { return typeEvent }

// MarshalJSON encodes the message with its type.
func (e EventReportEvent) MarshalJSON() ([]byte, error) {
	type fields EventReportEvent
	return json.Marshal(struct {
		Type string `json:"type"`
		fields
	}{e.ClientEventType(), fields(e)})
}

// StateEvent sets one named part of the application state. Its content is
// sent even when it is nil, which says that part of the application is gone.
type StateEvent struct {
	// Name is the state's name.
	Name string `json:"name"`
	// Content is its value, or nil when that part of the application is gone.
	Content *string `json:"content"`
}

// ClientEventType implements ClientEvent.
func (StateEvent) ClientEventType() string { return "state" }

// MarshalJSON encodes the message with its type.
func (e StateEvent) MarshalJSON() ([]byte, error) {
	type fields StateEvent
	return json.Marshal(struct {
		Type string `json:"type"`
		fields
	}{e.ClientEventType(), fields(e)})
}

// ToolResultEvent answers a tool_call with its output or the reason it failed.
type ToolResultEvent struct {
	// CallID is the call answered.
	CallID string `json:"call_id"`
	// Result is the tool's output.
	Result *string `json:"result,omitzero"`
	// Error is why the call failed.
	Error *string `json:"error,omitzero"`
}

// ClientEventType implements ClientEvent.
func (ToolResultEvent) ClientEventType() string { return typeToolResult }

// MarshalJSON encodes the message with its type.
func (e ToolResultEvent) MarshalJSON() ([]byte, error) {
	type fields ToolResultEvent
	return json.Marshal(struct {
		Type string `json:"type"`
		fields
	}{e.ClientEventType(), fields(e)})
}

// StopAgentOutputEvent stops the output Omnio is speaking.
type StopAgentOutputEvent struct{}

// ClientEventType implements ClientEvent.
func (StopAgentOutputEvent) ClientEventType() string { return "stop_agent_output" }

// MarshalJSON encodes the message with its type.
func (e StopAgentOutputEvent) MarshalJSON() ([]byte, error) {
	return json.Marshal(map[string]string{keyType: e.ClientEventType()})
}

// StopEvent ends the interaction.
type StopEvent struct{}

// ClientEventType implements ClientEvent.
func (StopEvent) ClientEventType() string { return "stop" }

// MarshalJSON encodes the message with its type.
func (e StopEvent) MarshalJSON() ([]byte, error) {
	return json.Marshal(map[string]string{keyType: e.ClientEventType()})
}

// ServerEvent is a message received from the Interactions API.
type ServerEvent interface {
	// EventType is the message type.
	EventType() string
}

// ServerMessage is what every server message carries: its type, and the
// message as it arrived, the fields this package does not model included.
type ServerMessage struct {
	// Type is the message type.
	Type string `json:"type"`
	// Raw is the whole message, as received.
	Raw json.RawMessage `json:"-"`
}

// EventType implements ServerEvent.
func (m ServerMessage) EventType() string { return m.Type }

// InteractionReadyEvent says the interaction is created and takes audio.
type InteractionReadyEvent struct {
	ServerMessage
	// InteractionID is the interaction's ID.
	InteractionID string `json:"interaction_id"`
	// OutputSampleRate is the sample rate of Omnio's audio; zero when not
	// given.
	OutputSampleRate int `json:"output_sample_rate"`
}

// InteractionEndedEvent says the interaction ended.
type InteractionEndedEvent struct {
	ServerMessage
	// Reason is why it ended.
	Reason string `json:"reason"`
	// Message is the details, when there are any.
	Message string `json:"message"`
}

// ErrorEvent is an error that ends the interaction.
type ErrorEvent struct {
	ServerMessage
	// ErrorCode is the HTTP-style status code; nil when not given.
	ErrorCode *int `json:"error_code"`
	// ErrorType is the machine-readable error type.
	ErrorType string `json:"error_type"`
	// ErrorMessage is the human-readable description.
	ErrorMessage string `json:"error_message"`
	// RequestID is the interaction ID, when there is one.
	RequestID string `json:"request_id"`
	// ValidationErrors are the per-field details of a rejected create.
	ValidationErrors []map[string]any `json:"validation_errors"`
}

// RejectedEvent is a client message the server refused; the interaction
// continues. Its type is message_rejected, user_text_rejected, event_rejected
// or state_rejected.
type RejectedEvent struct {
	ServerMessage
	// Reason is why it was refused.
	Reason string `json:"reason"`
	// Message is the human-readable description.
	Message string `json:"message"`
}

// UserHearingEvent is what Omnio is hearing of the user's current speech.
type UserHearingEvent struct {
	ServerMessage
	// Final is the text that won't change.
	Final string `json:"final"`
	// Nonfinal is the text that may still change.
	Nonfinal string `json:"nonfinal"`
}

// UserInputEvent is the user's words that Omnio took in, spoken or typed.
type UserInputEvent struct {
	ServerMessage
	// Text is the words.
	Text string `json:"text"`
	// Typed reports that the user typed them.
	Typed bool `json:"typed"`
}

// EventRecordedEvent says an event the client sent has entered the
// conversation.
type EventRecordedEvent struct {
	ServerMessage
	// Content is the event's content.
	Content string `json:"content"`
	// Source is SourceUser or SourceSystem.
	Source string `json:"source"`
}

// AgentOutputStartEvent says Omnio begins an output.
type AgentOutputStartEvent struct {
	ServerMessage
	// OutputIndex is the output, numbered in increasing order on the
	// connection.
	OutputIndex int `json:"output_index"`
}

// AgentOutputTextEvent is a chunk of an output's text.
type AgentOutputTextEvent struct {
	ServerMessage
	// OutputIndex is the output.
	OutputIndex int `json:"output_index"`
	// Text is the chunk.
	Text string `json:"text"`
}

// AudioTimestamps is the timing of the characters spoken in one chunk of an
// output's audio.
type AudioTimestamps struct {
	// Characters are the characters, in speaking order.
	Characters []string `json:"characters"`
	// CharacterStartTimesSeconds is when each character starts, from the
	// output's start.
	CharacterStartTimesSeconds []float64 `json:"character_start_times_seconds"`
	// CharacterEndTimesSeconds is when each character ends, from the output's
	// start.
	CharacterEndTimesSeconds []float64 `json:"character_end_times_seconds"`
}

// AgentOutputAudioEvent is a chunk of an output's audio.
type AgentOutputAudioEvent struct {
	ServerMessage
	// OutputIndex is the output.
	OutputIndex int `json:"output_index"`
	// Audio is the base64-encoded audio; empty when the message carries only
	// timestamps.
	Audio string `json:"audio"`
	// Timestamps are the characters spoken in the chunk, when
	// return_timestamps is set.
	Timestamps *AudioTimestamps `json:"timestamps"`
}

// AgentOutputTextEndEvent is the output's whole text.
type AgentOutputTextEndEvent struct {
	ServerMessage
	// OutputIndex is the output.
	OutputIndex int `json:"output_index"`
	// Text is the text, which replaces the chunks.
	Text string `json:"text"`
}

// AgentOutputEndEvent says the output's last audio was sent.
type AgentOutputEndEvent struct {
	ServerMessage
	// OutputIndex is the output.
	OutputIndex int `json:"output_index"`
}

// AgentOutputCancelEvent says the output is canceled; its unplayed audio
// must be dropped.
type AgentOutputCancelEvent struct {
	ServerMessage
	// OutputIndex is the output.
	OutputIndex int `json:"output_index"`
	// Cause is who stopped it, for display only.
	Cause string `json:"cause"`
}

// AgentOutputHeardEvent is what the user heard of a canceled output. It is
// the last message about it.
type AgentOutputHeardEvent struct {
	ServerMessage
	// OutputIndex is the output.
	OutputIndex int `json:"output_index"`
	// Text is the heard text; empty when the user heard none of it.
	Text string `json:"text"`
}

// ToolCallEvent is Omnio calling a function tool, which the client runs.
type ToolCallEvent struct {
	ServerMessage
	// CallID is the call's ID.
	CallID string `json:"call_id"`
	// Name is the tool's name.
	Name string `json:"name"`
	// Arguments are the arguments, as JSON text.
	Arguments string `json:"arguments"`
}

// ToolCancelEvent says a function call timed out or the interaction is
// ending.
type ToolCancelEvent struct {
	ServerMessage
	// CallID is the call's ID.
	CallID string `json:"call_id"`
}

// ToolProgressEvent is the progress of a tool call of any kind, for display.
// Its type is tool_start, tool_pending or tool_result.
type ToolProgressEvent struct {
	ServerMessage
	// CallID is the call's ID.
	CallID string `json:"call_id"`
}

// UnknownServerEvent is a server message this package does not model; Raw
// holds its fields.
type UnknownServerEvent struct {
	ServerMessage
}

// serverEventTypes builds the message each modeled type parses into, with the
// fields it requires.
//
//nolint:gochecknoglobals // a fixed table
var serverEventTypes = map[string]struct {
	build    func() ServerEvent
	required []string
}{
	"interaction_ready":     {func() ServerEvent { return &InteractionReadyEvent{} }, nil},
	"interaction_ended":     {func() ServerEvent { return &InteractionEndedEvent{} }, []string{"reason"}},
	"error":                 {func() ServerEvent { return &ErrorEvent{} }, nil},
	"message_rejected":      {func() ServerEvent { return &RejectedEvent{} }, nil},
	"user_text_rejected":    {func() ServerEvent { return &RejectedEvent{} }, nil},
	"event_rejected":        {func() ServerEvent { return &RejectedEvent{} }, nil},
	"state_rejected":        {func() ServerEvent { return &RejectedEvent{} }, nil},
	"user_hearing":          {func() ServerEvent { return &UserHearingEvent{} }, nil},
	"user_input":            {func() ServerEvent { return &UserInputEvent{} }, []string{keyText}},
	"event_recorded":        {func() ServerEvent { return &EventRecordedEvent{} }, []string{keyContent, "source"}},
	"agent_output_start":    {func() ServerEvent { return &AgentOutputStartEvent{} }, []string{keyOutputIndex}},
	"agent_output_text":     {func() ServerEvent { return &AgentOutputTextEvent{} }, []string{keyOutputIndex, keyText}},
	"agent_output_audio":    {func() ServerEvent { return &AgentOutputAudioEvent{} }, []string{keyOutputIndex}},
	"agent_output_text_end": {func() ServerEvent { return &AgentOutputTextEndEvent{} }, []string{keyOutputIndex, keyText}},
	"agent_output_end":      {func() ServerEvent { return &AgentOutputEndEvent{} }, []string{keyOutputIndex}},
	"agent_output_cancel":   {func() ServerEvent { return &AgentOutputCancelEvent{} }, []string{keyOutputIndex}},
	"agent_output_heard":    {func() ServerEvent { return &AgentOutputHeardEvent{} }, []string{keyOutputIndex, keyText}},
	typeToolCall:            {func() ServerEvent { return &ToolCallEvent{} }, []string{keyCallID, keyName, keyArguments}},
	"tool_cancel":           {func() ServerEvent { return &ToolCancelEvent{} }, []string{keyCallID}},
	"tool_start":            {func() ServerEvent { return &ToolProgressEvent{} }, nil},
	"tool_pending":          {func() ServerEvent { return &ToolProgressEvent{} }, nil},
	typeToolResult:          {func() ServerEvent { return &ToolProgressEvent{} }, nil},
}

var (
	// errNotServerMessage reports text that is not a JSON object with a string
	// type.
	errNotServerMessage = errors.New("server message is not an object with a string type")
	// errInvalidServerMessage reports a modeled message that fails validation.
	errInvalidServerMessage = errors.New("invalid server message")
)

// timestampFields are the fields audio timestamps require.
//
//nolint:gochecknoglobals // a fixed list
var timestampFields = []string{"characters", "character_start_times_seconds", "character_end_times_seconds"}

// ParseServerEvent parses one server message from its JSON text. A message type
// this package does not model becomes an UnknownServerEvent. It fails when the
// text is not a JSON object with a string type, or a modeled message lacks a
// field it requires or holds one of the wrong type.
func ParseServerEvent(message []byte) (ServerEvent, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(message, &fields); err != nil {
		var probe any
		if json.Unmarshal(message, &probe) != nil {
			return nil, fmt.Errorf("invalid server message JSON: %w", err)
		}
		return nil, fmt.Errorf("%w: %s", errNotServerMessage, message)
	}
	var eventType string
	if raw, ok := fields[keyType]; !ok || json.Unmarshal(raw, &eventType) != nil {
		return nil, fmt.Errorf("%w: %s", errNotServerMessage, message)
	}
	modeled, ok := serverEventTypes[eventType]
	if !ok {
		return &UnknownServerEvent{ServerMessage{Type: eventType, Raw: message}}, nil
	}
	if missing := missingFields(fields, modeled.required); missing != "" {
		return nil, fmt.Errorf("%w %s: %s is required", errInvalidServerMessage, eventType, missing)
	}
	if raw, ok := fields["timestamps"]; ok && eventType == "agent_output_audio" && !isNull(raw) {
		var timestamps map[string]json.RawMessage
		if err := json.Unmarshal(raw, &timestamps); err != nil {
			return nil, fmt.Errorf("%w %s: %w", errInvalidServerMessage, eventType, err)
		}
		if missing := missingFields(timestamps, timestampFields); missing != "" {
			return nil, fmt.Errorf("%w %s: timestamps.%s is required", errInvalidServerMessage, eventType, missing)
		}
	}
	evt := modeled.build()
	if err := json.Unmarshal(message, evt); err != nil {
		return nil, fmt.Errorf("%w %s: %w", errInvalidServerMessage, eventType, err)
	}
	setServerMessage(evt, ServerMessage{Type: eventType, Raw: message})
	return evt, nil
}

// missingFields names the first required field absent or null, or "".
func missingFields(fields map[string]json.RawMessage, required []string) string {
	for _, name := range required {
		if raw, ok := fields[name]; !ok || isNull(raw) {
			return name
		}
	}
	return ""
}

// isNull reports whether a JSON value is null.
func isNull(raw json.RawMessage) bool { return strings.TrimSpace(string(raw)) == "null" }

// serverMessageHolder is every modeled message, through the ServerMessage it
// embeds.
type serverMessageHolder interface {
	serverMessage() *ServerMessage
}

func (m *ServerMessage) serverMessage() *ServerMessage { return m }

// setServerMessage fills in the type and raw form of a parsed message.
func setServerMessage(evt ServerEvent, m ServerMessage) {
	if h, ok := evt.(serverMessageHolder); ok {
		*h.serverMessage() = m
	}
}
