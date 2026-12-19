// Package protocol holds the wire types of Meta's Muse Realtime Voice
// WebSocket API.
//
// The first text frame a client sends is the handshake (HandshakeRequest): the
// model, the whole session configuration and the API key. There is no session
// update: a session keeps the configuration it opened with. Every later event,
// in both directions, travels in an envelope that repeats its type and carries
// its payload in "message":
//
//	{"event_id": "...", "type": "input_audio_buffer.append",
//	 "message": {"type": "input_audio_buffer.append", "audio": "<base64 PCM16>"}}
//
// Audio is mono PCM16 at 24 kHz, base64-encoded. The server closes a session
// with 1000 when it ends normally, 1008 for a refused handshake or a session
// that reached its time limit, and 1011 when it fails.
package protocol

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"

	"github.com/google/uuid"
)

// SampleRate is the only sample rate the server takes and returns.
const SampleRate = 24000

// EndpointingDelaysMs are the end-of-turn delays native_vad accepts.
var EndpointingDelaysMs = []int{200, 400, 600, 800, 1000, 1500} //nolint:gochecknoglobals // a constant list

// The server counts limits in tokens, about four characters each in English;
// the character limits below leave room for text that takes more tokens.
const (
	// MaxInstructionsChars is the longest instructions sent: the server takes
	// 16,384 tokens.
	MaxInstructionsChars = 40_000
	// MaxDelegationInstructionsChars is the longest delegation instructions
	// sent: the server takes 4,096 tokens.
	MaxDelegationInstructionsChars = 12_000
	// MaxHistoryChars is the most text the preseeded history holds, all turns
	// together: the server takes 8,192 tokens.
	MaxHistoryChars = 24_000
	// MaxItemTextChars is the most text one conversation.item.create item
	// holds: the server takes 1,024 tokens. 3,500 characters keeps English
	// text under that. Token-dense text (JSON, code, numbers) can still go
	// over, and the server then refuses the item.
	MaxItemTextChars = 3_500
)

// ClosePolicyViolation is the close code for a refused handshake, or a session
// that reached its time limit.
const ClosePolicyViolation = 1008

// The turn detection types.
const (
	// VADNative lets the server decide when the user's turn ends.
	VADNative = "native_vad"
	// VADManualEndpointing has the client commit the user's audio to end the
	// turn.
	VADManualEndpointing = "manual_endpointing"
)

// The delegation types.
const (
	// DelegationClient hands a request to the client
	// (conversation.delegation.created), which returns the result as a
	// delegation_output item.
	DelegationClient = "CLIENT"
	// DelegationResponses hands a request to a backend model on the server,
	// which calls the client's functions as it needs them
	// (delegation.tool_call).
	DelegationResponses = "RESPONSES"
)

// The roles of a history entry.
const (
	HistoryRoleUser      = "user"
	HistoryRoleAssistant = "assistant"
	HistoryRoleDeveloper = "developer"
)

//
// session configuration (the handshake)
//

// AudioFormat is the audio encoding for one direction of the session: always
// mono, signed 16-bit little-endian PCM at 24 kHz. It has nothing to set.
type AudioFormat struct{}

// MarshalJSON implements json.Marshaler.
func (AudioFormat) MarshalJSON() ([]byte, error) {
	return []byte(fmt.Sprintf(`{"type":"audio/pcm","rate":%d}`, SampleRate)), nil
}

// VADSettings says how the end of the user's turn is decided.
type VADSettings struct {
	// Type is VADNative (the server decides) or VADManualEndpointing (the
	// client commits the user's audio to end the turn). Empty is VADNative.
	Type string `json:"type"`
	// EndpointingDelayMs is how long the server waits after the user stops
	// speaking before it ends the turn, one of EndpointingDelaysMs. native_vad
	// only; nil leaves it to the server.
	EndpointingDelayMs *int `json:"endpointing_delay_ms,omitempty"`
}

// MarshalJSON implements json.Marshaler, sending an empty type as native_vad.
func (v VADSettings) MarshalJSON() ([]byte, error) {
	type wire VADSettings
	if v.Type == "" {
		v.Type = VADNative
	}
	return json.Marshal(wire(v))
}

// TurnDetection is the turn detection for the user's audio.
type TurnDetection struct {
	// CreateResponse says whether the voice model replies on its own when a
	// turn ends. Nil is true.
	CreateResponse *bool `json:"create_response"`
	// VADSettings says how the end of a turn is decided.
	VADSettings VADSettings `json:"vad_settings"`
}

// MarshalJSON implements json.Marshaler, sending an unset CreateResponse as
// true.
func (t TurnDetection) MarshalJSON() ([]byte, error) {
	type wire TurnDetection
	if t.CreateResponse == nil {
		yes := true
		t.CreateResponse = &yes
	}
	return json.Marshal(wire(t))
}

// AudioInput is the user's audio.
type AudioInput struct {
	Format        AudioFormat   `json:"format"`
	TurnDetection TurnDetection `json:"turn_detection"`
}

// AudioOutput is the bot's audio.
type AudioOutput struct {
	Format AudioFormat `json:"format"`
	// Voice is the voice ID, for example "rain". Empty uses the server's
	// default voice.
	Voice string `json:"voice,omitempty"`
}

// AudioConfig is the audio settings for both directions.
type AudioConfig struct {
	Input  AudioInput  `json:"input"`
	Output AudioOutput `json:"output"`
}

// Reasoning is the reasoning settings for the delegation backend.
type Reasoning struct {
	// Effort is the reasoning effort, for example "low".
	Effort string `json:"effort"`
}

// ResponsesDelegation is the backend model that RESPONSES delegation hands
// requests to.
type ResponsesDelegation struct {
	// Model is the backend model. Empty uses the server's default.
	Model string `json:"model,omitempty"`
	// Instructions are the instructions for the backend model.
	Instructions string `json:"instructions,omitempty"`
	// Tools are the functions the backend may call: {"type": "function",
	// "name", "description", "parameters"}, with parameters a JSON Schema
	// object, which Meta's Model API validates. {"type": "web_search"} adds
	// the server's built-in web search, which the backend runs itself.
	Tools []any `json:"tools,omitempty"`
	// ParallelToolCalls says whether the backend may call several functions
	// at once. Nil leaves it to the server.
	ParallelToolCalls *bool `json:"parallel_tool_calls,omitempty"`
	// MaxToolCallsPerAnswer is the most function calls one delegation makes.
	// Nil leaves it to the server.
	MaxToolCallsPerAnswer *int `json:"max_tool_calls_per_answer,omitempty"`
	// Reasoning is the backend's reasoning settings.
	Reasoning *Reasoning `json:"reasoning,omitempty"`
}

// Delegation says how the voice model hands off requests it cannot answer
// itself.
type Delegation struct {
	// Type is DelegationResponses or DelegationClient.
	Type string `json:"type"`
	// Responses is the backend model's settings, for DelegationResponses.
	Responses *ResponsesDelegation `json:"responses,omitempty"`
}

// HistoryEntry is a turn of earlier conversation the session starts with.
type HistoryEntry struct {
	// Role is who said it: HistoryRoleUser, HistoryRoleAssistant or
	// HistoryRoleDeveloper.
	Role string `json:"role"`
	// Text is what was said.
	Text string `json:"text"`
}

// SessionConfig is the configuration a session keeps for its whole life.
type SessionConfig struct {
	Audio AudioConfig `json:"audio"`
	// Instructions are the instructions for the voice model, added to Meta's
	// own system prompt.
	Instructions string `json:"instructions,omitempty"`
	// DelegationInstructions say what the backend can do, so the voice model
	// knows which requests to delegate. Empty leaves them to the server: with
	// RESPONSES delegation it writes them from the backend's tools, and with
	// CLIENT delegation it uses a general default. Only meaningful with
	// Delegation.
	DelegationInstructions string `json:"delegation_instructions,omitempty"`
	// MaxOutputTokens caps the output tokens per response. Nil leaves it to the
	// server.
	MaxOutputTokens *int `json:"max_output_tokens,omitempty"`
	// Delegation is the delegation settings. Nil turns delegation off.
	Delegation *Delegation `json:"delegation,omitempty"`
	// PreseededHistory is the earlier conversation, oldest first, at most
	// MaxHistoryChars of text.
	PreseededHistory []HistoryEntry `json:"preseeded_history,omitempty"`
}

// Authorization is the credential that opens a session. Its formatted and
// logged forms leave the key out.
type Authorization struct {
	// AccessToken is the Meta Model API key, bare (LLM|<app>|<secret>).
	AccessToken string `json:"access_token"` //nolint:gosec // the key is what the handshake carries
}

// String implements fmt.Stringer, leaving the key out.
func (Authorization) String() string { return "{AccessToken:[redacted]}" }

// GoString implements fmt.GoStringer, leaving the key out.
func (a Authorization) GoString() string { return "realtime.Authorization" + a.String() }

// LogValue implements slog.LogValuer, leaving the key out.
func (Authorization) LogValue() slog.Value { return slog.StringValue("[redacted]") }

// HandshakeRequest is the first frame of a connection, which opens the session.
type HandshakeRequest struct {
	// Model is the voice model ID.
	Model string `json:"model"`
	// Session is the session's configuration.
	Session SessionConfig `json:"session"`
	// Authorization is the credential.
	Authorization Authorization `json:"authorization"`
}

// ToWire is the handshake as sent, with unset fields left out.
func (h HandshakeRequest) ToWire() ([]byte, error) { return json.Marshal(h) }

//
// client events
//

// The conversation item types and roles the client creates.
const (
	ItemTypeInstruction = "instruction"
	ItemTypeCommentary  = "commentary"
	ItemRoleDeveloper   = "developer"
	ItemRoleDelegation  = "delegation_output"
)

// ItemContent is a text part of a conversation item.
type ItemContent struct {
	// Text is the text.
	Text string
}

// MarshalJSON implements json.Marshaler.
func (c ItemContent) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}{"input_text", c.Text})
}

// ConversationItem is an item the client adds to the conversation.
//
// The server takes no user or assistant text items: the user's turns arrive
// as speech, and earlier turns go in the handshake's preseeded history.
type ConversationItem struct {
	// Type is ItemTypeInstruction for developer steering, ItemTypeCommentary
	// for a CLIENT delegation's result.
	Type string `json:"type"`
	// Role is ItemRoleDeveloper or ItemRoleDelegation, matching Type.
	Role string `json:"role"`
	// DelegationID is the delegation a delegation_output answers.
	DelegationID string `json:"delegation_id,omitempty"`
	// Content is the item's text.
	Content []ItemContent `json:"content"`
}

// InstructionItem is developer steering, which persists across turns and is
// never spoken.
func InstructionItem(text string) ConversationItem {
	return ConversationItem{Type: ItemTypeInstruction, Role: ItemRoleDeveloper, Content: []ItemContent{{Text: text}}}
}

// DelegationOutputItem is the result of a CLIENT delegation.
func DelegationOutputItem(delegationID, text string) ConversationItem {
	return ConversationItem{
		Type:         ItemTypeCommentary,
		Role:         ItemRoleDelegation,
		DelegationID: delegationID,
		Content:      []ItemContent{{Text: text}},
	}
}

// TextValue is a text value.
type TextValue struct {
	// Value is the text.
	Value string
}

// MarshalJSON implements json.Marshaler.
func (v TextValue) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Type  string `json:"type"`
		Value string `json:"value"`
	}{"text", v.Value})
}

// FunctionCallOutput is the result of a function the RESPONSES backend called.
type FunctionCallOutput struct {
	// CallID is the call it answers.
	CallID string
	// Output is the result.
	Output TextValue
}

// MarshalJSON implements json.Marshaler.
func (o FunctionCallOutput) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Type   string    `json:"type"`
		CallID string    `json:"call_id"`
		Output TextValue `json:"output"`
	}{"function_call_output", o.CallID, o.Output})
}

// The client event types.
const (
	TypeInputAudioBufferAppend   = "input_audio_buffer.append"
	TypeInputAudioBufferCommit   = "input_audio_buffer.commit"
	TypeResponseCreate           = "response.create"
	TypeResponseCancel           = "response.cancel"
	TypeConversationItemCreate   = "conversation.item.create"
	TypeDelegationItemCreate     = "delegation.item.create"
	TypeDelegationResponseCreate = "delegation.response.create"
)

// ClientEvent is an event the client sends.
type ClientEvent interface {
	// EventType is the event's type.
	EventType() string
}

// ClientEventHeader is what every client event carries beside its payload.
type ClientEventHeader struct {
	// EventID identifies the event, and the errors it causes name it. Empty
	// generates one when the event is sent.
	EventID string `json:"-"`
}

// InputAudioBufferAppendEvent appends the user's audio.
type InputAudioBufferAppendEvent struct {
	ClientEventHeader
	// Audio is base64-encoded mono PCM16 at 24 kHz.
	Audio string `json:"audio"`
}

// InputAudioBufferCommitEvent ends the user's turn. manual_endpointing only.
type InputAudioBufferCommitEvent struct{ ClientEventHeader }

// ResponseCreateEvent asks for a reply.
//
// The server refuses it while a reply is being generated or canceled, except
// right after a CLIENT delegation's result.
type ResponseCreateEvent struct{ ClientEventHeader }

// ResponseCancelEvent cancels the reply in progress.
type ResponseCancelEvent struct {
	ClientEventHeader
	// ResponseID is the reply to cancel.
	ResponseID string `json:"response_id,omitempty"`
}

// ConversationItemCreateEvent adds an item to the conversation.
type ConversationItemCreateEvent struct {
	ClientEventHeader
	Item ConversationItem `json:"item"`
}

// DelegationItemCreateEvent gives the RESPONSES backend a function's result.
type DelegationItemCreateEvent struct {
	ClientEventHeader
	Item FunctionCallOutput `json:"item"`
}

// DelegationResponseCreateEvent runs the RESPONSES backend's next step, once
// its function calls are answered.
//
// The step covers every delegation with a function result since the last
// delegation.response.create, and a call of theirs still unanswered gets a
// placeholder result. It names no delegation: the server matches the results
// to their calls.
type DelegationResponseCreateEvent struct{ ClientEventHeader }

// EventType implements ClientEvent.
func (InputAudioBufferAppendEvent) EventType() string { return TypeInputAudioBufferAppend }

// EventType implements ClientEvent.
func (InputAudioBufferCommitEvent) EventType() string { return TypeInputAudioBufferCommit }

// EventType implements ClientEvent.
func (ResponseCreateEvent) EventType() string { return TypeResponseCreate }

// EventType implements ClientEvent.
func (ResponseCancelEvent) EventType() string { return TypeResponseCancel }

// EventType implements ClientEvent.
func (ConversationItemCreateEvent) EventType() string { return TypeConversationItemCreate }

// EventType implements ClientEvent.
func (DelegationItemCreateEvent) EventType() string { return TypeDelegationItemCreate }

// EventType implements ClientEvent.
func (DelegationResponseCreateEvent) EventType() string { return TypeDelegationResponseCreate }

// eventIDer is what ClientEventHeader gives every client event.
type eventIDer interface{ id() string }

func (h ClientEventHeader) id() string { return h.EventID }

// NewEventID generates a client event's identifier.
func NewEventID() string { return "evt_" + strings.ReplaceAll(uuid.NewString(), "-", "") }

// ToWire is the event in its envelope, with unset fields left out: the
// payload, its type included, goes in "message", and the envelope repeats the
// type beside the event's identifier.
func ToWire(ev ClientEvent) ([]byte, error) {
	payload, err := json.Marshal(ev)
	if err != nil {
		return nil, err
	}
	message := map[string]json.RawMessage{}
	if err = json.Unmarshal(payload, &message); err != nil {
		return nil, err
	}
	typ, err := json.Marshal(ev.EventType())
	if err != nil {
		return nil, err
	}
	message["type"] = typ
	id := ""
	if h, ok := ev.(eventIDer); ok {
		id = h.id()
	}
	if id == "" {
		id = NewEventID()
	}
	return json.Marshal(struct {
		EventID string                     `json:"event_id"`
		Type    string                     `json:"type"`
		Message map[string]json.RawMessage `json:"message"`
	}{id, ev.EventType(), message})
}

//
// server events
//

// ErrorCode is an error's code, which the server sends as a string or a
// number; a number is kept as written.
type ErrorCode string

// UnmarshalJSON implements json.Unmarshaler.
func (c *ErrorCode) UnmarshalJSON(b []byte) error {
	b = bytes.TrimSpace(b)
	switch {
	case bytes.Equal(b, []byte("null")):
		*c = ""
		return nil
	case len(b) > 0 && b[0] == '"':
		var s string
		if err := json.Unmarshal(b, &s); err != nil {
			return err
		}
		*c = ErrorCode(s)
		return nil
	default:
		var n json.Number
		if err := json.Unmarshal(b, &n); err != nil {
			return err
		}
		*c = ErrorCode(n.String())
		return nil
	}
}

// RealtimeError is an error's details.
type RealtimeError struct {
	// Type is the error type, such as "invalid_request_error" or
	// "server_error", which it is when the server leaves it out.
	Type string `json:"type"`
	// Message is the human-readable description.
	Message string `json:"message"`
	// Code is the specific error code, if any.
	Code ErrorCode `json:"code,omitempty"`
	// Param is the field the error is about, if any.
	Param string `json:"param,omitempty"`
	// EventID is the client event that caused the error, if any.
	EventID string `json:"event_id,omitempty"`
}

// defaultErrorType is the type of an error the server sends without one.
const defaultErrorType = "server_error"

// UnmarshalJSON implements json.Unmarshaler, defaulting the type.
func (e *RealtimeError) UnmarshalJSON(b []byte) error {
	type wire RealtimeError
	w := wire{Type: defaultErrorType}
	if err := json.Unmarshal(b, &w); err != nil {
		return err
	}
	*e = RealtimeError(w)
	return nil
}

// Usage is the token usage.
type Usage struct {
	TotalTokens  *int `json:"total_tokens,omitempty"`
	InputTokens  *int `json:"input_tokens,omitempty"`
	OutputTokens *int `json:"output_tokens,omitempty"`
}

// ResponseStatusDetails says why a reply ended the way it did.
type ResponseStatusDetails struct {
	// Type is the status, repeated.
	Type string `json:"type,omitempty"`
	// Reason says why, in the server's words: turn_detected or
	// max_output_tokens, say.
	Reason string `json:"reason,omitempty"`
	// Error is the error, for a failed reply.
	Error *RealtimeError `json:"error,omitempty"`
}

// Response is a reply.
type Response struct {
	// ID identifies the reply.
	ID string `json:"id,omitempty"`
	// Status is the reply's status, in the server's words: in_progress,
	// completed or failed, say.
	Status string `json:"status,omitempty"`
	// StatusDetails says why it ended the way it did.
	StatusDetails *ResponseStatusDetails `json:"status_details,omitempty"`
	// Usage is the token usage, once it is done.
	Usage *Usage `json:"usage,omitempty"`
}

// ServerConversationItem is a conversation item, as the server reports it.
type ServerConversationItem struct {
	// ID identifies the item.
	ID string `json:"id,omitempty"`
	// Type is the item type, such as "message".
	Type string `json:"type,omitempty"`
	// Role is who the item is from: "user", "assistant", "developer" or
	// "delegation_output".
	Role string `json:"role,omitempty"`
}

// The server event types.
const (
	TypeError                              = "error"
	TypeSessionCreated                     = "session.created"
	TypeInputAudioBufferSpeechStarted      = "input_audio_buffer.speech_started"
	TypeInputAudioBufferSpeechStopped      = "input_audio_buffer.speech_stopped"
	TypeInputAudioTranscriptionDelta       = "conversation.item.input_audio_transcription.delta"
	TypeInputAudioTranscriptionCompleted   = "conversation.item.input_audio_transcription.completed"
	TypeInputAudioTranscriptionFailed      = "conversation.item.input_audio_transcription.failed"
	TypeConversationItemAdded              = "conversation.item.added"
	TypeResponseCreated                    = "response.created"
	TypeResponseOutputAudioDelta           = "response.output_audio.delta"
	TypeResponseOutputAudioTranscriptDelta = "response.output_audio_transcript.delta"
	TypeResponseDone                       = "response.done"
	TypeConversationDelegationCreated      = "conversation.delegation.created"
	TypeDelegationToolCall                 = "delegation.tool_call"
	TypeDelegationResponseDone             = "delegation.response.done"
	TypeSafetyViolation                    = "safety_violation"
)

// ServerEvent is an event the server sends.
type ServerEvent interface {
	// Header is the event's identifier and type.
	Header() ServerEventHeader
}

// ServerEventHeader is what every server event carries beside its payload.
type ServerEventHeader struct {
	// EventID identifies the event.
	EventID string `json:"-"`
	// Type is the event type.
	Type string `json:"-"`
}

// Header implements ServerEvent.
func (h ServerEventHeader) Header() ServerEventHeader { return h }

// ErrorEvent is an error. It is sent instead of session.created for a refused
// handshake.
type ErrorEvent struct {
	ServerEventHeader
	Error RealtimeError `json:"error"`
}

// SessionCreatedEvent says the session is open.
type SessionCreatedEvent struct {
	ServerEventHeader
	// Session is the session's configuration as the server holds it.
	Session map[string]any `json:"session"`
}

// InputAudioBufferSpeechStartedEvent says the user started speaking.
type InputAudioBufferSpeechStartedEvent struct {
	ServerEventHeader
	// ItemID is the user turn the speech belongs to.
	ItemID string `json:"item_id"`
	// AudioStartMs is when the speech started, in the session's audio.
	AudioStartMs int `json:"audio_start_ms"`
}

// InputAudioBufferSpeechStoppedEvent says the user stopped speaking.
type InputAudioBufferSpeechStoppedEvent struct {
	ServerEventHeader
	// ItemID is the user turn the speech belongs to.
	ItemID string `json:"item_id"`
	// AudioEndMs is when the speech ended, in the session's audio.
	AudioEndMs int `json:"audio_end_ms"`
}

// InputAudioTranscriptionDeltaEvent is more of the user's transcript.
type InputAudioTranscriptionDeltaEvent struct {
	ServerEventHeader
	// ItemID is the user turn.
	ItemID string `json:"item_id"`
	// Delta is the text to append to the turn's transcript so far.
	Delta string `json:"delta"`
}

// InputAudioTranscriptionCompletedEvent is the user's transcript for a turn.
type InputAudioTranscriptionCompletedEvent struct {
	ServerEventHeader
	// ItemID is the user turn.
	ItemID string `json:"item_id"`
	// Transcript is the whole transcript.
	Transcript string `json:"transcript"`
}

// InputAudioTranscriptionFailedEvent says the user's turn could not be
// transcribed.
type InputAudioTranscriptionFailedEvent struct {
	ServerEventHeader
	// ItemID is the user turn.
	ItemID string `json:"item_id"`
	// Error is what went wrong.
	Error RealtimeError `json:"error"`
}

// ConversationItemAddedEvent says an item joined the conversation: a user
// turn, a reply, or an item the client created.
type ConversationItemAddedEvent struct {
	ServerEventHeader
	Item ServerConversationItem `json:"item"`
	// PreviousItemID is the item before it.
	PreviousItemID string `json:"previous_item_id"`
}

// ResponseCreatedEvent says a reply started.
type ResponseCreatedEvent struct {
	ServerEventHeader
	Response Response `json:"response"`
}

// ResponseOutputAudioDeltaEvent is more of the reply's audio.
type ResponseOutputAudioDeltaEvent struct {
	ServerEventHeader
	// ResponseID is the reply.
	ResponseID string `json:"response_id"`
	// ItemID is the reply's output item.
	ItemID string `json:"item_id"`
	// Delta is base64-encoded mono PCM16 at 24 kHz.
	Delta string `json:"delta"`
}

// Audio is the decoded audio, empty if Delta is not valid base64.
func (e ResponseOutputAudioDeltaEvent) Audio() []byte {
	b, err := base64.StdEncoding.DecodeString(e.Delta)
	if err != nil {
		return nil
	}
	return b
}

// ResponseOutputAudioTranscriptDeltaEvent is more of the transcript of the
// reply's audio.
type ResponseOutputAudioTranscriptDeltaEvent struct {
	ServerEventHeader
	// ResponseID is the reply.
	ResponseID string `json:"response_id"`
	// ItemID is the reply's output item.
	ItemID string `json:"item_id"`
	// Delta is the text to append to the transcript so far.
	Delta string `json:"delta"`
}

// ResponseDoneEvent says a reply ended: it completed, or was canceled, cut
// short or failed.
type ResponseDoneEvent struct {
	ServerEventHeader
	Response Response `json:"response"`
}

// ConversationDelegationCreatedEvent says the voice model handed a request
// off.
//
// With CLIENT delegation the client takes the request. With RESPONSES
// delegation the event is information only: the backend takes it.
type ConversationDelegationCreatedEvent struct {
	ServerEventHeader
	// DelegationID is the delegation, which its result names.
	DelegationID string `json:"delegation_id"`
}

// ToolArguments are a function call's arguments as a JSON object string. The
// server may send them as a string or as the object itself; an object or a
// list is kept as its JSON, and null is "{}".
type ToolArguments string

// UnmarshalJSON implements json.Unmarshaler.
func (a *ToolArguments) UnmarshalJSON(b []byte) error {
	b = bytes.TrimSpace(b)
	switch {
	case bytes.Equal(b, []byte("null")):
		*a = "{}"
		return nil
	case len(b) > 0 && (b[0] == '{' || b[0] == '['):
		var buf bytes.Buffer
		if err := json.Compact(&buf, b); err != nil {
			return err
		}
		*a = ToolArguments(buf.String())
		return nil
	default:
		var s string
		if err := json.Unmarshal(b, &s); err != nil {
			return err
		}
		*a = ToolArguments(s)
		return nil
	}
}

// DelegationToolCallEvent says the RESPONSES backend called a function.
type DelegationToolCallEvent struct {
	ServerEventHeader
	// DelegationID is the delegation the call is part of.
	DelegationID string `json:"delegation_id"`
	// CallID is the call, which its result names.
	CallID string `json:"call_id"`
	// Name is the function's name.
	Name string `json:"name"`
	// Arguments are the arguments, as a JSON object string.
	Arguments ToolArguments `json:"arguments"`
}

// The statuses of a delegation step.
const (
	DelegationStatusCompleted  = "completed"
	DelegationStatusSuperseded = "superseded"
	DelegationStatusCancelled  = "cancelled" //nolint:misspell // the server's spelling
	DelegationStatusFailed     = "failed"
)

// DelegationResponseDoneEvent says a step of a RESPONSES delegation ended.
//
// A completed step either called functions, announced before this as
// delegation.tool_call events, or answered in OutputText, which ends the
// delegation. A step that failed on a Model API error leaves the delegation
// open; any other failure ends it.
type DelegationResponseDoneEvent struct {
	ServerEventHeader
	// DelegationID is the delegation.
	DelegationID string `json:"delegation_id"`
	// Status is one of the DelegationStatus values; completed when left out.
	Status string `json:"status"`
	// OutputText is what the backend answered, when it answered.
	OutputText *string `json:"output_text"`
	// Error is the error, for a failed step.
	Error *RealtimeError `json:"error"`
	// Usage is the backend's token usage.
	Usage *Usage `json:"usage"`
}

// SafetyViolationEvent says a safety check blocked the user's input or the
// reply.
type SafetyViolationEvent struct {
	ServerEventHeader
	// ViolationType is "PROMPT" or "RESPONSE".
	ViolationType string `json:"violation_type"`
}

// MalformedEventError is a server event of a known type whose fields do not
// decode.
//
// Its message names the event type and the type of the decoding error, never
// the fields' values, which can hold transcript text.
type MalformedEventError struct {
	// EventType is the event's type.
	EventType string
	// ErrorType is the type of the decoding error.
	ErrorType string
}

// Error implements error.
func (e *MalformedEventError) Error() string {
	return fmt.Sprintf("malformed %s event (%s)", e.EventType, e.ErrorType)
}

// newServerEvent returns the event a type names, with its defaults, or nil for
// a type with no model here.
//
//nolint:cyclop // one case per event the API documents
func newServerEvent(typ string) ServerEvent {
	switch typ {
	case TypeError:
		return &ErrorEvent{Error: RealtimeError{Type: defaultErrorType}}
	case TypeSessionCreated:
		return &SessionCreatedEvent{Session: map[string]any{}}
	case TypeInputAudioBufferSpeechStarted:
		return &InputAudioBufferSpeechStartedEvent{}
	case TypeInputAudioBufferSpeechStopped:
		return &InputAudioBufferSpeechStoppedEvent{}
	case TypeInputAudioTranscriptionDelta:
		return &InputAudioTranscriptionDeltaEvent{}
	case TypeInputAudioTranscriptionCompleted:
		return &InputAudioTranscriptionCompletedEvent{}
	case TypeInputAudioTranscriptionFailed:
		return &InputAudioTranscriptionFailedEvent{Error: RealtimeError{Type: defaultErrorType}}
	case TypeConversationItemAdded:
		return &ConversationItemAddedEvent{}
	case TypeResponseCreated:
		return &ResponseCreatedEvent{}
	case TypeResponseOutputAudioDelta:
		return &ResponseOutputAudioDeltaEvent{}
	case TypeResponseOutputAudioTranscriptDelta:
		return &ResponseOutputAudioTranscriptDeltaEvent{}
	case TypeResponseDone:
		return &ResponseDoneEvent{}
	case TypeConversationDelegationCreated:
		return &ConversationDelegationCreatedEvent{}
	case TypeDelegationToolCall:
		return &DelegationToolCallEvent{Arguments: "{}"}
	case TypeDelegationResponseDone:
		return &DelegationResponseDoneEvent{Status: DelegationStatusCompleted}
	case TypeSafetyViolation:
		return &SafetyViolationEvent{}
	default:
		return nil
	}
}

// setHeader sets the identifier and type parsed from the envelope.
func setHeader(ev ServerEvent, h ServerEventHeader) {
	if s, ok := ev.(interface{ setHeader(ServerEventHeader) }); ok {
		s.setHeader(h)
	}
}

func (h *ServerEventHeader) setHeader(v ServerEventHeader) { *h = v }

// ParseServerEvent parses one text frame from the server.
//
// The envelope's type names the event. An envelope whose message is missing or
// not an object parses with the event's defaults. It returns nil, and no
// error, for a frame that is not a JSON object or an event type with no model
// here; a binary frame is the caller's to skip. A known event whose fields do
// not decode is a *MalformedEventError.
func ParseServerEvent(raw []byte) (ServerEvent, error) {
	var envelope map[string]json.RawMessage
	if err := json.Unmarshal(raw, &envelope); err != nil || envelope == nil {
		return nil, nil //nolint:nilnil,nilerr // a frame that is no event is not an error
	}
	message := envelope["message"]
	if m := bytes.TrimSpace(message); len(m) == 0 || m[0] != '{' {
		message = nil
	}
	var inner struct {
		Type any `json:"type"`
	}
	if message != nil {
		_ = json.Unmarshal(message, &inner)
	}
	var outer struct {
		Type    any `json:"type"`
		EventID any `json:"event_id"`
	}
	_ = json.Unmarshal(raw, &outer)
	typ, _ := outer.Type.(string)
	if typ == "" {
		typ, _ = inner.Type.(string)
	}
	if typ == "" {
		return nil, nil //nolint:nilnil // an event with no type is no event
	}
	ev := newServerEvent(typ)
	if ev == nil {
		return nil, nil //nolint:nilnil // an event with no model here is ignored
	}
	if message != nil {
		if err := json.Unmarshal(message, ev); err != nil {
			// Reported without the decoding error, whose text can quote the values.
			return nil, &MalformedEventError{EventType: typ, ErrorType: fmt.Sprintf("%T", err)}
		}
	}
	id, _ := outer.EventID.(string)
	setHeader(ev, ServerEventHeader{EventID: id, Type: typ})
	return ev, nil
}
