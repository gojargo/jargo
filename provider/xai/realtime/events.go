// The event models in this file are the messages of xAI's Voice Agent API: the
// session's properties, the conversation items, and the events the client sends
// and the server sends back.

package realtime

import (
	"encoding/json"
	"fmt"
	"maps"
	"strings"

	"github.com/gojargo/jargo/frames"
	"github.com/google/uuid"
)

// SupportedSampleRates are the PCM rates the API accepts.
//
//nolint:gochecknoglobals // a lookup table
var SupportedSampleRates = []int{8000, 11025, 16000, 22050, 24000, 32000, 44100, 48000}

// The audio formats.
const (
	FormatPCM  = "audio/pcm"
	FormatPCMU = "audio/pcmu"
	FormatPCMA = "audio/pcma"
)

// defaultPCMRate is the rate of a PCM format given none.
const defaultPCMRate = 24000

// AudioFormat is the format of input or output audio.
type AudioFormat struct {
	// Type is FormatPCM, FormatPCMU or FormatPCMA.
	Type string `json:"type" validate:"oneof=audio/pcm audio/pcmu audio/pcma"`
	// Rate is the sample rate of PCM audio, one of SupportedSampleRates; 0 is
	// 24000. G.711 (PCMU, PCMA) is fixed at 8000 Hz and sends no rate.
	Rate int `json:"rate,omitempty" validate:"omitempty,oneof=8000 11025 16000 22050 24000 32000 44100 48000"`
}

// PCMAudioFormat is 16-bit PCM at rate, which 0 makes 24000.
func PCMAudioFormat(rate int) *AudioFormat { return &AudioFormat{Type: FormatPCM, Rate: rate} }

// PCMUAudioFormat is G.711 mu-law, fixed at 8000 Hz.
func PCMUAudioFormat() *AudioFormat { return &AudioFormat{Type: FormatPCMU} }

// PCMAAudioFormat is G.711 A-law, fixed at 8000 Hz.
func PCMAAudioFormat() *AudioFormat { return &AudioFormat{Type: FormatPCMA} }

// MarshalJSON implements json.Marshaler, sending 24000 for a PCM format with
// no rate.
func (f AudioFormat) MarshalJSON() ([]byte, error) {
	type plain AudioFormat
	if f.Type == FormatPCM && f.Rate == 0 {
		f.Rate = defaultPCMRate
	}
	return json.Marshal(plain(f))
}

// TurnDetectionServerVAD is the server-side voice activity detection type.
const TurnDetectionServerVAD = "server_vad"

// TurnDetection configures the server-side voice activity detection. A nil
// TurnDetection on the session properties is server VAD at the server's own
// tuning, the default; NoTurnDetection turns it off (manual mode), where the
// pipeline's own turn frames commit the input buffer and ask for a response.
type TurnDetection struct {
	// Disabled is detection turned off: the session is sent no turn detection
	// at all, and a session the server describes with a null type reads as
	// disabled.
	Disabled bool `json:"-"`
	// Type is TurnDetectionServerVAD; empty is the same.
	Type string `json:"type,omitempty" validate:"omitempty,oneof=server_vad"`
	// Threshold is the activation threshold (0.1 to 0.9). Higher requires
	// louder audio.
	Threshold *float64 `json:"threshold,omitempty"`
	// SilenceDurationMs is the silence before the server ends the user's turn.
	SilenceDurationMs *int `json:"silence_duration_ms,omitempty"`
	// PrefixPaddingMs is the audio kept before the detected start of speech.
	PrefixPaddingMs *int `json:"prefix_padding_ms,omitempty"`
	// IdleTimeoutMs, when set, has the server speak again on its own after
	// this much silence following one of its responses (see EventIdleTimeout).
	IdleTimeoutMs *int `json:"idle_timeout_ms,omitempty"`
}

// NoTurnDetection turns the server's turn detection off (manual mode).
func NoTurnDetection() *TurnDetection { return &TurnDetection{Disabled: true} }

// MarshalJSON implements json.Marshaler, sending server_vad for an empty type.
func (t TurnDetection) MarshalJSON() ([]byte, error) {
	type plain TurnDetection
	if t.Type == "" {
		t.Type = TurnDetectionServerVAD
	}
	return json.Marshal(plain(t))
}

// UnmarshalJSON implements json.Unmarshaler. A missing type is server VAD, the
// default; a null type is detection turned off.
func (t *TurnDetection) UnmarshalJSON(data []byte) error {
	type plain TurnDetection
	var p plain
	if err := json.Unmarshal(data, &p); err != nil {
		return err
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	*t = TurnDetection(p)
	typ, given := fields["type"]
	switch {
	case !given:
		t.Type = TurnDetectionServerVAD
	case string(typ) == "null":
		t.Disabled = true
	}
	return nil
}

// InputAudioTranscription configures the transcription of the user's audio.
type InputAudioTranscription struct {
	// Model is the transcription model. "grok-transcribe" streams a transcript
	// as the user speaks (conversation.item.input_audio_transcription.updated).
	Model string `json:"model,omitempty"`
	// LanguageHint is a BCP-47 code biasing recognition toward one language.
	LanguageHint string `json:"language_hint,omitempty"`
	// Keyterms bias recognition toward domain terms (at most 100, each at most
	// 50 characters).
	Keyterms []string `json:"keyterms,omitempty"`
}

// The wire paths audio can take.
const (
	TransportJSON   = "json"
	TransportBinary = "binary"
)

// AudioInput configures the user's audio.
type AudioInput struct {
	Format        *AudioFormat             `json:"format,omitempty" validate:"omitempty"`
	Transcription *InputAudioTranscription `json:"transcription,omitempty"`
	// Transport is the wire path for input audio, TransportJSON or
	// TransportBinary.
	Transport string `json:"transport,omitempty" validate:"omitempty,oneof=json binary"`
}

// AudioOutput configures the model's audio.
type AudioOutput struct {
	Format *AudioFormat `json:"format,omitempty" validate:"omitempty"`
	// Speed is a playback speed multiplier (0.7 to 1.5).
	Speed *float64 `json:"speed,omitempty"`
	// Transport is the wire path for the model's audio, TransportJSON or
	// TransportBinary.
	Transport string `json:"transport,omitempty" validate:"omitempty,oneof=json binary"`
}

// AudioConfiguration configures the audio both ways.
type AudioConfiguration struct {
	Input  *AudioInput  `json:"input,omitempty" validate:"omitempty"`
	Output *AudioOutput `json:"output,omitempty" validate:"omitempty"`
}

// Reasoning controls a voice agent model's reasoning.
type Reasoning struct {
	// Effort is "high", which turns reasoning on, or "none", which turns it off.
	Effort string `json:"effort,omitempty" validate:"omitempty,oneof=high none"`
}

// SessionResumption opts in to resuming a session that drops.
type SessionResumption struct {
	// Enabled has the server cache the turns, for replay against the
	// conversation id.
	Enabled *bool `json:"enabled,omitempty"`
}

// The tool types.
const (
	ToolTypeWebSearch  = "web_search"
	ToolTypeXSearch    = "x_search"
	ToolTypeFileSearch = "file_search"
	ToolTypeFunction   = "function"
	ToolTypeMCP        = "mcp"
)

// defaultFileSearchResults is how many results a file search returns when not
// told.
const defaultFileSearchResults = 10

// WebSearchTool lets the model search the web.
type WebSearchTool struct{}

// MarshalJSON implements json.Marshaler.
func (WebSearchTool) MarshalJSON() ([]byte, error) {
	return json.Marshal(map[string]string{keyType: ToolTypeWebSearch})
}

// XSearchTool lets the model search X.
type XSearchTool struct {
	// AllowedXHandles restricts the search to these handles; empty searches
	// all.
	AllowedXHandles []string `json:"allowed_x_handles,omitempty"`
}

// MarshalJSON implements json.Marshaler.
func (t XSearchTool) MarshalJSON() ([]byte, error) {
	type plain XSearchTool
	return marshalTyped(ToolTypeXSearch, plain(t))
}

// FileSearchTool lets the model search document collections.
type FileSearchTool struct {
	// VectorStoreIDs are the collections to search.
	VectorStoreIDs []string `json:"vector_store_ids"`
	// MaxNumResults caps the results; nil is 10.
	MaxNumResults *int `json:"max_num_results,omitempty"`
}

// MarshalJSON implements json.Marshaler, sending 10 results when not told.
func (t FileSearchTool) MarshalJSON() ([]byte, error) {
	type plain FileSearchTool
	if t.MaxNumResults == nil {
		n := defaultFileSearchResults
		t.MaxNumResults = &n
	}
	return marshalTyped(ToolTypeFileSearch, plain(t))
}

// FunctionTool is a function the model may call, in the API's own form.
type FunctionTool struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	Parameters  map[string]any `json:"parameters"`
}

// MarshalJSON implements json.Marshaler.
func (t FunctionTool) MarshalJSON() ([]byte, error) {
	type plain FunctionTool
	return marshalTyped(ToolTypeFunction, plain(t))
}

// McpTool is a remote MCP server xAI manages, configured with whatever fields
// the API takes for one.
type McpTool map[string]any

// MarshalJSON implements json.Marshaler.
func (t McpTool) MarshalJSON() ([]byte, error) {
	out := maps.Clone(map[string]any(t))
	if out == nil {
		out = map[string]any{}
	}
	out[keyType] = ToolTypeMCP
	return json.Marshal(out)
}

// marshalTyped renders v with the type field set to toolType.
func marshalTyped(toolType string, v any) ([]byte, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	var m map[string]json.RawMessage
	if err = json.Unmarshal(raw, &m); err != nil {
		return nil, err
	}
	typeValue, err := json.Marshal(toolType)
	if err != nil {
		return nil, err
	}
	m[keyType] = typeValue
	return json.Marshal(m)
}

// DefaultVoice is the voice xAI documents as its own default.
const DefaultVoice = "eve"

// SessionProperties configure a Voice Agent session. A field left at its zero
// value is not sent, except the voice and the turn detection, whose defaults
// are sent: DefaultVoice and server VAD.
type SessionProperties struct {
	// Instructions are the system instructions. They are kept in step with the
	// service's system instruction (see Settings).
	Instructions string `json:"instructions,omitempty"`
	// Voice is a built-in voice id from xAI's catalog or a custom one from the
	// Custom Voices API; ids are case-insensitive. Empty is DefaultVoice.
	Voice string `json:"voice,omitempty"`
	// TurnDetection is the turn detection; nil is server VAD, NoTurnDetection
	// is manual mode.
	TurnDetection *TurnDetection `json:"turn_detection,omitempty" validate:"omitempty"`
	// Audio configures the audio both ways. Whatever is left unset is filled in
	// at setup with PCM at the pipeline's input and output rates.
	Audio *AudioConfiguration `json:"audio,omitempty" validate:"omitempty"`
	// Tools are the service's own tools in the universal form, which stand in
	// for the conversation's while it advertises none; the handlers they carry
	// are registered. They are not sent as they stand: a session update carries
	// the tools the adapter settles, in the API's form.
	Tools frames.ToolsSchema `json:"-"`
	// ProviderTools are tools already in the API's own form (WebSearchTool,
	// XSearchTool, FileSearchTool, FunctionTool, McpTool, or a map), which is
	// how xAI's built-in tools are configured. When set they are the service's
	// tools in place of Tools and are sent as they stand; the framework's
	// built-in tools cannot be added to them. A session update carries the
	// settled tools here, and a session the server describes lists its tools
	// here.
	ProviderTools []any `json:"tools,omitempty"`
	// Reasoning controls the model's reasoning.
	Reasoning *Reasoning `json:"reasoning,omitempty" validate:"omitempty"`
	// Resumption opts in to session resumption.
	Resumption *SessionResumption `json:"resumption,omitempty"`
	// Replace maps a written form onto the pronunciation the model speaks,
	// applied before synthesis.
	Replace map[string]string `json:"replace,omitempty"`
	// ID, Object and Model are what a session the server describes carries.
	// The model the service runs is its own setting, chosen on the handshake.
	ID     string `json:"id,omitempty"`
	Object string `json:"object,omitempty"`
	Model  string `json:"model,omitempty"`
}

// MarshalJSON implements json.Marshaler. The defaults are sent for an empty
// voice and a nil turn detection, disabled turn detection is not sent, and the
// tools are sent whenever ProviderTools is set, even empty, so a session update
// can clear them.
func (p SessionProperties) MarshalJSON() ([]byte, error) {
	type plain SessionProperties
	if p.Voice == "" {
		p.Voice = DefaultVoice
	}
	switch {
	case p.TurnDetection == nil:
		p.TurnDetection = &TurnDetection{Type: TurnDetectionServerVAD}
	case p.TurnDetection.Disabled:
		p.TurnDetection = nil
	}
	raw, err := json.Marshal(plain(p))
	if err != nil || p.ProviderTools == nil || len(p.ProviderTools) > 0 {
		return raw, err
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, err
	}
	m["tools"] = json.RawMessage("[]")
	return json.Marshal(m)
}

// UnmarshalJSON implements json.Unmarshaler, reading a null turn_detection as
// detection turned off: left out, it is server VAD, the default.
func (p *SessionProperties) UnmarshalJSON(data []byte) error {
	type plain SessionProperties
	var q plain
	if err := json.Unmarshal(data, &q); err != nil {
		return err
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	*p = SessionProperties(q)
	if td, given := fields["turn_detection"]; given && string(td) == "null" {
		p.TurnDetection = NoTurnDetection()
	}
	return nil
}

// TurnDetectionEnabled reports whether server VAD drives the turns.
func (p SessionProperties) TurnDetectionEnabled() bool {
	if p.TurnDetection == nil {
		return true
	}
	td := p.TurnDetection
	return !td.Disabled && (td.Type == "" || td.Type == TurnDetectionServerVAD)
}

// ItemContent is one part of a conversation item's content.
type ItemContent struct {
	// Type is "text", "audio", "input_text", "input_audio", "output_text" or
	// "output_audio".
	Type string `json:"type"`
	Text string `json:"text,omitempty"`
	// Audio is base64-encoded audio.
	Audio string `json:"audio,omitempty"`
	// Transcript is the transcript of an audio part.
	Transcript string `json:"transcript,omitempty"`
}

// The conversation item types.
const (
	ItemMessage            = "message"
	ItemFunctionCall       = "function_call"
	ItemFunctionCallOutput = "function_call_output"
	ItemForceMessage       = "force_message"
)

// ConversationItem is an item of the session's conversation: a message, a
// function call, a function call's output, or a forced message.
type ConversationItem struct {
	// ID identifies the item; NewConversationItem generates one.
	ID     string `json:"id"`
	Object string `json:"object,omitempty"`
	// Type is ItemMessage, ItemFunctionCall, ItemFunctionCallOutput or
	// ItemForceMessage.
	Type string `json:"type"`
	// Status is "completed", "in_progress" or "incomplete".
	Status string `json:"status,omitempty"`
	// Role is "user", "assistant", "system" or "tool".
	Role    string        `json:"role,omitempty"`
	Content []ItemContent `json:"content,omitempty"`
	// CallID, Name and Arguments describe a function call; the arguments are
	// the JSON text the model wrote. CallID and Output describe its output.
	CallID    string  `json:"call_id,omitempty"`
	Name      string  `json:"name,omitempty"`
	Arguments string  `json:"arguments,omitempty"`
	Output    *string `json:"output,omitempty"`
}

// NewConversationItem builds an item of the given type under a fresh id.
func NewConversationItem(itemType string) ConversationItem {
	return ConversationItem{ID: strings.ReplaceAll(uuid.NewString(), "-", ""), Type: itemType}
}

// Conversation is the conversation a session holds (the API's
// RealtimeConversation).
type Conversation struct {
	ID     string `json:"id"`
	Object string `json:"object"`
}

// The modalities a response is made of.
const (
	ModalityText  = "text"
	ModalityAudio = "audio"
)

// ResponseProperties configure one response.
type ResponseProperties struct {
	// Modalities are what the response is made of; nil is text and audio.
	Modalities []string `json:"modalities,omitempty"`
	// Instructions override the session's for this response only.
	Instructions string `json:"instructions,omitempty"`
}

// MarshalJSON implements json.Marshaler, sending text and audio for nil
// modalities.
func (r ResponseProperties) MarshalJSON() ([]byte, error) {
	type plain ResponseProperties
	if r.Modalities == nil {
		r.Modalities = []string{ModalityText, ModalityAudio}
	}
	return json.Marshal(plain(r))
}

// Error is an error the server reports (the API's RealtimeError).
type Error struct {
	Type    string `json:"type,omitempty"`
	Code    string `json:"code,omitempty"`
	Message string `json:"message"`
	Param   string `json:"param,omitempty"`
	EventID string `json:"event_id,omitempty"`
}

// ClientEvent is what every event the client sends shares: a fresh id and the
// event's type.
type ClientEvent struct {
	EventID string `json:"event_id"`
	Type    string `json:"type"`
}

func newClientEvent(eventType string) ClientEvent {
	return ClientEvent{EventID: uuid.NewString(), Type: eventType}
}

// SessionUpdateEvent updates the session's properties.
type SessionUpdateEvent struct {
	ClientEvent
	Session SessionProperties `json:"session"`
}

// NewSessionUpdateEvent builds a session update.
func NewSessionUpdateEvent(session SessionProperties) SessionUpdateEvent {
	return SessionUpdateEvent{ClientEvent: newClientEvent("session.update"), Session: session}
}

// InputAudioBufferAppendEvent appends base64-encoded audio to the input buffer.
type InputAudioBufferAppendEvent struct {
	ClientEvent
	Audio string `json:"audio"`
}

// NewInputAudioBufferAppendEvent builds an append of base64-encoded audio.
func NewInputAudioBufferAppendEvent(audio string) InputAudioBufferAppendEvent {
	return InputAudioBufferAppendEvent{ClientEvent: newClientEvent("input_audio_buffer.append"), Audio: audio}
}

// NewInputAudioBufferCommitEvent commits the input buffer, in manual mode.
func NewInputAudioBufferCommitEvent() ClientEvent { return newClientEvent("input_audio_buffer.commit") }

// NewInputAudioBufferClearEvent clears the input buffer.
func NewInputAudioBufferClearEvent() ClientEvent { return newClientEvent("input_audio_buffer.clear") }

// ConversationItemCreateEvent adds an item to the conversation.
type ConversationItemCreateEvent struct {
	ClientEvent
	// PreviousItemID is the item to insert after, if any.
	PreviousItemID string           `json:"previous_item_id,omitempty"`
	Item           ConversationItem `json:"item"`
}

// NewConversationItemCreateEvent builds the addition of item.
func NewConversationItemCreateEvent(item ConversationItem) ConversationItemCreateEvent {
	return ConversationItemCreateEvent{ClientEvent: newClientEvent("conversation.item.create"), Item: item}
}

// ResponseCreateEvent asks the model to respond.
type ResponseCreateEvent struct {
	ClientEvent
	Response *ResponseProperties `json:"response,omitempty"`
}

// NewResponseCreateEvent builds a request for a response.
func NewResponseCreateEvent(response *ResponseProperties) ResponseCreateEvent {
	return ResponseCreateEvent{ClientEvent: newClientEvent("response.create"), Response: response}
}

// NewResponseCancelEvent cancels the response in progress.
func NewResponseCancelEvent() ClientEvent { return newClientEvent("response.cancel") }

// ConversationItemTruncateEvent truncates an assistant audio item at the point
// it was heard to.
type ConversationItemTruncateEvent struct {
	ClientEvent
	ItemID       string `json:"item_id"`
	ContentIndex int    `json:"content_index"`
	AudioEndMs   int    `json:"audio_end_ms"`
}

// NewConversationItemTruncateEvent builds a truncation of an item's audio.
func NewConversationItemTruncateEvent(itemID string, contentIndex, audioEndMs int) ConversationItemTruncateEvent {
	return ConversationItemTruncateEvent{
		ClientEvent: newClientEvent("conversation.item.truncate"),
		ItemID:      itemID, ContentIndex: contentIndex, AudioEndMs: audioEndMs,
	}
}

// ConversationItemDeleteEvent deletes a conversation item.
type ConversationItemDeleteEvent struct {
	ClientEvent
	ItemID string `json:"item_id"`
}

// NewConversationItemDeleteEvent builds the deletion of an item.
func NewConversationItemDeleteEvent(itemID string) ConversationItemDeleteEvent {
	return ConversationItemDeleteEvent{ClientEvent: newClientEvent("conversation.item.delete"), ItemID: itemID}
}

// Usage is a response's token accounting. Every field can be missing: xAI
// sends an empty usage on some events.
type Usage struct {
	TotalTokens  *int64 `json:"total_tokens"`
	InputTokens  *int64 `json:"input_tokens"`
	OutputTokens *int64 `json:"output_tokens"`
}

// Response is a response the server describes.
type Response struct {
	ID     string `json:"id"`
	Object string `json:"object"`
	// Status is "completed", "in_progress", "incomplete", "failed" or the
	// API's spelling of canceled.
	Status        string             `json:"status"`
	StatusDetails any                `json:"status_details,omitempty"`
	Output        []ConversationItem `json:"output"`
	Usage         *Usage             `json:"usage,omitempty"`
}

// ContentPart is a content part of a response.
type ContentPart struct {
	Type       string `json:"type"`
	Transcript string `json:"transcript,omitempty"`
}

// ServerEvent is an event the server sends. Every event type the API documents
// is one of its shapes, so the fields an event does not carry are left empty.
// Raw is the event as it arrived, which carries the fields of an event (an MCP
// one, a DTMF one) the API extends.
type ServerEvent struct {
	EventID string `json:"event_id"`
	Type    string `json:"type"`

	Session      *SessionProperties `json:"session,omitempty"`
	Conversation *Conversation      `json:"conversation,omitempty"`
	Item         *ConversationItem  `json:"item,omitempty"`
	Response     *Response          `json:"response,omitempty"`
	Usage        *Usage             `json:"usage,omitempty"`
	Part         *ContentPart       `json:"part,omitempty"`
	Error        *Error             `json:"error,omitempty"`

	PreviousItemID string `json:"previous_item_id,omitempty"`
	ItemID         string `json:"item_id,omitempty"`
	ResponseID     string `json:"response_id,omitempty"`
	CallID         string `json:"call_id,omitempty"`
	Name           string `json:"name,omitempty"`
	OutputIndex    *int   `json:"output_index,omitempty"`
	ContentIndex   *int   `json:"content_index,omitempty"`
	AudioEndMs     *int   `json:"audio_end_ms,omitempty"`
	Delta          string `json:"delta,omitempty"`
	Transcript     string `json:"transcript,omitempty"`
	Arguments      string `json:"arguments,omitempty"`
	Digit          string `json:"digit,omitempty"`
	Timestamp      int64  `json:"timestamp,omitempty"`

	Raw json.RawMessage `json:"-"`
}

// serverEventTypes are the event types the API documents.
//
//nolint:gochecknoglobals // a lookup table
var serverEventTypes = map[string]bool{
	"error":                       true,
	"ping":                        true,
	"session.created":             true,
	"session.updated":             true,
	"conversation.created":        true,
	"conversation.item.added":     true,
	"conversation.item.deleted":   true,
	"conversation.item.truncated": true,
	"conversation.item.input_audio_transcription.updated":   true,
	"conversation.item.input_audio_transcription.completed": true,
	"input_audio_buffer.speech_started":                     true,
	"input_audio_buffer.speech_stopped":                     true,
	"input_audio_buffer.committed":                          true,
	"input_audio_buffer.cleared":                            true,
	"input_audio_buffer.timeout_triggered":                  true,
	"input_audio_buffer.dtmf_event_received":                true,
	"response.created":                                      true,
	"response.output_item.added":                            true,
	"response.output_item.done":                             true,
	"response.content_part.added":                           true,
	"response.content_part.done":                            true,
	"response.output_audio_transcript.delta":                true,
	"response.output_audio_transcript.done":                 true,
	"response.output_audio.delta":                           true,
	"response.output_audio.done":                            true,
	"response.output_text.delta":                            true,
	"response.text.delta":                                   true,
	"response.function_call_arguments.delta":                true,
	"response.function_call_arguments.done":                 true,
	"mcp_list_tools.in_progress":                            true,
	"mcp_list_tools.completed":                              true,
	"mcp_list_tools.failed":                                 true,
	"response.mcp_call_arguments.delta":                     true,
	"response.mcp_call_arguments.done":                      true,
	"response.mcp_call.in_progress":                         true,
	"response.mcp_call.completed":                           true,
	"response.mcp_call.failed":                              true,
	"response.done":                                         true,
}

// unimplementedEventError reports an event of a type the API does not
// document.
type unimplementedEventError struct{ eventType string }

// Error implements error.
func (e *unimplementedEventError) Error() string {
	return "Unimplemented server event type: " + e.eventType
}

// ParseServerEvent parses an event the server sent. An event of a type the API
// does not document, or one that cannot be read, is an error quoting it.
func ParseServerEvent(data []byte) (*ServerEvent, error) {
	var ev ServerEvent
	if err := json.Unmarshal(data, &ev); err != nil {
		return nil, fmt.Errorf("%w \n\n%s", err, data)
	}
	if !serverEventTypes[ev.Type] {
		return nil, fmt.Errorf("%w \n\n%s", &unimplementedEventError{eventType: ev.Type}, data)
	}
	ev.Raw = append(json.RawMessage(nil), data...)
	return &ev, nil
}
