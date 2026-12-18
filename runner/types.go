package runner

import (
	"encoding/json"
	"net/http"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/transport/rtc"
	"github.com/gojargo/jargo/transport/wsserver/amazonconnect"
)

// CallData is what a telephony provider's opening WebSocket messages say about
// the call, parsed by ParseTelephonyWebSocket and exposed on the bot's
// arguments by CreateTransport. Fields a provider does not send stay empty. For
// an eval harness only Body is set, to the connection's eval flags.
type CallData struct {
	// StreamID is the provider's media-stream identifier. For Amazon Connect it
	// is the A2A session (context) ID.
	StreamID string `json:"stream_id,omitempty"`
	// CallID is the provider's call identifier, normalized across providers:
	// Twilio's callSid, Plivo's callId, Exotel's call_sid, Telnyx's
	// call_control_id, Amazon Connect's contact ARN.
	CallID string `json:"call_id,omitempty"`
	// FromNumber is the caller's number.
	FromNumber string `json:"from,omitempty"`
	// ToNumber is the dialed number.
	ToNumber string `json:"to,omitempty"`
	// Body holds the custom parameters the provider sent, such as Twilio's TwiML
	// stream parameters, or an eval harness's connection flags.
	Body map[string]any `json:"body,omitempty"`

	// OutboundEncoding is Telnyx's outbound media encoding.
	OutboundEncoding string `json:"outbound_encoding,omitempty"`
	// AccountSID is Exotel's account sid.
	AccountSID string `json:"account_sid,omitempty"`
	// CustomParameters are Exotel's custom parameters, a string or an object.
	CustomParameters any `json:"custom_parameters,omitempty"`

	// The fields below are Amazon Connect's, from its INIT_SESSION request.

	// ContextID is the A2A session ID. A reconnected voice session reuses it.
	ContextID string `json:"context_id,omitempty"`
	// InstanceARN is the ARN of the Connect instance.
	InstanceARN string `json:"instance_arn,omitempty"`
	// ContactARN is the ARN of the Connect contact.
	ContactARN string `json:"contact_arn,omitempty"`
	// IsAudio reports whether Connect negotiated audio streaming (voice) rather
	// than text (chat).
	IsAudio bool `json:"is_audio,omitempty"`
	// InteractionMode is "HANDOFF" when the agent talks to the customer, and
	// "DELEGATE" when it handles a request for Connect's own AI agent.
	InteractionMode string `json:"interaction_mode,omitempty"`
	// SupportedFinishTypes are the finish types the orchestrator can route on.
	SupportedFinishTypes []string `json:"supported_finish_types,omitempty"`
	// History is the conversation so far, as A2A messages, oldest first.
	History []map[string]any `json:"history,omitempty"`
	// ContactContext holds the customer address, the system address and the
	// channel, when Connect shares them.
	ContactContext map[string]any `json:"contact_context,omitempty"`
	// InitMessage is the raw INIT_SESSION frame, which CreateTransport hands to
	// the serializer.
	InitMessage string `json:"init_message,omitempty"`
}

// IsDelegated reports whether an Amazon Connect agent handles a request for
// Connect's own AI agent, not the customer.
func (c *CallData) IsDelegated() bool {
	return c.InteractionMode == amazonconnect.InteractionDelegate
}

// Arguments is what the runner hands a bot for one session. Each transport has
// its own type, which a bot can switch on: *WebRTCRunnerArguments,
// *WebSocketRunnerArguments, *LiveKitRunnerArguments, or the plain
// *RunnerArguments.
type Arguments interface {
	// Base returns the fields every session has.
	Base() *BaseArguments
}

// BaseArguments holds what every session has, whatever its transport.
type BaseArguments struct {
	// HandleSigint and HandleSigterm say whether the bot should install its own
	// signal handlers. The runner handles signals itself, so both are false.
	HandleSigint  bool
	HandleSigterm bool
	// PipelineIdleTimeout is how long the pipeline may stay idle before shutting
	// down; zero disables it. The runner sets 300 seconds.
	PipelineIdleTimeout time.Duration
	// Body is the request data passed from the runner's entry point, as JSON. It
	// is nil when none was given, which a bot can tell from an empty object.
	Body json.RawMessage
	// CallData is the parsed telephony handshake, set by CreateTransport for a
	// telephony connection and nil otherwise.
	CallData *CallData
	// SessionID identifies this session.
	SessionID string
	// CLIArgs are the runner's parsed command-line arguments.
	CLIArgs *Args
}

// Base returns the arguments themselves.
func (a *BaseArguments) Base() *BaseArguments { return a }

// newRunnerArguments returns the fields every session starts with.
func newRunnerArguments(body json.RawMessage, sessionID string) BaseArguments {
	return BaseArguments{
		PipelineIdleTimeout: 300 * time.Second,
		Body:                body,
		SessionID:           sessionID,
	}
}

// WebRTCRunnerArguments is a session over a WebRTC peer connection the runner
// has already answered.
type WebRTCRunnerArguments struct {
	BaseArguments
	// WebRTCConnection is the session's peer connection.
	WebRTCConnection *rtc.Connection
}

// WebSocketRunnerArguments is a session over a WebSocket the runner has
// accepted: a telephony provider's media stream, or a plain WebSocket client.
type WebSocketRunnerArguments struct {
	BaseArguments
	// WebSocket is the accepted connection.
	WebSocket *websocket.Conn
	// TransportType is "websocket" for a plain WebSocket client. Empty means a
	// telephony provider or an eval harness, detected from its first messages;
	// CreateTransport then sets it to what it found (for example "twilio", or
	// "eval").
	TransportType string
	// Header holds the HTTP headers of the request the WebSocket was upgraded
	// from. CreateTransport reads an Amazon Connect session's traceparent from
	// it.
	Header http.Header

	// genericTelephony marks a socket the runner admitted without Amazon
	// Connect's bearer token, so it cannot become a Connect session.
	genericTelephony bool

	// A successful parse of the handshake is kept, since the messages it read
	// are gone from the socket afterwards. A failed one is not, so it can be
	// tried again.
	parseMu    sync.Mutex
	parsed     bool
	parsedType string
	parsedData *CallData
}

// LiveKitRunnerArguments is a session in a LiveKit room the bot joins.
type LiveKitRunnerArguments struct {
	BaseArguments
	// RoomName is the room to join.
	RoomName string
	// URL is the LiveKit server URL.
	URL string
	// Token is the bot's access token for the room.
	Token string
}
