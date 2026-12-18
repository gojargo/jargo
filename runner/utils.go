package runner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/internal/jsonmsg"
	"github.com/gojargo/jargo/transport"
	"github.com/gojargo/jargo/transport/livekit"
	"github.com/gojargo/jargo/transport/rtc"
	"github.com/gojargo/jargo/transport/wsserver"
	"github.com/gojargo/jargo/transport/wsserver/amazonconnect"
	"github.com/gojargo/jargo/transport/wsserver/evalws"
	"github.com/gojargo/jargo/transport/wsserver/exotel"
	"github.com/gojargo/jargo/transport/wsserver/plivo"
	"github.com/gojargo/jargo/transport/wsserver/protobuf"
	"github.com/gojargo/jargo/transport/wsserver/telnyx"
	"github.com/gojargo/jargo/transport/wsserver/twilio"
)

// The telephony providers the runner recognizes.
const (
	transportTwilio = "twilio"
	transportTelnyx = "telnyx"
	transportPlivo  = "plivo"
	transportExotel = "exotel"
	// transportAmazonConnect is Amazon Connect's agent-to-agent (A2A) protocol.
	transportAmazonConnect = "amazon_connect"
	transportUnknown       = "unknown"
	// transportEval is an eval harness, recognized from its eval-connect
	// message rather than a provider's handshake.
	transportEval = "eval"
)

// ErrHandshakeClosed is returned when a telephony WebSocket closes before it
// sends any message.
var ErrHandshakeClosed = errors.New("runner: WebSocket closed before receiving telephony handshake messages")

// ErrMissingTransportParams is returned when a session arrives on a transport
// TransportParams does not configure.
var ErrMissingTransportParams = errors.New("runner: missing transport params")

// ErrUnsupportedProvider is returned for a telephony provider the runner does
// not recognize.
var ErrUnsupportedProvider = errors.New(
	"runner: unsupported telephony provider; supported providers: twilio, telnyx, plivo, exotel, amazon_connect")

// ErrAmazonConnectNotAdmitted is returned for an Amazon Connect INIT_SESSION
// arriving on a socket the runner admitted without Connect's bearer token.
var ErrAmazonConnectNotAdmitted = errors.New("runner: Amazon Connect sessions must connect with the Connect " +
	"bearer token, which this socket was not admitted with")

// ErrAmazonConnectNoInitReply is returned when the Amazon Connect serializer
// gives no reply to INIT_SESSION.
var ErrAmazonConnectNoInitReply = errors.New("runner: the Amazon Connect serializer produced no INIT_SESSION reply")

// ErrAmazonConnectInitRejected is returned when the Amazon Connect serializer
// answers INIT_SESSION with an error. The error reply is still sent to Connect.
var ErrAmazonConnectInitRejected = errors.New("runner: Amazon Connect rejected the INIT_SESSION request as malformed")

// ErrSerializerRequired is returned when a plain WebSocket session has no
// serializer configured.
var ErrSerializerRequired = errors.New("runner: WebSocketParams.Serializer is required for a plain WebSocket")

// ErrUnsupportedArguments is returned for runner arguments CreateTransport
// cannot build a transport for.
var ErrUnsupportedArguments = errors.New("runner: unsupported runner arguments type")

// WebSocketParams configures a WebSocket transport: its transport parameters
// and the serializer for its wire format. For a telephony provider the runner
// sets the serializer itself.
type WebSocketParams struct {
	wsserver.Params
	Serializer wsserver.Serializer
}

// TransportParams says how to configure each transport a session may arrive
// on. Each field builds the parameters when its transport is selected.
//
// A TransportParams that sets no field gives every transport audio in and out,
// and a plain WebSocket client the protobuf serializer. One that sets any field
// configures only those transports: a session on a transport whose field is
// nil fails with ErrMissingTransportParams.
type TransportParams struct {
	WebRTC    func() transport.Params
	LiveKit   func() transport.Params
	WebSocket func() WebSocketParams
	Twilio    func() WebSocketParams
	Telnyx    func() WebSocketParams
	Plivo     func() WebSocketParams
	Exotel    func() WebSocketParams
	// AmazonConnect configures an Amazon Connect A2A session. The runner turns
	// audio on or off and sets the serializer from Connect's INIT_SESSION, so
	// plain parameters do:
	//
	//	AmazonConnect: func() runner.WebSocketParams {
	//		return runner.WebSocketParams{Params: wsserver.DefaultParams()}
	//	},
	AmazonConnect func() WebSocketParams
	// Eval configures the transport an eval harness connecting to /ws gets. A
	// nil Serializer defaults to the eval serializer, so a bot only has to opt
	// in:
	//
	//	Eval: func() evalws.TransportParams {
	//		return evalws.TransportParams{Params: wsserver.DefaultParams()}
	//	},
	Eval func() evalws.TransportParams
}

// configured reports whether p sets any transport's parameters.
func (p TransportParams) configured() bool {
	return p.WebRTC != nil || p.LiveKit != nil || p.WebSocket != nil || p.Twilio != nil ||
		p.Telnyx != nil || p.Plivo != nil || p.Exotel != nil || p.AmazonConnect != nil || p.Eval != nil
}

// TransportOverride sets transport parameters every transport shares, on
// whichever transport a session uses: a noise filter, video input or output.
// Filters and mixers are values a session owns, so create them for each
// session rather than once for the program.
type TransportOverride func(*transport.Params)

// applyOverrides applies overrides to params and validates the result.
func applyOverrides(params *transport.Params, overrides []TransportOverride) error {
	if len(overrides) == 0 {
		return nil
	}
	for _, override := range overrides {
		override(params)
	}
	return params.Validate()
}

// mediaParams returns the parameters of the WebRTC or LiveKit transport: those
// build makes, or audio in and out when p configures no transport.
func (p TransportParams) mediaParams(key, field string, build func() transport.Params,
	overrides []TransportOverride,
) (transport.Params, error) {
	var params transport.Params
	switch {
	case !p.configured():
		slog.Debug("runner: using default audio transport params", "transport", key)
		params = transport.DefaultParams()
	case build == nil:
		return transport.Params{}, missingParams(key, field)
	default:
		slog.Debug("runner: using transport params", "transport", key)
		params = build()
	}
	if err := applyOverrides(&params, overrides); err != nil {
		return transport.Params{}, err
	}
	return params, nil
}

// missingParams reports a transport with no parameters configured.
func missingParams(key, field string) error {
	return fmt.Errorf("%w for %q: set TransportParams.%s", ErrMissingTransportParams, key, field)
}

// webSocketParams returns the parameters for a WebSocket transport, by key,
// with overrides applied. When p configures no transport they are audio in and
// out, with the protobuf serializer for a plain WebSocket client; a telephony
// provider gets its serializer when its transport is created.
func (p TransportParams) webSocketParams(key string, overrides []TransportOverride) (WebSocketParams, error) {
	var (
		build func() WebSocketParams
		field string
	)
	switch key {
	case transportWebSocket:
		build, field = p.WebSocket, "WebSocket"
	case transportTwilio:
		build, field = p.Twilio, "Twilio"
	case transportTelnyx:
		build, field = p.Telnyx, "Telnyx"
	case transportPlivo:
		build, field = p.Plivo, "Plivo"
	case transportExotel:
		build, field = p.Exotel, "Exotel"
	case transportAmazonConnect:
		build, field = p.AmazonConnect, "AmazonConnect"
	default:
		return WebSocketParams{}, fmt.Errorf("%w: %q", ErrUnsupportedProvider, key)
	}
	var params WebSocketParams
	switch {
	case !p.configured():
		slog.Debug("runner: using default audio transport params", "transport", key)
		params = WebSocketParams{Params: wsserver.DefaultParams()}
		if key == transportWebSocket {
			// A plain WebSocket client speaks protobuf frames.
			params.Serializer = protobuf.New()
		}
	case build == nil:
		return WebSocketParams{}, missingParams(key, field)
	default:
		slog.Debug("runner: using transport params", "transport", key)
		params = build()
	}
	if err := applyOverrides(&params.Params.Params, overrides); err != nil {
		return WebSocketParams{}, err
	}
	return params, nil
}

// evalTransportParams returns the eval transport's parameters, with overrides
// applied and its serializer defaulted, so a bot only has to opt into the eval
// transport.
func (p TransportParams) evalTransportParams(overrides []TransportOverride) (evalws.TransportParams, error) {
	var params evalws.TransportParams
	switch {
	case !p.configured():
		slog.Debug("runner: using default audio transport params", "transport", transportEval)
		params = evalws.TransportParams{Params: wsserver.DefaultParams()}
	case p.Eval == nil:
		return evalws.TransportParams{}, missingParams(transportEval, "Eval")
	default:
		slog.Debug("runner: using transport params", "transport", transportEval)
		params = p.Eval()
	}
	if err := applyOverrides(&params.Params.Params, overrides); err != nil {
		return evalws.TransportParams{}, err
	}
	if params.Serializer == nil {
		params.Serializer = evalws.NewSerializer()
	}
	return params, nil
}

// field reads one string field of a JSON object, or "".
func field(m map[string]any, key string) string {
	s, _ := m[key].(string)
	return s
}

// object reads one object field of a JSON object, or an empty one.
func object(m map[string]any, key string) map[string]any {
	o, _ := m[key].(map[string]any)
	if o == nil {
		return map[string]any{}
	}
	return o
}

func has(m map[string]any, key string) bool {
	_, ok := m[key]
	return ok
}

// detectTransportType tells which telephony provider sent message from its
// shape, or reports "unknown".
func detectTransportType(message map[string]any) string {
	ctx := context.Background()
	slog.Log(ctx, levelTrace, "runner: === Auto-Detection Analysis ===")
	detected := detectProvider(message)
	if detected == transportUnknown {
		slog.Log(ctx, levelTrace, "runner: Auto-detection failed - unknown format")
		return transportUnknown
	}
	slog.Log(ctx, levelTrace, "runner: Auto-detected: "+strings.ToUpper(detected))
	return detected
}

// detectProvider matches message against each provider's opening message.
//
//nolint:cyclop // one condition per provider
func detectProvider(message map[string]any) string {
	start := object(message, "start")
	isStart := field(message, "event") == "start" && has(message, "start")
	switch {
	case isStart && has(start, "streamSid") && has(start, "callSid"):
		return transportTwilio
	case has(message, "stream_id") && has(message, "start") && has(start, "call_control_id"):
		return transportTelnyx
	case has(message, "start") && has(start, "streamId") && has(start, "callId"):
		return transportPlivo
	case isStart && has(start, "stream_sid") && has(start, "call_sid") && has(start, "account_sid"):
		return transportExotel
	case amazonconnect.IsInitSession(message):
		// A JSON-RPC INIT_SESSION request.
		return transportAmazonConnect
	default:
		return transportUnknown
	}
}

// parseEvalConnect returns the eval flags of an eval-connect message, or nil
// for any other message.
func parseEvalConnect(message map[string]any) *evalws.ConnectionFlags {
	// A cheap check first, so a provider's handshake is not looked at further.
	if field(message, "type") != "client-message" {
		return nil
	}
	return evalws.ParseConnect(message)
}

// evalFlagsBody is the connection's eval flags as the call data's body.
func evalFlagsBody(flags *evalws.ConnectionFlags) map[string]any {
	return map[string]any{
		"skip_tts":           flags.SkipTTS,
		"capture_bot_audio":  flags.CaptureBotAudio,
		"capture_bot_images": flags.CaptureBotImages,
	}
}

// evalFlags reads the connection's eval flags back from the call data's body.
func evalFlags(body map[string]any) evalws.ConnectionFlags {
	var flags evalws.ConnectionFlags
	flags.SkipTTS, _ = body["skip_tts"].(bool)
	flags.CaptureBotAudio, _ = body["capture_bot_audio"].(bool)
	flags.CaptureBotImages, _ = body["capture_bot_images"].(bool)
	return flags
}

// levelTrace is the level below debug that the most verbose logs go out at.
const levelTrace = slog.LevelDebug - 4

// readMessage reads the next message as a JSON object, logging it as which
// message it is, and returns it with its raw text. A message that is not one
// reads as an empty object.
func readMessage(ctx context.Context, args *WebSocketRunnerArguments, which string) (map[string]any, string, error) {
	_, data, err := args.WebSocket.Read(ctx)
	if err != nil {
		return nil, "", err
	}
	slog.Log(ctx, levelTrace, "runner: "+which+" message: "+string(data))
	m := map[string]any{}
	if len(data) > 0 {
		if err := json.Unmarshal(data, &m); err != nil || m == nil {
			m = map[string]any{}
		}
	}
	return m, string(data), nil
}

// ParseTelephonyWebSocket reads a telephony provider's opening messages and
// reports which provider it is and what it says about the call.
//
// It reads the first message, which is required, and a second one, which some
// providers never send.
//
// An eval harness is recognized from its first message alone, an eval-connect:
// the transport type is "eval" and the call data's Body holds the connection's
// eval flags. No second message is read, so the harness's next message reaches
// the eval transport.
//
// Amazon Connect is recognized from its first message alone too, its
// INIT_SESSION request: the transport type is "amazon_connect", and the call
// data holds what INIT_SESSION says, the raw message in InitMessage. The next
// message (CHANNEL_STATE) is left for the transport's serializer. A socket the
// runner admitted without Connect's bearer token fails with
// ErrAmazonConnectNotAdmitted instead.
//
// It is idempotent: the messages it reads are gone from the socket, so a
// successful parse is kept on args and returned again. A parse that fails is
// not kept, so a later call reads on from the socket. The transport
// CreateTransport builds reads from the message after them.
func ParseTelephonyWebSocket(ctx context.Context, args *WebSocketRunnerArguments) (string, *CallData, error) {
	args.parseMu.Lock()
	defer args.parseMu.Unlock()
	if args.parsed {
		return args.parsedType, args.parsedData, nil
	}
	transportType, data, err := parseTelephonyWebSocket(ctx, args)
	if err != nil {
		return "", nil, err
	}
	args.parsed, args.parsedType, args.parsedData = true, transportType, data
	return transportType, data, nil
}

func parseTelephonyWebSocket(ctx context.Context, args *WebSocketRunnerArguments) (string, *CallData, error) {
	first, firstRaw, err := readMessage(ctx, args, "First")
	if err != nil {
		return "", nil, fmt.Errorf("%w: %w", ErrHandshakeClosed, err)
	}

	if flags := parseEvalConnect(first); flags != nil {
		slog.Debug("runner: Detected transport: eval (from first message)")
		return transportEval, &CallData{Body: evalFlagsBody(flags)}, nil
	}

	if detectTransportType(first) == transportAmazonConnect {
		// INIT_SESSION is recognized from the first message alone. The next
		// message (CHANNEL_STATE) is left for the transport's serializer.
		if args.genericTelephony {
			return "", nil, ErrAmazonConnectNotAdmitted
		}
		slog.Debug("runner: Detected transport: amazon_connect (from first message)")
		return transportAmazonConnect, amazonConnectCallData(first, firstRaw), nil
	}

	second, _, err := readMessage(ctx, args, "Second")
	if err != nil {
		slog.Warn("runner: Only received one WebSocket message, expected two")
		second = map[string]any{}
	}

	transportType := detectTransportType(first)
	raw := first
	switch {
	case transportType != transportUnknown:
		slog.Debug("runner: Detected transport: " + transportType + " (from first message)")
	case detectTransportType(second) != transportUnknown:
		transportType = detectTransportType(second)
		raw = second
		slog.Debug("runner: Detected transport: " + transportType + " (from second message)")
	default:
		raw = second
		slog.Warn("runner: Could not auto-detect transport type")
	}

	start := object(raw, "start")
	data := &CallData{}
	switch transportType {
	case transportTwilio:
		body := object(start, "customParameters")
		data.StreamID = field(start, "streamSid")
		data.CallID = field(start, "callSid")
		data.Body = body
		// Twilio carries from and to as TwiML stream parameters; promoting them
		// makes the call data read the same across providers.
		data.FromNumber = field(body, "from_number")
		data.ToNumber = field(body, "to_number")
	case transportTelnyx:
		data.StreamID = field(raw, "stream_id")
		// Telnyx's call identifier is its call_control_id.
		data.CallID = field(start, "call_control_id")
		data.OutboundEncoding = field(object(start, "media_format"), "encoding")
		data.FromNumber = field(start, "from")
		data.ToNumber = field(start, "to")
	case transportPlivo:
		data.StreamID = field(start, "streamId")
		data.CallID = field(start, "callId")
	case transportExotel:
		data.StreamID = field(start, "stream_sid")
		data.CallID = field(start, "call_sid")
		data.AccountSID = field(start, "account_sid")
		data.FromNumber = field(start, "from")
		data.ToNumber = field(start, "to")
		data.CustomParameters = start["custom_parameters"]
		if data.CustomParameters == nil {
			data.CustomParameters = ""
		}
	}
	slog.Debug("runner: Parsed - Type: "+transportType, "data", data)
	return transportType, data, nil
}

// amazonConnectCallData is the call data of Amazon Connect's INIT_SESSION
// request, message, whose raw text is raw. IsInitSession has checked its shape.
func amazonConnectCallData(message map[string]any, raw string) *CallData {
	rpcMessage := object(object(message, "params"), "message")
	parts, _ := rpcMessage["parts"].([]any)
	part, _ := parts[0].(map[string]any)
	init := object(object(part, "data"), "initSession")

	mode := amazonconnect.InteractionHandoff
	if m, ok := init["interactionMode"].(string); ok {
		mode = m
	}
	var finishTypes []string
	list, _ := init["supportedFinishTypes"].([]any)
	for _, v := range list {
		if s, ok := v.(string); ok {
			finishTypes = append(finishTypes, s)
		}
	}
	var history []map[string]any
	items, _ := init["history"].([]any)
	for _, v := range items {
		if item, ok := v.(map[string]any); ok {
			history = append(history, item)
		}
	}
	contactContext, _ := init["contactContext"].(map[string]any)

	return &CallData{
		StreamID:    field(rpcMessage, "contextId"),
		CallID:      field(init, "contactArn"),
		ContextID:   field(rpcMessage, "contextId"),
		InstanceARN: field(init, "instanceArn"),
		ContactARN:  field(init, "contactArn"),
		IsAudio: jsonmsg.Truthy(init["audioInputConfiguration"]) ||
			jsonmsg.Truthy(init["audioOutputConfiguration"]),
		InteractionMode:      mode,
		SupportedFinishTypes: finishTypes,
		History:              history,
		ContactContext:       contactContext,
		InitMessage:          raw,
	}
}

// createTelephonyTransport builds the WebSocket transport for a detected
// telephony provider, with the provider's serializer built from the call data
// the handshake carried.
func createTelephonyTransport(ctx context.Context, args *WebSocketRunnerArguments, params WebSocketParams,
	transportType string, callData *CallData,
) (transport.Transport, error) {
	// Telephony audio never carries a WAV header.
	params.AddWAVHeader = false
	slog.Info("runner: using pre-detected telephony provider", "provider", transportType)

	if transportType == transportAmazonConnect {
		return createAmazonConnectTransport(ctx, args, params, callData)
	}
	serializer, err := telephonySerializer(transportType, callData)
	if err != nil {
		return nil, err
	}
	params.Serializer = serializer
	return wsserver.NewTransport(args.WebSocket, params.Serializer, params.Params), nil
}

// createAmazonConnectTransport builds the transport of an Amazon Connect
// session. INIT_SESSION decides voice or chat: the serializer answers it
// before the transport starts reading, and the pipeline then starts on the
// next message.
func createAmazonConnectTransport(ctx context.Context, args *WebSocketRunnerArguments, params WebSocketParams,
	callData *CallData,
) (transport.Transport, error) {
	serializer, err := amazonconnect.New(amazonconnect.Config{})
	if err != nil {
		return nil, err
	}
	serializer.SetTraceContext(args.Header.Get("traceparent"))
	fs, err := serializer.Deserialize([]byte(callData.InitMessage))
	if err != nil {
		return nil, err
	}
	reply := amazonconnect.TakeRawReply(fs)
	if reply == "" {
		return nil, ErrAmazonConnectNoInitReply
	}
	if err := args.WebSocket.Write(ctx, websocket.MessageText, []byte(reply)); err != nil {
		return nil, err
	}
	var answer map[string]any
	if err := json.Unmarshal([]byte(reply), &answer); err != nil {
		return nil, err
	}
	if has(answer, "error") {
		return nil, ErrAmazonConnectInitRejected
	}
	params.Serializer = serializer
	params.AudioInEnabled = serializer.IsAudioSession()
	params.AudioOutEnabled = serializer.IsAudioSession()
	// Silence filler would open response tasks that never close, and Connect
	// needs audio delivered at or ahead of realtime.
	params.AudioOutAutoSilence = new(false)
	params.AudioOutEndSilenceSecs = new(0)
	params.AudioOutSkipPacing = true
	return wsserver.NewTransport(args.WebSocket, params.Serializer, params.Params), nil
}

// telephonySerializer builds the serializer of a telephony provider from the
// call data its handshake carried. Credentials come from the environment.
func telephonySerializer(transportType string, callData *CallData) (wsserver.Serializer, error) {
	switch transportType {
	case transportTwilio:
		return twilio.New(callData.StreamID, twilio.Config{
			CallSID:      callData.CallID,
			AccountSID:   os.Getenv("TWILIO_ACCOUNT_SID"),
			AuthToken:    os.Getenv("TWILIO_AUTH_TOKEN"),
			APIKeySID:    os.Getenv("TWILIO_API_KEY"),
			APIKeySecret: os.Getenv("TWILIO_API_SECRET"),
			Region:       os.Getenv("TWILIO_REGION"),
			Edge:         os.Getenv("TWILIO_EDGE"),
		})
	case transportTelnyx:
		return telnyx.New(callData.StreamID, callData.OutboundEncoding, telnyx.EncodingPCMU,
			telnyx.Config{CallControlID: callData.CallID, APIKey: os.Getenv("TELNYX_API_KEY")})
	case transportPlivo:
		return plivo.New(callData.StreamID, plivo.Config{
			CallID:    callData.CallID,
			AuthID:    os.Getenv("PLIVO_AUTH_ID"),
			AuthToken: os.Getenv("PLIVO_AUTH_TOKEN"),
		})
	case transportExotel:
		return exotel.New(callData.StreamID, exotel.Config{CallSID: callData.CallID}), nil
	default:
		return nil, fmt.Errorf("%w: %q", ErrUnsupportedProvider, transportType)
	}
}

// CreateTransport builds the transport for a session from the arguments the
// runner handed the bot, configured by params.
//
// The arguments decide the transport, so one bot serves every transport the
// runner starts it with. A params that configures no transport gives each one
// audio in and out. overrides then set the parameters every transport shares,
// on whichever transport the session uses:
//
//	t, err := runner.CreateTransport(ctx, args, runner.TransportParams{},
//		func(p *transport.Params) { p.VideoInEnabled = true })
//
// A WebSocket session that is not a plain WebSocket client is a telephony call
// or an eval harness: its provider is detected from its first messages, and
// args.TransportType and args.CallData are set from what they say, so the bot
// can personalize the call without parsing them again. An eval harness gets the
// eval transport, configured by params.Eval, with the flags its eval-connect
// message carried.
//
// An Amazon Connect session, configured by params.AmazonConnect, gets the
// amazonconnect serializer, which answers INIT_SESSION on the socket before the
// transport reads. Audio in and out follow what INIT_SESSION negotiated (on for
// voice, off for chat), the transport's silence filler and end silence are
// off, and audio is sent without realtime pacing. A malformed INIT_SESSION is
// answered with Connect's error reply and fails with
// ErrAmazonConnectInitRejected.
func CreateTransport(ctx context.Context, args Arguments, params TransportParams,
	overrides ...TransportOverride,
) (transport.Transport, error) {
	switch a := args.(type) {
	case *WebRTCRunnerArguments:
		p, err := params.mediaParams("webrtc", "WebRTC", params.WebRTC, overrides)
		if err != nil {
			return nil, err
		}
		return rtc.NewTransport(a.WebRTCConnection, p), nil

	case *WebSocketRunnerArguments:
		if a.TransportType == transportWebSocket {
			p, err := params.webSocketParams(transportWebSocket, overrides)
			if err != nil {
				return nil, err
			}
			if p.Serializer == nil {
				return nil, ErrSerializerRequired
			}
			return wsserver.NewTransport(a.WebSocket, p.Serializer, p.Params), nil
		}
		transportType, data, err := ParseTelephonyWebSocket(ctx, a)
		if err != nil {
			return nil, err
		}
		a.TransportType = transportType
		a.CallData = data

		if transportType == transportEval {
			p, perr := params.evalTransportParams(overrides)
			if perr != nil {
				return nil, perr
			}
			return evalws.NewTransport(a.WebSocket, p, evalFlags(data.Body)), nil
		}

		p, err := params.webSocketParams(transportType, overrides)
		if err != nil {
			return nil, err
		}
		return createTelephonyTransport(ctx, a, p, transportType, data)

	case *LiveKitRunnerArguments:
		p, err := params.mediaParams("livekit", "LiveKit", params.LiveKit, overrides)
		if err != nil {
			return nil, err
		}
		t, err := livekit.NewTransport(livekit.Config{URL: a.URL, Token: a.Token}, p)
		if err != nil {
			return nil, err
		}
		return t, nil
	}
	return nil, fmt.Errorf("%w: %T", ErrUnsupportedArguments, args)
}
