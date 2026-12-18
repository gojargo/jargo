package runner

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/transport"
	"github.com/gojargo/jargo/transport/wsserver"
	"github.com/gojargo/jargo/transport/wsserver/amazonconnect"
)

// connectInitMessage is an Amazon Connect INIT_SESSION request, on voice when
// audio is set and on chat otherwise, naming mode as its interaction mode
// unless mode is empty. edit, when given, changes the request's data part, its
// initSession and its output audio configuration (nil on chat) before it is
// encoded.
func connectInitMessage(t *testing.T, audio bool, mode string, edit func(data, init, output map[string]any)) string {
	t.Helper()
	init := map[string]any{
		"instanceArn":          "arn:instance",
		"contactArn":           "arn:contact",
		"supportedFinishTypes": []any{"COMPLETE", "ESCALATE"},
		"history": []any{map[string]any{
			"messageId": "h", "role": "ROLE_USER", "parts": []any{map[string]any{"text": "hi"}},
		}},
		"contactContext": map[string]any{"channel": "VOICE"},
	}
	if mode != "" {
		init["interactionMode"] = mode
	}
	var output map[string]any
	if audio {
		init["audioInputConfiguration"] = map[string]any{"encoding": "LINEAR_PCM", "sampleRateHertz": 8000}
		output = map[string]any{"encoding": "LINEAR_PCM", "sampleRateHertz": 8000}
		init["audioOutputConfiguration"] = output
	}
	data := map[string]any{"initSession": init}
	if edit != nil {
		edit(data, init, output)
	}
	b, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"method":  "SendMessage",
		"id":      "1",
		"params": map[string]any{
			"message": map[string]any{
				"messageId": "m-1",
				"contextId": "ctx-1",
				"role":      "ROLE_USER",
				"parts":     []any{map[string]any{"data": data, "mediaType": "application/json"}},
				"metadata": map[string]any{
					"https://docs.aws.amazon.com/connect/a2a/ext/v1/eventType": "INIT_SESSION",
				},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestAmazonConnectInitSessionDetectedFromTheFirstMessage(t *testing.T) {
	args := telephonySocket(t, connectInitMessage(t, true, "", nil), "{}")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	typ, data, err := ParseTelephonyWebSocket(ctx, args)
	if err != nil {
		t.Fatal(err)
	}
	if typ != "amazon_connect" {
		t.Fatalf("transport type = %q, want amazon_connect", typ)
	}
	if data.ContextID != "ctx-1" || data.StreamID != "ctx-1" || data.CallID != "arn:contact" ||
		data.ContactARN != "arn:contact" || data.InstanceARN != "arn:instance" || !data.IsAudio {
		t.Fatalf("call data = %+v", data)
	}
	if strings.Join(data.SupportedFinishTypes, ",") != "COMPLETE,ESCALATE" {
		t.Fatalf("supported finish types = %v", data.SupportedFinishTypes)
	}
	parts, _ := data.History[0]["parts"].([]any)
	part, _ := parts[0].(map[string]any)
	if len(data.History) != 1 || part["text"] != "hi" {
		t.Fatalf("history = %v", data.History)
	}
	if data.ContactContext["channel"] != "VOICE" || data.InitMessage == "" {
		t.Fatalf("contact context = %v, init message = %q", data.ContactContext, data.InitMessage)
	}
	// CHANNEL_STATE follows INIT_SESSION and is left for the serializer.
	if _, next, err := args.WebSocket.Read(ctx); err != nil || string(next) != "{}" {
		t.Fatalf("next message = %s, %v; want it left unread", next, err)
	}
}

func TestAmazonConnectSocketAdmittedWithoutTheConnectTokenIsNotAConnectSession(t *testing.T) {
	args := telephonySocket(t, connectInitMessage(t, true, "", nil))
	args.genericTelephony = true
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, _, err := ParseTelephonyWebSocket(ctx, args); !errors.Is(err, ErrAmazonConnectNotAdmitted) {
		t.Fatalf("err = %v, want ErrAmazonConnectNotAdmitted", err)
	}
}

func TestAmazonConnectIncompleteInitSessionIsNotDetected(t *testing.T) {
	incomplete := connectInitMessage(t, true, "", func(data, _, _ map[string]any) { delete(data, "initSession") })
	typ, _, err := parse(t, incomplete)
	if err != nil || typ != "unknown" {
		t.Fatalf("got %q, %v; want unknown", typ, err)
	}
}

func TestAmazonConnectChatSessionIsNotAudio(t *testing.T) {
	_, data, err := parse(t, connectInitMessage(t, false, "", nil))
	if err != nil || data.IsAudio {
		t.Fatalf("call data = %+v, %v; want a chat session", data, err)
	}
}

func TestAmazonConnectInteractionModeDefaultsToHandoffAndReadsDelegate(t *testing.T) {
	for _, tc := range []struct {
		mode, want string
		delegated  bool
	}{{"", "HANDOFF", false}, {"HANDOFF", "HANDOFF", false}, {"DELEGATE", "DELEGATE", true}} {
		_, data, err := parse(t, connectInitMessage(t, false, tc.mode, nil))
		if err != nil {
			t.Fatal(err)
		}
		if data.InteractionMode != tc.want || data.IsDelegated() != tc.delegated {
			t.Errorf("mode %q: interaction mode = %q, delegated = %v; want %q, %v",
				tc.mode, data.InteractionMode, data.IsDelegated(), tc.want, tc.delegated)
		}
	}
}

// connectSocket serves a WebSocket whose client sends messages and stays open
// to read what the server answers, and returns the server end wrapped as
// runner arguments with header as the upgrade request's headers, and the
// client end.
func connectSocket(t *testing.T, header http.Header, messages ...string) (*WebSocketRunnerArguments, *websocket.Conn) {
	t.Helper()
	accepted := make(chan *websocket.Conn, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			t.Errorf("accept: %v", err)
			return
		}
		accepted <- c
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client, resp, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = client.CloseNow() })
	for _, m := range messages {
		if err := client.Write(ctx, websocket.MessageText, []byte(m)); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	server := <-accepted
	t.Cleanup(func() { _ = server.CloseNow() })
	return &WebSocketRunnerArguments{WebSocket: server, Header: header}, client
}

// createConnectTransport runs CreateTransport on a session that opens with
// message, and returns the arguments, the transport, the reply Connect
// received and CreateTransport's error.
func createConnectTransport(t *testing.T, message string) (*WebSocketRunnerArguments, transport.Transport, string,
	error,
) {
	t.Helper()
	header := http.Header{"Traceparent": {"00-" + strings.Repeat("a", 32) + "-" + strings.Repeat("b", 16) + "-01"}}
	args, client := connectSocket(t, header, message)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tr, err := CreateTransport(ctx, args, TransportParams{
		AmazonConnect: func() WebSocketParams { return WebSocketParams{} },
	})
	_, reply, rerr := client.Read(ctx)
	if rerr != nil {
		t.Fatalf("no INIT_SESSION reply: %v", rerr)
	}
	return args, tr, string(reply), err
}

// connectParts returns the serializer and the parameters of an Amazon Connect
// transport.
func connectParts(t *testing.T, tr transport.Transport) (*amazonconnect.Serializer, transport.Params) {
	t.Helper()
	ws, ok := tr.(*wsserver.Transport)
	if !ok {
		t.Fatalf("transport = %T, want the WebSocket server transport", tr)
	}
	ser, ok := ws.Serializer().(*amazonconnect.Serializer)
	if !ok {
		t.Fatalf("serializer = %T, want the Amazon Connect one", ws.Serializer())
	}
	in, ok := tr.Input().(interface{ Params() transport.Params })
	if !ok {
		t.Fatalf("input = %T, without its params", tr.Input())
	}
	return ser, in.Params()
}

func TestAmazonConnectCreateTransportAnswersInitAndConfiguresVoice(t *testing.T) {
	args, tr, reply, err := createConnectTransport(t, connectInitMessage(t, true, "", nil))
	if err != nil {
		t.Fatal(err)
	}
	var answer map[string]any
	if err := json.Unmarshal([]byte(reply), &answer); err != nil || answer["id"] != "1" {
		t.Fatalf("reply = %s, %v; want the answer to request 1", reply, err)
	}
	if args.TransportType != "amazon_connect" {
		t.Fatalf("transport type = %q, want amazon_connect", args.TransportType)
	}
	ser, params := connectParts(t, tr)
	if !ser.IsAudioSession() {
		t.Fatal("serializer is not on an audio session")
	}
	if !params.AudioInEnabled || !params.AudioOutEnabled {
		t.Fatalf("audio in = %v, out = %v; want both on", params.AudioInEnabled, params.AudioOutEnabled)
	}
	if params.AudioOutFillsSilence() || params.AudioOutEndSilence() != 0 || !params.AudioOutSkipPacing {
		t.Fatalf("auto silence = %v, end silence = %d, skip pacing = %v; want off, 0, on",
			params.AudioOutFillsSilence(), params.AudioOutEndSilence(), params.AudioOutSkipPacing)
	}
}

func TestAmazonConnectCreateTransportFailsWhenInitIsRejectedAsMalformed(t *testing.T) {
	malformed := connectInitMessage(t, true, "", func(_, _, output map[string]any) {
		delete(output, "sampleRateHertz")
	})
	_, _, reply, err := createConnectTransport(t, malformed)
	if !errors.Is(err, ErrAmazonConnectInitRejected) {
		t.Fatalf("err = %v, want ErrAmazonConnectInitRejected", err)
	}
	// Connect still gets the error reply.
	if !strings.Contains(reply, "INVALID_PARAMS") {
		t.Fatalf("reply = %s, want the INVALID_PARAMS error", reply)
	}
}

func TestAmazonConnectCreateTransportDisablesAudioForChat(t *testing.T) {
	_, tr, _, err := createConnectTransport(t, connectInitMessage(t, false, "", nil))
	if err != nil {
		t.Fatal(err)
	}
	ser, params := connectParts(t, tr)
	if ser.IsAudioSession() {
		t.Fatal("serializer is on an audio session, want chat")
	}
	if params.AudioInEnabled || params.AudioOutEnabled {
		t.Fatalf("audio in = %v, out = %v; want both off", params.AudioInEnabled, params.AudioOutEnabled)
	}
}
