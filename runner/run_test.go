package runner

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/transport/rtc"
	"github.com/pion/webrtc/v4"
)

// testRunner serves the runner's routes for args, recording the sessions the
// bot is started for.
type testRunner struct {
	srv      *httptest.Server
	s        *server
	mu       sync.Mutex
	sessions []Arguments
	started  chan Arguments
}

func newTestRunner(t *testing.T, args *Args) *testRunner {
	t.Helper()
	if args.Host == "" {
		args.Host = "localhost"
	}
	if args.Port == 0 {
		args.Port = 7860
	}
	if args.WSAuth == "" {
		args.WSAuth = "none"
	}
	tr := &testRunner{started: make(chan Arguments, 8)}
	ctx, cancel := context.WithCancel(context.Background())
	// The bot lasts as long as a real session would, until the runner shuts
	// down: a session is forgotten once its bot returns.
	tr.s = newServer(ctx, args, func(ctx context.Context, a Arguments) error {
		tr.mu.Lock()
		tr.sessions = append(tr.sessions, a)
		tr.mu.Unlock()
		tr.started <- a
		<-ctx.Done()
		return ctx.Err()
	})
	tr.srv = httptest.NewServer(tr.s.routes(http.NewServeMux()))
	t.Cleanup(func() {
		cancel()
		tr.srv.Close()
		tr.s.shutdown()
		tr.s.waitSessions()
	})
	return tr
}

func (tr *testRunner) do(t *testing.T, method, path string, body any) (int, map[string]any) {
	t.Helper()
	var r io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		r = bytes.NewReader(b)
	}
	req, _ := http.NewRequestWithContext(t.Context(), method, tr.srv.URL+path, r)
	status, _, data := send(t, req)
	var m map[string]any
	_ = json.Unmarshal(data, &m)
	return status, m
}

// send sends req and returns the response's status, headers and body.
func send(t *testing.T, req *http.Request) (int, http.Header, []byte) {
	t.Helper()
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	data, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, resp.Header, data
}

// str reads a string field of a JSON response.
func str(m map[string]any, key string) string {
	v, _ := m[key].(string)
	return v
}

func (tr *testRunner) start(t *testing.T, body map[string]any) map[string]any {
	t.Helper()
	status, m := tr.do(t, http.MethodPost, "/start", body)
	if status != http.StatusOK {
		t.Fatalf("/start = %d %v", status, m)
	}
	return m
}

func (tr *testRunner) waitSession(t *testing.T) Arguments {
	t.Helper()
	select {
	case a := <-tr.started:
		return a
	case <-time.After(10 * time.Second):
		t.Fatal("the bot was not started")
		return nil
	}
}

// dialWS opens a WebSocket on the runner, reporting the HTTP status of a
// refused handshake.
func (tr *testRunner) dialWS(t *testing.T, path string, header http.Header) (*websocket.Conn, int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, resp, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(tr.srv.URL, "http")+path,
		&websocket.DialOptions{HTTPHeader: header})
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		if resp != nil {
			return nil, resp.StatusCode
		}
		t.Fatalf("dial %s: %v", path, err)
	}
	t.Cleanup(func() { _ = c.CloseNow() })
	return c, http.StatusSwitchingProtocols
}

// --- WebSocket session tokens ---

func TestWSTokenHasTwoParts(t *testing.T) {
	if parts := strings.Split(newWSAuth().generate(), "."); len(parts) != 2 {
		t.Fatalf("token has %d parts, want payload.signature", len(parts))
	}
}

func TestWSTokenIsUnique(t *testing.T) {
	a := newWSAuth()
	first, second := a.generate(), a.generate()
	if first == second {
		t.Fatal("two tokens are the same")
	}
}

func TestWSTokenIsSingleUse(t *testing.T) {
	a := newWSAuth()
	token := a.generate()
	if !a.verifyAndConsume(token) {
		t.Fatal("fresh token rejected")
	}
	if a.verifyAndConsume(token) {
		t.Fatal("replayed token accepted")
	}
}

func TestWSTokenExpires(t *testing.T) {
	a := newWSAuth()
	now := time.Unix(1_000_000_000, 0)
	a.now = func() time.Time { return now }
	token := a.generate()
	now = now.Add(301 * time.Second)
	if a.verifyAndConsume(token) {
		t.Fatal("expired token accepted")
	}
}

func TestWSTokenRejectsTampering(t *testing.T) {
	a := newWSAuth()
	token := a.generate()
	i := strings.LastIndex(token, ".")
	if a.verifyAndConsume(token[:i] + ".badsignature") {
		t.Fatal("tampered signature accepted")
	}
	forged := base64.RawURLEncoding.EncodeToString([]byte(`{"exp":9999999999}`))
	if a.verifyAndConsume(forged + "." + token[i+1:]) {
		t.Fatal("tampered payload accepted")
	}
	if a.verifyAndConsume("nodothere") || a.verifyAndConsume("!!!.invalidsig") {
		t.Fatal("malformed token accepted")
	}
}

func TestExtractWSToken(t *testing.T) {
	for _, tc := range []struct {
		header, query, want string
	}{
		{"Bearer mytoken", "", "mytoken"},
		{"BEARER mytoken", "", "mytoken"},
		{"", "qptoken", "qptoken"},
		{"Bearer headertoken", "qptoken", "headertoken"},
		{"", "", ""},
	} {
		r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/ws?token="+tc.query, nil)
		if tc.header != "" {
			r.Header.Set("Authorization", tc.header)
		}
		if got := extractWSToken(r); got != tc.want {
			t.Errorf("header %q query %q: got %q, want %q", tc.header, tc.query, got, tc.want)
		}
	}
}

// --- /start ---

func TestStartWebSocketToken(t *testing.T) {
	off := newTestRunner(t, &Args{})
	if m := off.start(t, map[string]any{"transport": "websocket"}); m["token"] != nil {
		t.Fatalf("token = %v with auth off, want null", m["token"])
	}
	on := newTestRunner(t, &Args{WSAuth: "token"})
	m := on.start(t, map[string]any{"transport": "websocket"})
	if !strings.Contains(str(m, "token"), ".") || !strings.HasSuffix(str(m, "wsUrl"), "/ws-client") {
		t.Fatalf("start = %v", m)
	}
}

func TestStartTelephonyToken(t *testing.T) {
	off := newTestRunner(t, &Args{})
	if m := off.start(t, map[string]any{"transport": "twilio"}); has(m, "token") {
		t.Fatalf("start = %v, want no token with auth off", m)
	}
	on := newTestRunner(t, &Args{WSAuth: "token"})
	m := on.start(t, map[string]any{"transport": "twilio"})
	if str(m, "token") == "" || m["wsUrl"] != "ws://localhost:7860/ws" {
		t.Fatalf("start = %v", m)
	}
}

func TestStartRejectsADisabledTransport(t *testing.T) {
	tr := newTestRunner(t, &Args{})
	status, m := tr.do(t, http.MethodPost, "/start", map[string]any{"transport": "daily"})
	if status != http.StatusBadRequest || !strings.Contains(str(m, "detail"), "disabled") {
		t.Fatalf("/start daily = %d %v", status, m)
	}
	status, _ = tr.do(t, http.MethodPost, "/start", map[string]any{"transport": "carrier-pigeon"})
	if status != http.StatusBadRequest {
		t.Fatalf("/start unknown = %d", status)
	}
	if len(tr.sessions) != 0 {
		t.Fatal("a bot was started")
	}
}

func TestStartRejectsAnotherTransportWhenRestricted(t *testing.T) {
	tr := newTestRunner(t, &Args{Transport: "webrtc"})
	status, m := tr.do(t, http.MethodPost, "/start", map[string]any{"transport": "websocket"})
	if status != http.StatusBadRequest || !strings.Contains(str(m, "detail"), "-t webrtc") {
		t.Fatalf("/start = %d %v", status, m)
	}
	_, served := tr.do(t, http.MethodGet, "/status", nil)
	if !reflect.DeepEqual(served["transports"], []any{"webrtc"}) {
		t.Fatalf("/status = %v", served)
	}
}

// TestStatusTransports checks GET /status reports only the transports POST
// /start would accept.
func TestStatusTransports(t *testing.T) {
	status := func(t *testing.T, transport string) []any {
		t.Helper()
		tr := newTestRunner(t, &Args{Transport: transport})
		code, served := tr.do(t, http.MethodGet, "/status", nil)
		if code != http.StatusOK {
			t.Fatalf("/status = %d", code)
		}
		transports, _ := served["transports"].([]any)
		return transports
	}
	t.Run("it lists every enabled transport", func(t *testing.T) {
		got := status(t, "")
		for _, want := range []string{"webrtc", "livekit", "twilio", "websocket"} {
			if !slices.Contains(got, any(want)) {
				t.Errorf("/status transports = %v, want %s among them", got, want)
			}
		}
		for _, transport := range got {
			if name, _ := transport.(string); !transportRoutesEnabled(name) {
				t.Errorf("/status lists %s, which /start refuses", name)
			}
		}
	})
	t.Run("with -t it reports only that transport", func(t *testing.T) {
		if got := status(t, "webrtc"); !reflect.DeepEqual(got, []any{"webrtc"}) {
			t.Fatalf("/status transports = %v, want webrtc alone", got)
		}
	})
	t.Run("with -t it reports nothing when its routes are disabled", func(t *testing.T) {
		if got := status(t, transportDaily); len(got) != 0 {
			t.Fatalf("/status transports = %v, want none", got)
		}
	})
}

func TestStartICEConfig(t *testing.T) {
	plain := newTestRunner(t, &Args{})
	if m := plain.start(t, map[string]any{}); has(m, "iceConfig") {
		t.Fatalf("iceConfig without configuration or request flag: %v", m)
	}
	m := plain.start(t, map[string]any{"enableDefaultIceServers": true})
	want := map[string]any{"iceServers": []any{map[string]any{"urls": []any{"stun:stun.l.google.com:19302"}}}}
	if !reflect.DeepEqual(m["iceConfig"], want) {
		t.Fatalf("fallback iceConfig = %v", m["iceConfig"])
	}

	turn := map[string]any{"urls": "turn:turn.example.com:3478", "username": "u", "credential": "p"}
	configured := newTestRunner(t, &Args{ICEServers: []map[string]any{turn}})
	for _, body := range []map[string]any{{}, {"enableDefaultIceServers": true}} {
		m := configured.start(t, body)
		want := map[string]any{"iceServers": []any{turn}}
		if !reflect.DeepEqual(m["iceConfig"], want) {
			t.Fatalf("configured iceConfig = %v, want %v", m["iceConfig"], want)
		}
	}
}

// --- WebRTC ---

func pionOffer(t *testing.T) (*webrtc.PeerConnection, webrtc.SessionDescription) {
	t.Helper()
	m := &webrtc.MediaEngine{}
	if err := m.RegisterDefaultCodecs(); err != nil {
		t.Fatal(err)
	}
	pc, err := webrtc.NewAPI(webrtc.WithMediaEngine(m)).NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pc.Close() })
	if _, err := pc.AddTransceiverFromKind(webrtc.RTPCodecTypeAudio); err != nil {
		t.Fatal(err)
	}
	offer, err := pc.CreateOffer(nil)
	if err != nil {
		t.Fatal(err)
	}
	gathered := webrtc.GatheringCompletePromise(pc)
	if err := pc.SetLocalDescription(offer); err != nil {
		t.Fatal(err)
	}
	<-gathered
	return pc, *pc.LocalDescription()
}

// TestSessionProxyFallsBackToTheStartBody checks request data that carries
// nothing (an empty object, null) does not replace the body /start registered,
// under either spelling, and that data which does carry something wins.
func TestSessionProxyFallsBackToTheStartBody(t *testing.T) {
	for _, tc := range []struct {
		name  string
		extra map[string]any
		want  string
	}{
		{"request_data empty object", map[string]any{"request_data": map[string]any{}}, `{"user":"ada"}`},
		{"request_data null", map[string]any{"request_data": nil}, `{"user":"ada"}`},
		{"requestData empty object", map[string]any{"requestData": map[string]any{}}, `{"user":"ada"}`},
		{
			"request_data null, requestData set",
			map[string]any{"request_data": nil, "requestData": map[string]any{"x": 1}},
			`{"x":1}`,
		},
		{"request_data set", map[string]any{"request_data": map[string]any{"y": 2}}, `{"y":2}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tr := newTestRunner(t, &Args{})
			sessionID := str(tr.start(t, map[string]any{"body": map[string]any{"user": "ada"}}), "sessionId")
			_, offer := pionOffer(t)
			req := map[string]any{"sdp": offer.SDP, "type": "offer"}
			maps.Copy(req, tc.extra)
			if status, _ := tr.do(t, http.MethodPost, "/sessions/"+sessionID+"/api/offer", req); status != http.StatusOK {
				t.Fatalf("offer = %d", status)
			}
			if got := string(tr.waitSession(t).Base().Body); got != tc.want {
				t.Errorf("bot body = %s, want %s", got, tc.want)
			}
		})
	}
}

// TestStartThenOfferThroughTheSessionProxy covers the browser flow: /start
// registers a session, the offer goes through /sessions/{id}/api/offer, the bot
// starts on the connection with the body /start carried, and trickled
// candidates reach the connection through the same proxy.
func TestStartThenOfferThroughTheSessionProxy(t *testing.T) {
	tr := newTestRunner(t, &Args{})
	sessionID := str(tr.start(t, map[string]any{"body": map[string]any{"user": "ada"}}), "sessionId")

	_, offer := pionOffer(t)
	status, answer := tr.do(t, http.MethodPost, "/sessions/"+sessionID+"/api/offer",
		map[string]any{"sdp": offer.SDP, "type": "offer"})
	if status != http.StatusOK || answer["type"] != "answer" || answer["pc_id"] == "" {
		t.Fatalf("offer = %d %v", status, answer)
	}

	a, ok := tr.waitSession(t).(*WebRTCRunnerArguments)
	if !ok || a.WebRTCConnection == nil {
		t.Fatalf("bot arguments = %T", a)
	}
	if a.SessionID != sessionID || string(a.Body) != `{"user":"ada"}` {
		t.Fatalf("session %q body %s", a.SessionID, a.Body)
	}

	status, m := tr.do(t, http.MethodPatch, "/sessions/"+sessionID+"/api/offer", map[string]any{
		"pc_id":      answer["pc_id"],
		"candidates": []map[string]any{{"candidate": "", "sdp_mid": "0", "sdp_mline_index": 0}},
	})
	if status != http.StatusOK || m["status"] != "success" {
		t.Fatalf("patch = %d %v", status, m)
	}
}

func TestSessionProxyRejectsAnUnknownSession(t *testing.T) {
	tr := newTestRunner(t, &Args{})
	status, _ := tr.do(t, http.MethodPost, "/sessions/nope/api/offer", map[string]any{"sdp": "x", "type": "offer"})
	if status != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", status)
	}
}

func TestDirectOfferMintsASessionID(t *testing.T) {
	tr := newTestRunner(t, &Args{})
	_, offer := pionOffer(t)
	status, _ := tr.do(t, http.MethodPost, "/api/offer", map[string]any{"sdp": offer.SDP, "type": "offer"})
	if status != http.StatusOK {
		t.Fatalf("offer = %d", status)
	}
	if a := tr.waitSession(t); a.Base().SessionID == "" {
		t.Fatal("no session id")
	}
	status, m := tr.do(t, http.MethodPatch, "/api/offer", map[string]any{"pc_id": "unknown", "candidates": []any{}})
	if status != http.StatusNotFound {
		t.Fatalf("patch for an unknown pc_id = %d %v", status, m)
	}
}

func TestMalformedOfferIs422(t *testing.T) {
	tr := newTestRunner(t, &Args{})
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, tr.srv.URL+"/api/offer",
		strings.NewReader("{not json"))
	if status, _, _ := send(t, req); status != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d, want 422", status)
	}
}

// --- the browser client ---

// TestServesThePrebuiltClient covers the default frontend: / sends the browser
// to /client/, which serves the prebuilt client.
func TestServesThePrebuiltClient(t *testing.T) {
	tr := newTestRunner(t, &Args{})
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, tr.srv.URL+"/", nil)
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusTemporaryRedirect || resp.Header.Get("Location") != "/client/" {
		t.Fatalf("/ = %d %s", resp.StatusCode, resp.Header.Get("Location"))
	}
	req, _ = http.NewRequestWithContext(t.Context(), http.MethodGet, tr.srv.URL+"/client/", nil)
	status, _, body := send(t, req)
	if status != http.StatusOK || !strings.Contains(string(body), "<html") {
		t.Fatalf("/client/ = %d", status)
	}
}

// --- downloads ---

func TestDownloads(t *testing.T) {
	none := newTestRunner(t, &Args{})
	if status, _ := none.do(t, http.MethodGet, "/files/a.txt", nil); status != http.StatusNotFound {
		t.Fatalf("download without a folder = %d, want 404", status)
	}

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "a.txt"), []byte("hello"), 0o600); err != nil {
		t.Fatal(err)
	}
	tr := newTestRunner(t, &Args{DownloadsFolder: dir})
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, tr.srv.URL+"/files/a.txt", nil)
	status, header, data := send(t, req)
	if status != http.StatusOK || string(data) != "hello" ||
		!strings.Contains(header.Get("Content-Disposition"), "a.txt") {
		t.Fatalf("download = %d %q %v", status, data, header)
	}
	if status, _ := tr.do(t, http.MethodGet, "/files/missing.txt", nil); status != http.StatusNotFound {
		t.Fatalf("missing file = %d, want 404", status)
	}
	if status, _ := tr.do(t, http.MethodGet, "/files/%2Fetc%2Fpasswd", nil); status != http.StatusForbidden {
		t.Fatalf("absolute path = %d, want 403", status)
	}
}

// --- WebSocket routes ---

func TestPlainWebSocketAuth(t *testing.T) {
	tr := newTestRunner(t, &Args{WSAuth: "token"})
	if _, status := tr.dialWS(t, "/ws-client", nil); status != http.StatusForbidden {
		t.Fatalf("no token = %d, want 403", status)
	}
	if _, status := tr.dialWS(t, "/ws-client?token=bad.token", nil); status != http.StatusForbidden {
		t.Fatalf("invalid token = %d, want 403", status)
	}

	token := tr.s.auth.generate()
	if _, status := tr.dialWS(t, "/ws-client?token="+token, nil); status != http.StatusSwitchingProtocols {
		t.Fatalf("valid query token = %d", status)
	}
	if a, ok := tr.waitSession(t).(*WebSocketRunnerArguments); !ok || a.TransportType != "websocket" {
		t.Fatalf("bot arguments = %T", a)
	}
	if _, status := tr.dialWS(t, "/ws-client/"+token, nil); status != http.StatusForbidden {
		t.Fatalf("replayed token = %d, want 403", status)
	}
	if _, status := tr.dialWS(t, "/ws-client/"+tr.s.auth.generate(), nil); status != 101 {
		t.Fatalf("valid path token = %d", status)
	}
}

func TestWebSocketsAllowAnyConnectionWhenAuthIsOff(t *testing.T) {
	tr := newTestRunner(t, &Args{})
	for _, path := range []string{"/ws-client", "/ws"} {
		if _, status := tr.dialWS(t, path, nil); status != http.StatusSwitchingProtocols {
			t.Fatalf("%s = %d", path, status)
		}
	}
}

func TestTelephonyWebSocketAuth(t *testing.T) {
	tr := newTestRunner(t, &Args{WSAuth: "token"})
	if _, status := tr.dialWS(t, "/ws", nil); status != http.StatusForbidden {
		t.Fatalf("no token = %d, want 403", status)
	}
	if _, status := tr.dialWS(t, "/ws/"+tr.s.auth.generate(), nil); status != 101 {
		t.Fatalf("valid path token = %d", status)
	}
	if a, ok := tr.waitSession(t).(*WebSocketRunnerArguments); !ok || a.TransportType != "" {
		t.Fatalf("bot arguments = %T, want a telephony session left to detect", a)
	}
}

func TestWebSocketOrigins(t *testing.T) {
	tr := newTestRunner(t, &Args{AllowedOrigins: []string{"https://allowed.example.com"}})
	for _, path := range []string{"/ws-client", "/ws"} {
		bad := http.Header{"Origin": {"https://evil.example.com"}}
		if _, status := tr.dialWS(t, path, bad); status != http.StatusForbidden {
			t.Fatalf("%s disallowed origin = %d, want 403", path, status)
		}
		good := http.Header{"Origin": {"https://allowed.example.com"}}
		if _, status := tr.dialWS(t, path, good); status != http.StatusSwitchingProtocols {
			t.Fatalf("%s allowed origin = %d", path, status)
		}
	}
	if _, status := tr.dialWS(t, "/ws-client", nil); status != http.StatusForbidden {
		t.Fatalf("missing origin with origins configured = %d, want 403", status)
	}
}

func TestTelephonyBotGetsTheRunnerBody(t *testing.T) {
	file := filepath.Join(t.TempDir(), "body.yaml")
	if err := os.WriteFile(file, []byte("image: cat.png\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	tr := newTestRunner(t, &Args{RunnerBody: file})
	tr.dialWS(t, "/ws", nil)
	if body := string(tr.waitSession(t).Base().Body); body != `{"image":"cat.png"}` {
		t.Fatalf("body = %s", body)
	}

	// A telephony bot without a runner body: no body at all, not an empty one.
	plain := newTestRunner(t, &Args{})
	plain.dialWS(t, "/ws", nil)
	if body := plain.waitSession(t).Base().Body; body != nil {
		t.Fatalf("body without a runner body = %s, want none", body)
	}
}

func TestTelephonyWebhookXML(t *testing.T) {
	tr := newTestRunner(t, &Args{Transport: "twilio", Proxy: "bot.example.com"})
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, tr.srv.URL+"/", nil)
	_, header, body := send(t, req)
	if header.Get("Content-Type") != "application/xml" ||
		!strings.Contains(string(body), `<Stream url="wss://bot.example.com/ws">`) {
		t.Fatalf("webhook = %s %s", header.Get("Content-Type"), body)
	}
}

// --- CORS ---

// The CORS middleware answers as the server's does with any method and
// header allowed, with credentials: the origin is named rather than "*",
// every response varies on Origin, and a preflight lists each failure.
func TestCORS(t *testing.T) {
	request := func(url, method string, header map[string]string) (int, http.Header, string) {
		req, _ := http.NewRequestWithContext(t.Context(), method, url+"/start", nil)
		for k, v := range header {
			req.Header.Set(k, v)
		}
		status, h, body := send(t, req)
		return status, h, string(body)
	}

	tr := newTestRunner(t, &Args{})
	status, h, body := request(tr.srv.URL, http.MethodOptions, map[string]string{
		"Origin": "http://localhost:3000", "Access-Control-Request-Method": "POST",
		"Access-Control-Request-Headers": "x-custom, content-type",
	})
	want := http.Header{
		"Access-Control-Allow-Origin":      {"http://localhost:3000"},
		"Access-Control-Allow-Credentials": {"true"},
		"Access-Control-Allow-Methods":     {"DELETE, GET, HEAD, OPTIONS, PATCH, POST, PUT, QUERY"},
		"Access-Control-Allow-Headers":     {"x-custom, content-type"},
		"Access-Control-Max-Age":           {"600"},
		"Vary": {"Origin, Access-Control-Request-Method, Access-Control-Request-Headers, " +
			"Access-Control-Request-Private-Network"},
		"Content-Type":   {"text/plain; charset=utf-8"},
		"Content-Length": {"2"},
	}
	for k, v := range want {
		if !reflect.DeepEqual(h[k], v) {
			t.Errorf("preflight %s = %q, want %q", k, h[k], v)
		}
	}
	if status != http.StatusOK || body != "OK" {
		t.Fatalf("preflight = %d %q", status, body)
	}

	status, _, body = request(tr.srv.URL, http.MethodOptions, map[string]string{
		"Origin": "http://localhost:3000", "Access-Control-Request-Method": "post",
		"Access-Control-Request-Private-Network": "true",
	})
	if status != http.StatusBadRequest || body != "Disallowed CORS method, private-network" {
		t.Fatalf("preflight with a lower-case method and private network = %d %q", status, body)
	}

	_, h, _ = request(tr.srv.URL, http.MethodPost, map[string]string{"Origin": "http://localhost:3000"})
	if h.Get("Access-Control-Allow-Origin") != "http://localhost:3000" ||
		h.Get("Access-Control-Allow-Credentials") != "true" || h.Get("Vary") != "Origin" {
		t.Fatalf("simple response headers = %v", h)
	}
	_, h, _ = request(tr.srv.URL, http.MethodPost, nil)
	if h.Get("Access-Control-Allow-Origin") != "" || h.Get("Vary") != "Origin" {
		t.Fatalf("response without an origin = %v, want only Vary: Origin", h)
	}

	restricted := newTestRunner(t, &Args{AllowedOrigins: []string{"https://app.example.com"}})
	status, h, body = request(restricted.srv.URL, http.MethodOptions, map[string]string{
		"Origin": "https://evil.example.com", "Access-Control-Request-Method": "POST",
	})
	if status != http.StatusBadRequest || body != "Disallowed CORS origin" || h.Get("Access-Control-Allow-Origin") != "" {
		t.Fatalf("preflight from a disallowed origin = %d %q %v", status, body, h)
	}
	_, h, _ = request(restricted.srv.URL, http.MethodPost, map[string]string{"Origin": "https://evil.example.com"})
	if h.Get("Access-Control-Allow-Origin") != "" || h.Get("Access-Control-Allow-Credentials") != "true" ||
		h.Get("Vary") != "Origin" {
		t.Fatalf("simple response to a disallowed origin = %v", h)
	}
	_, h, _ = request(restricted.srv.URL, http.MethodPost, map[string]string{"Origin": "https://app.example.com"})
	if h.Get("Access-Control-Allow-Origin") != "https://app.example.com" {
		t.Fatalf("simple response to an allowed origin = %v", h)
	}
}

// A WebSocket handshake is told from an HTTP request as the server tells it:
// by the last Connection and Upgrade headers, in ASCII lower case.
func TestIsWebSocketHandshake(t *testing.T) {
	cases := []struct {
		connection, upgrade []string
		want                bool
	}{
		{[]string{"Upgrade"}, []string{"websocket"}, true},
		{[]string{"keep-alive, Upgrade"}, []string{"WebSocket"}, true},
		{[]string{"keep-alive"}, []string{"websocket"}, false},
		{[]string{"upgrade", "close"}, []string{"websocket"}, false},
		{[]string{"upgrade"}, []string{"websocket", "h2c"}, false},
		{[]string{"upgrade"}, []string{"web\u017focket"}, false},
		{nil, []string{"websocket"}, false},
	}
	for _, tc := range cases {
		r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/ws", nil)
		r.Header["Connection"] = tc.connection
		r.Header["Upgrade"] = tc.upgrade
		if got := isWebSocketHandshake(r); got != tc.want {
			t.Errorf("isWebSocketHandshake(%q, %q) = %v, want %v", tc.connection, tc.upgrade, got, tc.want)
		}
	}
}

// --- ICE servers ---

func TestParseICEServers(t *testing.T) {
	ok := []struct {
		name   string
		env    string
		tokens []string
		want   []map[string]any
	}{
		{"empty", "", nil, nil},
		{
			"cli bare urls", "",
			[]string{"stun:stun.l.google.com:19302", "turn:turn.example.com:3478"},
			[]map[string]any{{"urls": "stun:stun.l.google.com:19302"}, {"urls": "turn:turn.example.com:3478"}},
		},
		{
			"cli json object", "",
			[]string{`{"urls": "turn:t:3478", "username": "u", "credential": "p"}`},
			[]map[string]any{{"urls": "turn:t:3478", "username": "u", "credential": "p"}},
		},
		{
			"env commas", "stun:stun.l.google.com:19302, turn:turn.example.com:3478", nil,
			[]map[string]any{{"urls": "stun:stun.l.google.com:19302"}, {"urls": "turn:turn.example.com:3478"}},
		},
		{
			"env json array", `[{"urls": ["turn:t:3478"], "username": "u", "credential": "p"}, "stun:s:19302"]`, nil,
			[]map[string]any{{"urls": []any{"turn:t:3478"}, "username": "u", "credential": "p"}, {"urls": "stun:s:19302"}},
		},
		{
			"null credentials dropped", `{"urls": "stun:s:3478", "username": null}`, nil,
			[]map[string]any{{"urls": "stun:s:3478"}},
		},
	}
	for _, tc := range ok {
		got, err := parseICEServers(tc.env, tc.tokens)
		if err != nil || !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: got %v %v, want %v", tc.name, got, err, tc.want)
		}
	}
	for _, env := range []string{
		`{"username": "u", "credential": "p"}`,
		`{"urls": "turn:t:3478", "user": "u"}`,
		`{"urls": `,
		`[{"urls": "turn:t:3478"`,
		`[7]`,
	} {
		if _, err := parseICEServers(env, nil); err == nil {
			t.Errorf("%s: accepted", env)
		}
	}

	// Every unsupported key is named, sorted, with the entry as given.
	_, err := parseICEServers(`{"urls": "turn:t:3478", "user": "u", "a": 1.0, "b": [true, null]}`, nil)
	want := "unsupported key(s) ['a', 'b', 'user'] in {'urls': 'turn:t:3478', 'user': 'u', 'a': 1.0, " +
		"'b': [True, None]}; supported keys are ['credential', 'urls', 'username']"
	if err == nil || !strings.HasSuffix(err.Error(), want) {
		t.Errorf("err = %v, want it to end with %s", err, want)
	}
	// Any truthy urls is accepted; a falsy one is missing.
	if got, err := parseICEServers(`{"urls": 1}`, nil); err != nil || len(got) != 1 {
		t.Errorf("truthy urls: %v %v", got, err)
	}
	_, err = parseICEServers(`{"urls": 0}`, nil)
	if err == nil || !strings.HasSuffix(err.Error(), "missing 'urls' in {'urls': 0}") {
		t.Errorf("falsy urls: %v", err)
	}
}

// --- startup output ---

// withRoutesEnabled switches transports on and off for one test.
func withRoutesEnabled(t *testing.T, enabled func(string) bool) {
	t.Helper()
	saved := transportRoutesEnabled
	transportRoutesEnabled = enabled
	t.Cleanup(func() { transportRoutesEnabled = saved })
}

func startupMessage(args *Args) string {
	var out bytes.Buffer
	printStartupMessage(&out, args)
	return out.String()
}

func TestStartupMessageAllTransportsShowsOpenURLAndTransportStatus(t *testing.T) {
	withRoutesEnabled(t, func(transport string) bool { return transport == "telephony" || transport == "websocket" })
	got := startupMessage(&Args{Host: "localhost", Port: 7860, WSAuth: "none"})
	want := "\n" +
		"🚀 Bot ready!\n" +
		"   → Open: http://localhost:7860\n" +
		"   → Enabled transports: telephony, websocket\n" +
		"   → Disabled transports: daily (no Daily transport in jargo), " +
		"livekit (no LiveKit transport in jargo), " +
		"webrtc (no WebRTC transport in jargo), " +
		"moq (no MoQ transport in jargo), " +
		"sip (no SIP transport in jargo)\n" +
		"   → Allowed origins: all (no restriction)\n" +
		"\n"
	if got != want {
		t.Fatalf("startup message:\n%q\nwant:\n%q", got, want)
	}
}

func TestStartupMessageAllTransportsOmitsDisabledStatusWhenAllEnabled(t *testing.T) {
	withRoutesEnabled(t, func(string) bool { return true })
	got := startupMessage(&Args{Host: "localhost", Port: 7860, WSAuth: "none"})
	want := "\n" +
		"🚀 Bot ready!\n" +
		"   → Open: http://localhost:7860\n" +
		"   → Enabled transports: daily, livekit, webrtc, telephony, websocket, moq, sip\n" +
		"   → Allowed origins: all (no restriction)\n" +
		"\n"
	if got != want {
		t.Fatalf("startup message:\n%q\nwant:\n%q", got, want)
	}
}

// Out of tests, the transports jargo has no transport for are listed as
// disabled.
func TestStartupMessageListsTheTransportsJargoLacks(t *testing.T) {
	got := startupMessage(&Args{Host: "localhost", Port: 7860, WSAuth: "none"})
	if !strings.Contains(got, "   → Enabled transports: livekit, webrtc, telephony, websocket\n") ||
		!strings.Contains(got, "   → Disabled transports: daily (no Daily transport in jargo), "+
			"moq (no MoQ transport in jargo), sip (no SIP transport in jargo)\n") {
		t.Fatalf("startup message:\n%s", got)
	}
}

func TestStartupMessageWebRTCUsesRootOpenURL(t *testing.T) {
	withRoutesEnabled(t, func(string) bool { return true })
	got := startupMessage(&Args{Host: "localhost", Port: 7860, Transport: "webrtc"})
	if !strings.Contains(got, "   → Open: http://localhost:7860\n") || strings.Contains(got, "/client") {
		t.Fatalf("startup message:\n%s", got)
	}
}

func TestStartupMessageDailyUsesRootOpenURL(t *testing.T) {
	withRoutesEnabled(t, func(string) bool { return true })
	got := startupMessage(&Args{Host: "localhost", Port: 7860, Transport: "daily"})
	if !strings.Contains(got, "   → Open: http://localhost:7860\n") || strings.Contains(got, "/daily in your browser") {
		t.Fatalf("startup message:\n%s", got)
	}
}

// A transport that cannot run here is announced as disabled.
func TestStartupMessageDisabledTransports(t *testing.T) {
	for transport, want := range map[string]string{
		"sip":   "   → SIP disabled (no SIP transport in jargo)\n",
		"daily": "   → Daily disabled (no Daily transport in jargo)\n",
		"moq":   "   → MoQ disabled (no MoQ transport in jargo)\n",
	} {
		got := startupMessage(&Args{Host: "localhost", Port: 7860, Transport: transport})
		if !strings.Contains(got, want) || strings.Contains(got, "Open:") {
			t.Errorf("-t %s startup message:\n%s", transport, got)
		}
	}
	withRoutesEnabled(t, func(string) bool { return false })
	got := startupMessage(&Args{Host: "localhost", Port: 7860, Transport: "twilio"})
	if !strings.Contains(got, "   → Telephony disabled (no telephony transport in jargo)\n") ||
		strings.Contains(got, "/ws") {
		t.Errorf("-t twilio startup message:\n%s", got)
	}
}

func TestStartupMessage(t *testing.T) {
	var tel bytes.Buffer
	printStartupMessage(&tel, &Args{Host: "localhost", Port: 7860, Transport: "twilio", Proxy: "p.example.com"})
	for _, want := range []string{
		"(Twilio)", "XML webhook: http://localhost:7860/", "WebSocket:   ws://localhost:7860/ws",
	} {
		if !strings.Contains(tel.String(), want) {
			t.Fatalf("telephony message lacks %q:\n%s", want, tel.String())
		}
	}
}

func TestResolveFlags(t *testing.T) {
	t.Setenv("JARGO_ICE_SERVERS", "")
	t.Setenv("JARGO_ALLOWED_ORIGINS", "https://a.example.com, https://b.example.com")
	f := &rawFlags{args: Args{Host: "localhost", WSAuth: "none", Proxy: "https://bot.ngrok.io/"}}
	args, err := f.resolve()
	if err != nil {
		t.Fatal(err)
	}
	if args.Proxy != "bot.ngrok.io" ||
		!reflect.DeepEqual(args.AllowedOrigins, []string{"https://a.example.com", "https://b.example.com"}) {
		t.Fatalf("args = %+v", args)
	}
	for _, bad := range []rawFlags{
		{args: Args{Host: "localhost", WSAuth: "none", Transport: "carrier-pigeon"}},
		{args: Args{Host: "localhost", WSAuth: "maybe"}},
		{args: Args{Host: "localhost", WSAuth: "none", ESP32: true}},
	} {
		if _, err := bad.resolve(); err == nil {
			t.Errorf("%+v accepted", bad.args)
		}
	}
}

// TestDeprecatedEvalTransportOption covers `-t eval`: it is accepted, and the
// server runs as it does without `-t`, every transport served, since an eval
// harness connects to /ws.
func TestDeprecatedEvalTransportOption(t *testing.T) {
	t.Setenv("JARGO_ICE_SERVERS", "")
	t.Setenv("JARGO_ALLOWED_ORIGINS", "")
	fs := flag.NewFlagSet("bot", flag.ContinueOnError)
	raw := addFlags(fs)
	if err := fs.Parse([]string{"-t", "eval"}); err != nil {
		t.Fatal(err)
	}
	args, err := raw.resolve()
	if err != nil {
		t.Fatalf("`-t eval` refused: %v", err)
	}
	if args.Transport != "" {
		t.Fatalf("transport = %q, want none", args.Transport)
	}
}

// TestRunServesUntilCanceled covers the entry point: it parses its flags,
// serves, and shuts down when its context ends.
func TestRunServesUntilCanceled(t *testing.T) {
	var lc net.ListenConfig
	l, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port //nolint:forcetypeassert // a TCP listener's address
	_ = l.Close()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	fs := flag.NewFlagSet("bot", flag.ContinueOnError)
	go func() {
		done <- Run(ctx, fs, []string{"--host", "127.0.0.1", "--port", strconv.Itoa(port), "-t", "webrtc"},
			func(context.Context, Arguments) error { return nil })
	}()

	url := fmt.Sprintf("http://127.0.0.1:%d/status", port)
	deadline := time.Now().Add(5 * time.Second)
	for {
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("/status = %d", resp.StatusCode)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the runner never served: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if Port() != port || Host() != "127.0.0.1" {
		t.Fatalf("runner host/port = %s/%d", Host(), Port())
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run = %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Run did not return after cancel")
	}
}

// postRaw posts a raw /start body and returns the status and response body.
func (tr *testRunner) postRaw(t *testing.T, body string) (int, string) {
	t.Helper()
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, tr.srv.URL+"/start", strings.NewReader(body))
	status, _, data := send(t, req)
	return status, string(data)
}

// /start reads each field for what its value is, as a JSON object decoded in
// Python and read with get: a field of an unexpected type does not discard the
// request, flags are read by their truthiness, a transport that is not a name
// is reported as it is written in Python, and a body that is not an object
// fails as a server error.
func TestStartReadsFieldsOfAnyType(t *testing.T) {
	tr := newTestRunner(t, &Args{})
	cases := []struct {
		body   string
		status int
		want   string
	}{
		{`{"transport": "webrtc", "enableDefaultIceServers": "yes"}`, http.StatusOK, "stun:stun.l.google.com"},
		{`{"transport": "webrtc", "enableDefaultIceServers": 0}`, http.StatusOK, ""},
		{`{"transport": 5}`, http.StatusBadRequest, "Unknown transport '5'."},
		{`{"transport": 2.0}`, http.StatusBadRequest, "Unknown transport '2.0'."},
		{`{"transport": true}`, http.StatusBadRequest, "Unknown transport 'True'."},
		{`{"transport": ""}`, http.StatusBadRequest, "Unknown transport ''."},
		{`{"transport": ["webrtc"]}`, http.StatusInternalServerError, "Internal Server Error"},
		{`{"transport": null, "createDailyRoom": 1}`, http.StatusBadRequest, "disabled"},
		{`["webrtc"]`, http.StatusInternalServerError, "Internal Server Error"},
		{`not json`, http.StatusOK, "sessionId"},
	}
	for _, tc := range cases {
		status, got := tr.postRaw(t, tc.body)
		if status != tc.status || !strings.Contains(got, tc.want) {
			t.Errorf("/start %s = %d %s, want %d with %q", tc.body, status, got, tc.status, tc.want)
		}
		if tc.want == "" && strings.Contains(got, "iceConfig") {
			t.Errorf("/start %s = %s, want no ICE config", tc.body, got)
		}
	}

	restricted := newTestRunner(t, &Args{Transport: "webrtc"})
	if status, got := restricted.postRaw(t, `{"transport": {"b": 1, "a": 2}}`); status != http.StatusBadRequest ||
		!strings.Contains(got, `Transport '{'b': 1, 'a': 2}' is not allowed`) {
		t.Errorf("/start with an object transport = %d %s", status, got)
	}
}

// The body is passed on as sent: missing is an empty object, and null stays
// null.
func TestStartKeepsTheBodyAsSent(t *testing.T) {
	tr := newTestRunner(t, &Args{})
	for body, want := range map[string]string{
		`{"transport": "webrtc"}`:                     `{}`,
		`{"transport": "webrtc", "body": null}`:       `null`,
		`{"transport": "webrtc", "body": [1, 2]}`:     `[1, 2]`,
		`{"transport": "webrtc", "body": {"a": 1.0}}`: `{"a": 1.0}`,
	} {
		_, got := tr.postRaw(t, body)
		var res map[string]any
		_ = json.Unmarshal([]byte(got), &res)
		tr.s.mu.Lock()
		stored := tr.s.activeSessions[str(res, keySessionID)]
		tr.s.mu.Unlock()
		if string(stored) != want {
			t.Errorf("/start %s stored body %s, want %s", body, stored, want)
		}
	}
}

// A LiveKit session that cannot start (no credentials) fails as an unhandled
// error does: a plain 500, without the reason.
func TestStartLiveKitWithoutCredentialsIsAPlain500(t *testing.T) {
	t.Setenv("LIVEKIT_URL", "")
	t.Setenv("LIVEKIT_API_KEY", "")
	t.Setenv("LIVEKIT_API_SECRET", "")
	tr := newTestRunner(t, &Args{})
	status, got := tr.postRaw(t, `{"transport": "livekit"}`)
	if status != http.StatusInternalServerError || strings.TrimSpace(got) != "Internal Server Error" {
		t.Fatalf("/start livekit = %d %q, want a plain 500", status, got)
	}
}

// proxySend sends a raw body to a session's proxied path.
func (tr *testRunner) proxySend(t *testing.T, method, path, body string) (int, string) {
	t.Helper()
	req, _ := http.NewRequestWithContext(t.Context(), method, tr.srv.URL+path, strings.NewReader(body))
	status, _, data := send(t, req)
	return status, string(data)
}

// The proxy reads a signaling request as plain fields and answers any failure,
// whether reading it or handling it, with a plain 400.
func TestSessionProxyAnswersAnyFailureWith400(t *testing.T) {
	tr := newTestRunner(t, &Args{})
	sessionID := str(tr.start(t, map[string]any{"body": map[string]any{"user": "ada"}}), "sessionId")
	path := "/sessions/" + sessionID + "/api/offer"
	_, offer := pionOffer(t)
	sdp, _ := json.Marshal(offer.SDP)
	for _, tc := range []struct {
		method, body string
	}{
		{http.MethodPost, `not json`},
		{http.MethodPost, `["sdp"]`},
		{http.MethodPost, `{"type": "offer"}`},
		{http.MethodPost, `{"sdp": 5, "type": "offer"}`},
		{http.MethodPost, `{"sdp": "v=0", "type": "offer"}`},
		{http.MethodPost, `{"sdp": ` + string(sdp) + `, "type": "offer", "pc_id": [1]}`},
		{http.MethodPatch, `{"candidates": []}`},
		{http.MethodPatch, `{"pc_id": "unknown", "candidates": []}`},
		{http.MethodPatch, `{"pc_id": "unknown", "candidates": null}`},
		{http.MethodPatch, `{"pc_id": "unknown", "candidates": "ab"}`},
		{http.MethodPatch, `{"pc_id": "unknown", "candidates": [{"candidate": ""}]}`},
		{http.MethodPatch, `{"pc_id": "unknown", "candidates": [{"candidate": "", "sdp_mid": "0", ` +
			`"sdp_mline_index": 0, "extra": 1}]}`},
		{http.MethodGet, ``},
	} {
		status, got := tr.proxySend(t, tc.method, path, tc.body)
		if status != http.StatusBadRequest || strings.TrimSpace(got) != "Invalid WebRTC request" {
			t.Errorf("%s %s = %d %q, want a plain 400", tc.method, tc.body, status, got)
		}
	}
	if status, _ := tr.proxySend(t, http.MethodGet, path, `{}`); status != http.StatusOK {
		t.Errorf("GET with a JSON body = %d, want 200", status)
	}
	if len(tr.sessions) != 0 {
		t.Fatal("a bot was started")
	}
}

// Candidates given as an empty object or string iterate as no candidates.
func TestSessionProxyEmptyCandidates(t *testing.T) {
	tr := newTestRunner(t, &Args{})
	sessionID := str(tr.start(t, map[string]any{}), "sessionId")
	path := "/sessions/" + sessionID + "/api/offer"
	_, offer := pionOffer(t)
	status, answer := tr.do(t, http.MethodPost, path, map[string]any{"sdp": offer.SDP, "type": "offer"})
	if status != http.StatusOK {
		t.Fatalf("offer = %d %v", status, answer)
	}
	tr.waitSession(t)
	pcID, _ := json.Marshal(answer["pc_id"])
	for _, candidates := range []string{`{}`, `""`, `[]`} {
		body := `{"pc_id": ` + string(pcID) + `, "candidates": ` + candidates + `}`
		if status, got := tr.proxySend(t, http.MethodPatch, path, body); status != http.StatusOK {
			t.Errorf("candidates %s = %d %s, want 200", candidates, status, got)
		}
	}
}

// A session /start registered with a null body is not ready, and the bot's
// request data falls back to the registered body even when that carries
// nothing. Field names are matched exactly.
func TestSessionProxyRegisteredBody(t *testing.T) {
	tr := newTestRunner(t, &Args{})
	_, res := tr.postRaw(t, `{"body": null}`)
	var started map[string]any
	_ = json.Unmarshal([]byte(res), &started)
	path := "/sessions/" + str(started, keySessionID) + "/api/offer"
	if status, got := tr.proxySend(t, http.MethodPost, path, `{}`); status != http.StatusNotFound ||
		got != "Invalid or not-yet-ready session_id\n" {
		t.Fatalf("offer to a null-body session = %d %q", status, got)
	}

	for _, tc := range []struct{ startBody, extra, want string }{
		{`[]`, `"request_data": 0`, `[]`},
		{`{"user": "ada"}`, `"REQUEST_DATA": {"x": 1}`, `{"user": "ada"}`},
		{`{"user": "ada"}`, `"request_data": {"x": 1}, "request_data": {"y": 2}`, `{"y": 2}`},
	} {
		_, res := tr.postRaw(t, `{"body": `+tc.startBody+`}`)
		_ = json.Unmarshal([]byte(res), &started)
		_, offer := pionOffer(t)
		sdp, _ := json.Marshal(offer.SDP)
		body := `{"sdp": ` + string(sdp) + `, "type": "offer", ` + tc.extra + `}`
		path := "/sessions/" + str(started, keySessionID) + "/api/offer"
		if status, got := tr.proxySend(t, http.MethodPost, path, body); status != http.StatusOK {
			t.Fatalf("offer with %s = %d %s", tc.extra, status, got)
		}
		if got := string(tr.waitSession(t).Base().Body); got != tc.want {
			t.Errorf("offer with %s: bot body = %s, want %s", tc.extra, got, tc.want)
		}
	}
}

// A method the proxy does not route is a 405 naming the methods it does.
func TestSessionProxyMethodNotAllowed(t *testing.T) {
	tr := newTestRunner(t, &Args{})
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodHead, tr.srv.URL+"/sessions/x/api/offer", nil)
	status, h, _ := send(t, req)
	if status != http.StatusMethodNotAllowed || h.Get("Allow") != "GET, POST, PUT, PATCH, DELETE" {
		t.Fatalf("HEAD = %d %v", status, h)
	}
}

// --ice-servers and --allowed-origins take the values that follow them up to
// the next option, as argparse's nargs="*" does: given again they replace the
// earlier values, and given with none they hold none, so the environment is
// not read.
func TestNargsOptions(t *testing.T) {
	t.Setenv("JARGO_ICE_SERVERS", "stun:env.example.com")
	t.Setenv("JARGO_ALLOWED_ORIGINS", "https://env.example.com")
	parse := func(arguments ...string) *Args {
		t.Helper()
		fs := flag.NewFlagSet("runner", flag.ContinueOnError)
		raw := addFlags(fs)
		rest := takeNargsOptions(fs, arguments, map[string]*nargsFlag{
			"ice-servers": &raw.iceServers, "allowed-origins": &raw.allowedOrigins,
		})
		if err := fs.Parse(rest); err != nil {
			t.Fatal(err)
		}
		args, err := raw.resolve()
		if err != nil {
			t.Fatal(err)
		}
		return args
	}
	urls := func(a *Args) []any {
		var out []any
		for _, s := range a.ICEServers {
			out = append(out, s["urls"])
		}
		return out
	}

	a := parse("--ice-servers", "stun:a", "stun:b", "-t", "webrtc", "--allowed-origins", "https://a", "https://b")
	if !reflect.DeepEqual(urls(a), []any{"stun:a", "stun:b"}) || a.Transport != "webrtc" ||
		!reflect.DeepEqual(a.AllowedOrigins, []string{"https://a", "https://b"}) {
		t.Fatalf("args = %+v", a)
	}
	a = parse("--ice-servers", "stun:a", "--ice-servers", "stun:b")
	if !reflect.DeepEqual(urls(a), []any{"stun:b"}) {
		t.Fatalf("repeated --ice-servers = %v, want the last values", urls(a))
	}
	a = parse("--ice-servers", "--allowed-origins")
	if len(a.ICEServers) != 0 || len(a.AllowedOrigins) != 0 {
		t.Fatalf("empty options = %+v, want no servers and every origin allowed", a)
	}
	a = parse()
	if !reflect.DeepEqual(urls(a), []any{"stun:env.example.com"}) ||
		!reflect.DeepEqual(a.AllowedOrigins, []string{"https://env.example.com"}) {
		t.Fatalf("defaults = %+v, want the environment", a)
	}
	// Negative numbers are values; "=" gives one value.
	a = parse("--allowed-origins=https://one", "--ice-servers", "-1", "-.5")
	if !reflect.DeepEqual(a.AllowedOrigins, []string{"https://one"}) || !reflect.DeepEqual(urls(a), []any{"-1", "-.5"}) {
		t.Fatalf("args = %+v", a)
	}
}

// An option value outside its choices is an argument error, which exits with
// status 2; a configuration checked after parsing is a configuration error,
// which Main logs before returning.
func TestStartupErrorKinds(t *testing.T) {
	t.Setenv("JARGO_ICE_SERVERS", "")
	for _, tc := range []struct {
		raw  rawFlags
		want error
	}{
		{rawFlags{args: Args{Host: "localhost", WSAuth: "none", Transport: "carrier-pigeon"}}, ErrInvalidArgs},
		{rawFlags{args: Args{Host: "localhost", WSAuth: "maybe"}}, ErrInvalidArgs},
		{rawFlags{args: Args{Host: "localhost", WSAuth: "none", ESP32: true}}, ErrInvalidConfig},
		{
			rawFlags{
				args:       Args{Host: "localhost", WSAuth: "none"},
				iceServers: nargsFlag{given: true, values: []string{`{"x": 1}`}},
			},
			ErrInvalidConfig,
		},
	} {
		if _, err := tc.raw.resolve(); !errors.Is(err, tc.want) {
			t.Errorf("%+v: err = %v, want %v", tc.raw.args, err, tc.want)
		}
	}
}

// The deprecated --folder still sets the downloads folder.
func TestDeprecatedFolderOption(t *testing.T) {
	fs := flag.NewFlagSet("runner", flag.ContinueOnError)
	raw := addFlags(fs)
	if err := fs.Parse([]string{"--folder", "/srv/files"}); err != nil {
		t.Fatal(err)
	}
	if raw.args.DownloadsFolder != "/srv/files" {
		t.Fatalf("downloads folder = %q", raw.args.DownloadsFolder)
	}
}

// A runner body file that cannot be read or parsed fails the session: the
// socket is closed with an internal error and no bot runs. An empty file is
// no body.
func TestRunnerBodyFailureFailsTheSession(t *testing.T) {
	dir := t.TempDir()
	broken := filepath.Join(dir, "broken.yaml")
	if err := os.WriteFile(broken, []byte("a: [unclosed\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, file := range []string{broken, filepath.Join(dir, "missing.yaml")} {
		tr := newTestRunner(t, &Args{RunnerBody: file})
		c, _ := tr.dialWS(t, "/ws", nil)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, _, err := c.Read(ctx)
		cancel()
		if websocket.CloseStatus(err) != websocket.StatusInternalError {
			t.Errorf("%s: read = %v, want a close with an internal error", file, err)
		}
		select {
		case <-tr.started:
			t.Errorf("%s: a bot was started", file)
		default:
		}
	}

	empty := filepath.Join(dir, "empty.yaml")
	if err := os.WriteFile(empty, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	tr := newTestRunner(t, &Args{RunnerBody: empty})
	tr.dialWS(t, "/ws", nil)
	if body := tr.waitSession(t).Base().Body; body != nil {
		t.Fatalf("body from an empty file = %s, want none", body)
	}
}

// captureRequestHandler records the configuration each WebRTC signaling
// handler is built with.
func captureRequestHandler(t *testing.T) *[]rtc.RequestHandlerConfig {
	t.Helper()
	var configs []rtc.RequestHandlerConfig
	saved := newRequestHandler
	newRequestHandler = func(cfg rtc.RequestHandlerConfig) *rtc.RequestHandler {
		configs = append(configs, cfg)
		return saved(cfg)
	}
	t.Cleanup(func() { newRequestHandler = saved })
	return &configs
}

// The bot's peer connection gathers host candidates only when nothing is
// configured.
func TestSetupWebRTCRoutesGivesHandlerNoICEServersWhenUnconfigured(t *testing.T) {
	configs := captureRequestHandler(t)
	newTestRunner(t, &Args{})
	if len(*configs) != 1 || (*configs)[0].ICEServers != nil {
		t.Fatalf("handler configs = %+v, want one with no ICE servers", *configs)
	}
}

// Configured STUN and TURN servers reach the bot's peer connection.
func TestSetupWebRTCRoutesPassesConfiguredICEServersToHandler(t *testing.T) {
	configs := captureRequestHandler(t)
	newTestRunner(t, &Args{ICEServers: []map[string]any{
		{"urls": "stun:stun.l.google.com:19302"},
		{"urls": "turn:turn.example.com:3478", "username": "user", "credential": "secret"},
	}})
	want := []webrtc.ICEServer{
		{URLs: []string{"stun:stun.l.google.com:19302"}},
		{URLs: []string{"turn:turn.example.com:3478"}, Username: "user", Credential: "secret"},
	}
	if len(*configs) != 1 || !reflect.DeepEqual((*configs)[0].ICEServers, want) {
		t.Fatalf("handler ICE servers = %+v, want %+v", *configs, want)
	}
}

// An IPv6 host is written in brackets, or its last group reads as the port.
func TestRunnerURLs(t *testing.T) {
	t.Parallel()
	for host, want := range map[string]string{
		"localhost": "localhost:7860",
		"::1":       "[::1]:7860",
	} {
		args := &Args{Host: host, Port: 7860}
		if got := runnerURL(args); got != "http://"+want {
			t.Errorf("runnerURL with host %s = %s, want http://%s", host, got, want)
		}
		scheme := "wss"
		if host == defaultHost {
			scheme = "ws"
		}
		s := &server{args: args}
		if got := s.wsURL("/ws"); got != scheme+"://"+want+"/ws" {
			t.Errorf("wsURL with host %s = %s, want %s://%s/ws", host, got, scheme, want)
		}
	}
}
