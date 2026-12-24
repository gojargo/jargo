package runner

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo-web/prebuilt"
	"github.com/gojargo/jargo/internal/ordered"
	"github.com/gojargo/jargo/internal/pytext"
	"github.com/gojargo/jargo/internal/security"
	"github.com/gojargo/jargo/transport/rtc"
	"github.com/gojargo/jargo/transport/whatsapp"
	"github.com/gojargo/jargo/transport/wsserver/amazonconnect"
	"github.com/google/uuid"
	"github.com/joho/godotenv"
	"github.com/pion/webrtc/v4"
	"go.yaml.in/yaml/v3"
)

// Bot runs one session. The runner calls it for every session it starts, with
// the arguments for the transport the session arrived on, and the session lasts
// as long as the call. ctx is canceled when the runner shuts down.
type Bot func(ctx context.Context, args Arguments) error

// Wire names and defaults the runner uses in several places.
const (
	defaultHost  = "localhost"
	keySessionID = "sessionId"
	keyURLs      = "urls"
	keyToken     = "token"
	keyStatus    = "status"
	wsAuthToken  = "token"
	wsAuthNone   = "none"
)

// The transports the runner can serve.
const (
	transportWebRTC    = "webrtc"
	transportLiveKit   = "livekit"
	transportWebSocket = "websocket"
	transportDaily     = "daily"
	transportMoQ       = "moq"
	transportSIP       = "sip"
	labelTelephony     = "telephony"
)

// telephonyTransports are the providers whose calls arrive on /ws.
var telephonyTransports = []string{ //nolint:gochecknoglobals // a fixed list
	transportTwilio, transportTelnyx, transportPlivo, transportExotel, transportAmazonConnect,
}

// allTransports are the transports /start accepts when none is singled out.
var allTransports = []string{ //nolint:gochecknoglobals // a fixed list
	transportWebRTC, transportLiveKit,
	transportTwilio, transportTelnyx, transportPlivo, transportExotel, transportAmazonConnect,
	transportWebSocket,
}

func isTelephony(t string) bool {
	return slices.Contains(telephonyTransports, t)
}

// transportTitle is a transport's name as the startup banner shows it, each
// word capitalized: "Twilio", "Amazon Connect".
func transportTitle(t string) string {
	words := strings.Split(t, "_")
	for i, w := range words {
		if w != "" {
			words[i] = strings.ToUpper(w[:1]) + strings.ToLower(w[1:])
		}
	}
	return strings.Join(words, " ")
}

// transportRoutesEnabled reports whether a transport can run here. Daily, MoQ
// and SIP have no transport in jargo; any other name is left to the caller,
// which rejects it as unknown. It is a variable so tests can switch
// transports off.
//
//nolint:gochecknoglobals // swapped by tests
var transportRoutesEnabled = func(t string) bool {
	return t != transportDaily && t != transportMoQ && t != transportSIP
}

// transportDisabledHints say why a transport is disabled.
//
//nolint:gochecknoglobals // a fixed table
var transportDisabledHints = map[string]string{
	transportDaily:     "no Daily transport in jargo",
	transportLiveKit:   "no LiveKit transport in jargo",
	transportWebRTC:    "no WebRTC transport in jargo",
	labelTelephony:     "no telephony transport in jargo",
	transportWebSocket: "no WebSocket transport in jargo",
	transportMoQ:       "no MoQ transport in jargo",
	transportSIP:       "no SIP transport in jargo",
}

// transportStatusLists are the transports the startup banner lists as
// enabled, and those it lists as disabled with why.
func transportStatusLists() (enabled, disabled []string) {
	for _, label := range []string{
		transportDaily, transportLiveKit, transportWebRTC, labelTelephony, transportWebSocket, transportMoQ, transportSIP,
	} {
		if transportRoutesEnabled(label) {
			enabled = append(enabled, label)
		} else {
			disabled = append(disabled, label+" ("+transportDisabledHints[label]+")")
		}
	}
	return enabled, disabled
}

// formatTransportStatus joins a banner's transport list, or says none.
func formatTransportStatus(labels []string) string {
	if len(labels) == 0 {
		return "none"
	}
	return strings.Join(labels, ", ")
}

// The runner's defaults, and what it was started with.
//
//nolint:gochecknoglobals // the runner's process-wide settings, readable by bots
var (
	runnerMu              sync.Mutex
	runnerDownloadsFolder string
	runnerHost            = defaultHost
	runnerPort            = 7860
)

// DownloadsFolder returns the folder the runner serves files for download
// from, or "" when it serves none.
func DownloadsFolder() string {
	runnerMu.Lock()
	defer runnerMu.Unlock()
	return runnerDownloadsFolder
}

// Host returns the host the runner listens on.
func Host() string {
	runnerMu.Lock()
	defer runnerMu.Unlock()
	return runnerHost
}

// Port returns the port the runner listens on.
func Port() int {
	runnerMu.Lock()
	defer runnerMu.Unlock()
	return runnerPort
}

// App is the runner's HTTP router. Add routes of your own to it before calling
// Main:
//
//	runner.App.HandleFunc("GET /my-route", myHandler)
//	runner.Main(bot)
//
//nolint:gochecknoglobals // the one router Main serves, extended by the bot
var App = http.NewServeMux()

// Frontend is the browser client the runner serves at /client, with / sending
// there. It is the prebuilt client (github.com/gojargo/jargo-web/prebuilt) by
// default; set it to another handler before Main to serve your own, or to nil
// to serve none.
//
//nolint:gochecknoglobals // the client Main serves, replaceable by the bot
var Frontend = prebuilt.Handler()

// Args are the runner's parsed command-line arguments.
type Args struct {
	// Host and Port are where the server listens.
	Host string
	Port int
	// Transport restricts the server to one transport and makes it the default
	// for /start; empty serves them all.
	Transport string
	// Proxy is the public host name telephony providers reach the server on.
	Proxy string
	// DownloadsFolder holds the files served for download at /files.
	DownloadsFolder string
	// RunnerBody is a YAML or JSON file read as the body of each WebSocket
	// session.
	RunnerBody string
	// Verbose raises the logging verbosity.
	Verbose int
	// ESP32 rewrites WebRTC answers for ESP32 clients.
	ESP32 bool
	// WhatsApp serves the WhatsApp webhook.
	WhatsApp bool
	// WSAuth is "token" to require a token from /start on the WebSocket routes,
	// or "none".
	WSAuth string
	// ICEServers are the STUN and TURN servers for WebRTC, as given.
	ICEServers []map[string]any
	// AllowedOrigins limit the origins of HTTP and WebSocket requests; empty
	// allows all.
	AllowedOrigins []string
}

// iceServers converts the configured ICE servers for the WebRTC stack, or is
// nil when none are configured.
func (a *Args) iceServers() []webrtc.ICEServer {
	var servers []webrtc.ICEServer
	for _, s := range a.ICEServers {
		var server webrtc.ICEServer
		switch urls := s[keyURLs].(type) {
		case string:
			server.URLs = []string{urls}
		case []any:
			for _, u := range urls {
				if str, ok := u.(string); ok {
					server.URLs = append(server.URLs, str)
				}
			}
		case []string:
			server.URLs = urls
		}
		if u, ok := s["username"].(string); ok {
			server.Username = u
		}
		if c, ok := s["credential"].(string); ok {
			server.Credential = c
		}
		servers = append(servers, server)
	}
	return servers
}

// runnerURL is where a browser opens the runner.
func runnerURL(args *Args) string {
	return "http://" + hostPort(args)
}

// hostPort is the address the runner is reached at, with an IPv6 host in
// brackets.
func hostPort(args *Args) string {
	return net.JoinHostPort(args.Host, strconv.Itoa(args.Port))
}

// --- WebSocket session tokens ---

// wsTokenTTL is how long a WebSocket session token stays valid.
const wsTokenTTL = 300 * time.Second

type wsTokenPayload struct {
	Exp int64  `json:"exp"`
	JTI string `json:"jti"`
}

// wsAuth issues and checks the signed, single-use tokens that admit a client to
// the WebSocket routes when token auth is on.
type wsAuth struct {
	// secret is per process, so a token from one runner cannot be replayed
	// against another.
	secret []byte
	mu     sync.Mutex
	used   map[string]struct{}
	now    func() time.Time
}

func newWSAuth() *wsAuth {
	secret := make([]byte, 32)
	_, _ = rand.Read(secret)
	return &wsAuth{secret: secret, used: map[string]struct{}{}, now: time.Now}
}

func (a *wsAuth) sign(payload string) string {
	mac := hmac.New(sha256.New, a.secret)
	mac.Write([]byte(payload))
	return hex.EncodeToString(mac.Sum(nil))
}

// generate returns a token valid for wsTokenTTL: a payload of its expiry and a random
// nonce, and the payload's HMAC.
func (a *wsAuth) generate() string {
	nonce := make([]byte, 8)
	_, _ = rand.Read(nonce)
	//nolint:errchkjson // an int and a string always encode
	raw, _ := json.Marshal(wsTokenPayload{Exp: a.now().Add(wsTokenTTL).Unix(), JTI: hex.EncodeToString(nonce)})
	payload := base64.RawURLEncoding.EncodeToString(raw)
	return payload + "." + a.sign(payload)
}

// verifyAndConsume reports whether token is genuine, unexpired and unused, and
// marks it used when it is.
func (a *wsAuth) verifyAndConsume(token string) bool {
	payload, sig, ok := strings.Cut(token, ".")
	if !ok || strings.Contains(sig, ".") {
		return false
	}
	if !hmac.Equal([]byte(a.sign(payload)), []byte(sig)) {
		return false
	}
	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(payload, "="))
	if err != nil {
		return false
	}
	var p wsTokenPayload
	if err := json.Unmarshal(raw, &p); err != nil {
		return false
	}
	if a.now().Unix() > p.Exp {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if _, seen := a.used[token]; seen {
		return false
	}
	a.used[token] = struct{}{}
	return true
}

// extractWSToken reads a session token from the handshake: an
// "Authorization: Bearer" header, else a token query parameter.
func extractWSToken(r *http.Request) string {
	if auth := r.Header.Get("Authorization"); len(auth) > 7 && strings.EqualFold(auth[:7], "bearer ") {
		return strings.TrimSpace(auth[7:])
	}
	return r.URL.Query().Get("token")
}

// --- the server ---

// server holds the runner's state while it serves.
type server struct {
	args *Args
	bot  Bot
	// ctx is canceled when the runner shuts down, ending every session.
	ctx context.Context //nolint:containedctx // the lifetime of every session the server starts

	mu sync.Mutex
	// activeSessions maps a session id to the body its /start carried.
	activeSessions map[string]json.RawMessage

	auth       *wsAuth
	rtcHandler *rtc.RequestHandler
	whatsapp   *whatsapp.Client
	// sessions counts the running sessions, which shutdown waits for. closing,
	// under mu, is set once it has started waiting, and a session arriving
	// after that is refused: counting it then would race the wait.
	sessions sync.WaitGroup
	closing  bool
}

func newServer(ctx context.Context, args *Args, bot Bot) *server {
	return &server{
		args:           args,
		bot:            bot,
		ctx:            ctx,
		activeSessions: map[string]json.RawMessage{},
		auth:           newWSAuth(),
	}
}

// runBotSession runs the bot for one session in the background. When
// sessionID is tracked, the session is forgotten once the bot returns.
func (s *server) runBotSession(args Arguments, sessionID string, tracked bool) {
	if !s.startSession() {
		if tracked {
			s.mu.Lock()
			delete(s.activeSessions, sessionID)
			s.mu.Unlock()
		}
		return
	}
	go func() {
		defer s.sessions.Done()
		defer func() {
			if tracked {
				s.mu.Lock()
				delete(s.activeSessions, sessionID)
				s.mu.Unlock()
			}
		}()
		s.callBot(args, sessionID)
	}()
}

// startSession counts a session for shutdown to wait for. It reports false once
// shutdown has started waiting, for a session that arrived too late to run.
func (s *server) startSession() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		slog.Debug("runner: shutting down, refusing a new session")
		return false
	}
	s.sessions.Add(1)
	return true
}

// waitSessions refuses new sessions and waits for the running ones to end.
func (s *server) waitSessions() {
	s.mu.Lock()
	s.closing = true
	s.mu.Unlock()
	s.sessions.Wait()
}

// callBot runs the bot for one session and logs how it ended. A bot that panics
// is that session's failure alone: it is logged with its stack, and every other
// session the runner is serving carries on.
func (s *server) callBot(args Arguments, sessionID string) {
	defer func() {
		if r := recover(); r != nil {
			slog.Error("runner: bot session panicked",
				"session_id", sessionID, "panic", r, "stack", string(debug.Stack()))
		}
	}()
	if err := s.bot(s.ctx, args); err != nil && !errors.Is(err, context.Canceled) {
		slog.Error("runner: bot session ended with an error", "session_id", sessionID, "err", err)
	}
}

// runnerBody is the --runner-body file's contents as JSON, or nil when none
// was given or the file holds nothing. A WebSocket session has no /start to
// carry a body, so a bot that needs session data reads it from this file
// instead. A file that cannot be read or parsed is an error, and the session
// does not start.
func (s *server) runnerBody() (json.RawMessage, error) {
	if s.args.RunnerBody == "" {
		return nil, nil //nolint:nilnil // no file is no body
	}
	data, err := os.ReadFile(s.args.RunnerBody) //nolint:gosec // a file the operator names on the command line
	if err != nil {
		return nil, fmt.Errorf("runner: read runner body: %w", err)
	}
	if !utf8.Valid(data) {
		return nil, fmt.Errorf("%w: %s", errRunnerBodyNotUTF8, s.args.RunnerBody)
	}
	var v any
	if err = yaml.Unmarshal(data, &v); err != nil {
		return nil, fmt.Errorf("runner: parse runner body %s: %w", s.args.RunnerBody, err)
	}
	if v == nil {
		return nil, nil //nolint:nilnil // an empty file is no body
	}
	body, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("runner: encode runner body %s: %w", s.args.RunnerBody, err)
	}
	return body, nil
}

// errRunnerBodyNotUTF8 reports a --runner-body file that is not UTF-8 text.
var errRunnerBodyNotUTF8 = errors.New("runner: runner body file is not UTF-8")

// webSocketSessionBody is the body of a WebSocket session about to start. When
// the --runner-body file fails, the session fails as an unhandled error
// would: logged, and the socket closed with an internal error.
func (s *server) webSocketSessionBody(conn *websocket.Conn) (json.RawMessage, bool) {
	body, err := s.runnerBody()
	if err != nil {
		slog.Error("runner: Exception in WebSocket session", "err", err)
		_ = conn.Close(websocket.StatusInternalError, "")
		return nil, false
	}
	return body, true
}

// writeJSON writes v as a JSON response.
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		slog.Error("runner: write response", "err", err)
	}
}

// writeDetail writes an error the way the HTTP API reports one.
func writeDetail(w http.ResponseWriter, status int, detail string) {
	writeJSON(w, status, map[string]any{"detail": detail})
}

// decodeBody decodes a JSON request body into v. A body that does not decode
// is logged with the raw body, which is what makes a malformed payload from any
// client debuggable, and answered with 422.
func decodeBody(w http.ResponseWriter, r *http.Request, v any) bool {
	body, err := io.ReadAll(r.Body)
	if err == nil {
		err = json.Unmarshal(body, v)
	}
	if err != nil {
		raw := string(body)
		if len(raw) > 5000 {
			raw = raw[:5000]
		}
		slog.Error("runner: 422 validation error", "path", r.URL.Path, "err", err)
		slog.Error("runner: raw body", "body", raw)
		writeDetail(w, http.StatusUnprocessableEntity, err.Error())
		return false
	}
	return true
}

// newRequestHandler builds the WebRTC signaling handler. It is a variable so
// tests can see what it is built with.
//
//nolint:gochecknoglobals // swapped by tests
var newRequestHandler = rtc.NewRequestHandler

// routes builds the server's router on top of mux.
func (s *server) routes(mux *http.ServeMux) http.Handler {
	s.setupFrontendRoutes(mux)
	s.setupWebRTCRoutes(mux)
	s.setupTelephonyRoutes(mux)
	s.setupWebSocketRoutes(mux)
	s.setupUnifiedStartRoute(mux)
	if s.args.WhatsApp {
		s.setupWhatsAppRoutes(mux)
	}
	return s.cors(mux)
}

// corsMethods are the methods a preflight allows: every method, as
// allow_methods=["*"] gives.
const corsMethods = "DELETE, GET, HEAD, OPTIONS, PATCH, POST, PUT, QUERY"

// corsPreflightVary is the Vary header of every preflight response.
const corsPreflightVary = "Origin, Access-Control-Request-Method, Access-Control-Request-Headers, " +
	"Access-Control-Request-Private-Network"

// cors is the CORS middleware the runner's routes sit behind, configured to
// allow the --allowed-origins (any origin when none is given, or when "*" is
// one of them), any method and any header, with credentials. A preflight is
// answered here; any other response gets the CORS headers when it starts. A
// WebSocket handshake passes through untouched.
func (s *server) cors(next http.Handler) http.Handler {
	origins := s.args.AllowedOrigins
	if len(origins) == 0 {
		origins = []string{"*"}
	}
	c := &corsPolicy{origins: origins, allowAll: slices.Contains(origins, "*")}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if isWebSocketHandshake(r) {
			next.ServeHTTP(w, r)
			return
		}
		_, hasOrigin := r.Header["Origin"]
		_, hasMethod := r.Header["Access-Control-Request-Method"]
		if hasOrigin && r.Method == http.MethodOptions && hasMethod {
			c.preflight(w, r)
			return
		}
		next.ServeHTTP(&corsWriter{ResponseWriter: w, policy: c, request: r}, r)
	})
}

// isWebSocketHandshake reports whether the server takes r for a WebSocket
// handshake rather than an HTTP request: the last Connection header lists
// "upgrade" and the last Upgrade header is "websocket", both compared in ASCII
// lower case.
func isWebSocketHandshake(r *http.Request) bool {
	connection := r.Header.Values("Connection")
	upgrade := r.Header.Values("Upgrade")
	if len(connection) == 0 || len(upgrade) == 0 {
		return false
	}
	for token := range strings.SplitSeq(connection[len(connection)-1], ",") {
		if asciiLower(strings.Trim(token, " \t\n\r\v\f")) == "upgrade" {
			return asciiLower(upgrade[len(upgrade)-1]) == "websocket"
		}
	}
	return false
}

// asciiLower lowercases the ASCII letters of s, leaving any other byte alone.
func asciiLower(s string) string {
	b := []byte(s)
	for i, c := range b {
		if 'A' <= c && c <= 'Z' {
			b[i] = c + 'a' - 'A'
		}
	}
	return string(b)
}

// corsPolicy is what the CORS middleware allows.
type corsPolicy struct {
	origins  []string
	allowAll bool
}

func (c *corsPolicy) allowed(origin string) bool {
	return c.allowAll || slices.Contains(c.origins, origin)
}

// preflight answers a preflight request: 200 "OK" when the origin, the
// method and the private network access it asks for are allowed, else 400
// naming each failure.
func (c *corsPolicy) preflight(w http.ResponseWriter, r *http.Request) {
	h := w.Header()
	h.Set("Vary", corsPreflightVary)
	h.Set("Access-Control-Allow-Methods", corsMethods)
	h.Set("Access-Control-Max-Age", "600")
	h.Set("Access-Control-Allow-Credentials", "true")
	var failures []string
	if origin := r.Header.Get("Origin"); c.allowed(origin) {
		h.Set("Access-Control-Allow-Origin", origin)
	} else {
		failures = append(failures, "origin")
	}
	if !slices.Contains(strings.Split(corsMethods, ", "), r.Header.Get("Access-Control-Request-Method")) {
		failures = append(failures, "method")
	}
	if headers, ok := r.Header["Access-Control-Request-Headers"]; ok {
		h.Set("Access-Control-Allow-Headers", headers[0])
	}
	if _, ok := r.Header["Access-Control-Request-Private-Network"]; ok {
		failures = append(failures, "private-network")
	}
	status, body := http.StatusOK, "OK"
	if len(failures) > 0 {
		status, body = http.StatusBadRequest, "Disallowed CORS "+strings.Join(failures, ", ")
	}
	h.Set("Content-Type", "text/plain; charset=utf-8")
	h.Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
}

// corsWriter sets the CORS headers of a response when it starts, over
// whatever the handler set.
type corsWriter struct {
	http.ResponseWriter
	policy  *corsPolicy
	request *http.Request
	started bool
}

func (w *corsWriter) WriteHeader(status int) {
	w.start()
	w.ResponseWriter.WriteHeader(status)
}

func (w *corsWriter) Write(b []byte) (int, error) {
	w.start()
	return w.ResponseWriter.Write(b)
}

// Unwrap lets http.ResponseController reach the underlying writer.
func (w *corsWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *corsWriter) start() {
	if w.started {
		return
	}
	w.started = true
	h := w.Header()
	origins, hasOrigin := w.request.Header["Origin"]
	if hasOrigin {
		if w.policy.allowAll {
			h.Set("Access-Control-Allow-Origin", "*")
		}
		h.Set("Access-Control-Allow-Credentials", "true")
	}
	if hasOrigin && (w.policy.allowAll || w.policy.allowed(origins[0])) {
		// With credentials allowed, the origin is named rather than "*".
		h.Set("Access-Control-Allow-Origin", origins[0])
	}
	h.Set("Vary", strings.Join(append(h.Values("Vary"), "Origin"), ", "))
}

// setupFrontendRoutes serves the browser client at /client and sends / there.
func (s *server) setupFrontendRoutes(mux *http.ServeMux) {
	if Frontend == nil {
		slog.Error("runner: prebuilt frontend not available")
		return
	}
	mux.Handle("/client/", http.StripPrefix("/client", Frontend))
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/client/", http.StatusTemporaryRedirect)
	})
}

// setupWebRTCRoutes serves the WebRTC signaling routes, the session proxy and
// file downloads.
func (s *server) setupWebRTCRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/files/{filename...}", s.downloadFile)

	// The configured ICE servers are what the bot's own peer connection gathers
	// server-reflexive and relay candidates from; without them it offers host
	// candidates only.
	s.rtcHandler = newRequestHandler(rtc.RequestHandlerConfig{
		ICEServers: s.args.iceServers(),
		ESP32Mode:  s.args.ESP32,
		Host:       s.args.Host,
	})

	mux.HandleFunc("POST /api/offer", func(w http.ResponseWriter, r *http.Request) {
		var req rtc.Request
		if !decodeBody(w, r, &req) {
			return
		}
		s.offer(w, req, r.URL.Query().Get("session_id"))
	})
	mux.HandleFunc("PATCH /api/offer", func(w http.ResponseWriter, r *http.Request) {
		var req rtc.PatchRequest
		if !decodeBody(w, r, &req) {
			return
		}
		s.iceCandidate(w, req)
	})
	mux.HandleFunc("/sessions/{session_id}/{path...}", s.proxyRequest)
}

// writeRequestError answers a refused signaling request.
func writeRequestError(w http.ResponseWriter, err error) {
	if reqErr, ok := errors.AsType[*rtc.RequestError](err); ok {
		writeDetail(w, reqErr.Status, reqErr.Detail)
		return
	}
	writeDetail(w, http.StatusInternalServerError, "Internal Server Error")
}

// offer answers a WebRTC offer, starting the bot for a new connection.
func (s *server) offer(w http.ResponseWriter, req rtc.Request, sessionID string) {
	answer, err := s.answerOffer(req, sessionID)
	if err != nil {
		writeRequestError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, answer)
}

// answerOffer answers a WebRTC offer, starting the bot for a new connection.
func (s *server) answerOffer(req rtc.Request, sessionID string) (*rtc.Answer, error) {
	// An offer through the session proxy carries its session id; a direct one
	// gets one minted, so the bot sees a stable identifier either way.
	resolved := sessionID
	if resolved == "" {
		resolved = uuid.NewString()
	}
	return s.rtcHandler.HandleWebRequest(req, func(conn *rtc.Connection) error {
		args := &WebRTCRunnerArguments{
			BaseArguments:    newRunnerArguments(req.RequestData, resolved),
			WebRTCConnection: conn,
		}
		args.CLIArgs = s.args
		s.runBotSession(args, resolved, true)
		return nil
	})
}

// iceCandidate adds the ICE candidates a client trickled in.
func (s *server) iceCandidate(w http.ResponseWriter, req rtc.PatchRequest) {
	slog.Debug("runner: received patch request", "pc_id", req.PCID, "candidates", len(req.Candidates))
	if err := s.rtcHandler.HandlePatchRequest(req); err != nil {
		writeRequestError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{keyStatus: "success"})
}

// proxyRequest serves /sessions/{session_id}/..., the way a hosted deployment
// routes a session's requests: the WebRTC signaling of a session registered by
// /start, with the body /start carried as the bot's request data.
func (s *server) proxyRequest(w http.ResponseWriter, r *http.Request) {
	sessionID := r.PathValue("session_id")
	path := r.PathValue("path")
	switch r.Method {
	case http.MethodGet, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete:
	default:
		w.Header().Set("Allow", "GET, POST, PUT, PATCH, DELETE")
		writeDetail(w, http.StatusMethodNotAllowed, "Method Not Allowed")
		return
	}
	s.mu.Lock()
	activeSession, ok := s.activeSessions[sessionID]
	s.mu.Unlock()
	// A session /start registered with a null body is not ready either.
	if !ok || string(activeSession) == "null" {
		http.Error(w, "Invalid or not-yet-ready session_id", http.StatusNotFound)
		return
	}

	if strings.HasSuffix(path, "api/offer") {
		// Any failure, in reading the request or in handling it, is a 400.
		if err := s.proxyOffer(w, r, activeSession, sessionID); err != nil {
			slog.Error("runner: failed to parse WebRTC request", "err", err)
			http.Error(w, "Invalid WebRTC request", http.StatusBadRequest)
		}
		return
	}
	slog.Info("runner: received request", "path", path)
	w.WriteHeader(http.StatusOK)
}

// errInvalidWebRTCRequest reports a proxied signaling request whose fields
// cannot be read.
var errInvalidWebRTCRequest = errors.New("invalid WebRTC request")

// proxyOffer serves the signaling of a proxied session: an offer (POST) or
// trickled ICE candidates (PATCH). The body must be JSON whatever the method.
// It is read as plain fields, with no validation beyond what using them
// needs: a field missing or of a type that cannot be used is an error, as is
// any error from handling the request. Any other method with a JSON body is
// answered with an empty 200.
func (s *server) proxyOffer(
	w http.ResponseWriter, r *http.Request, activeSession json.RawMessage, sessionID string,
) error {
	data, err := io.ReadAll(r.Body)
	if err != nil {
		return err
	}
	v, err := pytext.Loads(data)
	if err != nil {
		return err
	}
	if r.Method != http.MethodPost && r.Method != http.MethodPatch {
		slog.Info("runner: received request", "path", r.PathValue("path"))
		w.WriteHeader(http.StatusOK)
		return nil
	}
	fields, ok := v.(ordered.Object)
	if !ok {
		return fmt.Errorf("%w: the body is not an object", errInvalidWebRTCRequest)
	}
	if r.Method == http.MethodPatch {
		return s.proxyICECandidates(w, fields)
	}
	req, err := proxiedOfferRequest(fields, data, activeSession)
	if err != nil {
		return err
	}
	answer, err := s.answerOffer(req, sessionID)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, answer)
	return nil
}

// proxiedOfferRequest reads an offer from its fields: sdp and type are
// required, pc_id and restart_pc optional, and the bot's request data is the
// first of request_data, requestData and the body /start registered that
// carries anything, or that body when none does.
func proxiedOfferRequest(fields ordered.Object, data []byte, activeSession json.RawMessage) (rtc.Request, error) {
	var req rtc.Request
	for _, f := range []struct {
		key string
		to  *string
	}{{"sdp", &req.SDP}, {"type", &req.Type}} {
		v, present := fields.Get(f.key)
		if !present {
			return req, fmt.Errorf("%w: no %s", errInvalidWebRTCRequest, f.key)
		}
		text, isText := v.(string)
		if !isText {
			return req, fmt.Errorf("%w: %s is %s", errInvalidWebRTCRequest, f.key, pytext.Repr(v))
		}
		*f.to = text
	}
	pcID, err := proxiedPCID(fields)
	if err != nil {
		return req, err
	}
	req.PCID = pcID
	restart, _ := fields.Get("restart_pc")
	req.RestartPC = pytext.Truthy(restart)

	req.RequestData = activeSession
	for _, key := range []string{"request_data", "requestData"} {
		if v, _ := fields.Get(key); pytext.Truthy(v) {
			req.RequestData = rawField(data, key)
			break
		}
	}
	return req, nil
}

// proxiedPCID is the connection an offer names: none when pc_id is missing or
// carries nothing, the string it holds, or, for a number or a boolean, an id
// that names no connection. A list or an object cannot name one at all.
func proxiedPCID(fields ordered.Object) (string, error) {
	v, _ := fields.Get("pc_id")
	switch id := v.(type) {
	case string:
		return id, nil
	case []any, ordered.Object:
		if pytext.Truthy(v) {
			return "", fmt.Errorf("%w: pc_id is %s", errInvalidWebRTCRequest, pytext.Repr(v))
		}
		return "", nil
	default:
		if !pytext.Truthy(v) {
			return "", nil
		}
		return pytext.Repr(v), nil
	}
}

// proxyICECandidates adds the candidates a proxied PATCH carries. pc_id is
// required and must be a string to name a connection; candidates defaults to
// none, and each must be an object with exactly candidate, sdp_mid and
// sdp_mline_index. The candidates are added in order, so one whose values
// cannot be used fails after those before it were added.
func (s *server) proxyICECandidates(w http.ResponseWriter, fields ordered.Object) error {
	pcIDValue, present := fields.Get("pc_id")
	if !present {
		return fmt.Errorf("%w: no pc_id", errInvalidWebRTCRequest)
	}
	items, err := proxiedCandidateItems(fields)
	if err != nil {
		return err
	}
	pcID, isText := pcIDValue.(string)
	switch pcIDValue.(type) {
	case []any, ordered.Object:
		return fmt.Errorf("%w: pc_id is %s", errInvalidWebRTCRequest, pytext.Repr(pcIDValue))
	}
	if !isText {
		// A number or a boolean names no connection.
		pcID = pytext.Repr(pcIDValue)
	}
	var candidates []rtc.ICECandidate
	var bad error
	for _, item := range items {
		c, err := proxiedCandidate(item)
		if err != nil {
			bad = err
			break
		}
		candidates = append(candidates, c)
	}
	if err := s.rtcHandler.HandlePatchRequest(rtc.PatchRequest{PCID: pcID, Candidates: candidates}); err != nil {
		return err
	}
	if bad != nil {
		return bad
	}
	writeJSON(w, http.StatusOK, map[string]any{keyStatus: "success"})
	return nil
}

// proxiedCandidateItems is what candidates holds: each item of a list, the
// keys of an object, the characters of a string, or none when it is absent.
// Only an item that is an object with exactly the three candidate fields can
// be used.
func proxiedCandidateItems(fields ordered.Object) ([]ordered.Object, error) {
	v, present := fields.Get("candidates")
	if !present {
		return nil, nil
	}
	var n int
	var list []any
	switch c := v.(type) {
	case []any:
		list, n = c, len(c)
	case ordered.Object:
		n = len(c)
	case string:
		n = len(c)
	default:
		return nil, fmt.Errorf("%w: candidates is %s", errInvalidWebRTCRequest, pytext.Repr(v))
	}
	if n == 0 {
		return nil, nil
	}
	if list == nil {
		return nil, fmt.Errorf("%w: candidates is %s", errInvalidWebRTCRequest, pytext.Repr(v))
	}
	items := make([]ordered.Object, 0, n)
	for _, item := range list {
		obj, ok := item.(ordered.Object)
		if !ok || len(obj) != 3 {
			return nil, fmt.Errorf("%w: candidate %s", errInvalidWebRTCRequest, pytext.Repr(item))
		}
		for _, key := range []string{"candidate", "sdp_mid", "sdp_mline_index"} {
			if _, has := obj.Get(key); !has {
				return nil, fmt.Errorf("%w: candidate %s", errInvalidWebRTCRequest, pytext.Repr(item))
			}
		}
		items = append(items, obj)
	}
	return items, nil
}

// proxiedCandidate reads one trickled candidate. A candidate that carries
// nothing is the end-of-candidates marker, whatever its media line fields;
// any other must be a string, with a string sdp_mid and an integer
// sdp_mline_index.
func proxiedCandidate(item ordered.Object) (rtc.ICECandidate, error) {
	candidate, _ := item.Get("candidate")
	if !pytext.Truthy(candidate) {
		return rtc.ICECandidate{}, nil
	}
	text, ok := candidate.(string)
	mid, midOK := item.Get("sdp_mid")
	midText, isText := mid.(string)
	index, _ := item.Get("sdp_mline_index")
	n, isInt := index.(json.Number)
	line, err := strconv.ParseUint(string(n), 10, 16)
	if !ok || !midOK || !isText || !isInt || err != nil {
		return rtc.ICECandidate{}, fmt.Errorf("%w: candidate %s", errInvalidWebRTCRequest, pytext.Repr(item))
	}
	return rtc.ICECandidate{Candidate: text, SDPMid: midText, SDPMLineIndex: uint16(line)}, nil
}

// setupUnifiedStartRoute serves POST /start, which starts a session on the
// transport the client asks for, and GET /status.
func (s *server) setupUnifiedStartRoute(mux *http.ServeMux) {
	// GET /status lists the transports this runner serves, as POST /start
	// accepts them, so a client can build its transport options from it.
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, _ *http.Request) {
		transports := allTransports
		if s.args.Transport != "" {
			transports = []string{s.args.Transport}
		}
		transports = slices.DeleteFunc(slices.Clone(transports), func(t string) bool {
			return !transportRoutesEnabled(t)
		})
		writeJSON(w, http.StatusOK, map[string]any{keyStatus: "ready", "transports": transports})
	})
	mux.HandleFunc("POST /start", s.start)
}

// startRequest is the body of POST /start, read field by field as JSON
// decodes in Python, so a field of an unexpected type is taken for what its
// value is rather than discarding the request.
type startRequest struct {
	fields ordered.Object
	// body is the body field as sent: absent is "{}", and null stays null.
	body json.RawMessage
}

// readStartRequest reads the body of POST /start. A body that is not JSON
// reads as an empty object; one that is JSON but not an object is reported as
// not ok, since none of its fields can be read.
func readStartRequest(r *http.Request) (startRequest, bool) {
	req := startRequest{body: json.RawMessage("{}")}
	data, err := io.ReadAll(r.Body)
	var v any
	if err == nil {
		v, err = pytext.Loads(data)
	}
	if err != nil {
		slog.Error("runner: failed to parse request body", "err", err)
		return req, true
	}
	slog.Debug("runner: received request", "request", pytext.Str(v))
	fields, ok := v.(ordered.Object)
	if !ok {
		return req, false
	}
	req.fields = fields
	if _, present := fields.Get("body"); present {
		req.body = rawField(data, "body")
	}
	return req, true
}

// rawField is the JSON of the field key of the object data holds, as sent:
// the last one when the key is repeated, as Python keeps it. The key is
// matched exactly.
func rawField(data []byte, key string) json.RawMessage {
	var fields map[string]json.RawMessage
	if json.Unmarshal(data, &fields) != nil {
		return nil
	}
	return fields[key]
}

// get returns the value of a field, or nil.
func (r startRequest) get(key string) any {
	v, _ := r.fields.Get(key)
	return v
}

func (s *server) start(w http.ResponseWriter, r *http.Request) {
	req, ok := readStartRequest(r)
	if !ok {
		// Its fields cannot be read, so the request fails as a server error.
		internalServerError(w)
		return
	}
	body := req.body

	t, ok := s.allowedTransport(w, req)
	if !ok {
		return
	}

	switch {
	case t == transportWebRTC:
		s.startWebRTC(w, body, pytext.Truthy(req.get("enableDefaultIceServers")))
	case t == transportLiveKit:
		s.startLiveKit(w, body)
	case isTelephony(t):
		// The bot starts when the provider connects to /ws.
		result := map[string]any{"wsUrl": s.wsURL("/ws")}
		if s.args.WSAuth == wsAuthToken {
			result[keyToken] = s.auth.generate()
		}
		writeJSON(w, http.StatusOK, result)
	case t == transportWebSocket:
		// The bot starts when the client connects to /ws-client.
		var token any
		if s.args.WSAuth == wsAuthToken {
			token = s.auth.generate()
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"wsUrl":      s.wsURL("/ws-client"),
			keySessionID: uuid.NewString(),
			keyToken:     token,
		})
	default:
		writeDetail(w, http.StatusBadRequest, fmt.Sprintf("Unknown transport '%s'.", t))
	}
}

// internalServerError answers a request that failed with an error the client
// is not told about: a plain-text 500, as an unhandled exception gives.
func internalServerError(w http.ResponseWriter) {
	http.Error(w, "Internal Server Error", http.StatusInternalServerError)
}

// allowedTransport is the transport a /start request is for, when the runner
// allows it and can run it. Otherwise it answers the request and reports false.
func (s *server) allowedTransport(w http.ResponseWriter, req startRequest) (string, bool) {
	value := s.requestedTransport(req)
	name := pytext.Str(value)
	t, isName := value.(string)
	if s.args.Transport != "" && (!isName || t != s.args.Transport) {
		writeDetail(w, http.StatusBadRequest, fmt.Sprintf(
			"Transport '%s' is not allowed. Server is configured for '%s' only (-t %s).",
			name, s.args.Transport, s.args.Transport))
		return "", false
	}
	if !isName {
		switch value.(type) {
		case []any, ordered.Object:
			// A list or an object cannot be looked up as a transport name.
			internalServerError(w)
		default:
			writeDetail(w, http.StatusBadRequest, fmt.Sprintf("Unknown transport '%s'.", name))
		}
		return "", false
	}
	if !transportRoutesEnabled(t) {
		writeDetail(w, http.StatusBadRequest, fmt.Sprintf(
			"Transport '%s' is disabled in this runner environment. "+
				"Check the startup banner for enabled transports.", t))
		return "", false
	}
	return t, true
}

// requestedTransport is the transport a /start request is for: the one it
// asks for, as given, then the legacy Daily hint, then the one the runner was
// restricted to, then WebRTC.
func (s *server) requestedTransport(req startRequest) any {
	switch {
	case req.get("transport") != nil:
		return req.get("transport")
	case pytext.Truthy(req.get("createDailyRoom")):
		return transportDaily
	case s.args.Transport != "":
		return s.args.Transport
	default:
		return transportWebRTC
	}
}

// wsURL is the WebSocket URL of path on the runner.
func (s *server) wsURL(path string) string {
	scheme := "ws"
	if s.args.Host != defaultHost {
		scheme = "wss"
	}
	return fmt.Sprintf("%s://%s%s", scheme, hostPort(s.args), path)
}

// startWebRTC registers a WebRTC session; the bot starts when its offer
// arrives.
func (s *server) startWebRTC(w http.ResponseWriter, body json.RawMessage, enableDefaultICEServers bool) {
	sessionID := uuid.NewString()
	s.mu.Lock()
	s.activeSessions[sessionID] = body
	s.mu.Unlock()
	result := map[string]any{keySessionID: sessionID}
	// Servers configured on the runner go to the client too, so both peers
	// negotiate against the same STUN and TURN servers. They take precedence
	// over the public STUN fallback.
	switch {
	case len(s.args.ICEServers) > 0:
		result["iceConfig"] = map[string]any{"iceServers": s.args.ICEServers}
	case enableDefaultICEServers:
		result["iceConfig"] = map[string]any{"iceServers": []map[string]any{
			{keyURLs: []string{"stun:stun.l.google.com:19302"}},
		}}
	}
	writeJSON(w, http.StatusOK, result)
}

// startLiveKit starts a session in a LiveKit room: it mints tokens for the bot
// and the caller, starts the bot, and gives the caller what it needs to join.
func (s *server) startLiveKit(w http.ResponseWriter, body json.RawMessage) {
	url, apiKey, apiSecret, err := LiveKitCredentials()
	if err != nil {
		slog.Error("runner: start LiveKit session", "err", err)
		internalServerError(w)
		return
	}
	roomName := os.Getenv("LIVEKIT_ROOM_NAME")
	if roomName == "" {
		roomName = "jargo-" + strings.ReplaceAll(uuid.NewString(), "-", "")[:8]
	}
	sessionID := uuid.NewString()
	agentToken, userToken, err := GenerateSessionTokens(roomName, sessionID, apiKey, apiSecret)
	if err != nil {
		slog.Error("runner: mint LiveKit tokens", "err", err)
		internalServerError(w)
		return
	}
	args := &LiveKitRunnerArguments{
		BaseArguments: newRunnerArguments(body, sessionID),
		RoomName:      roomName,
		URL:           url,
		Token:         agentToken,
	}
	args.CLIArgs = s.args
	s.mu.Lock()
	s.activeSessions[sessionID] = body
	s.mu.Unlock()
	s.runBotSession(args, sessionID, true)
	writeJSON(w, http.StatusOK, map[string]any{"url": url, "token": userToken, keySessionID: sessionID})
}

// authorizeWebSocket checks a WebSocket handshake against the token auth and
// the allowed origins, refusing it when either says no.
func (s *server) authorizeWebSocket(w http.ResponseWriter, r *http.Request, pathToken string) bool {
	if s.args.WSAuth == wsAuthToken {
		token := pathToken
		if token == "" {
			token = extractWSToken(r)
		}
		if token == "" || !s.auth.verifyAndConsume(token) {
			slog.Warn("runner: WebSocket connection rejected: invalid or missing token")
			http.Error(w, "Forbidden", http.StatusForbidden)
			return false
		}
	}
	origin := r.Header.Get("Origin")
	if !security.IsOriginAllowed(origin, s.args.AllowedOrigins) {
		slog.Warn("runner: WebSocket connection rejected: origin not allowed", "origin", origin)
		http.Error(w, "Forbidden", http.StatusForbidden)
		return false
	}
	return true
}

// acceptWebSocket upgrades an authorized handshake.
func acceptWebSocket(w http.ResponseWriter, r *http.Request) (*websocket.Conn, bool) {
	// The origin was checked against the runner's own list already.
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{OriginPatterns: []string{"*"}})
	if err != nil {
		slog.Error("runner: WebSocket accept", "err", err)
		return nil, false
	}
	return conn, true
}

// setupTelephonyRoutes serves the telephony WebSocket (/ws), where providers
// stream their calls, and, when one telephony provider is selected with a
// public proxy host, the webhook that tells the provider where to stream.
func (s *server) setupTelephonyRoutes(mux *http.ServeMux) {
	if isTelephony(s.args.Transport) && s.args.Transport != transportAmazonConnect {
		xmlTemplates := map[string]string{
			transportTwilio: fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<Response>
  <Connect>
    <Stream url="wss://%s/ws"></Stream>
  </Connect>
</Response>`, s.args.Proxy),
			transportTelnyx: fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<Response>
  <Connect>
    <Stream url="wss://%s/ws" bidirectionalMode="rtp"></Stream>
  </Connect>
</Response>`, s.args.Proxy),
			transportPlivo: fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<Response>
  <Stream bidirectional="true" keepCallAlive="true" contentType="audio/x-mulaw;rate=8000">wss://%s/ws</Stream>
</Response>`, s.args.Proxy),
		}
		mux.HandleFunc("POST /{$}", func(w http.ResponseWriter, _ *http.Request) {
			if s.args.Transport == transportExotel {
				// Exotel does not use webhooks; point at where to configure it.
				slog.Debug("runner: POST for Exotel, which does not use it")
				writeJSON(w, http.StatusOK, map[string]any{
					"error":         "Exotel doesn't use POST webhooks",
					"websocket_url": fmt.Sprintf("wss://%s/ws", s.args.Proxy),
					"note":          "Configure the WebSocket URL above in your Exotel App Bazaar Voicebot Applet",
				})
				return
			}
			slog.Debug("runner: POST XML", "provider", s.args.Transport)
			xml, ok := xmlTemplates[s.args.Transport]
			if !ok {
				xml = "<Response></Response>"
			}
			w.Header().Set("Content-Type", "application/xml")
			_, _ = io.WriteString(w, xml)
		})
	}

	handle := func(w http.ResponseWriter, r *http.Request, pathToken string) {
		if s.isAmazonConnectRequest(r) {
			s.handleAmazonConnectWS(w, r)
			return
		}
		if !s.authorizeWebSocket(w, r, pathToken) {
			return
		}
		conn, ok := acceptWebSocket(w, r)
		if !ok {
			return
		}
		slog.Debug("runner: WebSocket connection accepted")
		body, ok := s.webSocketSessionBody(conn)
		if !ok {
			return
		}
		args := &WebSocketRunnerArguments{
			BaseArguments: newRunnerArguments(body, uuid.NewString()),
			WebSocket:     conn,
			Header:        r.Header,
			// Admitted without Connect's bearer token, so it cannot become a
			// Connect session.
			genericTelephony: true,
		}
		args.CLIArgs = s.args
		s.runWebSocketBot(args)
	}
	mux.HandleFunc("GET /ws", func(w http.ResponseWriter, r *http.Request) { handle(w, r, "") })
	mux.HandleFunc("GET /ws/{token}", func(w http.ResponseWriter, r *http.Request) {
		handle(w, r, r.PathValue("token"))
	})
}

// isAmazonConnectRequest reports whether a /ws upgrade is Amazon Connect's.
// Connect marks its upgrade request with the A2A extensions header, which lets
// the runner tell it apart from other providers before the connection is
// accepted.
func (s *server) isAmazonConnectRequest(r *http.Request) bool {
	if s.args.Transport == transportAmazonConnect {
		return true
	}
	return s.args.Transport == "" && len(r.Header.Values("A2A-Extensions")) > 0
}

// handleAmazonConnectWS authenticates an Amazon Connect upgrade with the API
// key Connect sends as a bearer token, then runs the bot.
func (s *server) handleAmazonConnectWS(w http.ResponseWriter, r *http.Request) {
	apiKey := os.Getenv("AMAZON_CONNECT_A2A_API_KEY")
	bearer := r.Header.Get("Authorization")
	if apiKey == "" || !hmac.Equal([]byte(bearer), []byte("Bearer "+apiKey)) {
		if apiKey != "" {
			slog.Warn("runner: Amazon Connect connection rejected: invalid bearer token")
		} else {
			slog.Warn("runner: Amazon Connect connection rejected: AMAZON_CONNECT_A2A_API_KEY is not set")
		}
		// Refused before the upgrade, which fails with an HTTP 403.
		http.Error(w, "Forbidden", http.StatusForbidden)
		return
	}
	w.Header().Set("A2A-Extensions", amazonconnect.ExtensionURI)
	conn, ok := acceptWebSocket(w, r)
	if !ok {
		return
	}
	body, ok := s.webSocketSessionBody(conn)
	if !ok {
		return
	}
	args := &WebSocketRunnerArguments{
		BaseArguments: newRunnerArguments(body, uuid.NewString()),
		WebSocket:     conn,
		Header:        r.Header,
	}
	args.CLIArgs = s.args
	s.runWebSocketBot(args)
}

// runWebSocketBot runs the bot for a WebSocket session for as long as it lasts.
func (s *server) runWebSocketBot(args *WebSocketRunnerArguments) {
	defer func() { _ = args.WebSocket.CloseNow() }()
	if !s.startSession() {
		return
	}
	defer s.sessions.Done()
	s.callBot(args, args.SessionID)
}

// setupWebSocketRoutes serves /ws-client, for plain WebSocket clients.
func (s *server) setupWebSocketRoutes(mux *http.ServeMux) {
	handle := func(w http.ResponseWriter, r *http.Request, pathToken string) {
		if !s.authorizeWebSocket(w, r, pathToken) {
			return
		}
		conn, ok := acceptWebSocket(w, r)
		if !ok {
			return
		}
		slog.Debug("runner: plain WebSocket connection accepted")
		body, ok := s.webSocketSessionBody(conn)
		if !ok {
			return
		}
		args := &WebSocketRunnerArguments{
			BaseArguments: newRunnerArguments(body, uuid.NewString()),
			WebSocket:     conn,
			TransportType: transportWebSocket,
			Header:        r.Header,
		}
		args.CLIArgs = s.args
		s.runWebSocketBot(args)
	}
	mux.HandleFunc("GET /ws-client", func(w http.ResponseWriter, r *http.Request) { handle(w, r, "") })
	mux.HandleFunc("GET /ws-client/{token}", func(w http.ResponseWriter, r *http.Request) {
		handle(w, r, r.PathValue("token"))
	})
}

// setupWhatsAppRoutes serves the WhatsApp webhook at /whatsapp, which answers
// each call and starts the bot on its connection.
func (s *server) setupWhatsAppRoutes(mux *http.ServeMux) {
	required := []string{
		"WHATSAPP_APP_SECRET",
		"WHATSAPP_PHONE_NUMBER_ID",
		"WHATSAPP_TOKEN",
		"WHATSAPP_WEBHOOK_VERIFICATION_TOKEN",
	}
	var missing []string
	for _, v := range required {
		if os.Getenv(v) == "" {
			missing = append(missing, v)
		}
	}
	if len(missing) > 0 {
		slog.Error("runner: missing required environment variables for WhatsApp transport",
			"missing", strings.Join(missing, ", "))
		return
	}
	client, err := whatsapp.NewClient(whatsapp.Config{
		Token:         os.Getenv("WHATSAPP_TOKEN"),
		PhoneNumberID: os.Getenv("WHATSAPP_PHONE_NUMBER_ID"),
		AppSecret:     os.Getenv("WHATSAPP_APP_SECRET"),
		VerifyToken:   os.Getenv("WHATSAPP_WEBHOOK_VERIFICATION_TOKEN"),
	})
	if err != nil {
		slog.Error("runner: WhatsApp client", "err", err)
		return
	}
	client.OnCall(func(call *whatsapp.Call) {
		// The whole call goes to the bot as its body: who called, which
		// business number, when, and its session.
		body := call.Raw
		args := &WebRTCRunnerArguments{
			BaseArguments:    newRunnerArguments(body, uuid.NewString()),
			WebRTCConnection: call.Connection,
		}
		args.CLIArgs = s.args
		s.runBotSession(args, args.SessionID, false)
	})
	s.whatsapp = client
	slog.Info("runner: WhatsApp client initialized")
	mux.Handle("/whatsapp", client.Handler())
}

// shutdown ends every session and releases what the routes hold.
func (s *server) shutdown() {
	if s.rtcHandler != nil {
		_ = s.rtcHandler.Close()
	}
	if s.whatsapp != nil {
		slog.Info("runner: cleaning up WhatsApp client resources")
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		s.whatsapp.TerminateAllCalls(ctx)
		cancel()
		slog.Info("runner: WhatsApp cleanup completed")
	}
}

// --- startup output ---

// styleBannerLine renders one banner line dim cyan, unless stdout is not a
// terminal or NO_COLOR is set, so escape codes never leak into logs.
func styleBannerLine(text string) string {
	if info, err := os.Stdout.Stat(); err == nil && info.Mode()&os.ModeCharDevice != 0 && os.Getenv("NO_COLOR") == "" {
		return "\033[2;36m" + text + "\033[0m"
	}
	return text
}

// printDevRunnerBanner prints a bordered banner naming the development runner
// and linking to the deployment docs.
func printDevRunnerBanner(out io.Writer) {
	lines := []string{
		"JARGO DEVELOPMENT RUNNER",
		"",
		"Learn about running bots locally and in production:",
		"https://gojargo.dev/docs/deploy/",
	}
	width := 0
	for _, l := range lines {
		width = max(width, len([]rune(l)))
	}
	_, _ = fmt.Fprintln(out)
	_, _ = fmt.Fprintln(out, styleBannerLine("╭"+strings.Repeat("─", width+2)+"╮"))
	for _, l := range lines {
		pad := strings.Repeat(" ", width-len([]rune(l)))
		_, _ = fmt.Fprintln(out, styleBannerLine("│ "+l+pad+" │"))
	}
	_, _ = fmt.Fprintln(out, styleBannerLine("╰"+strings.Repeat("─", width+2)+"╯"))
}

func printSecurityStatus(out io.Writer, args *Args) {
	if args.WSAuth == wsAuthToken {
		_, _ = fmt.Fprintln(out, "   → WebSocket auth:  token (HMAC, call /start to obtain a token)")
	}
	if len(args.AllowedOrigins) > 0 {
		_, _ = fmt.Fprintf(out, "   → Allowed origins: %s\n", strings.Join(args.AllowedOrigins, ", "))
	} else {
		_, _ = fmt.Fprintln(out, "   → Allowed origins: all (no restriction)")
	}
}

// printStartupMessage prints where to reach the runner for the transport it
// serves.
//
//nolint:cyclop // one branch per transport
func printStartupMessage(out io.Writer, args *Args) {
	p := func(format string, a ...any) { _, _ = fmt.Fprintf(out, format+"\n", a...) }
	p("")
	switch {
	case args.Transport == "":
		enabled, disabled := transportStatusLists()
		p("🚀 Bot ready!")
		p("   → Open: %s", runnerURL(args))
		p("   → Enabled transports: %s", formatTransportStatus(enabled))
		if len(disabled) > 0 {
			p("   → Disabled transports: %s", formatTransportStatus(disabled))
		}
		printSecurityStatus(out, args)
	case args.Transport == transportWebRTC:
		switch {
		case args.ESP32:
			p("🚀 Bot ready! (ESP32 mode)")
		case args.WhatsApp:
			p("🚀 Bot ready! (WhatsApp)")
		default:
			p("🚀 Bot ready! (WebRTC)")
		}
		printOpenOrDisabled(out, args, transportWebRTC, "WebRTC")
	case args.Transport == transportDaily:
		p("🚀 Bot ready! (Daily)")
		printOpenOrDisabled(out, args, transportDaily, "Daily")
	case args.Transport == transportSIP:
		p("🚀 Bot ready! (SIP)")
		printOpenOrDisabled(out, args, transportSIP, "SIP")
	case args.Transport == transportLiveKit:
		p("🚀 Bot ready! (LiveKit)")
		printOpenOrDisabled(out, args, transportLiveKit, "LiveKit")
	case isTelephony(args.Transport):
		p("🚀 Bot ready! (%s)", transportTitle(args.Transport))
		if !printOpenOrDisabled(out, args, args.Transport, "Telephony") {
			break
		}
		if args.Proxy != "" {
			p("   → XML webhook: http://%s/", hostPort(args))
		}
		p("   → WebSocket:   ws://%s/ws", hostPort(args))
		printSecurityStatus(out, args)
	case args.Transport == transportWebSocket:
		p("🚀 Bot ready! (WebSocket)")
		if !printOpenOrDisabled(out, args, transportWebSocket, "WebSocket") {
			break
		}
		scheme := "ws"
		if args.Host != defaultHost {
			scheme = "wss"
		}
		p("   → WebSocket:   %s://%s/ws-client", scheme, hostPort(args))
		printSecurityStatus(out, args)
	case args.Transport == transportMoQ:
		p("🚀 Bot ready! (MoQ)")
		printOpenOrDisabled(out, args, transportMoQ, "MoQ")
	}
	p("")
}

// printOpenOrDisabled prints where to open the runner when transport can run
// here, or that it is disabled and why, and reports which.
func printOpenOrDisabled(out io.Writer, args *Args, transport, name string) bool {
	if transportRoutesEnabled(transport) {
		_, _ = fmt.Fprintf(out, "   → Open: %s\n", runnerURL(args))
		return true
	}
	hint := transportDisabledHints[transport]
	if isTelephony(transport) {
		hint = transportDisabledHints[labelTelephony]
	}
	_, _ = fmt.Fprintf(out, "   → %s disabled (%s)\n", name, hint)
	return false
}

// --- command line ---

// validateAndCleanProxy reduces a proxy given as a URL to its host name.
func validateAndCleanProxy(proxy string) string {
	if proxy == "" {
		return proxy
	}
	original := proxy
	for _, scheme := range []string{"http://", "https://"} {
		if rest, ok := strings.CutPrefix(proxy, scheme); ok {
			proxy = rest
			slog.Warn("runner: removed protocol from proxy URL; --proxy expects only the hostname "+
				"(e.g. 'mybot.ngrok.io')", "using", proxy, "given", original)
			break
		}
	}
	return strings.TrimRight(proxy, "/")
}

// ErrInvalidICEServer reports an ICE server entry that cannot be used.
var ErrInvalidICEServer = errors.New("runner: invalid ICE server")

// parseICEServers reads the ICE server configuration: the JARGO_ICE_SERVERS
// value, or the tokens given with --ice-servers. Each entry is a bare STUN or
// TURN URL, or a JSON object with urls and, for TURN, username and credential.
// An environment value is read as a JSON array when it starts with "[", as one
// JSON object when it starts with "{", and otherwise split on commas into bare
// URLs.
func parseICEServers(env string, tokens []string) ([]map[string]any, error) {
	entries, err := iceEntries(env, tokens)
	if err != nil {
		return nil, err
	}
	var servers []map[string]any
	for _, entry := range entries {
		server, err := parseICEEntry(entry)
		if err != nil {
			return nil, err
		}
		if server != nil {
			servers = append(servers, server)
		}
	}
	return servers, nil
}

// iceEntries splits the ICE server configuration into its entries: the CLI
// tokens as given, or the environment value as a JSON array, one JSON object,
// or comma-separated URLs.
func iceEntries(env string, tokens []string) ([]any, error) {
	var (
		entries []any
		ok      bool
	)
	if len(tokens) > 0 {
		for _, t := range tokens {
			entries = append(entries, t)
		}
		return entries, nil
	}
	text := strings.TrimSpace(env)
	switch {
	case text == "":
		return nil, nil
	case strings.HasPrefix(text, "["):
		v, err := pytext.Loads([]byte(text))
		if err != nil {
			return nil, fmt.Errorf("%w: could not parse %s as a JSON array: %w",
				ErrInvalidICEServer, pytext.Repr(text), err)
		}
		if entries, ok = v.([]any); !ok {
			return nil, fmt.Errorf("%w: expected a JSON array of ICE servers, got %s",
				ErrInvalidICEServer, pytext.Repr(text))
		}
	case strings.HasPrefix(text, "{"):
		entries = []any{text}
	default:
		for item := range strings.SplitSeq(text, ",") {
			if item = strings.TrimSpace(item); item != "" {
				entries = append(entries, item)
			}
		}
	}
	return entries, nil
}

// iceServerKeys are the keys an ICE server object may carry, sorted.
//
//nolint:gochecknoglobals // a fixed set of keys
var iceServerKeys = []any{"credential", keyURLs, "username"}

// parseICEEntry reads one ICE server entry: a bare URL, or an object (or its
// JSON) with urls and optional credentials. An empty entry reads as nil.
func parseICEEntry(entry any) (map[string]any, error) {
	if text, ok := entry.(string); ok {
		text = strings.TrimSpace(text)
		if text == "" {
			return nil, nil //nolint:nilnil // an empty entry is skipped, not an error
		}
		if !strings.HasPrefix(text, "{") {
			return map[string]any{keyURLs: text}, nil
		}
		v, err := pytext.Loads([]byte(text))
		if err != nil {
			return nil, fmt.Errorf("%w: could not parse %s as a JSON object: %w",
				ErrInvalidICEServer, pytext.Repr(text), err)
		}
		entry = v
	}
	obj, ok := entry.(ordered.Object)
	if !ok {
		return nil, fmt.Errorf("%w: expected a URL or a JSON object, got %s", ErrInvalidICEServer, pytext.Repr(entry))
	}
	var names []string
	for _, k := range obj.Keys() {
		if !slices.Contains(iceServerKeys, any(k)) {
			names = append(names, k)
		}
	}
	if len(names) > 0 {
		slices.Sort(names)
		unknown := make([]any, len(names))
		for i, k := range names {
			unknown[i] = k
		}
		return nil, fmt.Errorf("%w: unsupported key(s) %s in %s; supported keys are %s", ErrInvalidICEServer,
			pytext.Repr(unknown), pytext.Repr(obj), pytext.Repr(iceServerKeys))
	}
	if urls, _ := obj.Get(keyURLs); !pytext.Truthy(urls) {
		return nil, fmt.Errorf("%w: missing 'urls' in %s", ErrInvalidICEServer, pytext.Repr(obj))
	}
	server := map[string]any{}
	for _, f := range obj {
		if f.Value != nil {
			server[f.Key] = f.Value
		}
	}
	return server, nil
}

// countFlag counts how many times a flag is given.
type countFlag int

func (c *countFlag) String() string   { return strconv.Itoa(int(*c)) }
func (c *countFlag) Set(string) error { *c++; return nil }
func (c *countFlag) IsBoolFlag() bool { return true }

// rawFlags are the command-line values before they are checked.
type rawFlags struct {
	args           Args
	verbose        countFlag
	iceServers     nargsFlag
	allowedOrigins nargsFlag
}

// addFlags registers the runner's flags on fs. A flag with a short and a long
// name is registered under both.
func addFlags(fs *flag.FlagSet) *rawFlags {
	f := &rawFlags{}
	a := &f.args
	fs.StringVar(&a.Host, "host", defaultHost, "Host address")
	fs.IntVar(&a.Port, "port", 7860, "Port number")
	transportUsage := "Restrict the server to a single transport (daily, livekit, moq, sip, webrtc, websocket, " +
		"twilio, telnyx, plivo, exotel, amazon_connect) and set it as the default for /start. " +
		"Omit to support all transports. " +
		"`-t eval` is deprecated and ignored: an eval harness connects to the server's /ws route."
	fs.StringVar(&a.Transport, "transport", "", transportUsage)
	fs.StringVar(&a.Transport, "t", "", transportUsage)
	fs.StringVar(&a.Proxy, "proxy", "", "Public proxy host name")
	fs.StringVar(&a.Proxy, "x", "", "Public proxy host name")
	fs.StringVar(&a.DownloadsFolder, "downloads-folder", "", "Path to folder for files available for download")
	fs.StringVar(&a.DownloadsFolder, "f", "", "Path to folder for files available for download")
	fs.StringVar(&a.DownloadsFolder, "folder", "",
		"Path to folder for files available for download. (Deprecated: use --downloads-folder instead)")
	fs.StringVar(&a.RunnerBody, "runner-body", "",
		"Path to a YAML or JSON file with the runner args body for WebSocket sessions")
	fs.Var(&f.verbose, "verbose", "Increase logging verbosity")
	fs.Var(&f.verbose, "v", "Increase logging verbosity")
	fs.BoolVar(&a.ESP32, "esp32", false,
		"Enable SDP munging for ESP32 compatibility (requires --host with IP address)")
	fs.BoolVar(&a.WhatsApp, "whatsapp", false, "Ensure required WhatsApp environment variables are present")
	wsAuth := os.Getenv("JARGO_WEBSOCKET_AUTH")
	if wsAuth == "" {
		wsAuth = wsAuthNone
	}
	fs.StringVar(&a.WSAuth, "ws-auth", wsAuth,
		"WebSocket authentication mode, none or token. 'token' requires clients to call /start and obtain a "+
			"signed HMAC session token before connecting to /ws or /ws-client. Defaults to the "+
			"JARGO_WEBSOCKET_AUTH environment variable or 'none'.")
	fs.Var(&f.iceServers, "ice-servers",
		"A STUN or TURN server the WebRTC transport should use, as a bare URL (e.g. "+
			"stun:stun.l.google.com:19302) or, when a TURN server needs credentials, as a JSON object "+
			`(e.g. '{"urls": "turn:turn.example.com:3478", "username": "user", "credential": "pass"}'). `+
			"Give several after one --ice-servers. Defaults to the JARGO_ICE_SERVERS environment variable, which takes the "+
			"same entries comma-separated or as a JSON array. Without this the bot gathers host candidates only.")
	fs.Var(&f.allowedOrigins, "allowed-origins",
		"Allowed origins for HTTP and WebSocket connections (e.g. https://example.com). "+
			"Omit or leave empty to allow all origins. Defaults to the JARGO_ALLOWED_ORIGINS environment variable "+
			"(comma-separated).")
	return f
}

// supportedTransports are the values -t accepts.
var supportedTransports = map[string]bool{ //nolint:gochecknoglobals // a fixed set
	transportWebRTC: true, transportWebSocket: true, transportLiveKit: true,
	transportTwilio: true, transportTelnyx: true, transportPlivo: true, transportExotel: true,
	transportAmazonConnect: true, transportDaily: true, transportMoQ: true, transportSIP: true,
}

// ErrInvalidArgs reports command-line arguments the runner cannot parse, such
// as a value outside an option's choices. Main exits with status 2 on it, as
// for any flag the flag set rejects.
var ErrInvalidArgs = errors.New("runner: invalid arguments")

// ErrInvalidConfig reports a configuration the runner checks after parsing
// and cannot start with, such as malformed ICE servers. Main logs it and
// returns, without a failing exit status.
var ErrInvalidConfig = errors.New("runner: invalid configuration")

// resolve checks the parsed flags and completes them from the environment.
func (f *rawFlags) resolve() (*Args, error) {
	a := f.args
	a.Verbose = int(f.verbose)
	// An eval harness connects to the WebSocket routes the server always has.
	if a.Transport == transportEval {
		slog.Warn("runner: `-t eval` is deprecated and will be removed. " +
			"Run the bot without `-t`; the eval harness connects to ws://<host>:<port>/ws.")
		a.Transport = ""
	}
	if a.Transport != "" && !supportedTransports[a.Transport] {
		return nil, fmt.Errorf("%w: transport %q is not supported; choose one of daily, livekit, moq, sip, "+
			"webrtc, websocket, twilio, telnyx, plivo, exotel, amazon_connect", ErrInvalidArgs, a.Transport)
	}
	if a.WSAuth != wsAuthNone && a.WSAuth != wsAuthToken {
		return nil, fmt.Errorf("%w: --ws-auth must be none or token, got %q", ErrInvalidArgs, a.WSAuth)
	}
	a.Proxy = validateAndCleanProxy(a.Proxy)

	iceEnv := os.Getenv("JARGO_ICE_SERVERS")
	var iceTokens []string
	if f.iceServers.given {
		iceEnv, iceTokens = "", f.iceServers.values
	}
	servers, err := parseICEServers(iceEnv, iceTokens)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid ICE server configuration: %w", ErrInvalidConfig, err)
	}
	a.ICEServers = servers

	a.AllowedOrigins = f.allowedOrigins.values
	if !f.allowedOrigins.given {
		for o := range strings.SplitSeq(os.Getenv("JARGO_ALLOWED_ORIGINS"), ",") {
			if o = strings.TrimSpace(o); o != "" {
				a.AllowedOrigins = append(a.AllowedOrigins, o)
			}
		}
	}

	if a.ESP32 && a.Host == defaultHost {
		return nil, fmt.Errorf("%w: for ESP32, you need to specify `--host IP` so we can do SDP munging",
			ErrInvalidConfig)
	}
	return &a, nil
}

// Main starts the development runner and serves until it is interrupted. It
// parses the command line, loads a .env file if there is one, and starts a
// server that serves every transport at once, so a client chooses its own in
// the transport field of POST /start. With -t the server serves only that one
// and prints where to reach it.
//
// The runner runs bot for each session it starts. To add command-line flags of
// your own, register them on flag.CommandLine before calling Main; they are
// parsed with the runner's.
//
// Main exits the process when the runner cannot start.
//
// An argument it cannot parse exits with status 2. A configuration it cannot
// start with is logged, and Main returns. Any other failure exits with
// status 1.
func Main(bot Bot) {
	err := Run(context.Background(), flag.CommandLine, os.Args[1:], bot)
	switch {
	case err == nil:
	case errors.Is(err, ErrInvalidConfig):
		slog.Error("runner: cannot start", "err", err)
	case errors.Is(err, ErrInvalidArgs):
		slog.Error("runner: cannot start", "err", err)
		os.Exit(2) //nolint:forbidigo,mnd // Main is the program's entry point; 2 is a usage error
	default:
		slog.Error("runner: cannot start", "err", err)
		os.Exit(1) //nolint:forbidigo // Main is the program's entry point
	}
}

// Run is Main with an explicit flag set and arguments. It returns when ctx is
// canceled or the process is interrupted, once the server has shut down.
func Run(ctx context.Context, fs *flag.FlagSet, arguments []string, bot Bot) error {
	_ = godotenv.Overload()
	_ = os.Setenv("ENV", "local")

	raw := addFlags(fs)
	arguments = takeNargsOptions(fs, arguments, map[string]*nargsFlag{
		"ice-servers": &raw.iceServers, "allowed-origins": &raw.allowedOrigins,
	})
	if err := fs.Parse(arguments); err != nil {
		return err
	}
	args, err := raw.resolve()
	if err != nil {
		return err
	}

	level := slog.LevelDebug
	if args.Verbose > 0 {
		level = levelTrace
	}
	slog.SetDefault(slog.New(newLogHandler(os.Stderr, &slog.HandlerOptions{Level: level}, isTerminal(os.Stderr))))

	printDevRunnerBanner(os.Stdout)
	printStartupMessage(os.Stdout, args)

	runnerMu.Lock()
	runnerDownloadsFolder = args.DownloadsFolder
	runnerHost = args.Host
	runnerPort = args.Port
	runnerMu.Unlock()

	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	sessionsCtx, cancelSessions := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelSessions()

	s := newServer(sessionsCtx, args, bot)
	srv := &http.Server{
		Addr:              hostPort(args),
		Handler:           s.routes(App),
		ReadHeaderTimeout: 10 * time.Second,
	}
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.ListenAndServe() }()

	select {
	case err := <-serveErr:
		s.shutdown()
		cancelSessions()
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
	}
	// The first interrupt starts a graceful shutdown. Signals go back to their
	// default handling now, so a second interrupt ends the process at once,
	// whatever a session that will not wind down is waiting on.
	stop()
	slog.Info("runner: shutting down, waiting for the sessions to end (press Ctrl+C again to force quit)")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	s.shutdown()
	cancelSessions()
	s.waitSessions()
	return nil
}
