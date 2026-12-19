package realtime

// The peer in this file is a local Muse Realtime Voice server, and the
// conversation a pipeline to talk to it through.
//
// The peer speaks the service's protocol: the handshake, then enveloped
// events both ways. It detects speech by audio energy, "transcribes" a turn as
// a description of its length, and replies with a tone and a transcript. It
// runs both turn modes and both delegation modes, refuses response.create
// while a reply runs or right after a reply, and can be told to refuse
// handshakes, close sessions, or keep sending audio after a cancel.
//
// Like the live server, it fails the session over a commit with no speech
// since the last one, refuses an item over 1,024 tokens of text (counted here
// as four characters a token) or an empty delegation result, and names no
// event in the error refusing a response.cancel. With RESPONSES delegation it
// reports each handoff with conversation.delegation.created, ends a step that
// called functions with delegation.response.done, and gives a call still
// unanswered when the next step runs a placeholder result.
//
// It runs in memory, over a connection made of channels, so the tests run in
// a synctest bubble on its fake clock.

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/provider/meta/realtime/protocol"
	"github.com/google/uuid"
)

const (
	peerRate               = 24000
	peerChunkMs            = 20
	peerChunkBytes         = peerRate * peerChunkMs / 1000 * 2
	peerSpeechRMS          = 500.0
	peerSilenceMsToEndTurn = 300
	peerBridge             = "Let me check that for you."
	peerMaxItemTokens      = 1024
	peerPendingOutput      = "tool result is pending"
	peerURL                = "ws://peer.test/v1/voice/realtime"
)

func peerID(prefix string) string {
	return prefix + "_" + strings.ReplaceAll(uuid.NewString(), "-", "")[:12]
}

// pcm16Tone is a sine tone of 16-bit mono PCM.
func pcm16Tone(seconds float64, rate int) []byte {
	n := int(seconds * float64(rate))
	out := make([]byte, 2*n)
	for i := range n {
		v := int16(8000 * math.Sin(2*math.Pi*300*float64(i)/float64(rate)))
		binary.LittleEndian.PutUint16(out[2*i:], uint16(v))
	}
	return out
}

// pcm16Silence is silent 16-bit mono PCM.
func pcm16Silence(seconds float64, rate int) []byte {
	return make([]byte, 2*int(seconds*float64(rate)))
}

// memConn is one end of an in-memory WebSocket connection.
type memConn struct {
	in    chan wsMessage
	out   chan wsMessage
	state *memState
	// beforeWrite, on the client end, runs before each write and can fail it.
	beforeWrite func(data []byte) error
}

type wsMessage struct {
	typ  websocket.MessageType
	data []byte
}

// memState is the closing state both ends share.
type memState struct {
	once   sync.Once
	done   chan struct{}
	code   websocket.StatusCode
	reason string
}

func newMemConnPair() (client, server *memConn) {
	state := &memState{done: make(chan struct{})}
	up, down := make(chan wsMessage, 1<<15), make(chan wsMessage, 1<<15)
	return &memConn{in: down, out: up, state: state}, &memConn{in: up, out: down, state: state}
}

func (c *memConn) closeError() error {
	return websocket.CloseError{Code: c.state.code, Reason: c.state.reason}
}

// Read implements Conn. Messages sent before the close are read first.
func (c *memConn) Read(ctx context.Context) (websocket.MessageType, []byte, error) {
	select {
	case m := <-c.in:
		return m.typ, m.data, nil
	default:
	}
	select {
	case m := <-c.in:
		return m.typ, m.data, nil
	case <-c.state.done:
		select {
		case m := <-c.in:
			return m.typ, m.data, nil
		default:
			return 0, nil, c.closeError()
		}
	case <-ctx.Done():
		return 0, nil, ctx.Err()
	}
}

// Write implements Conn.
func (c *memConn) Write(_ context.Context, typ websocket.MessageType, p []byte) error {
	if c.beforeWrite != nil {
		if err := c.beforeWrite(p); err != nil {
			return err
		}
	}
	select {
	case <-c.state.done:
		return c.closeError()
	default:
	}
	c.out <- wsMessage{typ: typ, data: append([]byte(nil), p...)}
	return nil
}

// Close implements Conn. The first close's code and reason are what both ends
// read.
func (c *memConn) Close(code websocket.StatusCode, reason string) error {
	c.state.once.Do(func() {
		c.state.code, c.state.reason = code, reason
		close(c.state.done)
	})
	return nil
}

// Closed reports whether the connection has closed.
func (c *memConn) Closed() bool {
	select {
	case <-c.state.done:
		return true
	default:
		return false
	}
}

// peerOptions configure the peer. A zero duration is no wait.
type peerOptions struct {
	expectedAPIKey  string               // empty: any bare token (a "Bearer ..." one is refused)
	delegationTurns map[int]bool         // user turns that delegate; nil is {1}
	toolArgs        map[string]any       // nil: "test" for every parameter
	replyChunks     int                  // 20 ms audio chunks per reply; zero is 10
	chunkDelay      time.Duration        // zero is 5 ms
	responseDelay   time.Duration        // time to the first audio; zero is 20 ms
	doneDelay       time.Duration        // between a reply's last audio and its response.done
	sessionMax      time.Duration        // then close 1008
	crashNext       int                  // close this many sessions with 1011 right after opening
	rejectSessions  int                  // refuse this many handshakes with a server error
	closeHandshakes websocket.StatusCode // close handshakes with this code, no error event
	voices          map[string]bool      // nil: any voice
	// acceptEmptyTurns turns off the refusal of response.create right after a
	// reply.
	acceptEmptyTurns     bool
	rejectNextCreates    int
	audioAfterCancel     int           // audio chunks still sent after a cancel
	transcriptionDelay   time.Duration // a commit is transcribed before it counts; zero is 100 ms
	noTranscriptionDelay bool
	finalTranscriptDelay time.Duration // holds back a turn's final transcript
	failTranscription    bool
	sessionCreatedDelay  time.Duration
	createdDelay         time.Duration
	callsPerStep         int // RESPONSES function calls in a delegation's step; zero is 1
	callSpacing          time.Duration
}

// peerDelegation is a delegation the peer handed off.
type peerDelegation struct {
	mode  string
	calls map[string]*string // call ids, each with its output once answered
	order []string
}

// peerItem is an item of a session's conversation.
type peerItem struct {
	id, role, typ, text string
}

// peerSession is one session the peer holds.
type peerSession struct {
	conn      *memConn
	handshake map[string]any

	items           []peerItem
	pending         []byte
	bufferMs        int
	audioMs         int
	speaking        bool
	speechItemID    string
	speechMs        int
	silenceMs       int
	userTurns       int
	response        *peerResponse
	replyFinished   bool
	responseQueued  bool
	transcribing    bool
	queuedText      string
	resultSince     bool
	responseCreated bool
	delegations     map[string]*peerDelegation
	callOwners      map[string]string
	answeredCalls   map[string]bool
	newOutputs      []string
}

// peerResponse is a reply being generated.
type peerResponse struct {
	cancel context.CancelCauseFunc
	done   chan struct{}
}

var errTurnDetected = errors.New("turn_detected")

func (s *peerSession) session() map[string]any { return mapOf(s.handshake["session"]) }

func (s *peerSession) turnDetection() map[string]any {
	return mapOf(mapOf(mapOf(s.session()["audio"])["input"])["turn_detection"])
}

func (s *peerSession) vadType() string {
	if t, ok := mapOf(s.turnDetection()["vad_settings"])["type"].(string); ok {
		return t
	}
	return "native_vad"
}

func (s *peerSession) delegation() map[string]any { return mapOf(s.session()["delegation"]) }

// generating reports whether a reply is being generated. Called with the
// peer's lock held.
func (s *peerSession) generating() bool {
	r := s.response
	if r == nil || s.replyFinished || !s.responseCreated {
		return false
	}
	select {
	case <-r.done:
		return false
	default:
		return true
	}
}

func mapOf(v any) map[string]any {
	m, _ := v.(map[string]any)
	if m == nil {
		return map[string]any{}
	}
	return m
}

// receivedEvent is a client event the peer received, its audio summarized.
type receivedEvent struct {
	typ     string
	message map[string]any
}

// peer is the local Muse Realtime Voice server.
type peer struct {
	mu   sync.Mutex
	opts peerOptions
	// beforeClientWrite runs before each write of the service's, and can fail it.
	beforeClientWrite func(data []byte) error

	handshakes         []map[string]any
	handshakeTimes     []time.Time
	received           []receivedEvent
	errorsSent         []map[string]any
	connections        []map[string]string
	urls               []string
	audioBytesReceived int
	audioReceived      []byte
	placeholderOutputs int
	sessions           []*peerSession
	// eventIDs numbers the events the peer sends.
	eventIDs atomic.Int64
	live     map[*memConn]bool
}

func newPeer(opts peerOptions) *peer {
	if opts.delegationTurns == nil {
		opts.delegationTurns = map[int]bool{1: true}
	}
	if opts.replyChunks == 0 {
		opts.replyChunks = 10
	}
	if opts.chunkDelay == 0 {
		opts.chunkDelay = 5 * time.Millisecond
	}
	if opts.responseDelay == 0 {
		opts.responseDelay = 20 * time.Millisecond
	}
	if opts.transcriptionDelay == 0 && !opts.noTranscriptionDelay {
		opts.transcriptionDelay = 100 * time.Millisecond
	}
	if opts.callsPerStep == 0 {
		opts.callsPerStep = 1
	}
	return &peer{opts: opts, live: map[*memConn]bool{}}
}

// dial is the service's dial: it opens a connection to the peer.
func (p *peer) dial(_ context.Context, url string, header http.Header) (Conn, error) {
	client, server := newMemConnPair()
	p.mu.Lock()
	client.beforeWrite = p.beforeClientWrite
	p.urls = append(p.urls, url)
	path := strings.TrimPrefix(url, "ws://peer.test")
	p.connections = append(p.connections, map[string]string{"path": path, "user_agent": header.Get("User-Agent")})
	p.mu.Unlock()
	go p.handle(server) //nolint:gosec // the peer outlives the dial
	return client, nil
}

// with runs fn holding the peer's lock, for a test reading what the peer saw.
func (p *peer) with(fn func()) {
	p.mu.Lock()
	defer p.mu.Unlock()
	fn()
}

func (p *peer) handshakeCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.handshakes)
}

func (p *peer) handshake(i int) map[string]any {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.handshakes[i]
}

func (p *peer) errorCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.errorsSent)
}

// events are the messages of the client events of one type.
func (p *peer) events(kind string) []map[string]any {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []map[string]any
	for _, e := range p.received {
		if e.typ == kind {
			out = append(out, e.message)
		}
	}
	return out
}

// items are the texts of the conversation items created with a role.
func (p *peer) items(role string) []string {
	var out []string
	for _, e := range p.events("conversation.item.create") {
		item := mapOf(e["item"])
		if item["role"] == role {
			out = append(out, itemText(item))
		}
	}
	return out
}

func (p *peer) instructionsSent() []string { return p.items("developer") }

func itemText(item map[string]any) string {
	content, _ := item["content"].([]any)
	if len(content) == 0 {
		return ""
	}
	text, _ := mapOf(content[0])["text"].(string)
	return text
}

// crashAll closes every open session with 1011.
func (p *peer) crashAll() {
	p.mu.Lock()
	conns := make([]*memConn, 0, len(p.live))
	for c := range p.live {
		conns = append(conns, c)
	}
	p.mu.Unlock()
	for _, c := range conns {
		_ = c.Close(websocket.StatusInternalError, "Session failed")
	}
}

// sendRaw sends a frame, as given, to every open session.
func (p *peer) sendRaw(frame string) {
	p.mu.Lock()
	conns := make([]*memConn, 0, len(p.live))
	for c := range p.live {
		conns = append(conns, c)
	}
	p.mu.Unlock()
	for _, c := range conns {
		_ = c.Write(context.Background(), websocket.MessageText, []byte(frame))
	}
}

// callFunction has the latest session's Responses backend call a function in
// a delegation's step.
func (p *peer) callFunction(delegationID, callID, name string) {
	p.mu.Lock()
	sess := p.sessions[len(p.sessions)-1]
	d := sess.delegations[delegationID]
	if d == nil {
		d = &peerDelegation{mode: "RESPONSES", calls: map[string]*string{}}
		sess.delegations[delegationID] = d
	}
	d.calls[callID] = nil
	d.order = append(d.order, callID)
	sess.callOwners[callID] = delegationID
	p.mu.Unlock()
	p.send(sess, "delegation.tool_call", map[string]any{
		"delegation_id": delegationID, "call_id": callID, "name": name, "arguments": "{}",
	})
}

// endStep ends a delegation's step in the latest session; any other status
// than completed ends the delegation.
func (p *peer) endStep(delegationID, status string) {
	p.mu.Lock()
	sess := p.sessions[len(p.sessions)-1]
	if status != "completed" {
		delete(sess.delegations, delegationID)
	}
	p.mu.Unlock()
	p.send(sess, "delegation.response.done", map[string]any{
		"delegation_id": delegationID, "status": status, "usage": map[string]any{"total_tokens": 7},
	})
}

// -- connection --

func (p *peer) handle(ws *memConn) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	typ, first, err := ws.Read(ctx)
	cancel()
	if err != nil || typ != websocket.MessageText {
		_ = ws.Close(websocket.StatusPolicyViolation, "Handshake timeout")
		return
	}
	var handshake map[string]any
	_ = json.Unmarshal(first, &handshake)
	p.mu.Lock()
	p.handshakes = append(p.handshakes, handshake)
	p.handshakeTimes = append(p.handshakeTimes, time.Now())
	closeWith := p.opts.closeHandshakes
	p.mu.Unlock()
	if closeWith != 0 {
		_ = ws.Close(closeWith, "Handshake refused")
		return
	}
	if kind, message, param, code, refused := p.refusal(handshake); refused {
		p.refuse(ws, kind, message, param, code)
		return
	}

	sess := &peerSession{
		conn: ws, handshake: handshake, delegations: map[string]*peerDelegation{},
		callOwners: map[string]string{}, answeredCalls: map[string]bool{},
	}
	p.mu.Lock()
	p.sessions = append(p.sessions, sess)
	p.live[ws] = true
	history, _ := sess.session()["preseeded_history"].([]any)
	for _, e := range history {
		entry := mapOf(e)
		role, _ := entry["role"].(string)
		text, _ := entry["text"].(string)
		sess.items = append(sess.items, peerItem{id: peerID("item"), role: role, text: text})
	}
	sessionMax, createdDelay := p.opts.sessionMax, p.opts.sessionCreatedDelay
	p.mu.Unlock()
	stopTimer := make(chan struct{})
	defer close(stopTimer)
	if sessionMax > 0 {
		go func() {
			select {
			case <-time.After(sessionMax):
				_ = ws.Close(websocket.StatusPolicyViolation, "Max session duration reached")
			case <-stopTimer:
			}
		}()
	}
	defer func() {
		p.mu.Lock()
		delete(p.live, ws)
		r := sess.response
		p.mu.Unlock()
		if r != nil {
			r.cancel(context.Canceled)
			<-r.done
		}
	}()

	time.Sleep(createdDelay)
	p.send(sess, "session.created", map[string]any{"session": sess.session()})
	p.mu.Lock()
	crash := p.opts.crashNext > 0
	if crash {
		p.opts.crashNext--
	}
	p.mu.Unlock()
	if crash {
		p.sendError(sess, "server_error", "Session failed", "", "")
		_ = ws.Close(websocket.StatusInternalError, "Session failed")
		return
	}
	for {
		_, raw, err := ws.Read(context.Background())
		if err != nil {
			return
		}
		var envelope struct {
			EventID string         `json:"event_id"`
			Message map[string]any `json:"message"`
		}
		_ = json.Unmarshal(raw, &envelope)
		kind, _ := envelope.Message["type"].(string)
		if kind == "input_audio_buffer.append" {
			encoded, _ := envelope.Message["audio"].(string)
			audio, _ := base64.StdEncoding.DecodeString(encoded)
			p.mu.Lock()
			p.audioBytesReceived += len(audio)
			p.audioReceived = append(p.audioReceived, audio...)
			p.received = append(p.received, receivedEvent{typ: kind, message: map[string]any{"bytes": len(audio)}})
			p.mu.Unlock()
			p.onAudio(sess, audio)
			continue
		}
		p.mu.Lock()
		p.received = append(p.received, receivedEvent{typ: kind, message: envelope.Message})
		p.mu.Unlock()
		p.onEvent(sess, kind, envelope.Message, envelope.EventID)
	}
}

func (p *peer) refusal(
	handshake map[string]any,
) (kind, message, param string, code websocket.StatusCode, refused bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	token, _ := mapOf(handshake["authorization"])["access_token"].(string)
	expected := p.opts.expectedAPIKey
	if token == "" || strings.HasPrefix(token, "Bearer ") || (expected != "" && token != expected) {
		return "invalid_request_error", "Invalid API key", "authorization.access_token",
			websocket.StatusPolicyViolation, true
	}
	if p.opts.rejectSessions > 0 {
		p.opts.rejectSessions--
		return "server_error", "The session couldn't start", "", websocket.StatusInternalError, true
	}
	session := mapOf(handshake["session"])
	voice, hasVoice := mapOf(mapOf(session["audio"])["output"])["voice"].(string)
	if p.opts.voices != nil && hasVoice && !p.opts.voices[voice] {
		return "server_error", "The session couldn't start", "", websocket.StatusInternalError, true
	}
	history, _ := session["preseeded_history"].([]any)
	if instructions, _ := session["instructions"].(string); len(history) > 0 && instructions == "" {
		return "server_error", "The session couldn't start", "", websocket.StatusInternalError, true
	}
	return "", "", "", 0, false
}

func (p *peer) refuse(ws *memConn, kind, message, param string, code websocket.StatusCode) {
	e := map[string]any{"type": kind, "message": message}
	if param != "" {
		e["param"] = param
	}
	p.mu.Lock()
	p.errorsSent = append(p.errorsSent, e)
	p.mu.Unlock()
	envelope, _ := json.Marshal(map[string]any{
		"event_id": "", "type": "error", "message": map[string]any{"type": "error", "error": e},
	})
	_ = ws.Write(context.Background(), websocket.MessageText, envelope)
	_ = ws.Close(code, "Handshake refused")
}

func (p *peer) send(sess *peerSession, kind string, payload map[string]any) {
	message := map[string]any{"type": kind}
	maps.Copy(message, payload)
	envelope, _ := json.Marshal(map[string]any{
		"event_id": fmt.Sprintf("event_%d", p.eventIDs.Add(1)), "type": kind, "message": message,
	})
	_ = sess.conn.Write(context.Background(), websocket.MessageText, envelope)
}

func (p *peer) sendError(sess *peerSession, kind, message, eventID, param string) {
	e := map[string]any{"type": kind, "message": message}
	if eventID != "" {
		e["event_id"] = eventID
	}
	if param != "" {
		e["param"] = param
	}
	p.mu.Lock()
	p.errorsSent = append(p.errorsSent, e)
	p.mu.Unlock()
	p.send(sess, "error", map[string]any{"error": e})
}

// -- client events --

//nolint:gocognit,gocyclo,cyclop,funlen // one case per client event, as the server answers them
func (p *peer) onEvent(sess *peerSession, kind string, m map[string]any, eventID string) {
	switch kind {
	case "input_audio_buffer.commit":
		p.mu.Lock()
		vad, speechMs := sess.vadType(), sess.speechMs
		p.mu.Unlock()
		if vad != "manual_endpointing" {
			p.sendError(sess, "invalid_request_error", "commit needs manual_endpointing", eventID, "")
			return
		}
		if speechMs == 0 {
			// Like the live server, which fails the session over it.
			p.sendError(sess, "session_dead", "Received input_audio_buffer.commit with no open turn", "", "")
			p.sendError(sess, "server_error", "The session failed", "", "")
			_ = sess.conn.Close(websocket.StatusInternalError, "Session failed")
			return
		}
		p.mu.Lock()
		sess.transcribing = true
		itemID := sess.speechItemID
		if itemID == "" {
			itemID = peerID("item")
		}
		delay := p.opts.transcriptionDelay
		p.mu.Unlock()
		go func() {
			time.Sleep(delay)
			p.mu.Lock()
			sess.transcribing = false
			p.mu.Unlock()
			p.commit(sess, itemID)
		}()
	case "conversation.item.create":
		item := mapOf(m["item"])
		role, _ := item["role"].(string)
		typ, _ := item["type"].(string)
		if !clientItemType(role, typ) {
			p.sendError(sess, "invalid_request_error", "unsupported item", eventID, "")
			return
		}
		content, _ := item["content"].([]any)
		var parts []string
		for _, c := range content {
			text, _ := mapOf(c)["text"].(string)
			parts = append(parts, text)
		}
		text := strings.Join(parts, "")
		if tokens := (len([]rune(text)) + 3) / 4; tokens > peerMaxItemTokens {
			p.sendError(sess, "invalid_request_error", fmt.Sprintf("Invalid 'item.content[0].text': string too long. "+
				"Expected a string with maximum length %d tokens, but got a string with length %d tokens instead.",
				peerMaxItemTokens, tokens), eventID, "item.content")
			return
		}
		p.mu.Lock()
		client := mapOf(sess.delegation())["type"] == "CLIENT"
		p.mu.Unlock()
		if role == "delegation_output" {
			if !client {
				p.sendError(sess, "invalid_request_error", "A delegation_output item needs CLIENT delegation",
					eventID, "item.role")
				return
			}
			if text == "" {
				p.sendError(sess, "invalid_request_error", "A delegation_output takes one input_text content part",
					eventID, "item.content")
				return
			}
			id, _ := item["delegation_id"].(string)
			p.mu.Lock()
			d := sess.delegations[id]
			p.mu.Unlock()
			if d == nil || d.mode != "CLIENT" {
				p.sendError(sess, "invalid_request_error", "no such delegation", eventID, "")
				return
			}
			p.mu.Lock()
			sess.resultSince = true
			p.mu.Unlock()
		}
		id := peerID("item")
		p.mu.Lock()
		sess.items = append(sess.items, peerItem{id: id, role: role, typ: typ, text: strings.Join(parts, " ")})
		p.mu.Unlock()
		public := maps.Clone(item)
		public["id"] = id
		p.send(sess, "conversation.item.added", map[string]any{"item": public})
		p.send(sess, "conversation.item.done", map[string]any{"item": public})
	case "response.create":
		p.mu.Lock()
		if sess.transcribing {
			p.mu.Unlock()
			return // ignored while a committed turn is transcribed
		}
		if sess.generating() {
			if sess.resultSince {
				// Taken even mid-reply, right after a delegation's result.
				sess.responseQueued = true
				sess.queuedText = p.replyText(sess)
				p.mu.Unlock()
				return
			}
			p.mu.Unlock()
			p.sendError(sess, "invalid_request_error", "A reply is being generated", eventID, "")
			return
		}
		if p.opts.rejectNextCreates > 0 {
			p.opts.rejectNextCreates--
			p.mu.Unlock()
			p.sendError(sess, "invalid_request_error", "Refused by the test", eventID, "")
			return
		}
		if !p.opts.acceptEmptyTurns && len(sess.items) > 0 && sess.items[len(sess.items)-1].role == "assistant" {
			p.mu.Unlock()
			p.sendError(sess, "invalid_request_error", "An assistant turn needs a user turn or non-thinking "+
				"context since the previous assistant turn", eventID, "")
			return
		}
		text := p.replyText(sess)
		p.mu.Unlock()
		p.startResponse(sess, text, nil)
	case "response.cancel":
		p.mu.Lock()
		generating := sess.generating()
		p.mu.Unlock()
		if !generating {
			p.sendError(sess, "server_error", "No active response to cancel", "", "")
			return
		}
		p.cancelResponse(sess, context.Canceled)
	case "delegation.item.create":
		item := mapOf(m["item"])
		callID, _ := item["call_id"].(string)
		p.mu.Lock()
		owner, known := sess.callOwners[callID]
		answered := sess.answeredCalls[callID]
		p.mu.Unlock()
		if !known || answered {
			p.sendError(sess, "invalid_request_error", "No function call "+callID, eventID, "")
			return
		}
		value, _ := mapOf(item["output"])["value"].(string)
		p.mu.Lock()
		sess.answeredCalls[callID] = true
		sess.newOutputs = append(sess.newOutputs, callID)
		if d := sess.delegations[owner]; d != nil {
			d.calls[callID] = &value
		}
		p.mu.Unlock()
		p.send(sess, "delegation.item.created", map[string]any{"item": item})
	case "delegation.response.create":
		p.delegationStep(sess, eventID)
	default:
		p.sendError(sess, "invalid_request_error", "unsupported event "+kind, eventID, "")
	}
}

// clientItemType reports whether a client may add an item of the role and
// type. Like the launch server, the peer takes no user or assistant text
// items: it refuses them, so a test shows the service never sends one.
func clientItemType(role, typ string) bool {
	return (role == "developer" && typ == "instruction") || (role == "delegation_output" && typ == "commentary")
}

// -- input audio --

func (p *peer) onAudio(sess *peerSession, data []byte) {
	sess.pending = append(sess.pending, data...)
	for len(sess.pending) >= peerChunkBytes {
		chunk := sess.pending[:peerChunkBytes]
		sess.pending = sess.pending[peerChunkBytes:]
		p.onChunk(sess, chunk)
	}
}

func (p *peer) onChunk(sess *peerSession, chunk []byte) {
	var sum float64
	n := len(chunk) / 2
	for i := range n {
		v := float64(int16(binary.LittleEndian.Uint16(chunk[2*i:])))
		sum += v * v
	}
	loud := math.Sqrt(sum/float64(n)) >= peerSpeechRMS
	p.mu.Lock()
	sess.audioMs += peerChunkMs
	sess.bufferMs += peerChunkMs
	started := loud && !sess.speaking
	if started {
		sess.speaking = true
		sess.speechMs = 0
		sess.speechItemID = peerID("item")
	}
	itemID, audioMs := sess.speechItemID, sess.audioMs
	p.mu.Unlock()
	if started {
		p.send(sess, "input_audio_buffer.speech_started", map[string]any{
			"audio_start_ms": audioMs - peerChunkMs, "item_id": itemID,
		})
		p.cancelResponse(sess, errTurnDetected)
	}
	p.mu.Lock()
	stopped := false
	if loud {
		sess.silenceMs = 0
		sess.speechMs += peerChunkMs
	} else if sess.speaking {
		sess.silenceMs += peerChunkMs
		if sess.silenceMs >= peerSilenceMsToEndTurn {
			sess.speaking = false
			stopped = true
		}
	}
	itemID, audioMs, native := sess.speechItemID, sess.audioMs, sess.vadType() == "native_vad"
	p.mu.Unlock()
	if stopped {
		p.send(sess, "input_audio_buffer.speech_stopped", map[string]any{"audio_end_ms": audioMs, "item_id": itemID})
		if native {
			if itemID == "" {
				itemID = peerID("item")
			}
			p.commit(sess, itemID)
		}
	}
}

func (p *peer) commit(sess *peerSession, itemID string) {
	p.mu.Lock()
	speechMs := sess.speechMs
	if speechMs == 0 {
		speechMs = sess.bufferMs
	}
	sess.bufferMs = 0
	sess.speechItemID = ""
	sess.speechMs = 0
	sess.userTurns++
	turn := sess.userTurns
	transcript := fmt.Sprintf("user turn %d (%d ms of speech)", turn, speechMs)
	fail, finalDelay := p.opts.failTranscription, p.opts.finalTranscriptDelay
	p.mu.Unlock()
	p.send(sess, "input_audio_buffer.committed", map[string]any{"item_id": itemID})
	p.mu.Lock()
	sess.items = append(sess.items, peerItem{id: itemID, role: "user", typ: "message", text: transcript})
	p.mu.Unlock()
	p.send(sess, "conversation.item.added", map[string]any{"item": map[string]any{
		"id": itemID, "type": "message", "role": "user", "content": []any{map[string]any{"type": "input_audio"}},
	}})
	words := strings.Fields(transcript)
	head := strings.Join(words[:3], " ") + " "
	for _, delta := range []string{head, transcript[len(head):]} {
		p.send(sess, "conversation.item.input_audio_transcription.delta", map[string]any{"item_id": itemID, "delta": delta})
	}
	completed := map[string]any{"item_id": itemID, "transcript": " " + transcript + " "}
	switch {
	case fail:
		p.send(sess, "conversation.item.input_audio_transcription.failed", map[string]any{
			"item_id": itemID, "content_index": 0,
			"error": map[string]any{"type": "server_error", "message": "Transcription failed"},
		})
	case finalDelay > 0:
		go func() {
			time.Sleep(finalDelay)
			p.send(sess, "conversation.item.input_audio_transcription.completed", completed)
		}()
	default:
		// Final transcripts come padded with spaces.
		p.send(sess, "conversation.item.input_audio_transcription.completed", completed)
	}
	p.mu.Lock()
	createResponse, given := sess.turnDetection()["create_response"].(bool)
	if given && !createResponse {
		p.mu.Unlock()
		return
	}
	delegation := sess.delegation()
	mode, _ := delegation["type"].(string)
	tools, _ := mapOf(delegation["responses"])["tools"].([]any)
	delegates := p.opts.delegationTurns[turn] && (mode == "CLIENT" || (mode == "RESPONSES" && len(tools) > 0))
	p.mu.Unlock()
	if delegates {
		p.startResponse(sess, peerBridge, &peerDelegate{mode: mode, tools: tools})
		return
	}
	p.startResponse(sess, "You said: "+transcript+".", nil)
}

// -- delegation --

type peerDelegate struct {
	mode  string
	tools []any
}

func (p *peer) startDelegation(ctx context.Context, sess *peerSession, delegate *peerDelegate) bool {
	id := peerID("dlg")
	p.mu.Lock()
	if delegate.mode == "CLIENT" {
		sess.delegations[id] = &peerDelegation{mode: "CLIENT"}
		p.mu.Unlock()
		p.send(sess, "conversation.delegation.created", map[string]any{"delegation_id": id})
		return true
	}
	p.mu.Unlock()
	// Information only: the backend takes the request.
	p.send(sess, "conversation.delegation.created", map[string]any{"delegation_id": id})
	p.mu.Lock()
	d := &peerDelegation{mode: "RESPONSES", calls: map[string]*string{}}
	sess.delegations[id] = d
	calls, spacing, toolArgs := p.opts.callsPerStep, p.opts.callSpacing, p.opts.toolArgs
	p.mu.Unlock()
	for i := range calls {
		tool := mapOf(delegate.tools[i%len(delegate.tools)])
		args := toolArgs
		if args == nil {
			args = map[string]any{}
			for k := range mapOf(mapOf(tool["parameters"])["properties"]) {
				args[k] = "test"
			}
		}
		callID := peerID("call")
		p.mu.Lock()
		d.calls[callID] = nil
		d.order = append(d.order, callID)
		sess.callOwners[callID] = id
		p.mu.Unlock()
		if i > 0 && !sleepCtx(ctx, spacing) {
			return false
		}
		encoded, _ := json.Marshal(args)
		p.send(sess, "delegation.tool_call", map[string]any{
			"delegation_id": id, "call_id": callID, "name": tool["name"], "arguments": string(encoded),
		})
	}
	if !sleepCtx(ctx, spacing) {
		return false
	}
	// The step called functions rather than answering.
	p.send(sess, "delegation.response.done", map[string]any{
		"delegation_id": id, "status": "completed", "usage": map[string]any{"total_tokens": 7},
	})
	return true
}

// delegationStep steps each delegation with an output since the last step, as
// the server does.
func (p *peer) delegationStep(sess *peerSession, eventID string) {
	p.mu.Lock()
	callIDs := sess.newOutputs
	sess.newOutputs = nil
	var owners []string
	seen := map[string]bool{}
	for _, c := range callIDs {
		if o := sess.callOwners[c]; !seen[o] {
			seen[o] = true
			owners = append(owners, o)
		}
	}
	p.mu.Unlock()
	if len(owners) == 0 {
		p.sendError(sess, "invalid_request_error", "No tool outputs since the last step, and no open delegation",
			eventID, "")
		return
	}
	for _, id := range owners {
		p.mu.Lock()
		d := sess.delegations[id]
		delete(sess.delegations, id)
		p.mu.Unlock()
		if d == nil {
			p.send(sess, "delegation.response.done", map[string]any{
				"delegation_id": id, "status": "failed",
				"error": map[string]any{"type": "server_error", "message": "No open delegation " + id},
			})
			continue
		}
		var outputs []string
		p.mu.Lock()
		for _, c := range d.order {
			out := d.calls[c]
			if out == nil {
				p.placeholderOutputs++
			}
			if out != nil && *out != "" {
				outputs = append(outputs, *out)
			} else {
				outputs = append(outputs, peerPendingOutput)
			}
		}
		p.mu.Unlock()
		text := "The tool returned " + strings.Join(outputs, "; ") + "."
		p.send(sess, "delegation.response.done", map[string]any{
			"delegation_id": id, "status": "completed", "output_text": text,
			"usage": map[string]any{"total_tokens": 12},
		})
		p.mu.Lock()
		if sess.generating() {
			sess.responseQueued = true
			sess.queuedText = text
			p.mu.Unlock()
			continue
		}
		p.mu.Unlock()
		p.startResponse(sess, text, nil)
	}
}

// replyText is what the next reply says. Called with the peer's lock held.
func (p *peer) replyText(sess *peerSession) string {
	if len(sess.items) == 0 {
		return "Hello from the peer."
	}
	last := sess.items[len(sess.items)-1]
	switch {
	case last.role == "delegation_output":
		return "The tool returned " + last.text + "."
	case last.role == "developer":
		return "Following instructions: " + last.text
	case last.role == "user" && last.text != "":
		return "You said: " + last.text + "."
	default:
		return "Hello from the peer."
	}
}

// -- replies --

func (p *peer) startResponse(sess *peerSession, text string, delegate *peerDelegate) {
	ctx, cancel := context.WithCancelCause(context.Background())
	r := &peerResponse{cancel: cancel, done: make(chan struct{})}
	p.mu.Lock()
	sess.resultSince = false
	sess.replyFinished = false
	sess.responseCreated = false
	sess.response = r
	p.mu.Unlock()
	go p.runResponse(ctx, sess, r, text, delegate)
}

func (p *peer) cancelResponse(sess *peerSession, reason error) {
	p.mu.Lock()
	r := sess.response
	generating := sess.generating()
	if generating {
		sess.responseQueued = false
	}
	p.mu.Unlock()
	if r != nil && generating {
		r.cancel(reason)
		<-r.done
	}
}

func audioDelta(i int) string {
	n := peerRate * peerChunkMs / 1000
	out := make([]byte, 2*n)
	for k := range n {
		v := int16(8000 * math.Sin(2*math.Pi*440*float64(i*n+k)/peerRate))
		binary.LittleEndian.PutUint16(out[2*k:], uint16(v))
	}
	return base64.StdEncoding.EncodeToString(out)
}

// sleepCtx sleeps for d, reporting false when ctx ended first.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	if ctx.Err() != nil {
		return false
	}
	if d <= 0 {
		return true
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

//nolint:funlen // the reply's whole life, as the server runs it
func (p *peer) runResponse(
	ctx context.Context, sess *peerSession, r *peerResponse, text string, delegate *peerDelegate,
) {
	rid := peerID("resp")
	itemID := peerID("item")
	where := func(extra map[string]any) map[string]any {
		extra["response_id"] = rid
		extra["item_id"] = itemID
		return extra
	}
	p.mu.Lock()
	opts := p.opts
	p.mu.Unlock()
	canceled := func() {
		reason := "client_cancelled" //nolint:misspell // the server's spelling
		if errors.Is(context.Cause(ctx), errTurnDetected) {
			reason = "turn_detected"
		}
		for i := range opts.audioAfterCancel {
			p.send(sess, "response.output_audio.delta", where(map[string]any{"delta": audioDelta(i)}))
			p.send(sess, "response.output_audio_transcript.delta", where(map[string]any{"delta": " late"}))
		}
		p.send(sess, "response.done", map[string]any{"response": map[string]any{
			"id": rid, "status": protocol.DelegationStatusCancelled,
			"status_details": map[string]any{"type": protocol.DelegationStatusCancelled, "reason": reason},
		}})
		close(r.done)
	}
	if !sleepCtx(ctx, opts.createdDelay) {
		canceled()
		return
	}
	p.send(sess, "response.created", map[string]any{"response": map[string]any{"id": rid, "status": "in_progress"}})
	p.mu.Lock()
	sess.responseCreated = true
	p.mu.Unlock()
	p.send(sess, "conversation.item.added", map[string]any{"item": map[string]any{
		"id": itemID, "type": "message", "role": "assistant", "content": []any{},
	}})
	if !sleepCtx(ctx, opts.responseDelay) {
		canceled()
		return
	}
	words := strings.Split(text, " ")
	sent := 0
	for i := range opts.replyChunks {
		p.send(sess, "response.output_audio.delta", where(map[string]any{"delta": audioDelta(i)}))
		target := int(math.Ceil(float64(len(words)*(i+1)) / float64(opts.replyChunks)))
		if target > sent {
			delta := strings.Join(words[sent:target], " ")
			if sent > 0 {
				delta = " " + delta
			}
			p.send(sess, "response.output_audio_transcript.delta", where(map[string]any{"delta": delta}))
			sent = target
		}
		if i == 0 && delegate != nil && !p.startDelegation(ctx, sess, delegate) {
			canceled()
			return
		}
		if !sleepCtx(ctx, opts.chunkDelay) {
			canceled()
			return
		}
	}
	p.mu.Lock()
	sess.items = append(sess.items, peerItem{id: itemID, role: "assistant", typ: "message", text: text})
	sess.replyFinished = true
	p.mu.Unlock()
	time.Sleep(opts.doneDelay)
	p.send(sess, "response.done", map[string]any{"response": map[string]any{
		"id": rid, "status": "completed", "usage": map[string]any{"total_tokens": 60, "output_tokens": 40},
	}})
	close(r.done)
	p.mu.Lock()
	queued := sess.responseQueued && !sess.conn.Closed()
	sess.responseQueued = false
	next := sess.queuedText
	sess.queuedText = ""
	if queued && next == "" {
		next = p.replyText(sess)
	}
	p.mu.Unlock()
	if queued {
		p.startResponse(sess, next, nil)
	}
}
