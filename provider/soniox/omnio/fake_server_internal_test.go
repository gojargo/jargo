package omnio

// Tests for the service against a fake Omnio server. The server runs in the
// test's bubble, on channels, so the test's clock is the bubble's and every
// wait is free.

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"log/slog"
	"math"
	"net"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline/pipelinetest"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
)

// readyMessage is the server's answer to create.
func readyMessage() map[string]any {
	return map[string]any{"type": "interaction_ready", "interaction_id": "int_1", "output_sample_rate": 24000}
}

// wsMessage is one message on the fake socket.
type wsMessage struct {
	typ  websocket.MessageType
	data []byte
}

// fakeConn is the two ends of one fake socket. The service holds it as its
// connection; the server handler reads and writes the other end.
type fakeConn struct {
	toServer chan wsMessage
	toClient chan wsMessage

	clientClosed    chan struct{}
	clientCloseOnce sync.Once
	serverClosed    chan struct{}
	serverCloseOnce sync.Once
	closeErr        error
}

func newFakeConn() *fakeConn {
	return &fakeConn{
		toServer:     make(chan wsMessage, 4096),
		toClient:     make(chan wsMessage, 4096),
		clientClosed: make(chan struct{}),
		serverClosed: make(chan struct{}),
	}
}

func isClosed(ch chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// Read implements wsConn. Messages the server sent before it closed are read
// first.
func (c *fakeConn) Read(ctx context.Context) (websocket.MessageType, []byte, error) {
	var (
		m   wsMessage
		err error
	)
	tasks.Await(func() {
		select {
		case m = <-c.toClient:
			return
		default:
		}
		select {
		case m = <-c.toClient:
		case <-c.serverClosed:
			select {
			case m = <-c.toClient:
			default:
				err = c.closeErr
			}
		case <-c.clientClosed:
			err = net.ErrClosed
		case <-ctx.Done():
			err = ctx.Err()
		}
	})
	return m.typ, m.data, err
}

// Write implements wsConn.
func (c *fakeConn) Write(_ context.Context, typ websocket.MessageType, p []byte) error {
	if isClosed(c.serverClosed) {
		return c.closeErr
	}
	if isClosed(c.clientClosed) {
		return net.ErrClosed
	}
	c.toServer <- wsMessage{typ, slices.Clone(p)}
	return nil
}

// Close implements wsConn.
func (c *fakeConn) Close(websocket.StatusCode, string) error {
	c.clientCloseOnce.Do(func() { close(c.clientClosed) })
	return nil
}

// Closed implements wsConn.
func (c *fakeConn) Closed() bool { return isClosed(c.clientClosed) || isClosed(c.serverClosed) }

// recv is the server reading the next message; false once the client closed
// and every message it sent before is read.
func (c *fakeConn) recv() (wsMessage, bool) {
	select {
	case m := <-c.toServer:
		return m, true
	default:
	}
	select {
	case m := <-c.toServer:
		return m, true
	case <-c.clientClosed:
		select {
		case m := <-c.toServer:
			return m, true
		default:
			return wsMessage{}, false
		}
	}
}

// send is the server sending a message; false once the client closed.
func (c *fakeConn) send(msg map[string]any) bool {
	if isClosed(c.clientClosed) {
		return false
	}
	data, err := json.Marshal(msg)
	if err != nil {
		panic(err) //nolint:forbidigo // a test double's guard: the tests send plain maps
	}
	c.toClient <- wsMessage{websocket.MessageText, data}
	return true
}

// closeWith is the server closing the socket with code.
func (c *fakeConn) closeWith(code websocket.StatusCode) {
	c.closeErr = websocket.CloseError{Code: code}
	c.serverCloseOnce.Do(func() { close(c.serverClosed) })
}

// serverOpts shape the fake server.
//
// create is answered with ready (after readyDelay), then afterCreate, where a
// time.Duration is a pause. stop is answered with beforeEnded, then
// interaction_ended (unless noAnswerStop). Like the real server, it never
// closes the socket itself, so the client has to. With echoUserText, user_text
// is answered as Omnio does: heard, then its typed user_input. A handler
// replaces all of that.
type serverOpts struct {
	afterCreate  []any
	readyDelay   time.Duration
	ready        map[string]any
	noAnswerStop bool
	beforeEnded  []map[string]any
	echoUserText bool
	handler      func(c *fakeConn)
}

// fakeServer is a fake Omnio server and what it captured.
type fakeServer struct {
	opts serverOpts

	mu          sync.Mutex
	messages    []map[string]any
	receivedAt  []time.Time
	audio       [][]byte
	connections int
	auth        string
	closedAt    time.Time
}

func newServer(opts serverOpts) *fakeServer {
	if opts.ready == nil {
		opts.ready = readyMessage()
	}
	return &fakeServer{opts: opts}
}

// dial is the service's dialer, connecting to this server after delay.
func (s *fakeServer) dial(delay time.Duration) dialer {
	return func(ctx context.Context, _ string, header http.Header) (wsConn, error) {
		if delay > 0 {
			if err := tasks.Sleep(ctx, delay); err != nil {
				return nil, err
			}
		}
		s.mu.Lock()
		s.connections++
		s.auth = header.Get("Authorization")
		s.mu.Unlock()
		c := newFakeConn()
		handler := s.handle
		if s.opts.handler != nil {
			handler = s.opts.handler
		}
		go handler(c)
		return c, nil
	}
}

func (s *fakeServer) handle(c *fakeConn) {
	defer func() {
		s.mu.Lock()
		s.closedAt = time.Now()
		s.mu.Unlock()
	}()
	for {
		m, ok := c.recv()
		if !ok {
			return
		}
		s.mu.Lock()
		if m.typ == websocket.MessageBinary {
			s.audio = append(s.audio, m.data)
			s.mu.Unlock()
			continue
		}
		var msg map[string]any
		if err := json.Unmarshal(m.data, &msg); err != nil {
			panic(err) //nolint:forbidigo // a test double's guard: the service sends JSON
		}
		s.messages = append(s.messages, msg)
		s.receivedAt = append(s.receivedAt, time.Now())
		s.mu.Unlock()
		var replies []any
		switch msg["type"] {
		case "create":
			time.Sleep(s.opts.readyDelay)
			replies = append([]any{s.opts.ready}, s.opts.afterCreate...)
		case "user_text":
			if s.opts.echoUserText {
				text, _ := msg["text"].(string)
				replies = []any{hearing(text, ""), input(text, true)}
			}
		case "stop":
			if !s.opts.noAnswerStop {
				for _, r := range s.opts.beforeEnded {
					replies = append(replies, r)
				}
				replies = append(replies, map[string]any{"type": "interaction_ended", "reason": "client_stop"})
			}
		}
		for _, r := range replies {
			switch r := r.(type) {
			case time.Duration:
				time.Sleep(r)
			case map[string]any:
				if !c.send(r) {
					return
				}
			}
		}
	}
}

func (s *fakeServer) sentTypes() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	types := make([]string, 0, len(s.messages))
	for _, m := range s.messages {
		types = append(types, field[string](m, "type"))
	}
	return types
}

func (s *fakeServer) sent() []map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.messages)
}

func (s *fakeServer) ofType(typ string) []map[string]any {
	var out []map[string]any
	for _, m := range s.sent() {
		if m["type"] == typ {
			out = append(out, m)
		}
	}
	return out
}

func (s *fakeServer) userTexts() []string {
	var texts []string
	for _, m := range s.ofType("user_text") {
		texts = append(texts, field[string](m, "text"))
	}
	return texts
}

type position struct {
	index  int
	played float64
	done   bool
}

func (s *fakeServer) positions() []position {
	var out []position
	for _, m := range s.ofType("position") {
		out = append(out, position{
			int(field[float64](m, "output_index")), field[float64](m, "played_s"), field[bool](m, "done"),
		})
	}
	return out
}

func (s *fakeServer) positionTimes() []time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []time.Time
	for i, m := range s.messages {
		if m["type"] == "position" {
			out = append(out, s.receivedAt[i])
		}
	}
	return out
}

// newService builds a service connecting to server.
func newService(t *testing.T, server *fakeServer, cfg Config) *Service {
	t.Helper()
	cfg.APIKey = "test-key"
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	s.dial = server.dial(0)
	return s
}

// run runs p as pipelinetest does, and lets the server see what the service
// did last.
func run(t *testing.T, p processor.Processor, opts pipelinetest.Options) (down, up []frames.Frame) {
	t.Helper()
	down, up = pipelinetest.RunTest(t, p, opts)
	synctest.Wait()
	return down, up
}

func send(fs ...frames.Frame) pipelinetest.Options { return pipelinetest.Options{FramesToSend: fs} }

func sleep(secs float64) frames.Frame {
	return pipelinetest.NewSleepFrame(time.Duration(secs * float64(time.Second)))
}

func pause(secs float64) time.Duration { return time.Duration(secs * float64(time.Second)) }

func systemMessage() frames.Message {
	return frames.Message{Role: frames.RoleSystem, Text: "Be brief."}
}

func contextOf(messages ...frames.Message) *frames.LLMContext {
	convo := frames.NewLLMContext("")
	convo.AddMessages(messages)
	return convo
}

// newContext is a context holding the system message, then messages.
func newContext(messages ...frames.Message) *frames.LLMContext {
	return contextOf(append([]frames.Message{systemMessage()}, messages...)...)
}

func contextFrame(convo *frames.LLMContext) frames.Frame { return frames.NewLLMContextFrame(convo) }

func inputAudio(audio []byte) frames.Frame { return frames.NewInputAudioRawFrame(audio, 16000, 1) }

func errorsOf(fs []frames.Frame) []*frames.ErrorFrame {
	var out []*frames.ErrorFrame
	for _, f := range fs {
		if e, ok := f.(*frames.ErrorFrame); ok {
			out = append(out, e)
		}
	}
	return out
}

func oneError(t *testing.T, fs []frames.Frame) *frames.ErrorFrame {
	t.Helper()
	errs := errorsOf(fs)
	if len(errs) != 1 {
		t.Fatalf("errors = %v, want one", errs)
	}
	return errs[0]
}

func typeName(f frames.Frame) string { return reflect.TypeOf(f).Elem().Name() }

func names(fs []frames.Frame) []string {
	out := make([]string, 0, len(fs))
	for _, f := range fs {
		out = append(out, typeName(f))
	}
	return out
}

func ofTypes(fs []frames.Frame, types ...string) []frames.Frame {
	var out []frames.Frame
	for _, f := range fs {
		if slices.Contains(types, typeName(f)) {
			out = append(out, f)
		}
	}
	return out
}

func hasType(fs []frames.Frame, typ string) bool { return len(ofTypes(fs, typ)) > 0 }

// field is a message's field, or the zero value when it is missing or of
// another type.
func field[T any](m map[string]any, name string) T {
	v, _ := m[name].(T)
	return v
}

// as is v as a T, failing the test when it is another type.
func as[T any](t *testing.T, v any) T {
	t.Helper()
	got, ok := v.(T)
	if !ok {
		var want T
		t.Fatalf("got %T, want %T", v, want)
	}
	return got
}

func contains(s, part string) bool { return strings.Contains(s, part) }

//nolint:gochecknoglobals // a fixed list
var outputTypes = []string{
	"LLMFullResponseStartFrame", "TTSStartedFrame", "LLMTextFrame", "TTSTextFrame",
	"TTSAudioRawFrame", "TTSStoppedFrame", "LLMFullResponseEndFrame",
}

// oneOutput is the frames of one output, in order.
//
//nolint:gochecknoglobals // a fixed list
var oneOutput = []string{
	"LLMFullResponseStartFrame", "TTSStartedFrame", "LLMTextFrame", "TTSAudioRawFrame",
	"TTSTextFrame", "TTSStoppedFrame", "LLMFullResponseEndFrame",
}

func outputFrames(fs []frames.Frame) []frames.Frame { return ofTypes(fs, outputTypes...) }

// shownText is the text pushed for display, as it arrives.
func shownText(fs []frames.Frame) []string {
	var out []string
	for _, f := range fs {
		if t, ok := f.(*frames.LLMTextFrame); ok {
			out = append(out, t.Text)
		}
	}
	return out
}

func concat[T any](parts ...[]T) []T {
	var out []T
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

func wantStrings(t *testing.T, what string, got []string, want ...string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Fatalf("%s = %q, want %q", what, got, want)
	}
}

func wantPositions(t *testing.T, got []position, want ...position) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Fatalf("positions = %v, want %v", got, want)
	}
}

// wantJSON compares values as JSON, so maps and structs compare by content.
func wantJSON(t *testing.T, got, want any) {
	t.Helper()
	normal := func(v any) any {
		data, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		var out any
		if err := json.Unmarshal(data, &out); err != nil {
			t.Fatal(err)
		}
		return out
	}
	if g, w := normal(got), normal(want); !reflect.DeepEqual(g, w) {
		gotJSON, _ := json.Marshal(g)
		wantJSON, _ := json.Marshal(w)
		t.Fatalf("got  %s\nwant %s", gotJSON, wantJSON)
	}
}

// syncBuffer is a log sink the tasks of a pipeline can write together.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// captureWarnings collects what is logged at warning level and above. A test
// that calls it does not run in parallel.
func captureWarnings(t *testing.T) *syncBuffer {
	t.Helper()
	buf := &syncBuffer{}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return buf
}

func wantWarning(t *testing.T, warnings *syncBuffer, parts ...string) {
	t.Helper()
	for line := range strings.SplitSeq(warnings.String(), "\n") {
		all := true
		for _, p := range parts {
			all = all && strings.Contains(line, p)
		}
		if all {
			return
		}
	}
	t.Fatalf("no warning with %q in:\n%s", parts, warnings.String())
}

// shortenClockStart starts an output's clock at once when the transport does
// not. A test that calls it does not run in parallel.
func shortenClockStart(t *testing.T) {
	t.Helper()
	prev := ClockStartTimeoutSecs
	ClockStartTimeoutSecs = 0
	t.Cleanup(func() { ClockStartTimeoutSecs = prev })
}

//
// server messages
//

func start(i int) map[string]any {
	return map[string]any{"type": "agent_output_start", "output_index": i}
}

func textChunk(i int, s string) map[string]any {
	return map[string]any{"type": "agent_output_text", "output_index": i, "text": s}
}

// audio is an audio chunk, with timestamps for the characters of spoken.
func audio(i int, secs float64, spoken string) map[string]any {
	pcm := make([]byte, int(math.Round(secs*24000))*2)
	msg := map[string]any{
		"type": "agent_output_audio", "output_index": i, "audio": base64.StdEncoding.EncodeToString(pcm),
	}
	if spoken != "" {
		characters := strings.Split(spoken, "")
		times := make([]float64, 0, len(characters)+1)
		for n := range len(characters) + 1 {
			times = append(times, secs*float64(n)/float64(len(characters)))
		}
		msg["timestamps"] = map[string]any{
			"characters":                    characters,
			"character_start_times_seconds": times[:len(times)-1],
			"character_end_times_seconds":   times[1:],
		}
	}
	return msg
}

func textEnd(i int, s string) map[string]any {
	return map[string]any{"type": "agent_output_text_end", "output_index": i, "text": s}
}

func end(i int) map[string]any { return map[string]any{"type": "agent_output_end", "output_index": i} }

func cancelOutput(i int, cause string) map[string]any {
	return map[string]any{"type": "agent_output_cancel", "output_index": i, "cause": cause}
}

func heard(i int, s string) map[string]any {
	return map[string]any{"type": "agent_output_heard", "output_index": i, "text": s}
}

// output is a whole output as the server sends it: text chunk, timed audio,
// complete text, end.
func output(i int, s string, secs float64) []any {
	return []any{start(i), textChunk(i, s), audio(i, secs, s), textEnd(i, s), end(i)}
}

func hearing(final, nonfinal string) map[string]any {
	return map[string]any{"type": "user_hearing", "final": final, "nonfinal": nonfinal}
}

func input(s string, typed bool) map[string]any {
	return map[string]any{"type": "user_input", "text": s, "typed": typed}
}

func toolCall(callID, arguments string) map[string]any {
	return map[string]any{"type": "tool_call", "call_id": callID, "name": "get_weather", "arguments": arguments}
}

func items(parts ...any) []any {
	var out []any
	for _, p := range parts {
		if list, ok := p.([]any); ok {
			out = append(out, list...)
		} else {
			out = append(out, p)
		}
	}
	return out
}

func playbackFrame(i int, played float64, done bool) frames.Frame {
	return NewSonioxOmnioPlaybackFrame(i, played, done)
}

func appendFrame(content string, role frames.Role, runLLM bool) frames.Frame {
	f := frames.NewLLMMessagesAppendFrame([]frames.Message{{Role: role, Text: content}})
	f.RunLLM = runLLM
	return f
}

func contextTexts(convo *frames.LLMContext) []string {
	var out []string
	for _, m := range convo.Messages() {
		out = append(out, string(m.Role)+": "+m.StandardText())
	}
	return out
}
