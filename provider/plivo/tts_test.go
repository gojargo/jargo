package plivo

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/tts"
	"github.com/gojargo/jargo/service/wsservice"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/workers"
)

//nolint:gochecknoglobals // fixed test data
var (
	testAudio = bytes.Repeat([]byte{0x01, 0x00}, 480)
	// plivoLanguages are the language codes the API takes.
	plivoLanguages = strings.Fields("bn en-AU en-GB en-IN en-US gu hi kn mr ta te")
	// plivoFields are the fields the API accepts in the text that opens a
	// context.
	plivoFields = strings.Fields("type context_id text finish timestamps model_id voice_id language pace volume " +
		"pronunciation_dictionary_id seed continuation text_normalization use_normalized_timestamps output_format")
)

const (
	// maxText is the API's limit for the text of one context.
	maxText      = 20000
	unknownVoice = "unknown-voice"
)

// errFakeClosed is a send on a connection the fake has dropped.
//
//nolint:gochecknoglobals // sentinel error
var errFakeClosed = errors.New("fake plivo: connection closed")

// dropped marks the end of a connection in the fake's queue of answers.
type dropped struct{}

// fakePlivo is a fake Realtime API: audio and done for a finish or a cancel, an
// error for a refusal. As the API, it drops with a warning the text that takes
// a context past 20,000 characters.
//
// A send waits until the service has handled every answer it queued, so a
// test sees the service's state as it stands after each message.
type fakePlivo struct {
	t *testing.T

	mu       sync.Mutex
	closed   bool
	closes   int
	sent     []map[string]any
	spoken   []string
	connects []http.Header
	apiID    string
	// queue holds the answers not yet read, and outstanding the answers not
	// yet handled: one read is handled once the next read is asked for.
	queue       []any
	outstanding int
	handed      bool
	ready       chan struct{}

	// beforeDone are events sent between a context's audio and its done.
	beforeDone []map[string]any
	// answerAfter holds, for a context's whole text, a channel its answer
	// waits for.
	answerAfter map[string]<-chan struct{}
	// beforeSend and afterSend are called with each message, before the fake
	// takes it and once the service has read its answers. beforeSend failing
	// fails the send.
	beforeSend func(msg map[string]any) error
	afterSend  func(msg map[string]any)
	// dropAt drops the connection at the first message it returns true for.
	dropAt func(msg map[string]any) bool
	// refusals are errors, each failing one connect; the last one repeats.
	refusals []error
	// held holds, for each context whose answer waits, the channel that
	// cancels the wait.
	held map[string]chan struct{}

	openTexts map[string]string
	textChars map[string]int
	canceled  []string
	ended     map[string]bool
}

func newFakePlivo(t *testing.T) *fakePlivo {
	t.Helper()
	return &fakePlivo{
		t: t, ready: make(chan struct{}, 1), answerAfter: map[string]<-chan struct{}{},
		openTexts: map[string]string{}, textChars: map[string]int{}, ended: map[string]bool{},
		held: map[string]chan struct{}{},
	}
}

// dial stands in for opening the connection.
func (p *fakePlivo) dial(
	_ context.Context, url string, header http.Header,
) (wsservice.Connection, http.Header, error) {
	return p.connect(url, header)
}

func (p *fakePlivo) connect(url string, header http.Header) (wsservice.Connection, http.Header, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	header = header.Clone()
	header.Set("X-URL", url)
	p.connects = append(p.connects, header)
	if len(p.refusals) > 0 {
		err := p.refusals[0]
		if len(p.refusals) > 1 {
			p.refusals = p.refusals[1:]
		}
		return nil, nil, err
	}
	// As the API: every answer names its API ID, which starts with the
	// client-ref.
	p.apiID = cmpOr(header.Get("client-ref"), "plivo") + "-api-1"
	p.closed = false
	clear(p.openTexts)
	clear(p.textChars)
	p.canceled = nil
	clear(p.ended)
	h := http.Header{}
	h.Set(headerAPIID, p.apiID)
	return p, h, nil
}

// field is a message's string field, empty when it has none.
func field(msg map[string]any, key string) string {
	v, _ := msg[key].(string)
	return v
}

func cmpOr(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

func (p *fakePlivo) connectCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.connects)
}

func (p *fakePlivo) sentMessages() []map[string]any {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.sent)
}

func (p *fakePlivo) spokenTexts() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.spoken)
}

// put queues an answer. The caller holds mu.
func (p *fakePlivo) put(item any) {
	p.queue = append(p.queue, item)
	p.outstanding++
	select {
	case p.ready <- struct{}{}:
	default:
	}
}

// drop closes the connection under the service.
func (p *fakePlivo) drop() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.dropLocked()
}

func (p *fakePlivo) dropLocked() {
	if p.closed {
		return
	}
	p.closed = true
	p.put(dropped{})
}

// Read hands the service the next answer, once it has handled the one before.
func (p *fakePlivo) Read(ctx context.Context) (websocket.MessageType, []byte, error) {
	var typ websocket.MessageType
	var data []byte
	var err error
	tasks.Await(func() {
		p.mu.Lock()
		if p.handed {
			p.handed = false
			p.outstanding--
		}
		p.mu.Unlock()
		for {
			p.mu.Lock()
			if len(p.queue) > 0 {
				item := p.queue[0]
				p.queue = p.queue[1:]
				switch m := item.(type) {
				case dropped:
					// The connection ends here, which handles the drop: the
					// answers stop, as a peer closing it does.
					p.outstanding--
					p.mu.Unlock()
					err = websocket.CloseError{Code: websocket.StatusNormalClosure}
					return
				case []byte:
					typ, data = websocket.MessageBinary, m
				case string:
					typ, data = websocket.MessageText, []byte(m)
				}
				p.handed = true
				p.mu.Unlock()
				return
			}
			p.mu.Unlock()
			select {
			case <-p.ready:
			case <-ctx.Done():
				err = ctx.Err()
				return
			case <-time.After(10 * time.Millisecond):
			}
		}
	})
	return typ, data, err
}

// Write takes one message from the service and answers it the way the API
// does.
func (p *fakePlivo) Write(ctx context.Context, _ websocket.MessageType, payload []byte) error {
	var msg map[string]any
	if err := json.Unmarshal(payload, &msg); err != nil {
		return err
	}
	var err error
	tasks.Await(func() { err = p.take(ctx, msg) })
	return err
}

func (p *fakePlivo) take(ctx context.Context, msg map[string]any) error {
	if p.beforeSend != nil {
		if err := p.beforeSend(msg); err != nil {
			return err
		}
	}
	p.mu.Lock()
	if p.dropAt != nil && p.dropAt(msg) {
		p.dropAt = nil
		p.dropLocked()
	}
	if p.closed {
		p.mu.Unlock()
		return errFakeClosed
	}
	p.sent = append(p.sent, msg)
	for _, c := range p.canceled {
		//nolint:misspell // the API's wording
		p.endLocked(c, testAudio, map[string]any{"type": "done", "reason": "cancelled"})
	}
	p.canceled = nil
	contextID := field(msg, "context_id")
	_, open := p.openTexts[contextID]
	switch {
	case msg["type"] == "cancel" && open:
		if cancel, ok := p.held[contextID]; ok {
			delete(p.held, contextID)
			close(cancel)
		}
		p.canceled = append(p.canceled, contextID)
	case msg["type"] == "text" && !p.ended[contextID]:
		p.answerText(contextID, msg)
	}
	p.mu.Unlock()
	p.join(ctx)
	if p.afterSend != nil {
		p.afterSend(msg)
	}
	return nil
}

// join waits until the service has handled every answer queued.
func (p *fakePlivo) join(ctx context.Context) {
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && ctx.Err() == nil {
		p.mu.Lock()
		done := p.outstanding == 0
		p.mu.Unlock()
		if done {
			return
		}
		time.Sleep(time.Millisecond)
	}
}

// answerText answers a text message. The caller holds mu.
func (p *fakePlivo) answerText(contextID string, msg map[string]any) {
	text := field(msg, "text")
	if _, open := p.openTexts[contextID]; !open {
		refusal := map[string]any{"type": "error", "code": "invalid_request", "status_code": 400}
		var unknown []string
		for k := range msg {
			if !slices.Contains(plivoFields, k) {
				unknown = append(unknown, k)
			}
		}
		sort.Strings(unknown)
		if len(unknown) > 0 {
			refusal["message"] = unknown[0] + ": unknown field"
			p.endLocked(contextID, refusal)
			return
		}
		if l, ok := msg["language"].(string); ok && !slices.Contains(plivoLanguages, l) {
			refusal["message"] = "language: not a Plivo code"
			p.endLocked(contextID, refusal)
			return
		}
		if msg["voice_id"] == unknownVoice {
			p.endLocked(contextID, map[string]any{
				"type": "error", "code": "voice_not_found", "status_code": 404, "message": "no voice has this ID",
			})
			return
		}
	}
	taken := p.openTexts[contextID]
	// As the API: the text that takes a context past its limit is dropped with
	// a warning, and so is every text after that one.
	p.textChars[contextID] += len([]rune(text))
	if text != "" && p.textChars[contextID] > maxText {
		p.emitLocked(contextID, map[string]any{
			"type": "warning", "code": "text_too_long", "param": "text", "message": "text dropped",
		})
		text = ""
	}
	text = taken + text
	p.openTexts[contextID] = text
	if finish, _ := msg["finish"].(bool); finish {
		p.spoken = append(p.spoken, text)
		answer := []any{testAudio}
		for _, e := range p.beforeDone {
			answer = append(answer, e)
		}
		answer = append(answer, map[string]any{"type": "done", "reason": "complete"})
		if wait, ok := p.answerAfter[text]; ok {
			cancel := make(chan struct{})
			p.held[contextID] = cancel
			go func() {
				select {
				case <-wait:
				case <-cancel:
					return
				}
				p.mu.Lock()
				defer p.mu.Unlock()
				if _, ok := p.held[contextID]; ok {
					delete(p.held, contextID)
					p.endLocked(contextID, answer...)
				}
			}()
		} else {
			p.endLocked(contextID, answer...)
		}
	}
}

func (p *fakePlivo) end(contextID string, events ...any) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.endLocked(contextID, events...)
}

func (p *fakePlivo) endLocked(contextID string, events ...any) {
	delete(p.openTexts, contextID)
	p.ended[contextID] = true
	p.emitLocked(contextID, events...)
}

func (p *fakePlivo) emitLocked(contextID string, events ...any) {
	header := binary.LittleEndian.AppendUint16(nil, uint16(len(contextID)))
	header = append(header, contextID...)
	for _, e := range events {
		switch e := e.(type) {
		case []byte:
			p.put(append(slices.Clone(header), e...))
		case map[string]any:
			out := maps.Clone(e)
			if out["type"] != "timestamps" {
				out["api_id"] = p.apiID
			}
			out["context_id"] = contextID
			b, _ := json.Marshal(out)
			p.put(string(b))
		}
	}
}

// setAnswerAfter has the answer to a context's whole text wait for wait.
func (p *fakePlivo) setAnswerAfter(text string, wait <-chan struct{}) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.answerAfter[text] = wait
}

// setBeforeDone sets the events sent between a context's audio and its done.
func (p *fakePlivo) setBeforeDone(events ...map[string]any) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.beforeDone = events
}

// emitRaw queues a JSON event as it is.
func (p *fakePlivo) emitRaw(e map[string]any) {
	p.mu.Lock()
	defer p.mu.Unlock()
	b, _ := json.Marshal(e)
	p.put(string(b))
}

func (p *fakePlivo) Ping(context.Context) error { return nil }

func (p *fakePlivo) Close(websocket.StatusCode, string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closes++
	return nil
}

func (p *fakePlivo) Closed() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.closed
}

func (p *fakePlivo) closeCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.closes
}

// newTestTTS builds the service on the fake, with the test voice.
func newTestTTS(p *fakePlivo, cfg TTSConfig, opts ...tts.Option) (*tts.Base, *synthesizer) {
	cfg.AuthID, cfg.AuthToken = "MA_TEST", "secret"
	if cfg.Voice == "" {
		cfg.Voice = "test-voice"
	}
	b, s := newTTS(cfg, opts...)
	// The fake stands in for the handshake alone, so failed ones still hold
	// back the next as they do in the service.
	s.dial = func(ctx context.Context, url string, header http.Header) (wsservice.Connection, http.Header, error) {
		var (
			conn    wsservice.Connection
			reply   http.Header
			dialErr error
		)
		err := s.ws.WebsocketConnect(ctx, func(ctx context.Context) error {
			conn, reply, dialErr = p.dial(ctx, url, header)
			return dialErr
		})
		return conn, reply, err
	}
	return b, s
}

// waitFrame makes the gate hold the frames after it until its channel is
// closed, then interrupt if asked.
type waitFrame struct {
	frames.BaseDataFrame
	event     <-chan struct{}
	interrupt bool
}

func newWaitFrame(event <-chan struct{}, interrupt bool) *waitFrame {
	return &waitFrame{BaseDataFrame: frames.NewBaseDataFrame("WaitFrame"), event: event, interrupt: interrupt}
}

// gate passes each frame on to the service, and waits at a waitFrame for its
// event.
type gate struct {
	*processor.Base
	t *testing.T
}

func newGate(t *testing.T) *gate {
	t.Helper()
	g := &gate{t: t}
	g.Base = processor.New("Gate", g)
	return g
}

func (g *gate) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := g.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	w, ok := f.(*waitFrame)
	if !ok {
		return g.PushFrame(ctx, f, dir)
	}
	var timedOut bool
	tasks.Await(func() {
		select {
		case <-w.event:
		case <-time.After(5 * time.Second):
			timedOut = true
		}
	})
	if timedOut {
		g.t.Error("a wait frame's event never came")
	}
	if w.interrupt {
		return g.PushFrame(ctx, frames.NewInterruptionFrame(), processor.Downstream)
	}
	return nil
}

// signal is a channel closed once.
type signal struct {
	once sync.Once
	ch   chan struct{}
}

func newSignal() *signal { return &signal{ch: make(chan struct{})} }

func (s *signal) set() { s.once.Do(func() { close(s.ch) }) }

// after is closed when the service has processed, or pushed, a frame of the
// type match accepts.
func after(svc *tts.Base, pushed bool, match func(frames.Frame) bool) *signal {
	s := newSignal()
	name := processor.EventAfterProcessFrame
	if pushed {
		name = processor.EventAfterPushFrame
	}
	event.On(svc.Events(), name, func(_ context.Context, f frames.Frame) {
		if match(f) {
			s.set()
		}
	})
	return s
}

func is[T frames.Frame](f frames.Frame) bool {
	_, ok := f.(T)
	return ok
}

// runResult is what a run of the service pushed.
type runResult struct {
	down, up []frames.Frame
}

// run runs the service, after the processors given before it, sending the
// frames and then ending the pipeline.
func run(
	t *testing.T, params pipeline.Params, svc *tts.Base, send []frames.Frame, before ...processor.Processor,
) runResult {
	t.Helper()
	var mu sync.Mutex
	var res runResult
	task := pipeline.NewWorker(pipeline.New(append(before, svc)...), pipeline.WorkerConfig{
		ReachedDownstreamFilter: pipeline.AnyFrame,
		ReachedUpstreamFilter:   pipeline.AnyFrame,
		Params:                  params,
	})
	event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
		mu.Lock()
		res.down = append(res.down, f)
		mu.Unlock()
	})
	event.On(&task.Registry, pipeline.EventFrameReachedUpstream, func(_ context.Context, f frames.Frame) {
		mu.Lock()
		res.up = append(res.up, f)
		mu.Unlock()
	})
	done := make(chan error, 1)
	go func() { done <- task.Run(context.Background(), workers.Params{}) }()
	for _, f := range send {
		task.QueueFrame(f)
	}
	task.StopWhenDone()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("the pipeline did not finish")
	}
	mu.Lock()
	defer mu.Unlock()
	return runResult{down: slices.Clone(res.down), up: slices.Clone(res.up)}
}

// llmResponse is the frames of an LLM response: each string is a token, in
// order with the frames given.
func llmResponse(ended bool, parts ...any) []frames.Frame {
	out := []frames.Frame{frames.NewLLMFullResponseStartFrame()}
	for _, p := range parts {
		switch p := p.(type) {
		case string:
			out = append(out, frames.NewLLMTextFrame(p))
		case frames.Frame:
			out = append(out, p)
		}
	}
	if ended {
		out = append(out, frames.NewLLMFullResponseEndFrame())
	}
	return out
}

func voiceUpdate(voice string) *frames.TTSUpdateSettingsFrame {
	u := &TTSSettings{}
	u.Voice = settings.Set(voice)
	return frames.NewTTSUpdateSettingsFrame(u)
}

func timestampsEvent(spoken string, startMs int) map[string]any {
	chars := []any{}
	starts := []any{}
	durations := []any{}
	for i, r := range []rune(spoken) {
		chars = append(chars, string(r))
		starts = append(starts, startMs+10*i)
		durations = append(durations, 10)
	}
	return map[string]any{"type": "timestamps", "chars": chars, "start_ms": starts, "duration_ms": durations}
}

func finishMessage(first map[string]any) map[string]any {
	return map[string]any{"type": "text", "context_id": first["context_id"], "finish": true}
}

func ofType[T frames.Frame](fs []frames.Frame) []T {
	var out []T
	for _, f := range fs {
		if v, ok := f.(T); ok {
			out = append(out, v)
		}
	}
	return out
}

func texts(fs []frames.Frame) []string {
	var out []string
	for _, f := range ofType[*frames.TTSTextFrame](fs) {
		out = append(out, f.Text)
	}
	return out
}

func audioOf(fs []frames.Frame) []byte {
	var out []byte
	for _, f := range ofType[*frames.TTSAudioRawFrame](fs) {
		out = append(out, f.Audio...)
	}
	return out
}

func playedContexts(fs []frames.Frame) []string {
	var out []string
	for _, f := range ofType[*frames.TTSAudioRawFrame](fs) {
		if !slices.Contains(out, f.ContextID) {
			out = append(out, f.ContextID)
		}
	}
	return out
}

func errorsAbout(fs []frames.Frame, about string) []string {
	var out []string
	for _, f := range ofType[*frames.ErrorFrame](fs) {
		if strings.Contains(f.Error, about) {
			out = append(out, f.Error)
		}
	}
	return out
}

func typeNames(fs []frames.Frame, match func(frames.Frame) bool) []string {
	var out []string
	for _, f := range fs {
		if match(f) {
			out = append(out, fmt.Sprintf("%T", f))
		}
	}
	return out
}

// jsonEqual reports whether two messages are the same once both are JSON.
func jsonEqual(a, b any) bool {
	ja, _ := json.Marshal(a)
	jb, _ := json.Marshal(b)
	var na, nb any
	_ = json.Unmarshal(ja, &na)
	_ = json.Unmarshal(jb, &nb)
	return fmt.Sprint(na) == fmt.Sprint(nb)
}

func TestProtocolRoundtrip(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, clientRef string
	}{{"no client_ref", ""}, {"client_ref", "call-42"}} {
		t.Run(tc.name, func(t *testing.T) {
			p := newFakePlivo(t)
			svc, _ := newTestTTS(p, TTSConfig{ClientRef: tc.clientRef, SampleRate: 16000})

			res := run(t, pipeline.Params{}, svc, []frames.Frame{frames.NewTTSSpeakFrame("Hello.")})

			if n := p.connectCount(); n != 1 {
				t.Fatalf("%d connects, want one", n)
			}
			h := p.connects[0]
			if url := h.Get("X-URL"); url != "wss://api.plivo.com/v1/Account/MA_TEST/TTS/Realtime" {
				t.Errorf("url = %q", url)
			}
			want := "Basic " + base64.StdEncoding.EncodeToString([]byte("MA_TEST:secret"))
			if got := h.Get("Authorization"); got != want {
				t.Errorf("Authorization = %q, want %q", got, want)
			}
			if got := h.Get("client-ref"); got != tc.clientRef {
				t.Errorf("client-ref = %q, want %q", got, tc.clientRef)
			}
			played := slices.DeleteFunc(slices.Clone(res.down), func(f frames.Frame) bool {
				return !is[*frames.TTSStartedFrame](f) && !is[*frames.TTSAudioRawFrame](f) && !is[*frames.TTSStoppedFrame](f)
			})
			if len(played) != 3 {
				t.Fatalf("played %v, want started, audio, stopped", played)
			}
			audio, _ := played[1].(*frames.TTSAudioRawFrame)
			if !bytes.Equal(audio.Audio, testAudio) || audio.SampleRate != 16000 || audio.NumChannels != 1 {
				t.Errorf("audio = %d bytes at %d Hz, %d channels", len(audio.Audio), audio.SampleRate, audio.NumChannels)
			}
			started, _ := played[0].(*frames.TTSStartedFrame)
			stopped, _ := played[2].(*frames.TTSStoppedFrame)
			if started.ContextID != audio.ContextID || stopped.ContextID != audio.ContextID {
				t.Errorf("contexts = %q, %q, %q", started.ContextID, audio.ContextID, stopped.ContextID)
			}
			if errs := errorsAbout(append(res.down, res.up...), ""); len(errs) != 0 {
				t.Errorf("errors = %v", errs)
			}
			if n := p.closeCount(); n != 1 {
				t.Errorf("closed %d times, want once", n)
			}
		})
	}
}

// Only the first message carries the settings, and the turn's end sends the
// finish.
func TestTokenStreamingSendsTokensIntoOneContext(t *testing.T) {
	t.Parallel()
	p := newFakePlivo(t)
	svc, _ := newTestTTS(p, TTSConfig{SampleRate: 16000})

	res := run(t, pipeline.Params{}, svc, llmResponse(true, "Hello", " there."))

	sent := p.sentMessages()
	if len(sent) != 3 {
		t.Fatalf("sent %v", sent)
	}
	contextID := sent[0]["context_id"]
	first := map[string]any{
		"type": "text", "context_id": contextID, "text": "Hello", "finish": false,
		"model_id": "koyal-v1", "voice_id": "test-voice", "timestamps": true,
		"output_format": map[string]any{"container": "raw", "encoding": "pcm_s16le", "sample_rate": 16000},
	}
	second := map[string]any{"type": "text", "context_id": contextID, "text": " there.", "finish": false}
	if !jsonEqual(sent[0], first) || !jsonEqual(sent[1], second) || !jsonEqual(sent[2], finishMessage(first)) {
		t.Errorf("sent %v", sent)
	}
	if errs := errorsAbout(res.up, ""); len(errs) != 0 {
		t.Errorf("errors = %v", errs)
	}
}

// A flush has a sentence spoken without a wait for more text.
func TestSentenceModeFlushesEachSentence(t *testing.T) {
	t.Parallel()
	p := newFakePlivo(t)
	svc, _ := newTestTTS(p, TTSConfig{TextAggregationMode: tts.TextAggregationModeSentence})

	run(t, pipeline.Params{}, svc, llmResponse(true, "One. ", "Two. ", "Three."))

	sent := p.sentMessages()
	var kinds, said []string
	contexts := map[any]bool{}
	for i, m := range sent {
		kinds = append(kinds, field(m, "type"))
		contexts[m["context_id"]] = true
		if i < len(sent)-1 && i%2 == 0 {
			said = append(said, field(m, "text"))
		}
	}
	if want := []string{"text", "flush", "text", "flush", "text", "flush", "text"}; !slices.Equal(kinds, want) {
		t.Fatalf("types = %v, want %v", kinds, want)
	}
	if want := []string{"One. ", "Two. ", "Three. "}; !slices.Equal(said, want) {
		t.Errorf("texts = %q, want %q", said, want)
	}
	if !jsonEqual(sent[len(sent)-1], finishMessage(sent[0])) || len(contexts) != 1 {
		t.Errorf("sent %v", sent)
	}
}

func TestTextFrameIsItsOwnContext(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		mode  tts.TextAggregationMode
		texts []string
	}{
		{tts.TextAggregationModeToken, []string{"One. ", "Two. ", "Three."}},
		// The last sentence is handed over after the service has stopped.
		{tts.TextAggregationModeSentence, []string{"One. ", "Two. ", "Three. "}},
	} {
		t.Run(string(tc.mode), func(t *testing.T) {
			p := newFakePlivo(t)
			svc, _ := newTestTTS(p, TTSConfig{TextAggregationMode: tc.mode})

			res := run(t, pipeline.Params{}, svc, []frames.Frame{
				voiceUpdate("other-voice"),
				frames.NewTextFrame("One. "), frames.NewTextFrame("Two. "), frames.NewTextFrame("Three."),
			})

			sent := p.sentMessages()
			var said []string
			contexts := map[any]bool{}
			for _, m := range sent {
				if m["type"] != "text" || m["finish"] != true {
					t.Errorf("message %v, want a finished text", m)
				}
				said = append(said, fmt.Sprint(m["text"]))
				contexts[m["context_id"]] = true
			}
			if !slices.Equal(said, tc.texts) {
				t.Errorf("texts = %q, want %q", said, tc.texts)
			}
			if len(contexts) != len(sent) {
				t.Errorf("%d contexts for %d messages", len(contexts), len(sent))
			}
			if len(sent) > 0 && sent[0]["voice_id"] != "other-voice" {
				t.Errorf("voice = %v", sent[0]["voice_id"])
			}
			if errs := errorsAbout(res.up, ""); len(errs) != 0 {
				t.Errorf("errors = %v", errs)
			}
		})
	}
}

func TestTurnWithoutTextSendsNothing(t *testing.T) {
	t.Parallel()
	p := newFakePlivo(t)
	svc, _ := newTestTTS(p, TTSConfig{})

	res := run(t, pipeline.Params{}, svc, llmResponse(true))

	if sent := p.sentMessages(); len(sent) != 0 {
		t.Errorf("sent %v", sent)
	}
	if errs := errorsAbout(res.up, ""); len(errs) != 0 {
		t.Errorf("errors = %v", errs)
	}
}

// interruption is the frames that interrupt the service once after is set, and
// wait until it has handled the interruption.
func interruption(svc *tts.Base, after *signal) []frames.Frame {
	handled := afterFrame(svc, false, is[*frames.InterruptionFrame])
	return []frames.Frame{newWaitFrame(after.ch, true), newWaitFrame(handled.ch, false)}
}

func afterFrame(svc *tts.Base, pushed bool, match func(frames.Frame) bool) *signal {
	return after(svc, pushed, match)
}

func TestInterruptionCancelsTheContext(t *testing.T) {
	t.Parallel()
	p := newFakePlivo(t)
	svc, _ := newTestTTS(p, TTSConfig{})
	send := llmResponse(false, "Hello")
	send = append(send, interruption(svc, afterFrame(svc, false, is[*frames.LLMTextFrame]))...)
	send = append(send, llmResponse(true, "Next.")...)

	res := run(t, pipeline.Params{}, svc, send, newGate(t))

	sent := p.sentMessages()
	if len(sent) != 4 {
		t.Fatalf("sent %v", sent)
	}
	first, cancel, second, finish := sent[0], sent[1], sent[2], sent[3]
	if !jsonEqual(cancel, map[string]any{"type": "cancel", "context_id": first["context_id"]}) {
		t.Errorf("cancel = %v", cancel)
	}
	if second["context_id"] == first["context_id"] || second["voice_id"] != "test-voice" {
		t.Errorf("second = %v", second)
	}
	if finish["context_id"] != second["context_id"] {
		t.Errorf("finish = %v", finish)
	}
	if n := p.connectCount(); n != 1 {
		t.Errorf("%d connects", n)
	}
	// The audio that arrives for the canceled context is not played.
	if got := playedContexts(res.down); !slices.Equal(got, []string{field(second, "context_id")}) {
		t.Errorf("played %v", got)
	}
}

func TestSettingsUpdateRotatesContext(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		delta  func(*TTSSettings)
		key    string
		expect string
	}{
		{"voice", func(s *TTSSettings) { s.Voice = settings.Set("other-voice") }, "voice_id", "other-voice"},
		{"model", func(s *TTSSettings) { s.Model = settings.Set("koyal-v2") }, "model_id", "koyal-v2"},
		{"language", func(s *TTSSettings) { s.Language = settings.Set(string(language.HindiIN)) }, "language", "hi"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newFakePlivo(t)
			svc, _ := newTestTTS(p, TTSConfig{})
			delta := &TTSSettings{}
			tc.delta(delta)

			res := run(t, pipeline.Params{}, svc, llmResponse(true, "Hello", frames.NewTTSUpdateSettingsFrame(delta), " there."))

			sent := p.sentMessages()
			if len(sent) != 4 {
				t.Fatalf("sent %v", sent)
			}
			hello, finished, there := sent[0], sent[1], sent[2]
			if hello["text"] != "Hello" || hello["voice_id"] != "test-voice" {
				t.Errorf("hello = %v", hello)
			}
			if !jsonEqual(finished, finishMessage(hello)) {
				t.Errorf("finished = %v", finished)
			}
			if there["context_id"] == hello["context_id"] || there["text"] != " there." || there[tc.key] != tc.expect {
				t.Errorf("there = %v", there)
			}
			if got := texts(res.down); !slices.Equal(got, []string{"Hello", "there."}) {
				t.Errorf("texts = %q", got)
			}
			if n := len(ofType[*frames.TTSAudioRawFrame](res.down)); n != 2 {
				t.Errorf("%d audio frames", n)
			}
			if errs := errorsAbout(res.up, ""); len(errs) != 0 {
				t.Errorf("errors = %v", errs)
			}
		})
	}
}

func TestOtherSettingsApplyFromTheNextContext(t *testing.T) {
	t.Parallel()
	p := newFakePlivo(t)
	svc, _ := newTestTTS(p, TTSConfig{})
	delta := &TTSSettings{
		Speed: settings.Set(1.2), Volume: settings.Set(1.5),
		PronunciationDictionaryID: settings.Set("support-terms"), Seed: settings.Set(0),
		Continuation: settings.Set(false), TextNormalization: settings.Set(false),
	}
	delta.Voice = settings.Set("test-voice")
	send := llmResponse(true, "Hello", frames.NewTTSUpdateSettingsFrame(delta), " there.")
	send = append(send, llmResponse(true, "Next.")...)

	res := run(t, pipeline.Params{}, svc, send)

	sent := p.sentMessages()
	if len(sent) != 5 {
		t.Fatalf("sent %v", sent)
	}
	hello, there, following := sent[0], sent[1], sent[3]
	wantThere := map[string]any{"type": "text", "context_id": hello["context_id"], "text": " there.", "finish": false}
	if !jsonEqual(there, wantThere) {
		t.Errorf("there = %v", there)
	}
	updated := map[string]any{
		"voice_id": "test-voice", "pace": 1.2, "volume": 1.5, "pronunciation_dictionary_id": "support-terms",
		"seed": 0, "continuation": false, "text_normalization": false,
	}
	got := map[string]any{}
	for k := range updated {
		got[k] = following[k]
	}
	if !jsonEqual(got, updated) {
		t.Errorf("following = %v", following)
	}
	if errs := errorsAbout(res.up, ""); len(errs) != 0 {
		t.Errorf("errors = %v", errs)
	}
}

func TestLanguageIsMappedToAPlivoCode(t *testing.T) {
	t.Parallel()
	for l, want := range map[language.Language]string{
		language.EnglishAU: "en-AU",
		language.EnglishGB: "en-GB",
		language.EnglishIN: "en-IN",
		language.EnglishUS: "en-US",
		language.HindiIN:   "hi",
		// The API refuses "en".
		language.EnglishNZ: "en",
		language.English:   "en",
	} {
		if got := LanguageCode(l); got != want {
			t.Errorf("LanguageCode(%s) = %q, want %q", l, got, want)
		}
	}
}

// A word starts at its first character's time, and a later sentence starts
// with a space.
func TestTimestampsBecomeTimedWords(t *testing.T) {
	t.Parallel()
	p := newFakePlivo(t)
	p.beforeDone = []map[string]any{timestampsEvent("Hello there.", 0), timestampsEvent(" Bye now.", 500)}
	svc, _ := newTestTTS(p, TTSConfig{})

	res := run(t, pipeline.Params{}, svc, llmResponse(true, "Hello there.", " Bye now."))

	words := ofType[*frames.TTSTextFrame](res.down)
	if got := texts(res.down); !slices.Equal(got, []string{"Hello", "there.", "Bye", "now."}) {
		t.Fatalf("texts = %q", got)
	}
	first, _ := words[0].PTS()
	var startsMs []int64
	for _, w := range words {
		pts, _ := w.PTS()
		startsMs = append(startsMs, (pts-first+500_000)/1_000_000)
	}
	if want := []int64{0, 60, 510, 550}; !slices.Equal(startsMs, want) {
		t.Errorf("starts = %v ms, want %v", startsMs, want)
	}
}

// A word that a pronunciation transform wrote as a { } span is timed as that
// span. The context keeps the word as the LLM wrote it.
func TestPhonemeSpanIsOneTimedWord(t *testing.T) {
	t.Parallel()
	p := newFakePlivo(t)
	p.beforeDone = []map[string]any{timestampsEvent("Welcome to {ˈpliːvoʊ}, friend.", 0)}
	svc, _ := newTestTTS(p, TTSConfig{})
	svc.SetTextTransformers(svc.PronunciationTransformIPA(map[string]string{"Plivo": "ˈpliːvoʊ"}))

	res := run(t, pipeline.Params{}, svc, llmResponse(true, "Welcome to Plivo, friend."))

	if got := p.spokenTexts(); !slices.Equal(got, []string{"Welcome to {ˈpliːvoʊ}, friend."}) {
		t.Errorf("spoken = %q", got)
	}
	words := ofType[*frames.TTSTextFrame](res.down)
	var said, raw []string
	for _, w := range words {
		said = append(said, w.Text)
		raw = append(raw, w.Original())
	}
	if want := []string{"Welcome", "to", "{ˈpliːvoʊ},", "friend."}; !slices.Equal(said, want) {
		t.Errorf("words = %q, want %q", said, want)
	}
	if got := strings.Join(raw, " "); got != "Welcome to Plivo, friend." {
		t.Errorf("raw = %q", got)
	}
}

// The text that takes a context past 20,000 characters is dropped, with a
// warning, and no error.
//
// Aligning 20,000 characters of spoken text with what was sent keeps the
// context idle for a while before its audio arrives, longer than the default
// stop frame timeout on a slow machine (the race detector with coverage), so
// the test gives the context a minute.
func TestWarningIsNotAnError(t *testing.T) {
	t.Parallel()
	p := newFakePlivo(t)
	svc, _ := newTestTTS(p, TTSConfig{}, tts.WithStopFrameTimeout(time.Minute))
	text := strings.Repeat("word ", maxText/5)

	res := run(t, pipeline.Params{}, svc, llmResponse(true, text, "more "))

	if got := p.spokenTexts(); len(got) != 1 || got[0] != text {
		t.Errorf("spoken %d texts", len(got))
	}
	if errs := errorsAbout(res.up, ""); len(errs) != 0 {
		t.Errorf("errors = %v", errs)
	}
	if n := len(ofType[*frames.TTSStoppedFrame](res.down)); n != 1 {
		t.Errorf("%d stops", n)
	}
}

// An error with no context is the connection's own. The connection stays open
// unless the API closes it.
func TestErrorEventWithoutAContextIsReported(t *testing.T) {
	t.Parallel()
	p := newFakePlivo(t)
	p.emitRaw(map[string]any{
		"type": "error", "code": "internal_error", "status_code": 500, "api_id": "plivo-api-1",
		"message": "the server failed",
	})
	svc, _ := newTestTTS(p, TTSConfig{})

	res := run(t, pipeline.Params{}, svc, []frames.Frame{frames.NewTextFrame("Hello there")})

	want := []string{"Plivo error internal_error: the server failed (API ID plivo-api-1)"}
	if got := errorsAbout(res.up, "Plivo error"); !slices.Equal(got, want) {
		t.Errorf("errors = %q, want %q", got, want)
	}
	if n := len(ofType[*frames.TTSAudioRawFrame](res.down)); n != 1 {
		t.Errorf("%d audio frames", n)
	}
	if n := p.connectCount(); n != 1 {
		t.Errorf("%d connects", n)
	}
}

// keep the imports used by the tests in the other file of this package.
var _ = service.EventConnectionError
