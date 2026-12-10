package realtime

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/providertest"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/tts"
	"github.com/gojargo/jargo/service/wsservice"
	"github.com/gojargo/jargo/workers"
)

// openConn is a connection that stays open and that nothing reads from: the
// tests record what is written through the synthesizer's write instead.
type openConn struct{}

func (openConn) Read(ctx context.Context) (websocket.MessageType, []byte, error) {
	<-ctx.Done()
	return 0, nil, ctx.Err()
}
func (openConn) Write(context.Context, websocket.MessageType, []byte) error { return nil }
func (openConn) Ping(context.Context) error                                 { return nil }
func (openConn) Close(websocket.StatusCode, string) error                   { return nil }
func (openConn) Closed() bool                                               { return false }

// appended is one thing the service put on an audio context: a frame, or nil
// for the context's removal.
type appended struct {
	contextID string
	frame     frames.Frame
}

// contextHost stands in for the base's audio contexts: it records what is
// appended and removed, and which errors are pushed.
type contextHost struct {
	tts.AudioContextHost
	mu       sync.Mutex
	contexts map[string]bool
	appended []appended
	errors   []string
}

func (h *contextHost) AppendToAudioContext(contextID string, f frames.Frame) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.appended = append(h.appended, appended{contextID, f})
}

func (h *contextHost) RemoveAudioContext(contextID string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.appended = append(h.appended, appended{contextID, nil})
	delete(h.contexts, contextID)
}

func (h *contextHost) AudioContextAvailable(contextID string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.contexts[contextID]
}

func (h *contextHost) PushError(_ context.Context, msg string, _ error, _ ...processor.ErrorOption) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.errors = append(h.errors, msg)
}

func (h *contextHost) discard(contextID string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.contexts, contextID)
}

// audio is the audio appended, as context and bytes.
func (h *contextHost) audio() []appended {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []appended
	for _, a := range h.appended {
		if _, ok := a.frame.(*frames.TTSAudioRawFrame); ok {
			out = append(out, a)
		}
	}
	return out
}

// quietService is the service the synthesizer asks about, with nothing to stop.
type quietService struct{}

// Events gives the connection events nowhere to go.
func (quietService) Events() *event.Registry { return new(event.Registry) }

// Self is no processor.
func (quietService) Self() processor.Processor { return nil }

func (quietService) Name() string                   { return "OpenAIRealtimeTTS" }
func (quietService) StopAllMetrics(context.Context) {}

// ttsFixture is a synthesizer that records what it sends and appends to audio
// contexts, its connection open.
type ttsFixture struct {
	s    *ttsSynthesizer
	host *contextHost
	mu   sync.Mutex
	sent []map[string]any
}

func newTTSFixture(t *testing.T, live *TTSSettings) *ttsFixture {
	t.Helper()
	_, s := newTTS(TTSConfig{APIKey: "test-key", Settings: live})
	f := &ttsFixture{s: s, host: &contextHost{contexts: map[string]bool{"ctx-a": true, "ctx-b": true}}}
	s.host = f.host
	s.svc = quietService{}
	s.write = func(_ context.Context, _ wsservice.Connection, payload []byte) error {
		var msg map[string]any
		if err := json.Unmarshal(payload, &msg); err != nil {
			t.Errorf("sent %s, not JSON", payload)
		}
		f.mu.Lock()
		f.sent = append(f.sent, msg)
		f.mu.Unlock()
		return nil
	}
	s.ws.SetWebsocket(openConn{})
	return f
}

func (f *ttsFixture) messages() []map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.sent)
}

func (f *ttsFixture) last(t *testing.T) map[string]any {
	t.Helper()
	sent := f.messages()
	if len(sent) == 0 {
		t.Fatal("nothing was sent")
	}
	return sent[len(sent)-1]
}

// event feeds the synthesizer one server event.
func (f *ttsFixture) event(t *testing.T, evt map[string]any) {
	t.Helper()
	data, err := json.Marshal(evt)
	if err != nil {
		t.Fatal(err)
	}
	f.s.handleMessage(t.Context(), data)
}

func created(contextID, responseID string) map[string]any {
	return map[string]any{
		"type":     "response.created",
		"response": map[string]any{"id": responseID, "metadata": map[string]any{"context_id": contextID}},
	}
}

func done(responseID string) map[string]any {
	return map[string]any{"type": "response.done", "response": map[string]any{"id": responseID, "status": "completed"}}
}

func delta(responseID string, audio []byte) map[string]any {
	return map[string]any{
		"type":        "response.output_audio.delta",
		"response_id": responseID,
		"delta":       base64.StdEncoding.EncodeToString(audio),
	}
}

// path reads a nested value out of a sent message.
func path(msg map[string]any, keys ...any) any {
	var v any = msg
	for _, k := range keys {
		switch k := k.(type) {
		case string:
			m, _ := v.(map[string]any)
			v = m[k]
		case int:
			l, _ := v.([]any)
			if k >= len(l) {
				return nil
			}
			v = l[k]
		}
	}
	return v
}

func ttsSettings(apply func(s *TTSSettings)) *TTSSettings {
	s := &TTSSettings{}
	apply(s)
	return s
}

// TestNewTTS checks the constructor returns a service under the label that
// identifies it in logs, metrics and traces.
func TestNewTTS(t *testing.T) {
	providertest.Service(t, "OpenAIRealtimeTTS", NewTTS(TTSConfig{APIKey: "k"}))
}

// Responses run in parallel, so sentences sharing a context would interleave:
// each sentence of a turn is spoken on an audio context of its own.
func TestEachSentenceGetsItsOwnAudioContext(t *testing.T) {
	srv := newFakeRealtimeTTS(t)
	svc := NewTTS(TTSConfig{APIKey: "test-key", BaseURL: srv.url})

	r := runTTS(t, svc.Base)
	r.queue(frames.NewLLMFullResponseStartFrame(), frames.NewLLMTextFrame("Hello there. How are you? "),
		frames.NewLLMFullResponseEndFrame())
	r.waitFor(t, func(down []frames.Frame) bool { return len(contextsStarted(down)) == 2 })
	r.stop(t)

	started := contextsStarted(r.downstream())
	if started[0] == started[1] {
		t.Errorf("both sentences started context %s, want one context each", started[0])
	}
	if got := srv.responseContexts(); !slices.Equal(got, started) {
		t.Errorf("responses named contexts %v, want the started %v", got, started)
	}
}

func TestResponseIsOutOfBandAndNamesItsContext(t *testing.T) {
	f := newTTSFixture(t, ttsSettings(func(s *TTSSettings) {
		s.Voice = settings.Set("cedar")
		s.Instructions = settings.Set("Speak slowly.")
	}))

	f.s.sendResponseCreate(t.Context(), "Hello.", "ctx-a")

	response, _ := f.last(t)["response"].(map[string]any)
	if response["conversation"] != "none" {
		t.Errorf("conversation = %v, want none", response["conversation"])
	}
	if !reflect.DeepEqual(response["metadata"], map[string]any{"context_id": "ctx-a"}) {
		t.Errorf("metadata = %v, want the context", response["metadata"])
	}
	if got := path(response, "input", 0, "content", 0, "text"); got != "Hello." {
		t.Errorf("input text = %v, want Hello.", got)
	}
	if got := path(response, "audio", "output", "voice"); got != "cedar" {
		t.Errorf("voice = %v, want cedar", got)
	}
	if instructions, _ := response["instructions"].(string); !strings.Contains(instructions, "Speak slowly.") {
		t.Errorf("instructions = %q, want the delivery instructions in them", instructions)
	}
}

func TestParallelResponsesAppendToTheirOwnContexts(t *testing.T) {
	f := newTTSFixture(t, nil)

	f.event(t, created("ctx-a", "resp-a"))
	f.event(t, created("ctx-b", "resp-b"))
	f.event(t, delta("resp-b", []byte{3, 4}))
	f.event(t, delta("resp-a", []byte{1, 2}))
	f.event(t, delta("resp-unknown", []byte{5, 6}))

	var got []string
	for _, a := range f.host.audio() {
		audio, _ := a.frame.(*frames.TTSAudioRawFrame)
		got = append(got, a.contextID+":"+string(audio.Audio))
	}
	if want := []string{"ctx-b:\x03\x04", "ctx-a:\x01\x02"}; !slices.Equal(got, want) {
		t.Errorf("appended %q, want %q", got, want)
	}
}

// The base resamples to the service's rate only when the label differs.
func TestAudioIsLabeledWithTheSessions24kHzRate(t *testing.T) {
	f := newTTSFixture(t, nil)
	f.s.SetSampleRate(8000)

	f.event(t, created("ctx-a", "resp-a"))
	f.event(t, delta("resp-a", []byte{1, 2}))

	audio := f.host.audio()
	if len(audio) != 1 {
		t.Fatalf("appended %d audio frames, want 1", len(audio))
	}
	if frame, _ := audio[0].frame.(*frames.TTSAudioRawFrame); frame.SampleRate != 24000 {
		t.Errorf("audio labeled %d Hz, want the session's 24000", frame.SampleRate)
	}
}

func TestResponseDoneClosesItsContext(t *testing.T) {
	f := newTTSFixture(t, nil)

	f.event(t, created("ctx-a", "resp-a"))
	f.event(t, done("resp-a"))

	f.host.mu.Lock()
	got := slices.Clone(f.host.appended)
	f.host.mu.Unlock()
	if len(got) != 2 || got[0].contextID != "ctx-a" || got[1].contextID != "ctx-a" || got[1].frame != nil {
		t.Fatalf("appended %v, want ctx-a stopped then removed", got)
	}
	if _, ok := got[0].frame.(*frames.TTSStoppedFrame); !ok {
		t.Errorf("appended %T, want a TTSStoppedFrame", got[0].frame)
	}
}

func TestInterruptionCancelsTheContextsResponse(t *testing.T) {
	f := newTTSFixture(t, nil)
	f.event(t, created("ctx-a", "resp-a"))
	f.event(t, created("ctx-b", "resp-b"))

	f.s.OnAudioContextInterrupted(t.Context(), "ctx-a")
	f.host.discard("ctx-a")

	want := []map[string]any{{"type": "response.cancel", "response_id": "resp-a"}}
	if sent := f.messages(); !reflect.DeepEqual(sent, want) {
		t.Errorf("sent %v, want %v", sent, want)
	}
	f.event(t, delta("resp-a", []byte{1, 2}))
	f.event(t, delta("resp-b", []byte{3, 4}))
	var contexts []string
	for _, a := range f.host.audio() {
		contexts = append(contexts, a.contextID)
	}
	if !slices.Equal(contexts, []string{"ctx-b"}) {
		t.Errorf("audio appended to %v, want only ctx-b", contexts)
	}
}

func TestResponseForAnInterruptedContextIsCanceledWhenCreated(t *testing.T) {
	f := newTTSFixture(t, nil)
	f.host.discard("ctx-a")

	f.event(t, created("ctx-a", "resp-a"))

	want := []map[string]any{{"type": "response.cancel", "response_id": "resp-a"}}
	if sent := f.messages(); !reflect.DeepEqual(sent, want) {
		t.Errorf("sent %v, want %v", sent, want)
	}
}

func TestErrorEventsAreReportedWithoutClosingTheSession(t *testing.T) {
	f := newTTSFixture(t, nil)

	f.event(t, map[string]any{"type": "error", "error": map[string]any{"code": "invalid_value"}})
	f.event(t, map[string]any{"type": "error", "error": map[string]any{"code": "response_cancel_not_active"}})

	f.host.mu.Lock()
	errs := slices.Clone(f.host.errors)
	f.host.mu.Unlock()
	if len(errs) != 1 {
		t.Errorf("pushed %q, want one error", errs)
	}
	if !f.s.Connected() {
		t.Error("the session was closed")
	}
}

func TestReasoningIsSentOnlyToReasoningModels(t *testing.T) {
	for model, want := range map[string]any{
		"gpt-realtime-2.1-mini":   map[string]any{"effort": "minimal"},
		"gpt-realtime-2":          map[string]any{"effort": "minimal"},
		"gpt-realtime-mini":       nil,
		"gpt-realtime-2025-08-28": nil,
	} {
		t.Run(model, func(t *testing.T) {
			f := newTTSFixture(t, ttsSettings(func(s *TTSSettings) { s.Model = settings.Set(model) }))

			f.s.sendResponseCreate(t.Context(), "Hello.", "ctx-a")

			if got := path(f.last(t), "response", "reasoning"); !reflect.DeepEqual(got, want) {
				t.Errorf("reasoning = %v, want %v", got, want)
			}
		})
	}
}

// A model change reconnects, on a URL naming the new model, while a speed
// change is sent to the open session.
func TestModelChangeReconnectsAndSpeedChangeUpdatesTheSession(t *testing.T) {
	srv := newFakeRealtimeTTS(t)
	svc := NewTTS(TTSConfig{APIKey: "test-key", BaseURL: srv.url})

	r := runTTS(t, svc.Base)
	r.waitFor(t, func([]frames.Frame) bool { return len(srv.sessionUpdates()) == 1 })
	r.queue(frames.NewTTSUpdateSettingsFrame(ttsSettings(func(s *TTSSettings) { s.Speed = settings.Set(1.2) })))
	r.waitFor(t, func([]frames.Frame) bool { return len(srv.sessionUpdates()) == 2 })
	if got := srv.models(); !slices.Equal(got, []string{defaultTTSModel}) {
		t.Errorf("a speed change connected with %v, want only the first connection", got)
	}
	if got := path(srv.sessionUpdates()[1], "session", "audio", "output", "speed"); got != 1.2 {
		t.Errorf("speed = %v, want 1.2", got)
	}

	r.queue(frames.NewTTSUpdateSettingsFrame(ttsSettings(func(s *TTSSettings) {
		s.Model = settings.Set("gpt-realtime-2.1")
	})))
	r.waitFor(t, func([]frames.Frame) bool { return len(srv.models()) == 2 })
	r.stop(t)
	if got := srv.models(); !slices.Equal(got, []string{defaultTTSModel, "gpt-realtime-2.1"}) {
		t.Errorf("connected with %v, want the new model on a second connection", got)
	}
}

// session.update keeps fields it leaves out, so a cleared speed must be sent.
func TestClearingSpeedResetsTheSessionToNormalSpeed(t *testing.T) {
	f := newTTSFixture(t, ttsSettings(func(s *TTSSettings) { s.Speed = settings.Set(1.5) }))

	applyTTSUpdate(t, f, ttsSettings(func(s *TTSSettings) { s.Speed = settings.Cleared[float64]() }))

	last := f.last(t)
	if last["type"] != "session.update" {
		t.Fatalf("sent %v, want a session.update", last)
	}
	if got := path(last, "session", "audio", "output", "speed"); got != 1.0 {
		t.Errorf("speed = %v, want 1.0", got)
	}
}

// applyTTSUpdate applies a settings delta the way the base does, then hands the
// change to the synthesizer.
func applyTTSUpdate(t *testing.T, f *ttsFixture, delta *TTSSettings) {
	t.Helper()
	changed, err := settings.Apply(f.s.live, delta)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.s.UpdateSettings(t.Context(), changed); err != nil {
		t.Fatal(err)
	}
}

// fakeRealtimeTTS stands in for the Realtime API: it records the model each
// connection names and the messages sent, and answers each response.create
// with the response's creation, one chunk of audio and its end.
type fakeRealtimeTTS struct {
	url      string
	mu       sync.Mutex
	conns    []string
	messages []map[string]any
}

func newFakeRealtimeTTS(t *testing.T) *fakeRealtimeTTS {
	t.Helper()
	f := &fakeRealtimeTTS{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = c.CloseNow() }()
		f.mu.Lock()
		f.conns = append(f.conns, r.URL.Query().Get("model"))
		f.mu.Unlock()
		ctx := r.Context()
		for n := 0; ; n++ {
			_, data, err := c.Read(ctx)
			if err != nil {
				return
			}
			var msg map[string]any
			_ = json.Unmarshal(data, &msg)
			f.mu.Lock()
			f.messages = append(f.messages, msg)
			f.mu.Unlock()
			if msg["type"] != "response.create" {
				continue
			}
			id := fmt.Sprintf("resp-%d", n)
			metadata := path(msg, "response", "metadata")
			for _, evt := range []map[string]any{
				{"type": "response.created", "response": map[string]any{"id": id, "metadata": metadata}},
				delta(id, []byte{1, 2, 3, 4}),
				done(id),
			} {
				b, _ := json.Marshal(evt)
				if c.Write(ctx, websocket.MessageText, b) != nil {
					return
				}
			}
		}
	}))
	t.Cleanup(srv.Close)
	f.url = "ws" + strings.TrimPrefix(srv.URL, "http")
	return f
}

func (f *fakeRealtimeTTS) models() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.conns)
}

func (f *fakeRealtimeTTS) ofType(typ string) []map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []map[string]any
	for _, m := range f.messages {
		if m["type"] == typ {
			out = append(out, m)
		}
	}
	return out
}

func (f *fakeRealtimeTTS) sessionUpdates() []map[string]any { return f.ofType("session.update") }

// responseContexts are the contexts the responses asked for named, in order.
func (f *fakeRealtimeTTS) responseContexts() []string {
	var out []string
	for _, m := range f.ofType("response.create") {
		id, _ := path(m, "response", "metadata", "context_id").(string)
		out = append(out, id)
	}
	return out
}

// contextsStarted are the contexts the TTSStartedFrames among down opened.
func contextsStarted(down []frames.Frame) []string {
	var out []string
	for _, f := range down {
		if s, ok := f.(*frames.TTSStartedFrame); ok {
			out = append(out, s.ContextID)
		}
	}
	return out
}

// ttsRun is a pipeline running a TTS service, recording what reaches its end.
type ttsRun struct {
	task *pipeline.Worker
	done chan error
	mu   sync.Mutex
	down []frames.Frame
}

func runTTS(t *testing.T, svc *tts.Base) *ttsRun {
	t.Helper()
	noRTVI := false
	r := &ttsRun{done: make(chan error, 1)}
	r.task = pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{
		EnableRTVI: &noRTVI, ReachedDownstreamFilter: pipeline.AnyFrame,
	})
	event.On(&r.task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
		r.mu.Lock()
		r.down = append(r.down, f)
		r.mu.Unlock()
	})
	go func() { r.done <- r.task.Run(context.Background(), workers.Params{}) }()
	t.Cleanup(func() { r.task.Cancel(context.Background(), "test over") })
	return r
}

func (r *ttsRun) queue(fs ...frames.Frame) {
	for _, f := range fs {
		r.task.QueueFrame(f)
	}
}

func (r *ttsRun) downstream() []frames.Frame {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.down)
}

func (r *ttsRun) waitFor(t *testing.T, cond func(down []frames.Frame) bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond(r.downstream()) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out; downstream %v", r.downstream())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (r *ttsRun) stop(t *testing.T) {
	t.Helper()
	r.task.StopWhenDone()
	select {
	case <-r.done:
	case <-time.After(10 * time.Second):
		t.Fatal("the pipeline did not finish")
	}
}
