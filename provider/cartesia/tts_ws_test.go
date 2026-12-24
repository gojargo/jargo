package cartesia

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/providertest"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service"
	"github.com/gojargo/jargo/service/tts"
	"github.com/gojargo/jargo/service/wsservice"
	"github.com/gojargo/jargo/text/align"
	"github.com/gojargo/jargo/workers"
)

// session is what the fake synthesis endpoint saw: the headers it was dialed
// with and every request the service sent on the connection.
type session struct {
	mu       sync.Mutex
	header   http.Header
	requests []map[string]any
	// dials counts the connections opened, and open the ones still open.
	dials, open int
	// closes is how each connection ended, as the status of the close the
	// client sent, -1 for one dropped without a close.
	closes []websocket.StatusCode
}

// closeStatuses is how each connection that ended did.
func (s *session) closeStatuses() []websocket.StatusCode {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]websocket.StatusCode(nil), s.closes...)
}

// connections is how many connections were opened, and how many are open.
func (s *session) connections() (dials, open int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.dials, s.open
}

func (s *session) record(m map[string]any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests = append(s.requests, m)
}

// first is the first request the endpoint saw, or nil if it saw none.
func (s *session) first() map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.requests) == 0 {
		return nil
	}
	return s.requests[0]
}

// all is every request the endpoint saw.
func (s *session) all() []map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]map[string]any(nil), s.requests...)
}

// await waits for the endpoint to have seen n requests.
func (s *session) await(t *testing.T, n int) []map[string]any {
	t.Helper()
	deadline := time.After(3 * time.Second)
	for {
		if got := s.all(); len(got) >= n {
			return got
		}
		select {
		case <-deadline:
			t.Fatalf("the endpoint saw %d requests, want %d", len(s.all()), n)
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// ttsServer starts a fake Cartesia TTS endpoint. It answers each request the
// service sends with the scripted messages, stamping every one with the context
// the request named, the way Cartesia does.
func ttsServer(t *testing.T, reply []map[string]any) (endpoint string, got *session) {
	t.Helper()
	got = &session{}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Recorded before the handshake is answered, which is what the client's
		// dial returns on, so a caller that has connected finds it here.
		got.mu.Lock()
		got.header = r.Header.Clone()
		got.dials++
		got.mu.Unlock()
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		got.mu.Lock()
		got.open++
		got.mu.Unlock()
		defer func() {
			got.mu.Lock()
			got.open--
			got.mu.Unlock()
		}()
		defer func() { _ = c.Close(websocket.StatusNormalClosure, "") }()
		ctx := r.Context()

		for {
			_, data, err := c.Read(ctx)
			if err != nil {
				got.mu.Lock()
				got.closes = append(got.closes, websocket.CloseStatus(err))
				got.mu.Unlock()
				return
			}
			req := map[string]any{}
			if err := json.Unmarshal(data, &req); err != nil {
				t.Errorf("decoding the synthesis request: %v", err)
				return
			}
			got.record(req)
			// A cancel or a flush asks for nothing back.
			if req["cancel"] == true {
				continue
			}
			if req[fieldTranscript] == "" {
				continue
			}
			contextID, _ := req["context_id"].(string)
			for _, m := range reply {
				msg := map[string]any{"context_id": contextID}
				maps.Copy(msg, m)
				b, err := json.Marshal(msg)
				if err != nil {
					t.Errorf("encoding a reply message: %v", err)
					return
				}
				if c.Write(ctx, websocket.MessageText, b) != nil {
					return
				}
			}
		}
	}))
	t.Cleanup(srv.Close)

	return "ws" + strings.TrimPrefix(srv.URL, "http"), got
}

// chunk is a base64 audio message as Cartesia sends it.
func chunk(pcm []byte) map[string]any {
	return map[string]any{"type": "chunk", "data": base64.StdEncoding.EncodeToString(pcm)}
}

// ttsHost stands in for the tts.Base a provider appends its audio to.
type ttsHost struct {
	mu        sync.Mutex
	audio     []byte
	words     []align.WordTiming
	opts      tts.WordTimingOptions
	frames    []string
	closed    bool
	rotations int
	errors    []*frames.ErrorFrame
	pushed    []string
	resets    int
}

func (h *ttsHost) AppendToAudioContext(_ string, f frames.Frame) {
	h.mu.Lock()
	defer h.mu.Unlock()
	switch fr := f.(type) {
	case *frames.TTSAudioRawFrame:
		h.audio = append(h.audio, fr.Audio...)
		h.frames = append(h.frames, "audio")
	case *frames.TTSStoppedFrame:
		h.frames = append(h.frames, "stopped")
	case *frames.ErrorFrame:
		h.frames = append(h.frames, "error")
	}
}

func (h *ttsHost) AppendWordToAudioContext(_, word string, offset float64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.words = append(h.words, align.WordTiming{Word: word, Offset: offset})
}

func (h *ttsHost) AddWordTimestamps(
	contextID string, words []align.WordTiming, opts tts.WordTimingOptions,
) {
	h.mu.Lock()
	h.opts = opts
	h.mu.Unlock()
	for _, w := range words {
		h.AppendWordToAudioContext(contextID, w.Word, w.Offset)
	}
}

func (h *ttsHost) RemoveAudioContext(string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.closed = true
}

func (h *ttsHost) AudioContextAvailable(string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return !h.closed
}

func (h *ttsHost) ReplaceConnection() {}

func (h *ttsHost) PushError(_ context.Context, msg string, err error, _ ...processor.ErrorOption) {
	h.mu.Lock()
	defer h.mu.Unlock()
	ef := frames.NewErrorFrame(msg)
	ef.Err = err
	h.errors = append(h.errors, ef)
}

func (h *ttsHost) PushFrame(_ context.Context, f frames.Frame, _ processor.Direction) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := f.(*frames.TTSStoppedFrame); ok {
		h.pushed = append(h.pushed, "stopped")
	}
	return nil
}

func (h *ttsHost) ResetActiveAudioContext() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.resets++
}

func (h *ttsHost) CreateAudioContext(string) {}

func (h *ttsHost) StartTTFBMetrics(time.Time) {}

// pushedErrors is every error the provider reported through the host.
func (h *ttsHost) pushedErrors() []*frames.ErrorFrame {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]*frames.ErrorFrame(nil), h.errors...)
}

// spokenWords is the timings reported so far.
func (h *ttsHost) spokenWords() []align.WordTiming {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]align.WordTiming(nil), h.words...)
}

// snapshot is what the host has been given so far.
func (h *ttsHost) snapshot() (pcm []byte, words []align.WordTiming, seen []string, closed bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]byte(nil), h.audio...), append([]align.WordTiming(nil), h.words...),
		append([]string(nil), h.frames...), h.closed
}

// waitForClose blocks until the provider has closed the context, or fails.
func (h *ttsHost) waitForClose(t *testing.T) {
	t.Helper()
	deadline := time.After(3 * time.Second)
	for {
		if _, _, _, closed := h.snapshot(); closed {
			return
		}
		select {
		case <-deadline:
			t.Fatal("the provider never closed the audio context")
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// speak runs one synthesis on its own context and waits for it to finish.
func speak(t *testing.T, s *synthesizer, text string) *ttsHost {
	t.Helper()
	host := &ttsHost{}
	s.SetAudioContextHost(host)
	t.Cleanup(func() { s.Disconnect(context.Background()) })
	s.Connect(t.Context())
	if err := s.RunTTS(t.Context(), text, "c1", nil); err != nil {
		t.Fatalf("RunTTS: %v", err)
	}
	host.waitForClose(t)
	return host
}

// testVoiceID is the voice these tests synthesize with. Cartesia has no default
// one, so every configuration names it.
const testVoiceID = "694f9389-aac1-45b6-b726-9d9369183238"

// ttsConfig is a config pointed at endpoint with every default filled in the way
// NewTTS fills them, so the request under test is the real one.
func ttsConfig(endpoint string) Config {
	return Config{
		APIKey:     "test-key",
		URL:        endpoint,
		Version:    defaultVersion,
		Model:      defaultModel,
		VoiceID:    testVoiceID,
		SampleRate: 24000,
		Encoding:   defaultEncoding,
		Container:  defaultContainer,
	}
}

// TestConfigValidate pins which fields the TTS and STT configs require.
func TestConfigValidate(t *testing.T) {
	t.Parallel()
	providertest.Configs(t, []providertest.ConfigCase{
		{Name: "missing TTS API key", Cfg: Config{VoiceID: testVoiceID}, Valid: false},
		{Name: "missing TTS voice", Cfg: Config{APIKey: "k"}, Valid: false},
		{Name: "TTS key and voice", Cfg: Config{APIKey: "k", VoiceID: testVoiceID}, Valid: true},
		{Name: "missing STT API key", Cfg: STTConfig{}, Valid: false},
		{Name: "STT API key only", Cfg: STTConfig{APIKey: "k"}, Valid: true},
	})
}

// TestNewServices checks each constructor returns a service under the label that
// identifies it in logs, metrics and traces.
func TestNewServices(t *testing.T) {
	t.Parallel()
	providertest.Service(t, "CartesiaTTS", NewTTS(Config{APIKey: "k", VoiceID: testVoiceID}))
	providertest.Service(t, "CartesiaSTT", NewSTT(STTConfig{APIKey: "k"}))
}

// TestSynthesizerMetadata checks the service reports the model and voice the
// synthesis is billed against.
func TestSynthesizerMetadata(t *testing.T) {
	t.Parallel()
	s := newSynthesizer(Config{Model: "sonic-3.5", VoiceID: "voice-1", SampleRate: 24000})
	meta := s.Metadata()
	if meta.Model != "sonic-3.5" || meta.VoiceID != "voice-1" {
		t.Errorf("Metadata() = %+v, want the configured model and voice", meta)
	}
	if got := s.SampleRate(); got != 24000 {
		t.Errorf("SampleRate() = %d, want the configured rate", got)
	}
}

// TestRunTTSRequestShape checks the session is dialed with the Cartesia headers
// and that the synthesis request names the model, voice, context and output
// format.
func TestRunTTSRequestShape(t *testing.T) {
	t.Parallel()
	want := []byte{0x11, 0x22, 0x33, 0x44}
	endpoint, seen := ttsServer(t, []map[string]any{chunk(want), {"type": "done"}})

	s := newSynthesizer(ttsConfig(endpoint))
	host := speak(t, s, "hello there")

	pcm, _, order, _ := host.snapshot()
	if string(pcm) != string(want) {
		t.Errorf("PCM = % x, want % x", pcm, want)
	}
	// The stop frame rides the queue behind the audio, so it is pushed only once
	// the last of that audio has been.
	if len(order) == 0 || order[len(order)-1] != "stopped" {
		t.Errorf("frames = %v, want the stop frame behind the audio", order)
	}

	got := seen.first()
	if got == nil {
		t.Fatal("the endpoint saw no synthesis request")
	}
	if h := seen.header.Get("X-API-Key"); h != "test-key" {
		t.Errorf("X-API-Key = %q, want the configured key", h)
	}
	if h := seen.header.Get("Cartesia-Version"); h != defaultVersion {
		t.Errorf("Cartesia-Version = %q, want the pinned %q", h, defaultVersion)
	}
	if got[fieldTranscript] != "hello there" {
		t.Errorf("transcript = %v, want the text to speak", got[fieldTranscript])
	}
	if got["model_id"] != defaultModel {
		t.Errorf("model_id = %v, want %q", got["model_id"], defaultModel)
	}
	if got["context_id"] != "c1" {
		t.Errorf("context_id = %v, want the turn's context", got["context_id"])
	}
	// More of the turn may follow, which is what lets its sentences stream as
	// one utterance. The flush at the end is what closes it.
	if got["continue"] != true {
		t.Errorf("continue = %v, want true", got["continue"])
	}

	voice, _ := got["voice"].(map[string]any)
	if voice["mode"] != "id" || voice["id"] != testVoiceID {
		t.Errorf("voice = %v, want the configured voice in id mode", voice)
	}
	format, _ := got["output_format"].(map[string]any)
	if format["container"] != defaultContainer || format["encoding"] != defaultEncoding {
		t.Errorf("output_format = %v, want the raw PCM container", format)
	}
	if format["sample_rate"] != float64(24000) {
		t.Errorf("output_format.sample_rate = %v, want 24000", format["sample_rate"])
	}

	// Every request asks for timestamps against the text as written: the
	// service is always word-aligned.
	if got["add_timestamps"] != true || got["use_normalized_timestamps"] != false {
		t.Errorf("add_timestamps = %v, use_normalized_timestamps = %v, want true and false",
			got["add_timestamps"], got["use_normalized_timestamps"])
	}
}

// TestRunTTSOptionalFields checks the language, generation config and
// pronunciation dictionary are sent only when set.
func TestRunTTSOptionalFields(t *testing.T) {
	t.Parallel()
	endpoint, seen := ttsServer(t, []map[string]any{{"type": "done"}})

	s := newSynthesizer(ttsConfig(endpoint))
	speak(t, s, "hi")
	got := seen.first()
	// English unless told otherwise, as the service is built.
	if got["language"] != "en" {
		t.Errorf("language = %v, want en for an unset config", got["language"])
	}
	for _, f := range []string{"generation_config", "pronunciation_dict_id", "accent", "normalization"} {
		if _, present := got[f]; present {
			t.Errorf("%s was sent for an unset config: %v", f, got[f])
		}
	}

	endpoint, seen = ttsServer(t, []map[string]any{{"type": "done"}})
	speed := 1.2
	cfg := ttsConfig(endpoint)
	cfg.Language = language.French
	cfg.GenerationConfig = &GenerationConfig{Speed: &speed, Emotion: "excited"}
	cfg.PronunciationDictID = "dict-1"
	cfg.Accent = "british"
	cfg.Normalization = "off"
	speak(t, newSynthesizer(cfg), "hi")

	got = seen.first()
	if got["language"] != "fr" {
		t.Errorf("language = %v, want the base code fr", got["language"])
	}
	if got["pronunciation_dict_id"] != "dict-1" {
		t.Errorf("pronunciation_dict_id = %v", got["pronunciation_dict_id"])
	}
	if got["accent"] != "british" {
		t.Errorf("accent = %v, want british", got["accent"])
	}
	if got["normalization"] != "off" {
		t.Errorf("normalization = %v, want off", got["normalization"])
	}
	gen, _ := got["generation_config"].(map[string]any)
	if gen["speed"] != 1.2 || gen["emotion"] != "excited" {
		t.Errorf("generation_config = %v, want the configured speed and emotion", gen)
	}
	if _, present := gen["volume"]; present {
		t.Error("an unset generation control was sent")
	}
}

// TestRunTTSJoinsChunks checks every audio chunk before "done" reaches the host,
// and that a message the service does not model is skipped rather than ending
// the synthesis.
func TestRunTTSJoinsChunks(t *testing.T) {
	t.Parallel()
	endpoint, _ := ttsServer(t, []map[string]any{
		chunk([]byte{1, 2}),
		{"type": "flush_done"},
		chunk([]byte{3, 4}),
		{"type": "done"},
	})

	s := newSynthesizer(ttsConfig(endpoint))
	host := speak(t, s, "hi")
	if pcm, _, _, _ := host.snapshot(); string(pcm) != string([]byte{1, 2, 3, 4}) {
		t.Errorf("PCM = % x, want the chunks up to done", pcm)
	}
}

// TestRunTTSSharesOneConnection checks the sentences of a turn go out on one
// connection and one context, which is what lets them stream as a single
// utterance rather than paying a handshake each.
func TestRunTTSSharesOneConnection(t *testing.T) {
	t.Parallel()
	endpoint, seen := ttsServer(t, []map[string]any{chunk([]byte{1, 2})})

	s := newSynthesizer(ttsConfig(endpoint))
	host := &ttsHost{}
	s.SetAudioContextHost(host)
	t.Cleanup(func() { s.Disconnect(context.Background()) })
	s.Connect(t.Context())

	for _, sentence := range []string{"one.", "two.", "three."} {
		if err := s.RunTTS(t.Context(), sentence, "c1", nil); err != nil {
			t.Fatalf("RunTTS: %v", err)
		}
	}
	reqs := seen.await(t, 3)
	for i, r := range reqs {
		if r["context_id"] != "c1" {
			t.Errorf("request %d went out on context %v, want the turn's own", i, r["context_id"])
		}
		if r["continue"] != true {
			t.Errorf("request %d closed the context, want it left open", i)
		}
	}
}

// TestFlushAudioClosesTheTurn checks the turn's context is closed once its text
// has all been sent, which is what makes Cartesia generate what it was holding.
func TestFlushAudioClosesTheTurn(t *testing.T) {
	t.Parallel()
	endpoint, seen := ttsServer(t, []map[string]any{chunk([]byte{1, 2})})

	s := newSynthesizer(ttsConfig(endpoint))
	host := &ttsHost{}
	s.SetAudioContextHost(host)
	t.Cleanup(func() { s.Disconnect(context.Background()) })
	s.Connect(t.Context())

	if err := s.RunTTS(t.Context(), "hi", "c1", nil); err != nil {
		t.Fatalf("RunTTS: %v", err)
	}
	seen.await(t, 1)
	s.FlushAudio(t.Context(), "c1")

	reqs := seen.await(t, 2)
	flush := reqs[1]
	if flush["continue"] != false {
		t.Errorf("continue = %v on the flush, want false so the context closes", flush["continue"])
	}
	if flush[fieldTranscript] != "" {
		t.Errorf("transcript = %v on the flush, want none", flush[fieldTranscript])
	}
	if flush["context_id"] != "c1" {
		t.Errorf("context_id = %v on the flush, want the turn's", flush["context_id"])
	}
}

// TestInterruptionCancelsTheContext checks Cartesia is told to stop generating
// into a context nobody is listening to any more.
func TestInterruptionCancelsTheContext(t *testing.T) {
	t.Parallel()
	endpoint, seen := ttsServer(t, []map[string]any{chunk([]byte{1, 2})})

	s := newSynthesizer(ttsConfig(endpoint))
	host := &ttsHost{}
	s.SetAudioContextHost(host)
	t.Cleanup(func() { s.Disconnect(context.Background()) })
	s.Connect(t.Context())

	if err := s.RunTTS(t.Context(), "hi", "c1", nil); err != nil {
		t.Fatalf("RunTTS: %v", err)
	}
	seen.await(t, 1)
	s.OnAudioContextInterrupted(t.Context(), "c1")

	reqs := seen.await(t, 2)
	cancel := reqs[1]
	if cancel["cancel"] != true || cancel["context_id"] != "c1" {
		t.Errorf("cancel message = %v, want it naming the interrupted context", cancel)
	}
}

// Audio for a context the host has closed is dropped rather than spoken over the
// next turn. An interruption abandons a turn mid-flight, and what the server had
// already generated for it arrives afterwards.
func TestAudioForAClosedContextIsDropped(t *testing.T) {
	t.Parallel()
	endpoint, _ := ttsServer(t, []map[string]any{chunk([]byte{1, 2}), {"type": "done"}})

	s := newSynthesizer(ttsConfig(endpoint))
	host := &ttsHost{}
	host.RemoveAudioContext("c1") // the context is gone before any audio lands
	s.SetAudioContextHost(host)
	t.Cleanup(func() { s.Disconnect(context.Background()) })
	s.Connect(t.Context())

	if err := s.RunTTS(t.Context(), "hi", "c1", nil); err != nil {
		t.Fatalf("RunTTS: %v", err)
	}
	time.Sleep(200 * time.Millisecond)
	if pcm, _, seen, _ := host.snapshot(); len(pcm) != 0 || len(seen) != 0 {
		t.Errorf("the host was given %d bytes and %v for a closed context", len(pcm), seen)
	}
}

// TestRunTTSServerError checks an error message from Cartesia ends the turn's
// speech at once rather than leaving it waiting on audio that is not coming,
// reports the server's message through the service, and forgets the playing
// context.
func TestRunTTSServerError(t *testing.T) {
	t.Parallel()
	endpoint, _ := ttsServer(t, []map[string]any{{"type": "error", "message": "voice not found"}})

	s := newSynthesizer(ttsConfig(endpoint))
	host := &ttsHost{}
	s.SetAudioContextHost(host)
	t.Cleanup(func() { s.Disconnect(context.Background()) })
	s.Connect(t.Context())
	if err := s.RunTTS(t.Context(), "hi", "c1", nil); err != nil {
		t.Fatalf("RunTTS: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for len(host.pushedErrors()) == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	pushed := host.pushedErrors()
	if len(pushed) != 1 {
		t.Fatalf("pushed %d errors, want 1", len(pushed))
	}
	if !strings.Contains(pushed[0].Error, "voice not found") || pushed[0].Err != nil {
		t.Errorf("pushed %q (err %v), want the server's message alone",
			pushed[0].Error, pushed[0].Err)
	}
	host.mu.Lock()
	defer host.mu.Unlock()
	if len(host.pushed) != 1 || host.pushed[0] != "stopped" {
		t.Errorf("pushed frames %v, want the stop pushed at once", host.pushed)
	}
	if host.resets != 1 {
		t.Errorf("the playing context was reset %d times, want 1", host.resets)
	}
}

// TestUnknownMessageTypeIsReported checks a message of a type the service does
// not know is reported as an error rather than only logged: a change
// on the server's side the application should hear of.
func TestUnknownMessageTypeIsReported(t *testing.T) {
	t.Parallel()
	endpoint, _ := ttsServer(t, []map[string]any{{"type": "mystery"}})

	s := newSynthesizer(ttsConfig(endpoint))
	host := &ttsHost{}
	s.SetAudioContextHost(host)
	t.Cleanup(func() { s.Disconnect(context.Background()) })
	s.Connect(t.Context())
	if err := s.RunTTS(t.Context(), "hi", "c1", nil); err != nil {
		t.Fatalf("RunTTS: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for len(host.pushedErrors()) == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	pushed := host.pushedErrors()
	if len(pushed) != 1 || !strings.Contains(pushed[0].Error, "unknown message type") {
		t.Fatalf("pushed %v, want one error naming an unknown message type", pushed)
	}
}

// TestRunTTSDialError checks a session that cannot be opened is reported rather
// than treated as an empty synthesis.
func TestRunTTSDialError(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer srv.Close()

	s := newSynthesizer(ttsConfig("ws" + strings.TrimPrefix(srv.URL, "http")))
	s.SetAudioContextHost(&ttsHost{})
	s.Connect(t.Context())
	var yielded []frames.Frame
	if err := s.RunTTS(t.Context(), "hi", "c1", func(f frames.Frame) error {
		yielded = append(yielded, f)
		return nil
	}); err != nil {
		t.Fatalf("RunTTS = %v, want the failure yielded", err)
	}
	if len(yielded) != 2 {
		t.Fatalf("yielded %v, want the failure and the speech stopped", yielded)
	}
	if ef, ok := yielded[0].(*frames.ErrorFrame); !ok || ef.Err == nil {
		t.Errorf("yielded %v first, want the failure", yielded[0])
	}
}

// TestRunTTSFailedSendReconnects checks a sentence that cannot be sent stops
// its speech through the context, reports the failure, and has the connection
// dropped and dialed again. Dropping it ends the connection's contexts, which
// the base does and its own tests cover.
func TestRunTTSFailedSendReconnects(t *testing.T) {
	t.Parallel()
	endpoint, seen := ttsServer(t, []map[string]any{{"type": "done"}})
	s := newSynthesizer(ttsConfig(endpoint))
	host := &ttsHost{}
	s.SetAudioContextHost(host)
	t.Cleanup(func() { s.Disconnect(context.Background()) })
	// A connection that reads as open but takes nothing, as one the peer
	// dropped unseen does: the send is what finds it dead.
	s.ws.SetWebsocket(deadConnection{})

	yield := func(f frames.Frame) error {
		host.AppendToAudioContext("c1", f)
		return nil
	}
	if err := s.RunTTS(t.Context(), "hi", "c1", yield); err != nil {
		t.Fatalf("RunTTS = %v, want the failure yielded", err)
	}
	host.mu.Lock()
	order := slices.Clone(host.frames)
	host.mu.Unlock()
	if !slices.Equal(order, []string{"error", "stopped"}) {
		t.Errorf("context frames = %v, want the failure, then the speech stopped", order)
	}
	if !s.Connected() || !s.ws.ReceiveTaskRunning() {
		t.Error("the connection was not dialed again after the failed send")
	}
	// The connection works again: the next sentence goes out on it.
	if err := s.RunTTS(t.Context(), "again", "c2", yield); err != nil {
		t.Fatalf("RunTTS after the redial: %v", err)
	}
	if reqs := seen.await(t, 1); reqs[0][fieldTranscript] != "again" {
		t.Errorf("the endpoint saw %v, want the next sentence", reqs[0])
	}
}

// TestRunTTSRequestsTimestamps checks a sentence asks for timestamps against
// the text as written, since the base matches the tokens back
// to that text rather than to a normalized form, and that the timings reach the
// host with the audio.
func TestRunTTSRequestsTimestamps(t *testing.T) {
	t.Parallel()
	endpoint, seen := ttsServer(t, []map[string]any{
		chunk([]byte{1, 2}),
		{"type": "timestamps", "word_timestamps": map[string]any{
			"words": []string{"Hello", "world"},
			"start": []float64{0.0, 0.5},
		}},
		{"type": "done"},
	})

	s := newSynthesizer(ttsConfig(endpoint))
	host := &ttsHost{}
	s.SetAudioContextHost(host)
	t.Cleanup(func() { s.Disconnect(context.Background()) })
	s.Connect(t.Context())

	if err := s.RunTTS(t.Context(), "Hello world", "c1", nil); err != nil {
		t.Fatalf("RunTTS: %v", err)
	}
	host.waitForClose(t)

	req := seen.first()
	if req["add_timestamps"] != true {
		t.Errorf("add_timestamps = %v, want it requested", req["add_timestamps"])
	}
	if req["use_normalized_timestamps"] != false {
		t.Errorf("use_normalized_timestamps = %v, want false so the tokens match the text",
			req["use_normalized_timestamps"])
	}

	words := host.spokenWords()
	want := []align.WordTiming{{Word: "Hello", Offset: 0}, {Word: "world", Offset: 0.5}}
	if len(words) != len(want) {
		t.Fatalf("words = %v, want %v", words, want)
	}
	for i := range want {
		if words[i] != want[i] {
			t.Fatalf("word %d = %v, want %v", i, words[i], want[i])
		}
	}
}

// TestCharacterTimestampLanguage checks which languages Cartesia timestamps
// one character at a time, which decides whether a reported message is merged
// into tokens carrying their own spacing.
func TestCharacterTimestampLanguage(t *testing.T) {
	t.Parallel()
	byCharacter := []language.Language{language.Chinese, language.ChineseTW, language.Japanese, language.Thai}
	for _, l := range byCharacter {
		s := newSynthesizer(Config{Language: l})
		if !s.characterTimestampLanguage() {
			t.Errorf("characterTimestampLanguage(%q) = false, want true", l)
		}
	}
	spaced := []language.Language{language.English, language.Korean, language.French, language.Language("")}
	for _, l := range spaced {
		s := newSynthesizer(Config{Language: l})
		if s.characterTimestampLanguage() {
			t.Errorf("characterTimestampLanguage(%q) = true, want false", l)
		}
	}
}

// TestCartesiaLanguage pins the synthesis codes. Cartesia takes the base code,
// and a language this provider was not verified against is still sent under its
// own base code rather than dropped. Only the zero value sends nothing, which
// leaves Cartesia on its own default.
func TestCartesiaLanguage(t *testing.T) {
	t.Parallel()
	cases := map[language.Language]string{
		// A regional locale Cartesia supports keeps its region.
		language.Spanish:   "es",
		language.SpanishMX: "es-MX",
		language.EnglishGB: "en-GB",
		language.SpanishAR: "es-AR",
		language.FrenchCA:  "fr-CA",
		// One it does not falls back to the base code.
		language.ChineseTW: "zh",
		language.SpanishBO: "es",
		language.GermanCH:  "de",
		// Cartesia's own codes for Norwegian Bokmal and Filipino.
		language.NorwegianBokmal:   "no",
		language.NorwegianBokmalNO: "no-NO",
		language.Filipino:          "tl",
		language.FilipinoPH:        "tl-PH",
		// Unlisted, so its own base code goes out with a warning.
		language.Language("cy"): "cy",
		// Unset, so nothing is sent.
		language.Language(""): "",
	}
	for in, want := range cases {
		if got := cartesiaLanguage(in); got != want {
			t.Errorf("cartesiaLanguage(%q) = %q, want %q", in, got, want)
		}
	}
}

// TestStripCartesiaTags checks the markup this provider accepts comes back off
// the tokens it reports, so they can be matched against the written text.
func TestStripCartesiaTags(t *testing.T) {
	t.Parallel()
	cases := map[string]string{
		"<spell>Hello</spell>":     "Hello",
		"<emotion name=\"sad\">hi": "hi",
		"<break time=\"1s\"/>":     "",
		"plain":                    "plain",
		"a <volume>  b":            "a b",
		// A tag between two words is the only thing separating them, so it
		// becomes a space.
		"to<spell>1234</spell>": "to 1234",
		// A tag between a word and its own punctuation must not separate them,
		// or the token no longer matches the text sent for synthesis.
		"<spell>1234</spell>.":   "1234.",
		"<spell>A.B.C.</spell>,": "A.B.C.,",
	}
	for in, want := range cases {
		if got := stripCartesiaTags(in); got != want {
			t.Errorf("stripCartesiaTags(%q) = %q, want %q", in, got, want)
		}
	}
}

// TestMaxBufferDelayDefault checks the server-side buffering window follows the
// aggregation the client does. Cartesia warns against stacking client-side
// sentence aggregation on top of its own 3000ms buffer, so aggregating
// sentences here disables the server's buffering, streaming tokens leaves it
// alone, and a value the caller chose is kept either way.
func TestMaxBufferDelayDefault(t *testing.T) {
	t.Parallel()
	sentences := ttsDefaults(Config{APIKey: "k", VoiceID: testVoiceID})
	if sentences.MaxBufferDelayMs == nil || *sentences.MaxBufferDelayMs != 0 {
		t.Errorf("aggregating sentences: max_buffer_delay_ms = %v, want 0", sentences.MaxBufferDelayMs)
	}

	tokens := ttsDefaults(Config{APIKey: "k", VoiceID: testVoiceID, TextAggregationMode: tts.TextAggregationModeToken})
	if tokens.MaxBufferDelayMs != nil {
		t.Errorf("streaming tokens: max_buffer_delay_ms = %v, want it unset", *tokens.MaxBufferDelayMs)
	}

	chosen := 250
	kept := ttsDefaults(Config{APIKey: "k", VoiceID: testVoiceID, MaxBufferDelayMs: &chosen})
	if kept.MaxBufferDelayMs == nil || *kept.MaxBufferDelayMs != chosen {
		t.Errorf("max_buffer_delay_ms = %v, want the configured %d", kept.MaxBufferDelayMs, chosen)
	}
}

// TestRunTTSSendsMaxBufferDelay checks the buffering window reaches Cartesia
// when it is set, and is left off the request when it is not.
func TestRunTTSSendsMaxBufferDelay(t *testing.T) {
	t.Parallel()
	endpoint, seen := ttsServer(t, []map[string]any{{"type": "done"}})
	cfg := ttsConfig(endpoint)
	zero := 0
	cfg.MaxBufferDelayMs = &zero
	speak(t, newSynthesizer(cfg), "hi")
	if got := seen.first(); got["max_buffer_delay_ms"] != float64(0) {
		t.Errorf("max_buffer_delay_ms = %v, want 0", got["max_buffer_delay_ms"])
	}

	// Streaming tokens with no window chosen leaves it unset, so the request
	// goes without one.
	endpoint, seen = ttsServer(t, []map[string]any{{"type": "done"}})
	cfg = ttsConfig(endpoint)
	cfg.TextAggregationMode = tts.TextAggregationModeToken
	speak(t, newSynthesizer(cfg), "hi")
	if _, present := seen.first()["max_buffer_delay_ms"]; present {
		t.Error("max_buffer_delay_ms was sent with no window configured")
	}
}

// TestSpellTagReachesTheServiceWhole checks the service holds off on a sentence
// boundary inside a spell tag. The periods in one end no sentence, and splitting
// it would hand Cartesia half a tag.
func TestSpellTagReachesTheServiceWhole(t *testing.T) {
	t.Parallel()
	endpoint, seen := ttsServer(t, []map[string]any{chunk([]byte{1, 2}), {"type": "done"}})
	base := NewTTS(ttsConfig(endpoint))

	task := pipeline.NewWorker(pipeline.New(base), pipeline.WorkerConfig{})
	runDone := make(chan error, 1)
	go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()
	task.QueueFrame(frames.NewLLMFullResponseStartFrame())
	task.QueueFrame(frames.NewLLMTextFrame("Write to <spell>foo.bar@example.com</spell> now. Then wait."))
	task.QueueFrame(frames.NewLLMFullResponseEndFrame())
	task.StopWhenDone()
	select {
	case <-runDone:
	case <-time.After(5 * time.Second):
		t.Fatal("the task did not finish")
	}

	got := seen.first()
	if got == nil {
		t.Fatal("the endpoint saw no synthesis request")
	}
	transcript, _ := got[fieldTranscript].(string)
	if !strings.Contains(transcript, "<spell>foo.bar@example.com</spell>") {
		t.Errorf("transcript = %q, want the spell tag whole inside it", transcript)
	}
}

// rotations counts the turn-context rotations the provider asked for, which is
// how a change to a setting Cartesia fixes per context takes effect.
func (h *ttsHost) RotateTurnContext(context.Context) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.rotations++
}

// rotated is how many times the turn's context has been rotated.
func (h *ttsHost) rotated() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.rotations
}

// connectionErrors records the connection errors a service raises.
type connectionErrors struct {
	mu   sync.Mutex
	msgs []string
}

// recordConnectionErrors starts recording the connection errors b raises.
func recordConnectionErrors(b *tts.Base) *connectionErrors {
	r := &connectionErrors{}
	event.On(b.Events(), service.EventConnectionError, func(_ context.Context, msg string) {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.msgs = append(r.msgs, msg)
	})
	return r
}

// all is every connection error raised so far.
func (r *connectionErrors) all() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.msgs)
}

// await waits for n connection errors to have been raised, and returns them.
// The event's handlers run on their own goroutines, after the report.
func (r *connectionErrors) await(t *testing.T, n int) []string {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for len(r.all()) < n && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	return r.all()
}

// fastReconnect is a config pointed at endpoint whose redials wait a
// millisecond, so a test sees the reconnection give up without waiting the
// production backoff out.
func fastReconnect(endpoint string) Config {
	cfg := ttsConfig(endpoint)
	cfg.Websocket = wsservice.Options{
		ReconnectBackoffMinWait: time.Millisecond, ReconnectBackoffMaxWait: time.Millisecond,
	}
	return cfg
}

// TestQuickFailuresGiveUpAndReport checks a server that accepts the handshake
// and drops the connection with an error at once is redialed only until the
// failures are plainly not the network, and that giving up is reported as a
// permanent error, rather than redialed in a tight loop for the rest of the call.
func TestQuickFailuresGiveUpAndReport(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	dials := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		dials++
		mu.Unlock()
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		_ = c.Close(websocket.StatusInternalError, "overloaded")
	}))
	defer srv.Close()

	b, s := newTTS(fastReconnect("ws" + strings.TrimPrefix(srv.URL, "http")))
	reported := recordConnectionErrors(b)

	s.Start(t.Context())
	time.Sleep(300 * time.Millisecond)
	s.Disconnect(t.Context())

	mu.Lock()
	n := dials
	mu.Unlock()
	if n > 4 {
		t.Errorf("dialed %d times, want the redialing to stop after a few quick failures", n)
	}
	if b.Usable() {
		t.Errorf("reported %q, want a permanent error once the redialing stopped", reported.all())
	}
	if len(reported.await(t, 1)) == 0 {
		t.Error("giving up raised no connection error")
	}
}

// TestStartReportsAFailedConnect checks a connection that cannot be opened when
// the pipeline starts is reported then, not when the bot first speaks.
func TestStartReportsAFailedConnect(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer srv.Close()

	b, s := newTTS(ttsConfig("ws" + strings.TrimPrefix(srv.URL, "http")))
	reported := recordConnectionErrors(b)
	s.Start(t.Context())
	defer s.Disconnect(t.Context())

	if got := reported.await(t, 1); len(got) != 1 {
		t.Errorf("reported %q, want the failed connect reported once", got)
	}
	// Given a moment, so a second report would have been raised by now.
	time.Sleep(50 * time.Millisecond)
	if got := reported.all(); len(got) != 1 {
		t.Errorf("reported %q, want the failed connect reported once", got)
	}
	if s.ws.ReceiveTaskRunning() {
		t.Error("a receive loop runs with no connection to read")
	}
}

// TestRequestsSendTheMappedLanguage checks the language each request carries is
// the locale Cartesia supports, or the base code of one it does not.
func TestRequestsSendTheMappedLanguage(t *testing.T) {
	t.Parallel()
	for in, want := range map[language.Language]string{
		language.SpanishMX:       "es-MX",
		language.EnglishGB:       "en-GB",
		language.GermanCH:        "de",
		language.NorwegianBokmal: "no",
	} {
		endpoint, seen := ttsServer(t, []map[string]any{{"type": "done"}})
		cfg := ttsConfig(endpoint)
		cfg.Language = in
		speak(t, newSynthesizer(cfg), "hi")
		if got := seen.first()["language"]; got != want {
			t.Errorf("%s: language = %v, want %q", in, got, want)
		}

		base, httpSeen := httpTTSServer(t, http.StatusOK, []byte{1, 2})
		httpCfg := httpTTSConfig(base)
		httpCfg.Language = in
		httpSyn := newHTTPSynthesizer(httpCfg)
		// The service names the language the settings start with.
		tts.New("CartesiaHTTPTTS", httpSyn)
		collectHTTP(t, httpSyn, "hi")
		if got := httpSeen().body["language"]; got != want {
			t.Errorf("%s over HTTP: language = %v, want %q", in, got, want)
		}
	}
}

// TestOneConnectionForTheCall checks the service connects when the pipeline
// starts, speaks every turn over that one connection rather than dialing per
// sentence, and closes it when the pipeline ends.
func TestOneConnectionForTheCall(t *testing.T) {
	t.Parallel()
	endpoint, seen := ttsServer(t, []map[string]any{chunk([]byte{1, 2}), {"type": "done"}})
	task := pipeline.NewWorker(pipeline.New(NewTTS(ttsConfig(endpoint))), pipeline.WorkerConfig{})
	runDone := make(chan error, 1)
	go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()
	for _, text := range []string{"The first turn.", "The second turn."} {
		task.QueueFrame(frames.NewLLMFullResponseStartFrame())
		task.QueueFrame(frames.NewLLMTextFrame(text))
		task.QueueFrame(frames.NewLLMFullResponseEndFrame())
	}
	task.StopWhenDone()
	select {
	case <-runDone:
	case <-time.After(5 * time.Second):
		t.Fatal("the task did not finish")
	}

	var spoken []string
	for _, r := range seen.all() {
		if text, _ := r[fieldTranscript].(string); text != "" {
			spoken = append(spoken, text)
		}
	}
	if !slices.Equal(spoken, []string{"The first turn.", "The second turn."}) {
		t.Errorf("the endpoint was sent %q, want both turns", spoken)
	}
	deadline := time.Now().Add(2 * time.Second)
	dials, open := seen.connections()
	for open != 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
		dials, open = seen.connections()
	}
	if dials != 1 {
		t.Errorf("dialed %d times, want one connection for the call", dials)
	}
	if open != 0 {
		t.Error("the connection was left open after the pipeline ended")
	}
	// Stopping the receive task leaves the connection open, so it is closed
	// with the closing handshake rather than dropped.
	if got := seen.closeStatuses(); !slices.Equal(got, []websocket.StatusCode{websocket.StatusNormalClosure}) {
		t.Errorf("the connection ended with %v, want a normal close", got)
	}
}

// TestAGracefulCloseIsDialedAgainAtOnce checks a connection the server closes
// gracefully, as Cartesia does once one has been idle for five minutes, is
// dialed again at once rather than after a backoff, and is not reported: it
// is not a failure.
func TestAGracefulCloseIsDialedAgainAtOnce(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	dials := 0
	dialed := func() int {
		mu.Lock()
		defer mu.Unlock()
		return dials
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		dials++
		n := dials
		mu.Unlock()
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		if n == 1 {
			_ = c.Close(websocket.StatusNormalClosure, "idle")
			return
		}
		_, _, _ = c.Read(r.Context())
	}))
	defer srv.Close()

	b, s := newTTS(ttsConfig("ws" + strings.TrimPrefix(srv.URL, "http")))
	reported := recordConnectionErrors(b)
	s.Start(t.Context())
	defer s.Disconnect(context.Background())

	// Well inside the shortest backoff, so a redial in time is the immediate one.
	deadline := time.Now().Add(time.Second)
	for (dialed() < 2 || !s.Connected()) && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if n := dialed(); n != 2 || !s.Connected() {
		t.Fatalf("dialed %d times, connected %v, want the connection dialed again at once", n, s.Connected())
	}
	time.Sleep(50 * time.Millisecond)
	if got := reported.all(); len(got) != 0 || !b.Usable() {
		t.Errorf("reported %q, usable %v, want a graceful close neither reported nor held against the service",
			got, b.Usable())
	}
}

// deadConnection is a connection that reads as open but takes no message, as
// one whose peer dropped it unseen does.
type deadConnection struct{}

func (deadConnection) Read(ctx context.Context) (websocket.MessageType, []byte, error) {
	<-ctx.Done()
	return 0, nil, ctx.Err()
}

func (deadConnection) Write(context.Context, websocket.MessageType, []byte) error {
	return net.ErrClosed
}

func (deadConnection) Ping(context.Context) error { return net.ErrClosed }

func (deadConnection) Close(websocket.StatusCode, string) error { return nil }

func (deadConnection) Closed() bool { return false }

// The aggregator that keeps spelled-out text whole finds sentences in the
// language the settings name.
func TestTTSSpellTagAggregatorKeepsTheSettingsLanguage(t *testing.T) {
	b, _ := newTTS(Config{APIKey: "k", VoiceID: testVoiceID, Language: language.French})
	if got := b.TextAggregationLanguage(); got != "fr" {
		t.Errorf("sentence language = %q, want fr", got)
	}
}

// interruptedConnection is a connection whose writes are cut off by an
// interruption.
type interruptedConnection struct {
	deadConnection
	interrupt context.CancelFunc
}

func (c interruptedConnection) Write(ctx context.Context, _ websocket.MessageType, _ []byte) error {
	c.interrupt()
	<-ctx.Done()
	return ctx.Err()
}

// TestRunTTSInterruptedSendKeepsTheConnection checks an interruption arriving
// while a sentence is sent is not taken for a dead connection: nothing is
// reported, and the connection is neither dropped nor dialed again.
func TestRunTTSInterruptedSendKeepsTheConnection(t *testing.T) {
	t.Parallel()
	endpoint, seen := ttsServer(t, []map[string]any{{"type": "done"}})
	s := newSynthesizer(ttsConfig(endpoint))
	host := &ttsHost{}
	s.SetAudioContextHost(host)
	t.Cleanup(func() { s.Disconnect(context.Background()) })
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s.ws.SetWebsocket(interruptedConnection{interrupt: cancel})

	yielded := 0
	err := s.RunTTS(ctx, "hi", "c1", func(frames.Frame) error { yielded++; return nil })

	if !errors.Is(err, context.Canceled) {
		t.Errorf("RunTTS = %v, want the cancellation", err)
	}
	if _, kept := s.ws.Websocket().(interruptedConnection); !kept {
		t.Error("the connection was replaced")
	}
	if dials, _ := seen.connections(); dials != 0 {
		t.Errorf("dialed %d times, want none", dials)
	}
	if errs := host.pushedErrors(); yielded != 0 || len(errs) != 0 {
		t.Errorf("yielded %d frames and reported %d errors, want none", yielded, len(errs))
	}
}
