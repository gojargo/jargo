package assemblyai

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/stt"
	"github.com/gojargo/jargo/workers"
)

// syncRequest is what one request to the fake Sync API carried.
type syncRequest struct {
	header        http.Header
	audio         []byte
	audioType     string
	audioFilename string
	config        map[string]any
	hasConfig     bool
}

// syncServer is a fake Sync API answering every transcription with status and
// body, and every warm with warmStatus.
type syncServer struct {
	status     int
	body       any
	warmStatus int

	mu       sync.Mutex
	requests []syncRequest
	warms    []http.Header
}

func (f *syncServer) start(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == syncWarmPath && r.Method == http.MethodGet {
			f.mu.Lock()
			f.warms = append(f.warms, r.Header.Clone())
			f.mu.Unlock()
			w.WriteHeader(max(f.warmStatus, http.StatusOK))
			return
		}
		if r.URL.Path != syncTranscribePath {
			http.NotFound(w, r)
			return
		}
		req := syncRequest{header: r.Header.Clone()}
		mr, err := r.MultipartReader()
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		for {
			part, err := mr.NextPart()
			if err != nil {
				break
			}
			data, _ := io.ReadAll(part)
			switch part.FormName() {
			case "audio":
				req.audio, req.audioType, req.audioFilename = data, part.Header.Get("Content-Type"), part.FileName()
			case "config":
				req.hasConfig = true
				_ = json.Unmarshal(data, &req.config)
			}
		}
		f.mu.Lock()
		f.requests = append(f.requests, req)
		f.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(max(f.status, http.StatusOK))
		body := f.body
		if body == nil {
			body = map[string]any{"text": "Hello there", "words": []any{}}
		}
		_ = json.NewEncoder(w).Encode(body)
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

func (f *syncServer) last(t *testing.T) syncRequest {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.requests) == 0 {
		t.Fatal("no request was made")
	}
	return f.requests[len(f.requests)-1]
}

// syncFor builds a transcriber pointed at the fake.
func syncFor(t *testing.T, f *syncServer, cfg SyncSTTConfig) *syncTranscriber {
	t.Helper()
	cfg.APIKey = "test-key"
	cfg.BaseURL = f.start(t)
	_, tr := buildSyncSTT(cfg)
	return tr
}

// runSync transcribes a second of silence and returns what the run yielded.
func runSync(tr *syncTranscriber) []frames.Frame {
	var out []frames.Frame
	for f := range tr.RunSTT(context.Background(), make([]byte, 32000), 16000) {
		out = append(out, f)
	}
	return out
}

// TestSyncDefaults checks an unconfigured service transcribes with the Sync
// model in English, named the way AssemblyAI names it.
func TestSyncDefaults(t *testing.T) {
	t.Parallel()
	_, tr := buildSyncSTT(SyncSTTConfig{APIKey: "k"})
	if tr.live.Model.Or("") != "universal-3-6-pro" || tr.live.Language.Or("") != "en" {
		t.Errorf("model %q, language %q", tr.live.Model.Or(""), tr.live.Language.Or(""))
	}
	if *tr.Metadata().TTFSP99 != stt.AssemblyAISyncTTFSP99 {
		t.Errorf("TTFS = %v, want the measured figure", *tr.Metadata().TTFSP99)
	}
	if got := tr.ServiceLanguage(language.SpanishUS); got != "es" {
		t.Errorf("es-US is named %q, want es", got)
	}
}

// TestSyncPostsTheAudioAndConfig checks a segment is posted as a WAV part with
// the key, the model header and the declared language.
func TestSyncPostsTheAudioAndConfig(t *testing.T) {
	t.Parallel()
	f := &syncServer{}
	tr := syncFor(t, f, SyncSTTConfig{})
	result, err := tr.transcribe(context.Background(), []byte("RIFF....WAVEfmt "))
	if err != nil {
		t.Fatal(err)
	}
	if result["text"] != "Hello there" {
		t.Errorf("result = %v", result)
	}
	req := f.last(t)
	if req.header.Get("Authorization") != "test-key" || req.header.Get("X-AAI-Model") != "universal-3-6-pro" {
		t.Errorf("headers = %v", req.header)
	}
	if string(req.audio) != "RIFF....WAVEfmt " || req.audioType != "audio/wav" || req.audioFilename != "audio.wav" {
		t.Errorf("audio part %q of %q named %q", req.audio, req.audioType, req.audioFilename)
	}
	if want := map[string]any{"language_codes": []any{"en"}}; !reflect.DeepEqual(req.config, want) {
		t.Errorf("config = %v, want %v", req.config, want)
	}
}

// TestSyncModelRoutesTheRequest checks a configured model is the one the
// request is routed with.
func TestSyncModelRoutesTheRequest(t *testing.T) {
	t.Parallel()
	for _, model := range []string{"universal-3-5-pro", "assemblyai-stt-3-7"} {
		f := &syncServer{}
		runSync(syncFor(t, f, SyncSTTConfig{Model: model}))
		if got := f.last(t).header.Get("X-AAI-Model"); got != model {
			t.Errorf("X-AAI-Model = %q, want %q", got, model)
		}
	}
}

// TestSyncConfig pins what the config part carries for each setting.
func TestSyncConfig(t *testing.T) {
	t.Parallel()
	on := true
	twelve := []language.Language{
		language.English, language.Spanish, language.French, language.German, language.Italian,
		language.Portuguese, language.Dutch, language.Swedish, language.Danish, language.Finnish,
		language.Hindi, language.Japanese,
	}
	for _, tc := range []struct {
		name string
		cfg  SyncSTTConfig
		want map[string]any
	}{
		{
			"prompt and keyterms",
			SyncSTTConfig{Prompt: "Transcribe this call.", KeytermsPrompt: []string{"Jargo", "AssemblyAI"}},
			map[string]any{
				"language_codes": []any{"en"}, "prompt": "Transcribe this call.",
				"keyterms_prompt": []any{"Jargo", "AssemblyAI"},
			},
		},
		{
			"declared languages",
			SyncSTTConfig{LanguageCodes: []language.Language{language.English, language.Spanish}},
			map[string]any{"language_codes": []any{"en", "es"}},
		},
		{
			"base codes deduplicated in order",
			SyncSTTConfig{LanguageCodes: []language.Language{language.SpanishMX, language.EnglishUS, language.Spanish}},
			map[string]any{"language_codes": []any{"es", "en"}},
		},
		{
			"declared languages win over the single one",
			SyncSTTConfig{Language: language.French, LanguageCodes: []language.Language{language.English, language.Spanish}},
			map[string]any{"language_codes": []any{"en", "es"}},
		},
		{
			"the single language without declared ones",
			SyncSTTConfig{Language: language.French, LanguageCodes: []language.Language{}},
			map[string]any{"language_codes": []any{"fr"}},
		},
		{
			"timestamps",
			SyncSTTConfig{Timestamps: &on},
			map[string]any{"language_codes": []any{"en"}, "timestamps": true},
		},
	} {
		f := &syncServer{}
		runSync(syncFor(t, f, tc.cfg))
		if got := f.last(t).config; !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: config = %v, want %v", tc.name, got, tc.want)
		}
	}
	f := &syncServer{}
	runSync(syncFor(t, f, SyncSTTConfig{LanguageCodes: twelve}))
	if got, _ := f.last(t).config["language_codes"].([]any); len(got) != len(twelve) {
		t.Errorf("declared %d languages, sent %d: the Sync API caps none", len(twelve), len(got))
	}
}

// TestSyncConfigIsOmittedWhenNothingApplies checks no config part is sent when
// no setting puts anything in it.
func TestSyncConfigIsOmittedWhenNothingApplies(t *testing.T) {
	t.Parallel()
	f := &syncServer{}
	tr := syncFor(t, f, SyncSTTConfig{})
	tr.live.Language = settings.Cleared[string]()
	runSync(tr)
	if f.last(t).hasConfig {
		t.Errorf("config = %v, want no config part", f.last(t).config)
	}
}

// TestSyncYieldsTheTranscription checks the transcript comes back with the
// configured language and the answer, and a blank one yields nothing.
func TestSyncYieldsTheTranscription(t *testing.T) {
	t.Parallel()
	f := &syncServer{body: map[string]any{"text": " Hello there ", "words": []any{}}}
	got := runSync(syncFor(t, f, SyncSTTConfig{}))
	tf, ok := onlyFrame(t, got).(*frames.TranscriptionFrame)
	if !ok || tf.Text != "Hello there" || tf.Language != "en" {
		t.Fatalf("yielded %v, want the transcript in en", got)
	}
	if raw, ok := tf.Result.(map[string]any); !ok || raw["text"] != " Hello there " {
		t.Errorf("result = %v, want the answer", tf.Result)
	}
	f = &syncServer{body: map[string]any{"text": "   "}}
	if got := runSync(syncFor(t, f, SyncSTTConfig{})); len(got) != 0 {
		t.Errorf("yielded %v for a blank transcript", got)
	}
}

func onlyFrame(t *testing.T, fs []frames.Frame) frames.Frame {
	t.Helper()
	if len(fs) != 1 {
		t.Fatalf("yielded %v, want one frame", fs)
	}
	return fs[0]
}

// TestSyncErrorDetails checks a refused request is yielded as an error naming
// what the API said, in either of its error shapes.
func TestSyncErrorDetails(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		status int
		body   map[string]any
		want   []string
	}{
		{
			400,
			map[string]any{"status": 400, "title": "Bad Request", "detail": "invalid config part"},
			[]string{"Bad Request - invalid config part"},
		},
		{
			413,
			map[string]any{"error_code": "audio_too_large", "message": "audio exceeds 120 seconds"},
			[]string{"audio_too_large", "audio exceeds 120 seconds"},
		},
	} {
		f := &syncServer{status: tc.status, body: tc.body}
		ef, ok := onlyFrame(t, runSync(syncFor(t, f, SyncSTTConfig{}))).(*frames.ErrorFrame)
		if !ok {
			t.Fatalf("%d: want an error frame", tc.status)
		}
		for _, want := range tc.want {
			if !strings.Contains(ef.Error, want) {
				t.Errorf("%d: error %q, want it to name %q", tc.status, ef.Error, want)
			}
		}
	}
}

// runSyncPipeline runs one VAD-delimited segment through svc and returns the
// errors that reached the start of the pipeline.
func runSyncPipeline(t *testing.T, svc *SyncSTTService, before ...frames.Frame) []*frames.ErrorFrame {
	t.Helper()
	return runSyncPipelineThen(t, svc, nil, before...)
}

// runSyncPipelineThen is runSyncPipeline calling speaking, when not nil, once
// the user has started speaking and before the rest of the utterance is sent.
func runSyncPipelineThen(
	t *testing.T, svc *SyncSTTService, speaking func(), before ...frames.Frame,
) []*frames.ErrorFrame {
	t.Helper()
	var mu sync.Mutex
	var errs []*frames.ErrorFrame
	task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{
		IdleTimeout: -1, ReachedUpstreamFilter: pipeline.AnyFrame,
	})
	event.On(&task.Registry, pipeline.EventFrameReachedUpstream, func(_ context.Context, f frames.Frame) {
		if ef, ok := f.(*frames.ErrorFrame); ok {
			mu.Lock()
			errs = append(errs, ef)
			mu.Unlock()
		}
	})
	done := make(chan error, 1)
	go func() { done <- task.Run(context.Background(), workers.Params{}) }()
	for _, f := range before {
		task.QueueFrame(f)
	}
	if len(before) > 0 {
		// The VAD frames are system frames, which would otherwise overtake them.
		time.Sleep(100 * time.Millisecond)
	}
	task.QueueFrame(frames.NewVADUserStartedSpeakingFrame(0, time.Now()))
	if speaking != nil {
		speaking()
	}
	task.QueueFrame(frames.NewInputAudioRawFrame(make([]byte, 32000), 16000, 1))
	task.QueueFrame(frames.NewVADUserStoppedSpeakingFrame(0, time.Now()))
	task.StopWhenDone()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("pipeline did not shut down")
	}
	mu.Lock()
	defer mu.Unlock()
	return errs
}

// TestSyncUsability checks a rejected key leaves the service unusable, and a
// server error or a segment too long does not.
func TestSyncUsability(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		status   int
		category errclass.Category
		usable   bool
	}{
		{401, errclass.Authentication, false},
		{503, errclass.Server, true},
		{413, errclass.Unknown, true},
	} {
		f := &syncServer{status: tc.status, body: map[string]any{"error_code": "refused"}}
		svc := NewSyncSTT(SyncSTTConfig{APIKey: "k", BaseURL: f.start(t), SampleRate: 16000})
		errs := runSyncPipeline(t, svc)
		if len(errs) != 1 || errs[0].Category != tc.category {
			t.Errorf("%d: errors = %v, want one %q", tc.status, errs, tc.category)
		}
		if svc.Usable() != tc.usable {
			t.Errorf("%d: usable = %v, want %v", tc.status, svc.Usable(), tc.usable)
		}
	}
}

// TestSyncConversationContext checks a turn is carried in the next request's
// context and not its own, alongside the assistant's replies in the order
// spoken.
func TestSyncConversationContext(t *testing.T) {
	t.Parallel()
	f := &syncServer{}
	tr := syncFor(t, f, SyncSTTConfig{})
	runSync(tr)
	if _, ok := f.last(t).config["conversation_context"]; ok {
		t.Error("a turn was in its own request's context")
	}
	tr.ProcessAssistantTurn(context.Background(), "How can I help?")
	runSync(tr)
	want := []any{"Hello there", "How can I help?"}
	if got := f.last(t).config["conversation_context"]; !reflect.DeepEqual(got, want) {
		t.Errorf("context = %v, want %v", got, want)
	}
}

// TestSyncContextCaps checks the oldest turns go first past either cap, a turn
// longer than the character cap is kept alone, and blank turns are not kept.
func TestSyncContextCaps(t *testing.T) {
	t.Parallel()
	two, ten := 2, 10
	_, tr := buildSyncSTT(SyncSTTConfig{APIKey: "k", MaxContextTurns: &two})
	for _, turn := range []string{"one", "two", "three"} {
		tr.appendContextTurn(turn)
	}
	if got := tr.context(); !reflect.DeepEqual(got, []string{"two", "three"}) {
		t.Errorf("turn cap: context = %v", got)
	}
	_, tr = buildSyncSTT(SyncSTTConfig{APIKey: "k", MaxContextChars: &ten})
	for _, turn := range []string{"aaaaa", "bbbbb", "ccccc"} {
		tr.appendContextTurn(turn)
	}
	if got := tr.context(); !reflect.DeepEqual(got, []string{"bbbbb", "ccccc"}) {
		t.Errorf("char cap: context = %v", got)
	}
	_, tr = buildSyncSTT(SyncSTTConfig{APIKey: "k", MaxContextChars: &ten})
	tr.appendContextTurn("aaaaa")
	tr.appendContextTurn(strings.Repeat("b", 40))
	if got := tr.context(); !reflect.DeepEqual(got, []string{strings.Repeat("b", 40)}) {
		t.Errorf("long turn: context = %v", got)
	}
	_, tr = buildSyncSTT(SyncSTTConfig{APIKey: "k"})
	tr.appendContextTurn("   ")
	if got := tr.context(); len(got) != 0 {
		t.Errorf("blank turn: context = %v", got)
	}
}

// TestSyncContextOff checks zero turns turns the automatic context off, and an
// explicit context is sent as it is and stops the buffering.
func TestSyncContextOff(t *testing.T) {
	t.Parallel()
	zero := 0
	f := &syncServer{}
	tr := syncFor(t, f, SyncSTTConfig{MaxContextTurns: &zero})
	runSync(tr)
	runSync(tr)
	if _, ok := f.last(t).config["conversation_context"]; ok || len(tr.context()) != 0 {
		t.Error("context was carried with the automatic context off")
	}
	f = &syncServer{}
	tr = syncFor(t, f, SyncSTTConfig{ConversationContext: []string{"Booking a flight to Lisbon."}})
	runSync(tr)
	runSync(tr)
	if got := f.last(t).config["conversation_context"]; !reflect.DeepEqual(got, []any{"Booking a flight to Lisbon."}) {
		t.Errorf("context = %v, want the explicit one", got)
	}
	if len(tr.context()) != 0 {
		t.Error("turns were buffered behind an explicit context")
	}
}

// TestSyncWarm checks the warm request goes to the warm path with the model
// and no credentials, and a failed one is dropped.
func TestSyncWarm(t *testing.T) {
	t.Parallel()
	f := &syncServer{}
	tr := syncFor(t, f, SyncSTTConfig{})
	tr.warm(context.Background())
	f.mu.Lock()
	warms := f.warms
	f.mu.Unlock()
	if len(warms) != 1 || warms[0].Get("X-AAI-Model") != "universal-3-6-pro" || warms[0].Get("Authorization") != "" {
		t.Errorf("warms = %v, want one with the model and no credentials", warms)
	}
	failing := &syncServer{warmStatus: http.StatusInternalServerError}
	syncFor(t, failing, SyncSTTConfig{}).warm(context.Background())
}

// TestSyncSpeechStartWarms checks the user starting to speak pre-warms the
// connection, unless pre-warming is off, and a new run starts on an empty
// context.
//
// With pre-warming on, the run goes on once the warm has reached the server:
// ending it first would have the cleanup cancel a warm still in flight.
func TestSyncSpeechStartWarms(t *testing.T) {
	t.Parallel()
	for _, prewarm := range []bool{true, false} {
		f := &syncServer{}
		svc := NewSyncSTT(SyncSTTConfig{
			APIKey: "k", BaseURL: f.start(t), SampleRate: 16000, EnablePrewarming: &prewarm,
		})
		svc.t.appendContextTurn("Booking a flight to Lisbon.")
		var warmed func()
		if prewarm {
			warmed = func() {
				deadline := time.Now().Add(5 * time.Second)
				for time.Now().Before(deadline) {
					f.mu.Lock()
					n := len(f.warms)
					f.mu.Unlock()
					if n > 0 {
						return
					}
					time.Sleep(time.Millisecond)
				}
			}
		}
		runSyncPipelineThen(t, svc, warmed)
		f.mu.Lock()
		warms := len(f.warms)
		f.mu.Unlock()
		if (warms > 0) != prewarm {
			t.Errorf("pre-warming %v: %d warms", prewarm, warms)
		}
		if _, ok := f.last(t).config["conversation_context"]; ok {
			t.Errorf("a new run carried the context of the one before")
		}
	}
}

// TestSyncAssistantTurnFeedsTheContext checks an assistant turn passing the
// service lands in the context of the next request.
func TestSyncAssistantTurnFeedsTheContext(t *testing.T) {
	t.Parallel()
	f := &syncServer{}
	svc := NewSyncSTT(SyncSTTConfig{APIKey: "k", BaseURL: f.start(t), SampleRate: 16000})
	runSyncPipeline(t, svc, frames.NewLLMContextAssistantTurnFrame("How can I help?", ""))
	want := []any{"How can I help?"}
	if got := f.last(t).config["conversation_context"]; !reflect.DeepEqual(got, want) {
		t.Errorf("context = %v, want %v", got, want)
	}
}

// TestSyncCleanupCancelsAPendingWarm checks a warm still in flight is canceled
// when the service is cleaned up.
func TestSyncCleanupCancelsAPendingWarm(t *testing.T) {
	t.Parallel()
	block := make(chan struct{})
	f := &syncServer{}
	transcribe := f.start(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == syncWarmPath {
			select {
			case <-block:
			case <-r.Context().Done():
			}
			return
		}
		proxyTo(w, r, transcribe)
	}))
	t.Cleanup(func() { close(block); srv.Close() })
	svc := NewSyncSTT(SyncSTTConfig{APIKey: "k", BaseURL: srv.URL, SampleRate: 16000})
	runSyncPipeline(t, svc)
	svc.t.mu.Lock()
	defer svc.t.mu.Unlock()
	if svc.t.warmTask != nil {
		t.Error("the warm task was left behind")
	}
}

// proxyTo forwards r to the server at base and copies its answer back.
func proxyTo(w http.ResponseWriter, r *http.Request, base string) {
	req, err := http.NewRequestWithContext(r.Context(), r.Method, base+syncTranscribePath, r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	req.Header = r.Header.Clone()
	resp, err := http.DefaultClient.Do(req) //nolint:gosec // the target is the test's own server
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	defer func() { _ = resp.Body.Close() }()
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}
