package sarvam

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gojargo/jargo/audio"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/providertest"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/workers"
)

// restRequest is one request the fake REST endpoint received.
type restRequest struct {
	fields      map[string]string
	file        []byte
	filename    string
	contentType string
	key         string
}

// restServer is a fake Sarvam REST endpoint answering each request with the
// next of its replies, the last one repeated; a reply that is an int is
// answered as that status.
type restServer struct {
	replies []any

	mu       sync.Mutex
	requests []restRequest
}

func (f *restServer) start(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/speech-to-text" {
			http.NotFound(w, r)
			return
		}
		req := restRequest{fields: map[string]string{}, key: r.Header.Get("api-subscription-key")}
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
			if part.FormName() == "file" {
				req.file, req.filename, req.contentType = data, part.FileName(), part.Header.Get("Content-Type")
				continue
			}
			req.fields[part.FormName()] = string(data)
		}
		f.mu.Lock()
		n := len(f.requests)
		f.requests = append(f.requests, req)
		reply := f.replies[min(n, len(f.replies)-1)]
		f.mu.Unlock()
		if status, ok := reply.(int); ok {
			http.Error(w, `{"error":{"message":"piece failed"}}`, status)
			return
		}
		_ = json.NewEncoder(w).Encode(reply)
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

func (f *restServer) got() []restRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]restRequest(nil), f.requests...)
}

func restReply(transcript, code string) map[string]any {
	m := map[string]any{"request_id": "r", "transcript": transcript}
	if code != "" {
		m["language_code"] = code
	}
	return m
}

// httpSTTFor builds a transcriber for the fake.
func httpSTTFor(t *testing.T, f *restServer, cfg HTTPSTTConfig) *httpTranscriber {
	t.Helper()
	cfg.APIKey = "test-key"
	cfg.URL = f.start(t)
	_, tr := buildHTTPSTT(cfg)
	return tr
}

// runHTTPSTT transcribes pcm, 8 kHz, and returns what the run yielded.
func runHTTPSTT(tr *httpTranscriber, seconds float64) []frames.Frame {
	wav := audio.PCMToWAV(make([]byte, int(seconds*8000)*2), 8000, 1)
	var out []frames.Frame
	for f := range tr.RunSTT(context.Background(), wav, 8000) {
		out = append(out, f)
	}
	return out
}

func onlyTranscript(t *testing.T, fs []frames.Frame) *frames.TranscriptionFrame {
	t.Helper()
	if len(fs) != 1 {
		t.Fatalf("yielded %v, want one transcript", fs)
	}
	tf, ok := fs[0].(*frames.TranscriptionFrame)
	if !ok {
		t.Fatalf("yielded %T, want a transcript", fs[0])
	}
	return tf
}

// TestHTTPSTTConfigValidate pins the models and modes the REST service takes:
// the same as the WebSocket one.
func TestHTTPSTTConfigValidate(t *testing.T) {
	t.Parallel()
	providertest.Configs(t, []providertest.ConfigCase{
		{Name: "missing API key", Cfg: HTTPSTTConfig{}, Valid: false},
		{Name: "API key only", Cfg: HTTPSTTConfig{APIKey: "k"}, Valid: true},
		{Name: "saaras:v3", Cfg: HTTPSTTConfig{APIKey: "k", Model: "saaras:v3"}, Valid: true},
		{Name: "saaras:v4", Cfg: HTTPSTTConfig{APIKey: "k", Model: "saaras:v4"}, Valid: true},
		{Name: "sunset model", Cfg: HTTPSTTConfig{APIKey: "k", Model: "saarika:v2.5"}, Valid: false},
		{Name: "codemix", Cfg: HTTPSTTConfig{APIKey: "k", Mode: "codemix"}, Valid: true},
		{Name: "unknown mode", Cfg: HTTPSTTConfig{APIKey: "k", Mode: "shout"}, Valid: false},
	})
	providertest.Service(t, "SarvamHTTPSTT", NewHTTPSTT(HTTPSTTConfig{APIKey: "k"}))
}

// TestHTTPSTTDefaults checks an unconfigured service uses the latest model in
// transcribe mode, with the language left to Sarvam.
func TestHTTPSTTDefaults(t *testing.T) {
	t.Parallel()
	for _, model := range []string{"", "saaras:v3", "saaras:v4"} {
		_, tr := buildHTTPSTT(HTTPSTTConfig{APIKey: "k", Model: model})
		if tr.cfg.Mode != "transcribe" {
			t.Errorf("%q: mode = %q, want transcribe", model, tr.cfg.Mode)
		}
		want := model
		if want == "" {
			want = "saaras:v4"
		}
		if got := tr.live.Model.Or(""); got != want {
			t.Errorf("model = %q, want %q", got, want)
		}
	}
}

// TestHTTPSTTYieldsTheTranscription checks a segment is sent as a WAV file with
// the model, the mode and Sarvam's auto-detect language, and its transcript
// comes back in the language Sarvam detected, with the answer on it.
func TestHTTPSTTYieldsTheTranscription(t *testing.T) {
	t.Parallel()
	f := &restServer{replies: []any{restReply("मेरा ऑर्डर कहाँ है", "hi-IN")}}
	tr := httpSTTFor(t, f, HTTPSTTConfig{Model: "saaras:v3"})

	tf := onlyTranscript(t, runHTTPSTT(tr, 1))
	if tf.Text != "मेरा ऑर्डर कहाँ है" || tf.Language != string(language.HindiIN) {
		t.Errorf("transcript = %q in %q", tf.Text, tf.Language)
	}
	if raw, ok := tf.Result.(map[string]any); !ok || raw["request_id"] != "r" {
		t.Errorf("result = %v, want Sarvam's answer", tf.Result)
	}
	req := f.got()[0]
	if !strings.HasSuffix(req.filename, ".wav") || req.contentType != "audio/wav" ||
		!strings.HasPrefix(string(req.file), "RIFF") {
		t.Errorf("file %q of %q, want a WAV file", req.filename, req.contentType)
	}
	want := map[string]string{"model": "saaras:v3", "mode": "transcribe", "language_code": "unknown"}
	if !reflect.DeepEqual(req.fields, want) {
		t.Errorf("fields = %v, want %v", req.fields, want)
	}
	if req.key != "test-key" {
		t.Errorf("api-subscription-key = %q", req.key)
	}
}

// TestHTTPSTTSendsTheConfiguredLanguageAndMode checks a configured language and
// mode are sent, Odia under Sarvam's own code, and no keyterms when none were
// given.
func TestHTTPSTTSendsTheConfiguredLanguageAndMode(t *testing.T) {
	t.Parallel()
	f := &restServer{replies: []any{restReply("hello", "en-IN")}}
	tr := httpSTTFor(t, f, HTTPSTTConfig{Mode: "translate", Language: language.EnglishIN})
	tf := onlyTranscript(t, runHTTPSTT(tr, 1))
	want := map[string]string{"model": "saaras:v4", "mode": "translate", "language_code": "en-IN"}
	if got := f.got()[0].fields; !reflect.DeepEqual(got, want) {
		t.Errorf("fields = %v, want %v", got, want)
	}
	if tf.Language != string(language.EnglishIN) {
		t.Errorf("language = %q, want en-IN", tf.Language)
	}

	f = &restServer{replies: []any{restReply("ନମସ୍କାର", "od-IN")}}
	tr = httpSTTFor(t, f, HTTPSTTConfig{Language: language.OdiaIN})
	tf = onlyTranscript(t, runHTTPSTT(tr, 1))
	if got := f.got()[0].fields["language_code"]; got != "od-IN" {
		t.Errorf("Odia is sent as %q, want od-IN", got)
	}
	if tf.Language != string(language.OdiaIN) {
		t.Errorf("language = %q, want or-IN", tf.Language)
	}
}

// TestHTTPSTTSendsKeyterms checks the keyterms go out as one form field
// holding a JSON array.
func TestHTTPSTTSendsKeyterms(t *testing.T) {
	t.Parallel()
	f := &restServer{replies: []any{restReply("hello", "")}}
	runHTTPSTT(httpSTTFor(t, f, HTTPSTTConfig{Keyterms: []string{"Sarvam", "New Delhi"}}), 1)
	var got []string
	if err := json.Unmarshal([]byte(f.got()[0].fields["keyterms"]), &got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, []string{"Sarvam", "New Delhi"}) {
		t.Errorf("keyterms = %v", got)
	}
}

// TestHTTPSTTSendsAShortSegmentWhole checks a segment within the limit is one
// request.
func TestHTTPSTTSendsAShortSegmentWhole(t *testing.T) {
	t.Parallel()
	f := &restServer{replies: []any{restReply("hello", "")}}
	runHTTPSTT(httpSTTFor(t, f, HTTPSTTConfig{}), 30)
	if reqs := f.got(); len(reqs) != 1 || wavSeconds(reqs[0].file) != 30 {
		t.Errorf("requests = %d, want one of 30 s", len(reqs))
	}
}

// wavSeconds is how long a 16-bit mono 8 kHz WAV file plays.
func wavSeconds(wav []byte) float64 { return float64(len(wav)-44) / 2 / 8000 }

// TestHTTPSTTSplitsALongSegment checks a segment over the limit is sent in
// pieces, whose transcripts are joined into one, in the language detected.
func TestHTTPSTTSplitsALongSegment(t *testing.T) {
	t.Parallel()
	f := &restServer{replies: []any{
		restReply("first part", "hi-IN"), restReply("second part", "hi-IN"), restReply("end", ""),
	}}
	tf := onlyTranscript(t, runHTTPSTT(httpSTTFor(t, f, HTTPSTTConfig{}), 65))

	var lengths []float64
	for _, r := range f.got() {
		lengths = append(lengths, wavSeconds(r.file))
	}
	if !reflect.DeepEqual(lengths, []float64{30, 30, 5}) {
		t.Errorf("pieces = %v s, want 30, 30 and 5", lengths)
	}
	if tf.Text != "first part second part end" || tf.Language != string(language.HindiIN) {
		t.Errorf("transcript = %q in %q", tf.Text, tf.Language)
	}
	if raws, ok := tf.Result.([]any); !ok || len(raws) != 3 {
		t.Errorf("result = %v, want the three answers", tf.Result)
	}
}

// TestHTTPSTTFailedPieceYieldsAnError checks a piece that fails fails the
// segment.
func TestHTTPSTTFailedPieceYieldsAnError(t *testing.T) {
	t.Parallel()
	f := &restServer{replies: []any{restReply("first part", ""), http.StatusInternalServerError}}
	got := runHTTPSTT(httpSTTFor(t, f, HTTPSTTConfig{}), 45)
	if len(got) != 1 {
		t.Fatalf("yielded %v, want one error", got)
	}
	ef, ok := got[0].(*frames.ErrorFrame)
	if !ok || !strings.Contains(ef.Error, "piece failed") || !errors.Is(ef.Err, errHTTPSTTStatus) {
		t.Errorf("yielded %v, want the failure", got[0])
	}
}

// TestHTTPSTTLanguageLabel checks the language a transcript carries: the one
// Sarvam detected over the configured one, none when nothing was detected
// with detection configured, and none for a code with no mapping, warned
// about once.
func TestHTTPSTTLanguageLabel(t *testing.T) {
	t.Parallel()
	f := &restServer{replies: []any{restReply("नमस्ते", "hi-IN")}}
	tf := onlyTranscript(t, runHTTPSTT(httpSTTFor(t, f, HTTPSTTConfig{Language: language.EnglishIN}), 1))
	if tf.Language != string(language.HindiIN) {
		t.Errorf("language = %q, want the detected hi-IN", tf.Language)
	}

	f = &restServer{replies: []any{restReply("नमस्ते", "")}}
	if tf := onlyTranscript(t, runHTTPSTT(httpSTTFor(t, f, HTTPSTTConfig{}), 1)); tf.Language != "" {
		t.Errorf("language = %q, want none", tf.Language)
	}

	f = &restServer{replies: []any{restReply("text", "xx-IN")}}
	tr := httpSTTFor(t, f, HTTPSTTConfig{})
	for range 2 {
		if tf := onlyTranscript(t, runHTTPSTT(tr, 1)); tf.Language != "" {
			t.Errorf("language = %q, want none", tf.Language)
		}
	}
	if !reflect.DeepEqual(tr.labels.warned, map[string]bool{"xx-IN": true}) {
		t.Errorf("warned about %v, want xx-IN once", tr.labels.warned)
	}
}

// TestHTTPSTTSkipsAnEmptyTranscript checks a segment with no words yields
// nothing.
func TestHTTPSTTSkipsAnEmptyTranscript(t *testing.T) {
	t.Parallel()
	f := &restServer{replies: []any{restReply("   ", "")}}
	if got := runHTTPSTT(httpSTTFor(t, f, HTTPSTTConfig{}), 1); len(got) != 0 {
		t.Errorf("yielded %v, want nothing", got)
	}
}

// TestHTTPSTTFailureYieldsAnError checks a refused request yields an error,
// classified by its status.
func TestHTTPSTTFailureYieldsAnError(t *testing.T) {
	t.Parallel()
	f := &restServer{replies: []any{http.StatusUnauthorized}}
	got := runHTTPSTT(httpSTTFor(t, f, HTTPSTTConfig{}), 1)
	if len(got) != 1 {
		t.Fatalf("yielded %v, want one error", got)
	}
	if ef, ok := got[0].(*frames.ErrorFrame); !ok || !strings.HasPrefix(ef.Error, "Sarvam HTTP STT error: ") {
		t.Errorf("yielded %v, want the failure", got[0])
	}
}

// TestHTTPSTTRejectsAnUnsupportedModelUpdate checks an update naming a model
// the REST endpoint does not offer is refused before it is applied.
func TestHTTPSTTRejectsAnUnsupportedModelUpdate(t *testing.T) {
	t.Parallel()
	_, tr := buildHTTPSTT(HTTPSTTConfig{APIKey: "k"})
	err := tr.PrepareSettings(&settings.STT{Model: settings.Set("saarika:v2.5")})
	if !errors.Is(err, errHTTPSTTModel) || !strings.Contains(err.Error(), "saaras:v3, saaras:v4") {
		t.Errorf("err = %v, want the allowed models named", err)
	}
	if err := tr.PrepareSettings(&settings.STT{Model: settings.Set("saaras:v3")}); err != nil {
		t.Errorf("err = %v for a supported model", err)
	}
}

// TestHTTPSTTModelChangeKeepsTheMode checks a new model is used from the next
// segment, in the mode the service was built with.
func TestHTTPSTTModelChangeKeepsTheMode(t *testing.T) {
	t.Parallel()
	f := &restServer{replies: []any{restReply("hello", "")}}
	tr := httpSTTFor(t, f, HTTPSTTConfig{Mode: "codemix", Model: "saaras:v3"})
	if _, err := settings.Apply(tr.live, &settings.STT{Model: settings.Set("saaras:v4")}); err != nil {
		t.Fatal(err)
	}
	runHTTPSTT(tr, 1)
	if fields := f.got()[0].fields; fields["model"] != "saaras:v4" || fields["mode"] != "codemix" {
		t.Errorf("fields = %v, want saaras:v4 in codemix", fields)
	}
}

// TestHTTPSTTPipelineEmitsAFinalizedTranscription checks a segment the VAD
// delimits comes back as one finalized transcript, with its usage ahead of it.
func TestHTTPSTTPipelineEmitsAFinalizedTranscription(t *testing.T) {
	t.Parallel()
	f := &restServer{replies: []any{restReply("chai aur samosa", "hi-IN")}}
	svc := NewHTTPSTT(HTTPSTTConfig{APIKey: "k", URL: f.start(t), SampleRate: 16000})

	var mu sync.Mutex
	var down []frames.Frame
	task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{
		IdleTimeout: -1, Params: pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(true)},
		ReachedDownstreamFilter: pipeline.AnyFrame,
	})
	event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, fr frames.Frame) {
		mu.Lock()
		down = append(down, fr)
		mu.Unlock()
	})
	done := make(chan error, 1)
	go func() { done <- task.Run(context.Background(), workers.Params{}) }()
	task.QueueFrame(frames.NewVADUserStartedSpeakingFrame(0, time.Now()))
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
	transcript := -1
	for i, fr := range down {
		if tf, ok := fr.(*frames.TranscriptionFrame); ok {
			if transcript >= 0 || tf.Text != "chai aur samosa" || !tf.Finalized {
				t.Errorf("transcript %v, want one finalized", tf)
			}
			transcript = i
		}
	}
	if transcript < 0 {
		t.Fatal("no transcript")
	}
	if !rtUsageBefore(down, transcript) {
		t.Error("no usage was reported ahead of the transcript")
	}
}
