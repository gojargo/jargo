package deepgram

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/tts"
)

// fluxHTTPRequest is one request the fake Flux batch endpoint got.
type fluxHTTPRequest struct {
	query url.Values
	auth  string
	body  map[string]any
}

// fluxHTTPServer is a fake Flux TTS batch endpoint that records each request
// it gets and answers with pcm, split mid-sample the way an HTTP stream may.
func fluxHTTPServer(t *testing.T, pcm []byte) (string, func() []fluxHTTPRequest) {
	t.Helper()
	var mu sync.Mutex
	var captured []fluxHTTPRequest
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != fluxSpeakPath || r.Method != http.MethodPost {
			http.NotFound(w, r)
			return
		}
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		captured = append(captured, fluxHTTPRequest{r.URL.Query(), r.Header.Get("Authorization"), body})
		mu.Unlock()
		w.Header().Set("Content-Type", "audio/l16;rate=24000")
		_, _ = w.Write(pcm[:2047])
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		time.Sleep(10 * time.Millisecond)
		_, _ = w.Write(pcm[2047:])
	}))
	t.Cleanup(srv.Close)
	return srv.URL, func() []fluxHTTPRequest {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(captured)
	}
}

func fluxPCM() []byte { return bytes.Repeat([]byte{0x00, 0x01, 0x02, 0x03}, 1024) }

// The text goes to /v2/speak and the audio comes back as whole 16-bit samples.
func TestFluxHTTPTTSRequestsRawPCMFromV2Speak(t *testing.T) {
	t.Parallel()
	pcm := fluxPCM()
	base, captured := fluxHTTPServer(t, pcm)
	svc := NewFluxHTTPTTS(FluxHTTPTTSConfig{
		APIKey: "test-key", BaseURL: base, SampleRate: 24000, Voice: "flux-anjali-hi",
	})

	// Metrics on: the time to first audio is found by reading the audio as
	// 16-bit samples.
	down, up := runAuraPipeline(t, svc.Base, pipeline.Params{EnableUsageMetrics: new(false), EnableMetrics: new(true)},
		frames.NewTTSSpeakFrame("Hello from Flux."), 300*time.Millisecond)

	if errs := framesOf[*frames.ErrorFrame](append(down, up...)); len(errs) != 0 {
		t.Fatalf("errors = %v", errs)
	}
	requests := captured()
	if len(requests) != 1 {
		t.Fatalf("%d requests, want one", len(requests))
	}
	r := requests[0]
	if r.auth != "Token test-key" {
		t.Errorf("Authorization = %q", r.auth)
	}
	if len(r.body) != 1 || r.body["text"] != "Hello from Flux." {
		t.Errorf("body = %v", r.body)
	}
	want := url.Values{
		"model": {"flux-anjali-hi"}, "encoding": {"linear16"}, "sample_rate": {"24000"}, "container": {"none"},
	}
	if r.query.Encode() != want.Encode() {
		t.Errorf("query = %v, want %v", r.query, want)
	}

	audio := framesOf[*frames.TTSAudioRawFrame](down)
	if len(audio) == 0 {
		t.Fatal("no audio frames")
	}
	var joined []byte
	for _, f := range audio {
		if f.SampleRate != 24000 || len(f.Audio)%2 != 0 {
			t.Errorf("a frame at %d Hz holds %d bytes, want whole samples at 24000", f.SampleRate, len(f.Audio))
		}
		joined = append(joined, f.Audio...)
	}
	if !bytes.Equal(joined, pcm) {
		t.Errorf("audio = %d bytes, want the %d bytes sent, in order", len(joined), len(pcm))
	}
}

func TestFluxHTTPTTSSendsSettingsAsQueryParameters(t *testing.T) {
	t.Parallel()
	base, captured := fluxHTTPServer(t, fluxPCM())
	svc := NewFluxHTTPTTS(FluxHTTPTTSConfig{
		APIKey: "test-key", BaseURL: base, SampleRate: 16000,
		MipOptOut: new(true), Tag: []string{"evals", "caller voice"},
		Voice: "flux-alexis-en", Speed: new(1.1), Expressivity: new(-1), NormalizeVolume: new(false),
	})

	runAuraPipeline(t, svc.Base, pipeline.Params{}, frames.NewTTSSpeakFrame("Hello."), 300*time.Millisecond)

	requests := captured()
	if len(requests) == 0 {
		t.Fatal("no request")
	}
	q := requests[0].query
	for key, want := range map[string]string{
		"model": "flux-alexis-en", "sample_rate": "16000", "speed": "1.1",
		"expressivity": "-1", "normalize_volume": "false", "mip_opt_out": "true",
	} {
		if got := q.Get(key); got != want {
			t.Errorf("%s = %q, want %q", key, got, want)
		}
	}
	if got := q["tag"]; !slices.Equal(got, []string{"evals", "caller voice"}) {
		t.Errorf("tag = %v", got)
	}
}

func TestFluxHTTPTTSSettingsUpdateAppliesToTheNextRequest(t *testing.T) {
	t.Parallel()
	base, captured := fluxHTTPServer(t, fluxPCM())
	svc := NewFluxHTTPTTS(FluxHTTPTTSConfig{APIKey: "test-key", BaseURL: base, SampleRate: 24000})
	syn, _ := svc.Synthesizer().(*fluxHTTPSynthesizer).Settings().(*FluxTTSSettings)
	if syn.Model.Or("") != "flux-heather-en" {
		t.Fatalf("model = %q, want the default voice", syn.Model.Or(""))
	}

	update := &FluxTTSSettings{Speed: settings.Set(0.9)}
	update.Voice = settings.Set("flux-anjali-hi")
	runAuraPipeline(t, svc.Base, pipeline.Params{},
		frames.NewTTSSpeakFrame("First."), 300*time.Millisecond,
		frames.NewTTSUpdateSettingsFrame(update),
		frames.NewTTSSpeakFrame("Second."), 300*time.Millisecond)

	requests := captured()
	if len(requests) != 2 {
		t.Fatalf("%d requests, want two", len(requests))
	}
	first, second := requests[0].query.Get("model"), requests[1].query.Get("model")
	if first != "flux-heather-en" || second != "flux-anjali-hi" {
		t.Errorf("models = %q, %q", first, second)
	}
	if requests[0].query.Has("speed") || requests[1].query.Get("speed") != "0.9" {
		t.Errorf("speeds = %v, %v", requests[0].query["speed"], requests[1].query["speed"])
	}
	// Deepgram's model parameter is the voice, so metrics report the new voice.
	if syn.Model.Or("") != "flux-anjali-hi" {
		t.Errorf("model = %q, want the new voice", syn.Model.Or(""))
	}
}

// Deepgram's reason for refusing a request reaches the error frame.
func TestFluxHTTPTTSReportsARefusedRequest(t *testing.T) {
	t.Parallel()
	refusal := `{"err_code":"EXPRESSIVITY_OUT_OF_RANGE",` +
		`"err_msg":"'expressivity' must be between -2 and 2. Got: 5."}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(refusal))
	}))
	t.Cleanup(srv.Close)
	svc := NewFluxHTTPTTS(FluxHTTPTTSConfig{APIKey: "test-key", BaseURL: srv.URL, SampleRate: 24000})

	down, up := runAuraPipeline(t, svc.Base, pipeline.Params{}, frames.NewTTSSpeakFrame("Hello."), 300*time.Millisecond)

	errs := framesOf[*frames.ErrorFrame](append(down, up...))
	reported := slices.ContainsFunc(errs, func(f *frames.ErrorFrame) bool {
		return f.Err != nil && strings.Contains(f.Err.Error(), "400") && strings.Contains(f.Err.Error(), refusal)
	})
	if !reported {
		t.Errorf("no error frame carries the refusal: %v", errs)
	}
	if audio := framesOf[*frames.TTSAudioRawFrame](down); len(audio) != 0 {
		t.Errorf("%d audio frames for a refused request", len(audio))
	}
}

// The synthesis completes inside RunTTS, so the service reports its processing
// time.
func TestFluxHTTPTTSReportsProcessingMetrics(t *testing.T) {
	t.Parallel()
	if _, handsOff := any(&fluxHTTPSynthesizer{}).(tts.ContextSynthesizer); handsOff {
		t.Error("the HTTP synthesizer hands its audio off, want it synthesized inside RunTTS")
	}
}

// With no rate configured, Flux is asked for the one the service resolved from
// the pipeline.
func TestFluxHTTPTTSRateFollowsThePipelineByDefault(t *testing.T) {
	t.Parallel()
	s := newFluxHTTPSynthesizer(FluxHTTPTTSConfig{APIKey: "k"}.withDefaults())
	if s.SampleRate() != 0 {
		t.Fatalf("SampleRate() = %d, want 0 for the pipeline's rate", s.SampleRate())
	}
	s.SetSampleRate(16000)
	if got := s.speakQuery().Get("sample_rate"); got != "16000" {
		t.Errorf("sample_rate = %q, want the resolved 16000", got)
	}
}
