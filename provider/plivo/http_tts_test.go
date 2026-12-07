package plivo

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"sync"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/service/settings"
)

// errBodyBroken is a response body that breaks off.
//
//nolint:gochecknoglobals // sentinel error
var errBodyBroken = errors.New("response payload is not completed")

// fakeBatch is a fake Batch API: the test audio in two pieces that split a
// sample, or a refusal.
type fakeBatch struct {
	mu       sync.Mutex
	requests []batchRequest
	status   int
	body     []byte
	// bodyError breaks the body off between the two pieces of audio.
	bodyError error
}

type batchRequest struct {
	url    string
	header http.Header
	body   map[string]any
}

func (b *fakeBatch) RoundTrip(req *http.Request) (*http.Response, error) {
	raw, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}
	var body map[string]any
	if err := json.Unmarshal(raw, &body); err != nil {
		return nil, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.requests = append(b.requests, batchRequest{req.URL.String(), req.Header.Clone(), body})
	header := http.Header{}
	header.Set(headerAPIID, cmpOr(req.Header.Get("client-ref"), "plivo")+"-api-2")
	status := b.status
	if status == 0 {
		status = http.StatusOK
	}
	var respBody io.Reader = &pieces{parts: [][]byte{testAudio[:481], testAudio[481:]}, err: b.bodyError}
	if status != http.StatusOK {
		respBody = bytes.NewReader(b.body)
	}
	return &http.Response{StatusCode: status, Header: header, Body: io.NopCloser(respBody), Request: req}, nil
}

// pieces reads its parts one at a time, failing with err after the first when
// err is set.
type pieces struct {
	parts [][]byte
	err   error
	read  int
}

func (p *pieces) Read(buf []byte) (int, error) {
	if p.read == 1 && p.err != nil {
		return 0, p.err
	}
	if p.read >= len(p.parts) {
		return 0, io.EOF
	}
	n := copy(buf, p.parts[p.read])
	p.read++
	return n, nil
}

func newTestHTTPTTS(b *fakeBatch, cfg HTTPTTSConfig) *HTTPTTSService {
	cfg.AuthID, cfg.AuthToken, cfg.Voice = "MA_TEST", "secret", "test-voice"
	cfg.HTTPClient = &http.Client{Transport: b}
	return NewHTTPTTS(cfg)
}

func TestBatchRequestPostsTheTextAndSettings(t *testing.T) {
	logged := captureLogs(t)
	fake := &fakeBatch{}
	svc := newTestHTTPTTS(fake, HTTPTTSConfig{ClientRef: "call-42", SampleRate: 16000})
	delta := &TTSSettings{Seed: settings.Set(0), Continuation: settings.Set(false)}
	delta.Language = settings.Set(string(language.HindiIN))

	res := run(t, pipeline.Params{}, svc.Base, []frames.Frame{
		frames.NewTTSUpdateSettingsFrame(delta), frames.NewTTSSpeakFrame("Hello."),
	})

	if len(fake.requests) != 1 {
		t.Fatalf("%d requests", len(fake.requests))
	}
	r := fake.requests[0]
	if r.url != "https://api.plivo.com/v1/Account/MA_TEST/TTS" {
		t.Errorf("url = %q", r.url)
	}
	want := "Basic " + base64.StdEncoding.EncodeToString([]byte("MA_TEST:secret"))
	if r.header.Get("Authorization") != want || r.header.Get("client-ref") != "call-42" {
		t.Errorf("headers = %v", r.header)
	}
	body := map[string]any{
		"text": "Hello.", "model_id": "koyal-v1", "voice_id": "test-voice", "language": "hi", "seed": 0,
		"continuation":  false,
		"output_format": map[string]any{"container": "raw", "encoding": "pcm_s16le", "sample_rate": 16000},
	}
	if !jsonEqual(r.body, body) {
		t.Errorf("body = %v, want %v", r.body, body)
	}
	if got := audioOf(res.down); !bytes.Equal(got, testAudio) {
		t.Errorf("played %d bytes", len(got))
	}
	request := typeNames(res.down, func(f frames.Frame) bool {
		return is[*frames.TTSStartedFrame](f) || is[*frames.TTSAudioRawFrame](f) ||
			is[*frames.TTSTextFrame](f) || is[*frames.TTSStoppedFrame](f)
	})
	wantTypes := []string{
		"*frames.TTSStartedFrame", "*frames.TTSAudioRawFrame", "*frames.TTSAudioRawFrame",
		"*frames.TTSTextFrame", "*frames.TTSStoppedFrame",
	}
	if !slices.Equal(request, wantTypes) {
		t.Errorf("frames = %v, want %v", request, wantTypes)
	}
	if got := texts(res.down); !slices.Equal(got, []string{"Hello."}) {
		t.Errorf("texts = %q", got)
	}
	if errs := errorsAbout(res.up, ""); len(errs) != 0 {
		t.Errorf("errors = %v", errs)
	}
	if !logged.contains("Plivo API ID call-42-api-2") {
		t.Error("the API ID was not logged")
	}
}

// A body that breaks off or times out plays the audio that came, then reports
// one error.
func TestBatchStreamFailureIsReported(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		err  error
	}{{"ends early", errBodyBroken}, {"times out", context.DeadlineExceeded}} {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeBatch{bodyError: tc.err}
			svc := newTestHTTPTTS(fake, HTTPTTSConfig{})

			res := run(t, pipeline.Params{}, svc.Base, []frames.Frame{frames.NewTTSSpeakFrame("Hello.")})

			if got := audioOf(res.down); !bytes.Equal(got, testAudio[:480]) {
				t.Errorf("played %d bytes, want 480", len(got))
			}
			if n := len(errorsAbout(res.up, "Plivo request or audio stream failed")); n != 1 {
				t.Errorf("%d errors: %v", n, errorsAbout(res.up, ""))
			}
		})
	}
}

func TestBatchErrorResponse(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		status   int
		body     []byte
		reported string
	}{
		{"the API", 404, []byte(`{"code": "voice_not_found"}`), `{"code": "voice_not_found"}`},
		{"a proxy's page, not UTF-8", 502, []byte("Passerelle incorrecte \xe9"), "Passerelle incorrecte �"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeBatch{status: tc.status, body: tc.body}
			svc := newTestHTTPTTS(fake, HTTPTTSConfig{})

			res := run(t, pipeline.Params{}, svc.Base, []frames.Frame{frames.NewTTSSpeakFrame("Hello.")})

			want := []string{"Plivo error (status " + itoa(tc.status) + "): " + tc.reported}
			if got := errorsAbout(res.up, "Plivo error"); !slices.Equal(got, want) {
				t.Errorf("errors = %q, want %q", got, want)
			}
			if n := len(ofType[*frames.TTSAudioRawFrame](res.down)); n != 0 {
				t.Errorf("%d audio frames", n)
			}
		})
	}
}

func itoa(n int) string {
	b, _ := json.Marshal(n)
	return string(b)
}

// With no rate configured, both services ask Plivo for the pipeline's output
// rate.
func TestTheRatesFollowThePipelineByDefault(t *testing.T) {
	t.Parallel()
	params := pipeline.Params{AudioOutSampleRate: 16000}

	fake := &fakeBatch{}
	httpSvc := newTestHTTPTTS(fake, HTTPTTSConfig{})
	run(t, params, httpSvc.Base, []frames.Frame{frames.NewTTSSpeakFrame("Hello.")})
	if len(fake.requests) != 1 {
		t.Fatalf("%d requests", len(fake.requests))
	}
	format, _ := fake.requests[0].body["output_format"].(map[string]any)
	if !jsonEqual(format["sample_rate"], 16000) {
		t.Errorf("HTTP sample_rate = %v, want the pipeline's 16000", format["sample_rate"])
	}

	p := newFakePlivo(t)
	wsSvc, _ := newTestTTS(p, TTSConfig{})
	run(t, params, wsSvc, llmResponse(true, "Hello."))
	sent := p.sentMessages()
	if len(sent) == 0 {
		t.Fatal("nothing was sent")
	}
	format, _ = sent[0]["output_format"].(map[string]any)
	if !jsonEqual(format["sample_rate"], 16000) {
		t.Errorf("WebSocket sample_rate = %v, want the pipeline's 16000", format["sample_rate"])
	}
}
