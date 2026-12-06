package cartesia

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/providertest"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/tts"
)

// httpTTSRequest is what the fake synthesis endpoint saw.
type httpTTSRequest struct {
	header http.Header
	path   string
	body   map[string]any
}

// httpTTSServer answers every synthesis with pcm, and records what it was asked.
func httpTTSServer(t *testing.T, status int, pcm []byte) (base string, seen func() *httpTTSRequest) {
	t.Helper()
	got := make(chan *httpTTSRequest, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		req := &httpTTSRequest{header: r.Header.Clone(), path: r.URL.Path, body: map[string]any{}}
		if err := json.NewDecoder(r.Body).Decode(&req.body); err != nil {
			t.Errorf("decoding the synthesis request: %v", err)
		}
		select {
		case got <- req:
		default:
		}
		w.WriteHeader(status)
		_, _ = w.Write(pcm)
	}))
	t.Cleanup(srv.Close)
	return srv.URL, func() *httpTTSRequest {
		select {
		case r := <-got:
			return r
		default:
			return nil
		}
	}
}

// collectHTTP runs one synthesis and returns the PCM it produced.
func collectHTTP(t *testing.T, s *httpSynthesizer, text string) []byte {
	t.Helper()
	var pcm []byte
	err := s.RunTTS(context.Background(), text, "", func(f frames.Frame) error {
		if af, ok := f.(*frames.TTSAudioRawFrame); ok {
			pcm = append(pcm, af.Audio...)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("RunTTS: %v", err)
	}
	return pcm
}

// httpTTSConfig is a config pointed at base with every default filled in the way
// NewHTTPTTS fills them, so the request under test is the real one.
func httpTTSConfig(base string) HTTPTTSConfig {
	return HTTPTTSConfig{
		APIKey:     "test-key",
		VoiceID:    testVoiceID,
		BaseURL:    base,
		Version:    defaultVersion,
		Model:      defaultModel,
		SampleRate: 24000,
		Encoding:   defaultEncoding,
		Container:  defaultContainer,
		Client:     &http.Client{},
	}
}

// TestHTTPTTSConfigValidate pins what the service cannot be built without.
func TestHTTPTTSConfigValidate(t *testing.T) {
	t.Parallel()
	providertest.Configs(t, []providertest.ConfigCase{
		{Name: "missing key", Cfg: HTTPTTSConfig{VoiceID: testVoiceID}, Valid: false},
		{Name: "missing voice", Cfg: HTTPTTSConfig{APIKey: "k"}, Valid: false},
		{Name: "key and voice", Cfg: HTTPTTSConfig{APIKey: "k", VoiceID: testVoiceID}, Valid: true},
	})
}

// TestNewHTTPTTS checks the constructor returns a service under the label that
// identifies it in logs, metrics and traces.
func TestNewHTTPTTS(t *testing.T) {
	t.Parallel()
	providertest.Service(t, "CartesiaHTTPTTS",
		NewHTTPTTS(HTTPTTSConfig{APIKey: "k", VoiceID: testVoiceID}))
}

// TestHTTPTTSRequestShape pins the request the service makes.
func TestHTTPTTSRequestShape(t *testing.T) {
	t.Parallel()
	want := []byte{0x11, 0x22, 0x33, 0x44}
	base, seen := httpTTSServer(t, http.StatusOK, want)

	s := newHTTPSynthesizer(httpTTSConfig(base))
	if got := collectHTTP(t, s, "hello there"); !slices.Equal(got, want) {
		t.Errorf("PCM = % x, want % x", got, want)
	}

	got := seen()
	if got == nil {
		t.Fatal("the endpoint saw no synthesis request")
	}
	if got.path != httpTTSPath {
		t.Errorf("path = %q, want %q", got.path, httpTTSPath)
	}
	if h := got.header.Get("X-API-Key"); h != "test-key" {
		t.Errorf("X-API-Key = %q, want the configured key", h)
	}
	if h := got.header.Get("Cartesia-Version"); h != defaultVersion {
		t.Errorf("Cartesia-Version = %q, want the pinned %q", h, defaultVersion)
	}
	if got.body["transcript"] != "hello there" {
		t.Errorf("transcript = %v, want the text to speak", got.body["transcript"])
	}
	if got.body["model_id"] != defaultModel {
		t.Errorf("model_id = %v, want %q", got.body["model_id"], defaultModel)
	}
	voice, _ := got.body["voice"].(map[string]any)
	if voice["mode"] != "id" || voice["id"] != testVoiceID {
		t.Errorf("voice = %v, want the configured voice in id mode", voice)
	}
	format, _ := got.body["output_format"].(map[string]any)
	if format["container"] != defaultContainer || format["encoding"] != defaultEncoding {
		t.Errorf("output_format = %v, want the raw PCM container", format)
	}
	if format["sample_rate"] != float64(24000) {
		t.Errorf("output_format.sample_rate = %v, want 24000", format["sample_rate"])
	}
	// Nothing optional was configured, so nothing optional is sent.
	// English unless told otherwise, as the service is built.
	if got.body["language"] != "en" {
		t.Errorf("language = %v, want en for an unset config", got.body["language"])
	}
	for _, f := range []string{"generation_config", "pronunciation_dict_id", "accent", "normalization"} {
		if _, present := got.body[f]; present {
			t.Errorf("%s was sent for an unset config: %v", f, got.body[f])
		}
	}
}

// TestHTTPTTSOptionalFields checks the language, generation config,
// pronunciation dictionary and accent are sent when they are set.
func TestHTTPTTSOptionalFields(t *testing.T) {
	t.Parallel()
	base, seen := httpTTSServer(t, http.StatusOK, []byte{1, 2})
	speed := 1.2
	cfg := httpTTSConfig(base)
	cfg.Language = language.French
	cfg.GenerationConfig = &GenerationConfig{Speed: &speed, Emotion: "excited"}
	cfg.PronunciationDictID = "dict-1"
	cfg.Accent = "british"
	cfg.Normalization = "off"
	collectHTTP(t, newHTTPSynthesizer(cfg), "hi")

	got := seen()
	if got.body["language"] != "fr" {
		t.Errorf("language = %v, want the base code fr", got.body["language"])
	}
	if got.body["pronunciation_dict_id"] != "dict-1" {
		t.Errorf("pronunciation_dict_id = %v", got.body["pronunciation_dict_id"])
	}
	if got.body["accent"] != "british" {
		t.Errorf("accent = %v, want british", got.body["accent"])
	}
	if got.body["normalization"] != "off" {
		t.Errorf("normalization = %v, want off", got.body["normalization"])
	}
	gen, _ := got.body["generation_config"].(map[string]any)
	if gen["speed"] != 1.2 || gen["emotion"] != "excited" {
		t.Errorf("generation_config = %v, want the configured speed and emotion", gen)
	}
}

// TestHTTPTTSReportsAFailure checks a rejected request surfaces with the status
// and what the service said about it.
func TestHTTPTTSReportsAFailure(t *testing.T) {
	t.Parallel()
	base, _ := httpTTSServer(t, http.StatusUnauthorized, []byte("invalid api key"))
	s := newHTTPSynthesizer(httpTTSConfig(base))

	err := s.RunTTS(context.Background(), "hi", "", func(frames.Frame) error { return nil })
	if err == nil {
		t.Fatal("RunTTS() = nil error for a rejected request")
	}
	if !strings.Contains(err.Error(), "invalid api key") {
		t.Errorf("error = %v, want it to carry what the service said", err)
	}
}

// TestHTTPTTSSettingsReachTheRequest checks a changed setting goes out on the
// next synthesis rather than the value the service was built with, as it does
// on the WebSocket service.
func TestHTTPTTSSettingsReachTheRequest(t *testing.T) {
	t.Parallel()
	base, seen := httpTTSServer(t, http.StatusOK, []byte{1, 2})
	s := newHTTPSynthesizer(httpTTSConfig(base))
	if _, ok := any(s).(tts.SettingsHolder); !ok {
		t.Fatal("the HTTP synthesizer holds no settings for an update to change")
	}
	s.live.Voice = settings.Set("voice-2")
	s.live.Model = settings.Set("sonic-3.5")
	s.live.Language = settings.Set(s.ServiceLanguage(language.GermanCH))
	s.live.Accent = settings.Set("british")

	collectHTTP(t, s, "hallo")

	got := seen().body
	if voice, _ := got["voice"].(map[string]any); voice["id"] != "voice-2" {
		t.Errorf("voice = %v, want the updated one", got["voice"])
	}
	if got["model_id"] != "sonic-3.5" || got["language"] != "de" || got["accent"] != "british" {
		t.Errorf("request = %v, want the updated model, language and accent", got)
	}
	if m := s.Metadata(); m.Model != "sonic-3.5" || m.VoiceID != "voice-2" {
		t.Errorf("Metadata() = %+v, want the updated model and voice", m)
	}
}

// TestTheRatesFollowThePipelineByDefault checks both services, configured with
// no rate, ask Cartesia for the rate the service resolved from the pipeline.
func TestTheRatesFollowThePipelineByDefault(t *testing.T) {
	h := newHTTPSynthesizer(HTTPTTSConfig{APIKey: "k"})
	_, w := newTTS(Config{APIKey: "k"})
	if h.SampleRate() != 0 || w.SampleRate() != 0 {
		t.Fatalf("SampleRate() = %d and %d, want 0 for the pipeline's rate", h.SampleRate(), w.SampleRate())
	}
	h.SetSampleRate(16000)
	w.SetSampleRate(16000)
	httpFormat, _ := h.payload("hi")["output_format"].(map[string]any)
	if got := httpFormat["sample_rate"]; got != 16000 {
		t.Errorf("HTTP sample_rate = %v, want the resolved 16000", got)
	}
	wsFormat, _ := w.request("hi", "c", false)["output_format"].(map[string]any)
	if got := wsFormat["sample_rate"]; got != 16000 {
		t.Errorf("WebSocket sample_rate = %v, want the resolved 16000", got)
	}
}
