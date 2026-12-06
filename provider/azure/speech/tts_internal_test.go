package speech

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/language"
)

// ForceLocale wraps the text in SSML's <lang> element, which is what pins a
// multilingual voice to the configured language instead of the one it reads out
// of the text.
func TestSSMLForceLocale(t *testing.T) {
	t.Parallel()
	cfg := TTSConfig{
		APIKey: "k", Region: "eastus",
		Voice: "en-US-EmmaMultilingualNeural", Language: language.Language("fr-FR"),
		ForceLocale: true,
	}
	s := &ttsSynthesizer{cfg: cfg}

	doc := s.ssml("bonjour")
	if want := "<lang xml:lang='fr-FR'>bonjour</lang>"; !strings.Contains(string(doc), want) {
		t.Errorf("ssml is missing %s:\n%s", want, doc)
	}
}

// Without it the text is spoken as it is, leaving a multilingual voice to read
// the language out of the text.
func TestSSMLWithoutForceLocale(t *testing.T) {
	t.Parallel()
	s := &ttsSynthesizer{cfg: TTSConfig{
		APIKey: "k", Region: "eastus",
		Voice: "en-US-EmmaMultilingualNeural", Language: language.Language("fr-FR"),
	}}

	doc := s.ssml("bonjour")
	if strings.Contains(string(doc), "<lang") {
		t.Errorf("ssml pins the locale without being asked to:\n%s", doc)
	}
	if !strings.Contains(string(doc), ">bonjour<") {
		t.Errorf("ssml lost the text:\n%s", doc)
	}
}

// TestSSMLEffect checks the audio effect processor reaches the <voice> element,
// which is what compensates for the playback distortion of the device the audio
// is bound for.
func TestSSMLEffect(t *testing.T) {
	t.Parallel()
	s := &ttsSynthesizer{cfg: TTSConfig{
		Voice:  "en-US-JennyNeural",
		Effect: "eq_telecomhp8k",
	}}

	doc := s.ssml("hello")
	if want := "<voice name='en-US-JennyNeural' effect='eq_telecomhp8k'>"; !strings.Contains(string(doc), want) {
		t.Errorf("ssml is missing %s:\n%s", want, doc)
	}
}

// TestSSMLWithoutEffect checks the attribute is left off rather than sent empty
// when no effect was asked for.
func TestSSMLWithoutEffect(t *testing.T) {
	t.Parallel()
	s := &ttsSynthesizer{cfg: TTSConfig{Voice: "en-US-JennyNeural"}}

	doc := s.ssml("hello")
	if strings.Contains(string(doc), "effect=") {
		t.Errorf("ssml carries an effect nobody asked for:\n%s", doc)
	}
}

// TestTheTTSRatesFollowThePipelineByDefault checks both services, configured
// with no rate, ask Azure for audio at the rate the service resolved from the
// pipeline.
func TestTheTTSRatesFollowThePipelineByDefault(t *testing.T) {
	t.Parallel()
	formats := make(chan string, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		formats <- r.Header.Get("X-Microsoft-OutputFormat")
	}))
	t.Cleanup(srv.Close)

	h, _ := buildTTS(TTSConfig{APIKey: "k", Host: srv.URL}).Synthesizer().(*ttsSynthesizer)
	_, rt := newRealtimeTTS(RealtimeTTSConfig{APIKey: "k", Region: "eastus"})
	if h.SampleRate() != 0 || rt.SampleRate() != 0 {
		t.Fatalf("SampleRate() = %d and %d, want 0 for the pipeline's rate", h.SampleRate(), rt.SampleRate())
	}
	h.SetSampleRate(16000)
	rt.SetSampleRate(16000)

	if err := h.RunTTS(t.Context(), "hi", "c", func(frames.Frame) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if format := <-formats; format != "raw-16khz-16bit-mono-pcm" {
		t.Errorf("HTTP output format = %q, want the resolved 16 kHz", format)
	}
	if rt.speech.outputFormat != "raw-16khz-16bit-mono-pcm" || rt.speech.bytesPerSecond != 32000 {
		t.Errorf("realtime output = %q at %d bytes/s, want the resolved 16 kHz",
			rt.speech.outputFormat, rt.speech.bytesPerSecond)
	}
}
