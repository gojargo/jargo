package chat

import (
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/stt"
)

// runnerFor builds a transcriber pointed at srv inside a service of its own, as
// NewShapedSTT does, so its speaker runs and frames can be read.
func runnerFor(srv *httptest.Server, cfg STTConfig) *transcriber {
	cfg.APIKey, cfg.BaseURL = "k", srv.URL
	tr := newTranscriber(cfg, &http.Client{}, defaultSTTShaper{})
	tr.svc = stt.NewSegmentRunner("OpenAISTT", tr, 16000)
	return tr
}

// transcripts runs one segment through tr and returns the transcripts it
// yields.
func transcripts(t *testing.T, tr *transcriber) []*frames.TranscriptionFrame {
	t.Helper()
	var out []*frames.TranscriptionFrame
	for f := range tr.RunSTT(t.Context(), []byte{0, 0}, 16000) {
		switch f := f.(type) {
		case *frames.TranscriptionFrame:
			out = append(out, f)
		case *frames.ErrorFrame:
			t.Fatalf("error frame: %s", f.Error)
		}
	}
	return out
}

// replying stands in for /audio/transcriptions, answering every request with
// body.
func replying(t *testing.T, body string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestDiarizationModelRequestsSpeakerSegments(t *testing.T) {
	t.Parallel()
	srv, got := newSTTServer(t, "hello")
	transcribe(t, srv, STTConfig{APIKey: "k", Model: "gpt-4o-transcribe-diarize"}, []byte{0, 0}, 16000)
	if got.fields["response_format"] != "diarized_json" {
		t.Errorf("response_format = %q, want diarized_json", got.fields["response_format"])
	}
	if got.fields["chunking_strategy"] != "auto" {
		t.Errorf("chunking_strategy = %q, want auto", got.fields["chunking_strategy"])
	}
}

func TestDiarizedResponseEmitsOneFramePerSpeakerRun(t *testing.T) {
	t.Parallel()
	srv := replying(t, `{"duration":1.0,"task":"transcribe","text":"Hi there. How are you? Fine.","segments":[`+
		`{"id":"0","type":"transcript.text.segment","start":0,"end":0.5,"text":" Hi there.","speaker":"A"},`+
		`{"id":"1","type":"transcript.text.segment","start":0,"end":0.5,"text":" How are you?","speaker":"A"},`+
		`{"id":"2","type":"transcript.text.segment","start":0,"end":0.5,"text":" Fine.","speaker":"B"}]}`)
	overrides := &STTSettings{SpeakerFormat: settings.Set("{speaker}: {text}")}
	tr := runnerFor(srv, STTConfig{Model: "gpt-4o-transcribe-diarize", Settings: overrides})

	type run struct {
		speaker frames.TranscriptionSpeaker
		text    string
	}
	var got []run
	for _, f := range transcripts(t, tr) {
		if f.Speaker == nil {
			t.Fatalf("frame %q has no speaker", f.Text)
		}
		got = append(got, run{*f.Speaker, f.Text})
	}
	want := []run{
		{frames.TranscriptionSpeaker{Label: "A", Number: 1}, "A: Hi there. How are you?"},
		{frames.TranscriptionSpeaker{Label: "B", Number: 2}, "B: Fine."},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("runs = %+v, want %+v", got, want)
	}
}

// TestSegmentsWithoutSpeakersAreNotSplit checks Whisper's verbose segments,
// which carry no speaker, leave the result one unlabeled frame.
func TestSegmentsWithoutSpeakersAreNotSplit(t *testing.T) {
	t.Parallel()
	srv := replying(t, `{"text":"Hi there. Hello.","segments":[{"text":"Hi there."},{"text":"Hello."}]}`)
	got := transcripts(t, runnerFor(srv, STTConfig{Model: "whisper-1"}))
	if len(got) != 1 || got[0].Text != "Hi there. Hello." || got[0].Speaker != nil {
		t.Errorf("transcripts = %+v, want one unlabeled frame", got)
	}
	if got[0].Result == nil {
		t.Error("the transcript does not carry the response")
	}
}

// TestUpdatedSTTSettingsApplyToTheNextRequest checks a change made while the
// pipeline runs reaches the request that follows it.
func TestUpdatedSTTSettingsApplyToTheNextRequest(t *testing.T) {
	t.Parallel()
	srv, got := newSTTServer(t, "ok")
	tr := newTranscriber(STTConfig{APIKey: "k", BaseURL: srv.URL, Model: defaultSTTModel},
		&http.Client{}, defaultSTTShaper{})
	delta := &STTSettings{
		Prompt:   settings.Set("a product demo"),
		Keywords: settings.Set([]string{"jargo"}),
	}
	delta.Model = settings.Set("whisper-1")
	delta.Language = settings.Set("de")
	if _, err := settings.Apply(tr.Settings(), delta); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if _, err := tr.Transcribe(t.Context(), []byte{0, 0}, 16000); err != nil {
		t.Fatalf("Transcribe: %v", err)
	}
	if got.fields["model"] != "whisper-1" || got.fields["language"] != "de" || got.fields["prompt"] != "a product demo" {
		t.Errorf("fields = %v, want the updated model, language and prompt", got.fields)
	}
	if !slices.Equal(got.lists["keywords[]"], []string{"jargo"}) {
		t.Errorf("keywords = %q, want the updated list", got.lists["keywords[]"])
	}
	if tr.Metadata().Model != "whisper-1" {
		t.Errorf("Metadata().Model = %q, want the updated model", tr.Metadata().Model)
	}
}

// TestUpdatedTTSSettingsApplyToTheNextRequest checks a change made while the
// pipeline runs reaches the request that follows it.
func TestUpdatedTTSSettingsApplyToTheNextRequest(t *testing.T) {
	t.Parallel()
	srv, _, body := newTTSServer(t, []byte{0, 0})
	s := newSynthesizer(TTSConfig{APIKey: "k", BaseURL: srv.URL, Model: defaultTTSModel, Voice: "alloy"}, &http.Client{})
	delta := &TTSSettings{Instructions: settings.Set("sound cheerful"), Speed: settings.Set(1.5)}
	delta.Voice = settings.Set("nova")
	if _, err := settings.Apply(s.Settings(), delta); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if err := s.RunTTS(t.Context(), "hi", "", func(frames.Frame) error { return nil }); err != nil {
		t.Fatalf("RunTTS: %v", err)
	}
	if (*body)["voice"] != "nova" || (*body)["instructions"] != "sound cheerful" || (*body)["speed"] != 1.5 {
		t.Errorf("body = %v, want the updated voice, instructions and speed", *body)
	}
}
