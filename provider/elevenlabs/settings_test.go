package elevenlabs

import (
	"context"
	"encoding/json"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/settings"
)

// resultServer stands in for /v1/speech-to-text, replying with result and
// recording the form fields of the last request.
func resultServer(t *testing.T, result map[string]any) (*httptest.Server, *map[string][]string) {
	t.Helper()
	fields := map[string][]string{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, params, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
		mr := multipart.NewReader(r.Body, params["boundary"])
		for {
			part, err := mr.NextPart()
			if err != nil {
				break
			}
			body, _ := io.ReadAll(part)
			if part.FormName() != "file" {
				fields[part.FormName()] = append(fields[part.FormName()], string(body))
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(result)
	}))
	t.Cleanup(srv.Close)
	return srv, &fields
}

// segmentTranscripts runs one segment through a batch service and returns the
// transcripts it yielded.
func segmentTranscripts(t *testing.T, cfg STTConfig) []*frames.TranscriptionFrame {
	t.Helper()
	cfg.APIKey = "test-key"
	var out []*frames.TranscriptionFrame
	for f := range NewSTT(cfg).RunSTT()(t.Context(), make([]byte, 320), 16000) {
		switch f := f.(type) {
		case *frames.TranscriptionFrame:
			out = append(out, f)
		case *frames.ErrorFrame:
			t.Fatalf("the segment failed: %v", f.Error)
		}
	}
	return out
}

func TestSTTDiarizedSegmentEmitsOneFramePerSpeakerRun(t *testing.T) {
	srv, fields := resultServer(t, map[string]any{
		"text":          "Hi there. Hello.",
		"language_code": "eng",
		"words": []map[string]any{
			{"text": "Hi", "type": "word", "speaker_id": "speaker_0"},
			{"text": " ", "type": "spacing"},
			{"text": "there.", "type": "word", "speaker_id": "speaker_0"},
			{"text": " ", "type": "spacing"},
			{"text": "Hello.", "type": "word", "speaker_id": "speaker_1"},
		},
	})
	on := true

	got := segmentTranscripts(t, STTConfig{BaseURL: srv.URL, Diarize: &on, SpeakerFormat: "{speaker}: {text}"})

	if v := (*fields)["diarize"]; !slices.Equal(v, []string{"true"}) {
		t.Errorf("diarize = %v, want true", v)
	}
	type row struct {
		label  string
		number int
		text   string
	}
	var rows []row
	for _, f := range got {
		if f.Speaker == nil {
			t.Fatalf("%q carries no speaker", f.Text)
		}
		rows = append(rows, row{f.Speaker.Label, f.Speaker.Number, f.Text})
	}
	want := []row{{"speaker_0", 1, "speaker_0: Hi there."}, {"speaker_1", 2, "speaker_1: Hello."}}
	if !slices.Equal(rows, want) {
		t.Errorf("transcripts = %+v, want %+v", rows, want)
	}
}

// A transcript carries the language ElevenLabs detected, and eng when it named
// none.
func TestSTTTranscriptCarriesTheDetectedLanguage(t *testing.T) {
	for detected, want := range map[string]string{"fra": "fra", "": "eng"} {
		srv, _ := resultServer(t, map[string]any{"text": "bonjour", "language_code": detected})

		got := segmentTranscripts(t, STTConfig{BaseURL: srv.URL})

		if len(got) != 1 || got[0].Language != want || got[0].Text != "bonjour" {
			t.Errorf("detected %q: transcripts = %+v, want one in %q", detected, got, want)
		}
	}
}

// Each segment is its own request, so a change made while the pipeline runs
// reaches the next one.
func TestSTTSettingsChangeReachesTheNextSegment(t *testing.T) {
	srv, fields := resultServer(t, map[string]any{"text": "hello"})
	svc := NewSTT(STTConfig{APIKey: "k", BaseURL: srv.URL, Keyterms: []string{"jargo"}})
	store, _ := svc.CurrentSettings().(*STTSettings)
	if store == nil {
		t.Fatalf("settings are a %T", svc.CurrentSettings())
	}
	if _, err := settings.Apply(store, &STTSettings{
		Keyterms:   settings.Set([]string{"latte", "flat white"}),
		NoVerbatim: settings.Set(true),
	}); err != nil {
		t.Fatal(err)
	}

	for range svc.RunSTT()(t.Context(), make([]byte, 320), 16000) {
	}

	if v := (*fields)["keyterms"]; !slices.Equal(v, []string{"latte", "flat white"}) {
		t.Errorf("keyterms = %v", v)
	}
	if v := (*fields)["no_verbatim"]; !slices.Equal(v, []string{"true"}) {
		t.Errorf("no_verbatim = %v", v)
	}
}

func TestSTTLanguageIsNamedTheElevenLabsWay(t *testing.T) {
	svc := NewSTT(STTConfig{APIKey: "k", Language: language.EnglishUS})
	store, _ := svc.CurrentSettings().(*STTSettings)
	if got := store.Language.Or(""); got != "eng" {
		t.Errorf("language = %q, want eng", got)
	}
}

// The keyterms, the detector tuning and the secondary languages reach the
// session as query parameters.
func TestRealtimeWebsocketURLIncludesKeytermsAndSecondaryLanguages(t *testing.T) {
	for strategy, model := range map[CommitStrategy]string{
		CommitStrategyVAD:            "scribe_v2_realtime",
		CommitStrategyTurnPrediction: "scribe_v3_live",
	} {
		testRealtimeWebsocketURLIncludesKeyterms(t, strategy, model)
	}
}

func testRealtimeWebsocketURLIncludesKeyterms(t *testing.T, strategy CommitStrategy, model string) {
	t.Helper()
	threshold := 0.7
	c := newRealtimeSTTConnector(RealtimeSTTConfig{
		APIKey: "k", Host: "wss://example.test", Model: model,
		CommitStrategy:     strategy,
		IncludeTimestamps:  true,
		Language:           language.English,
		Keyterms:           []string{"jargo", "Scribe V2"},
		VADThreshold:       &threshold,
		SecondaryLanguages: []string{"spa", "fra"},
	})

	u, err := url.Parse(c.endpoint(16000))
	if err != nil {
		t.Fatal(err)
	}
	if u.Scheme != "wss" || u.Host != "example.test" || u.Path != "/v1/speech-to-text/realtime" {
		t.Errorf("endpoint = %s, want the realtime path on the host", u)
	}
	q := u.Query()

	for key, want := range map[string][]string{
		"model_id": {model}, "language_code": {"eng"}, "audio_format": {"pcm_16000"},
		"commit_strategy": {string(strategy)}, "include_timestamps": {"true"},
		"vad_threshold": {"0.7"}, "keyterms": {"jargo", "Scribe V2"}, "secondary_languages": {"spa", "fra"},
	} {
		if got := q[key]; !slices.Equal(got, want) {
			t.Errorf("%s: %s = %v, want %v", strategy, key, got, want)
		}
	}
}

func TestRealtimeWebsocketURLOmitsUnsetSecondaryLanguages(t *testing.T) {
	c := newRealtimeSTTConnector(RealtimeSTTConfig{APIKey: "k", Host: defaultRealtimeSTTHost})

	if q := parseRealtimeQuery(t, c.endpoint(16000)); q.Has("secondary_languages") || q.Has("no_verbatim") {
		t.Errorf("query = %v, want no secondary languages or no_verbatim", q)
	}
}

// A setting changed while the pipeline runs reaches the next session, which the
// change asks for.
func TestRealtimeSTTSettingsChangeReopensTheSession(t *testing.T) {
	c := newRealtimeSTTConnector(RealtimeSTTConfig{
		APIKey: "k", Host: defaultRealtimeSTTHost, CommitStrategy: CommitStrategyVAD,
	})
	changed, err := settings.Apply(c.live, &RealtimeSTTSettings{
		NoVerbatim:            settings.Set(true),
		FilterBackgroundAudio: settings.Set(true),
		MinSilenceDurationMs:  settings.Set(300),
	})
	if err != nil {
		t.Fatal(err)
	}
	reopen, err := c.UpdateSettings(context.Background(), changed)
	if err != nil || !reopen {
		t.Fatalf("reopen = %v, %v; want a new session", reopen, err)
	}

	q := parseRealtimeQuery(t, c.endpoint(16000))
	for key, want := range map[string]string{
		"no_verbatim": "true", "filter_background_audio": "true", "min_silence_duration_ms": "300",
	} {
		if got := q.Get(key); got != want {
			t.Errorf("%s = %q, want %q", key, got, want)
		}
	}
}

// A language is stored the way ElevenLabs names it, a regional variant through
// its base language.
func TestRealtimeSTTConvertsTheLanguage(t *testing.T) {
	c := newRealtimeSTTConnector(RealtimeSTTConfig{APIKey: "k", Language: language.EnglishUS})
	if got := c.live.Language.Or(""); got != "eng" {
		t.Errorf("language = %q, want eng", got)
	}
	if got := c.ServiceLanguage(language.SpanishMX); got != "spa" {
		t.Errorf("an update's language = %q, want spa", got)
	}
}

// The voice, the voice controls, the latency optimization and the normalization
// may change while the pipeline runs, and reach the next request.
func TestHTTPTTSSettingsChangeReachesTheNextRequest(t *testing.T) {
	srv, reqs := newTTSServer(t, []string{alignmentJSON(t, "hi", nil)})
	s := &synthesizer{cfg: ttsCfg(srv), http: &http.Client{}}
	update := &TTSSettings{
		OptimizeStreamingLatency: settings.Set(2),
		Stability:                settings.Set(0.3),
		Speed:                    settings.Set(1.1),
		ApplyTextNormalization:   settings.Set("on"),
	}
	update.Voice = settings.Set("other-voice")
	if _, err := settings.Apply(s.current(), update); err != nil {
		t.Fatal(err)
	}

	speak(t, s, "hi")

	one := (*reqs)[0]
	if want := "/v1/text-to-speech/other-voice/stream/with-timestamps"; one.path != want {
		t.Errorf("path = %q, want %q", one.path, want)
	}
	if got := one.query.Get("optimize_streaming_latency"); got != "2" {
		t.Errorf("optimize_streaming_latency = %q, want 2", got)
	}
	voice, _ := one.body["voice_settings"].(map[string]any)
	if voice["stability"] != 0.3 || voice["speed"] != 1.1 {
		t.Errorf("voice_settings = %v, want the new stability and speed", voice)
	}
	if one.body["apply_text_normalization"] != "on" {
		t.Errorf("apply_text_normalization = %v, want on", one.body["apply_text_normalization"])
	}
}
