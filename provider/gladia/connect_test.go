package gladia

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/stt"
)

func TestInitRequestsSolaria3AtGladiaConnectEUByDefault(t *testing.T) {
	cfg := withDefaults(Config{APIKey: "k"})
	if cfg.URL != "https://eu.api.gladia.io/v2/live" || cfg.Region != "" {
		t.Errorf("URL, region = %q, %q, want Gladia Connect EU and no region", cfg.URL, cfg.Region)
	}
	if got := settingsOf(t, Config{APIKey: "k"}, 16000)["model"]; got != "solaria-3" {
		t.Errorf("model = %v, want solaria-3", got)
	}
}

// With no model, Gladia uses the account's default model.
func TestInitOmitsAClearedModel(t *testing.T) {
	delta := &STTSettings{}
	delta.Model = settings.Cleared[string]()
	if got := settingsOf(t, Config{APIKey: "k", Settings: delta}, 16000); got["model"] != nil {
		t.Errorf("model = %v, want it left out", got["model"])
	}
}

func TestInitSendsProfileAndDiarization(t *testing.T) {
	on, speakers := true, 2
	got := settingsOf(t, Config{
		APIKey: "k", Profile: "fast", Diarization: &on,
		DiarizationConfig: &DiarizationConfig{NumberOfSpeakers: &speakers},
	}, 16000)
	if got["profile"] != "fast" || got["diarization"] != true {
		t.Errorf("profile, diarization = %v, %v, want fast, true", got["profile"], got["diarization"])
	}
	if dc, _ := got["diarization_config"].(map[string]any); dc["number_of_speakers"] != float64(2) {
		t.Errorf("diarization_config = %v, want two speakers", got["diarization_config"])
	}
	for _, key := range []string{"profile", "diarization", "diarization_config", "speaker_format"} {
		if v, ok := settingsOf(t, Config{APIKey: "k"}, 16000)[key]; ok {
			t.Errorf("%s = %v, want it left out when unset", key, v)
		}
	}
}

func TestSpeechThresholdCanBeLeftToTheModel(t *testing.T) {
	got := settingsOf(t, Config{APIKey: "k", PreProcessing: &PreProcessingConfig{AutoSpeechThreshold: true}}, 16000)
	if pp, _ := got["pre_processing"].(map[string]any); pp["speech_threshold"] != "auto" {
		t.Errorf("pre_processing = %v, want speech_threshold auto", got["pre_processing"])
	}
}

func TestDeprecatedRegionPicksItsGladiaConnectAddress(t *testing.T) {
	for region, url := range map[string]string{
		"eu-west": "https://eu.api.gladia.io/v2/live",
		"us-west": "https://us.api.gladia.io/v2/live",
	} {
		cfg := withDefaults(Config{APIKey: "k", Region: region})
		if cfg.URL != url || cfg.Region != "" {
			t.Errorf("%s: URL, region = %q, %q, want %q and no region query", region, cfg.URL, cfg.Region, url)
		}
	}
}

func TestDeprecatedRegionIsSentAsAQueryParameterToASetURL(t *testing.T) {
	cfg := withDefaults(Config{APIKey: "k", Region: "us-west", URL: "https://api.gladia.io/v2/live"})
	if cfg.URL != "https://api.gladia.io/v2/live" || cfg.Region != "us-west" {
		t.Errorf("URL, region = %q, %q, want the set URL with the region query", cfg.URL, cfg.Region)
	}
}

// refusingTransport answers every request 401.
type refusingTransport struct{}

func (refusingTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return &http.Response{
		StatusCode: http.StatusUnauthorized,
		Body:       io.NopCloser(strings.NewReader("invalid or missing gladia key")),
		Header:     http.Header{},
	}, nil
}

func TestUnauthorizedInitNamesWhereTheKeyMayBelong(t *testing.T) {
	for url, hint := range map[string]string{
		"https://eu.api.gladia.io/v2/live": "URL https://us.api.gladia.io/v2/live",
		"https://us.api.gladia.io/v2/live": "URL https://eu.api.gladia.io/v2/live",
		"https://api.gladia.io/v2/live":    "URL https://eu.api.gladia.io/v2/live",
	} {
		c := newConnector(withDefaults(Config{APIKey: "k", URL: url}), &http.Client{Transport: refusingTransport{}})
		_, err := c.Connect(t.Context(), 16000)
		if err == nil || !strings.Contains(err.Error(), hint) {
			t.Errorf("%s: err = %v, want the hint %q", url, err, hint)
		}
	}
}

func TestUserStoppedSpeakingSendsFinalize(t *testing.T) {
	s, got := dialLive(t, Config{})
	fin, ok := s.(stt.Finalizer)
	if !ok {
		t.Fatal("the session cannot be finalized")
	}
	if err := fin.Finalize(); err != nil {
		t.Fatalf("Finalize: %v", err)
	}
	select {
	case msg := <-got.text:
		if msg != `{"type":"finalize"}` {
			t.Errorf("sent %s, want a finalize", msg)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no finalize reached the server")
	}
}

func transcriptMessage(text string, fromFinalize bool) string {
	b, _ := json.Marshal(map[string]any{
		"type": "transcript",
		"data": map[string]any{
			"is_final": true, "from_finalize": fromFinalize,
			"utterance": map[string]any{"text": text, "language": "en"},
		},
	})
	return string(b)
}

func TestTranscriptFromFinalizeIsFinalized(t *testing.T) {
	s, got := dialLive(t, Config{})
	got.send <- transcriptMessage("Hello there.", true)
	got.send <- `{"type":"finalize","data":{"channel":0,"finalized":true}}`
	got.send <- transcriptMessage("Next.", false)

	if r := recvOne(t, s); len(r) != 1 || r[0].Text != "Hello there." || !r[0].FromFinalize {
		t.Errorf("results = %+v, want the transcript confirming the finalize", r)
	}
	// The acknowledgment after it pushes nothing of its own.
	if r := recvOne(t, s); len(r) != 1 || r[0].Text != "Next." || r[0].FromFinalize || r[0].PushFinalized {
		t.Errorf("results = %+v, want the next transcript, not a finalization", r)
	}
}

func TestEndpointedTranscriptIsNotFinalized(t *testing.T) {
	s, got := dialLive(t, Config{})
	got.send <- transcriptMessage("Hello there.", false)
	if r := recvOne(t, s); len(r) != 1 || r[0].FromFinalize || r[0].EndOfTurn {
		t.Errorf("results = %+v, want a final transcript that is not finalized", r)
	}
}

// Gladia's endpointing already sent the final, so the acknowledgment carries
// finalized false, and finalizes the transcripts already pushed.
func TestFinalizeWithNothingOpenFinalizesEarlierTranscripts(t *testing.T) {
	s, got := dialLive(t, Config{})
	got.send <- `{"type":"finalize","data":{"channel":0,"finalized":false}}`
	r := recvOne(t, s)
	if len(r) != 1 || r[0].Text != "" || !r[0].Final || !r[0].FromFinalize || !r[0].PushFinalized {
		t.Errorf("results = %+v, want the finalization of what was pushed", r)
	}
}

// Gladia sends error as a string or as an object with a message.
func TestErrorMessageReportsError(t *testing.T) {
	for _, tc := range []struct{ error, text string }{
		{`"cannot change during a session: model"`, "cannot change during a session: model"},
		{`{"message":"model_substituted"}`, "model_substituted"},
	} {
		s, got := dialLive(t, Config{})
		reports := captureReports(t, s)
		got.send <- `{"type":"error","error":` + tc.error + `}`
		got.send <- transcriptMessage("still here", false)
		recvOne(t, s)
		if len(*reports) != 1 || !strings.Contains((*reports)[0], tc.text) {
			t.Errorf("reports = %q, want one naming %q", *reports, tc.text)
		}
	}
}

func diarizedMessage() string {
	return `{"type":"transcript","data":{"is_final":true,"utterance":{"text":"Hello there. Hi.","language":"en",` +
		`"words":[{"word":"Hello","speaker":0},{"word":" there.","speaker":0},{"word":" Hi.","speaker":1}]}}}`
}

func TestDiarizedFinalTranscriptIsPushedPerSpeakerRun(t *testing.T) {
	on := true
	s, got := dialLive(t, Config{Diarization: &on})
	got.send <- diarizedMessage()
	r := recvOne(t, s)
	if len(r) != 2 || r[0].Text != "Hello there." || r[0].Speaker != "0" || r[1].Text != "Hi." || r[1].Speaker != "1" {
		t.Errorf("results = %+v, want one run per speaker", r)
	}
}

func TestFinalTranscriptWithoutDiarizationIsOneFrame(t *testing.T) {
	s, got := dialLive(t, Config{})
	got.send <- diarizedMessage()
	if r := recvOne(t, s); len(r) != 1 || r[0].Text != "Hello there. Hi." || r[0].Speaker != "" {
		t.Errorf("results = %+v, want the whole transcript, unlabeled", r)
	}
}

// An idle session is held open with Gladia's keep_alive message rather than
// silence.
func TestAnIdleSessionIsKeptAliveWithKeepAliveMessages(t *testing.T) {
	c := newConnector(withDefaults(Config{APIKey: "k"}), nil)
	want := stt.KeepaliveOptions{Timeout: 20 * time.Second, Interval: 5 * time.Second}
	if got := c.Keepalive(); got != want {
		t.Errorf("Keepalive() = %+v, want %+v", got, want)
	}
	s, got := dialLive(t, Config{})
	ka, ok := s.(stt.KeepaliveSender)
	if !ok {
		t.Fatal("the session sends no keepalive of its own")
	}
	if err := ka.SendKeepalive(make([]byte, 3200)); err != nil {
		t.Fatalf("SendKeepalive: %v", err)
	}
	select {
	case msg := <-got.text:
		if msg != `{"type":"keep_alive"}` {
			t.Errorf("sent %s, want keep_alive", msg)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no keepalive reached the server")
	}
}

// The local speaker_format reaches the open session, so it is not reported as
// waiting for the next one; every other change is.
func TestSpeakerFormatUpdateIsLocal(t *testing.T) {
	c := newConnector(withDefaults(Config{APIKey: "k"}), nil)
	reconnect, err := c.UpdateSettings(t.Context(), settings.Changed{"speaker_format": nil})
	if err != nil || reconnect {
		t.Errorf("UpdateSettings = %v, %v, want no reconnect", reconnect, err)
	}
}
