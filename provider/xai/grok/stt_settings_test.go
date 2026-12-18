package grok

import (
	"context"
	"slices"
	"testing"

	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/stt"
)

func TestSTTKeytermExpandsIntoOneParameterPerTerm(t *testing.T) {
	smart := 0.7
	c := newSTTConnector(STTConfig{APIKey: "k", Keyterm: []string{"jargo", "xAI"}, SmartTurn: &smart}.withDefaults())

	q := parseQuery(t, c.endpoint(16000))

	if got := q["keyterm"]; !slices.Equal(got, []string{"jargo", "xAI"}) {
		t.Errorf("keyterm = %v, want one pair per term", got)
	}
	if got := q.Get("smart_turn"); got != "0.7" {
		t.Errorf("smart_turn = %q, want 0.7", got)
	}
}

func TestSTTNewOptionsReachTheSession(t *testing.T) {
	filler, format, vad, timeout := true, true, 0.2, 1500
	c := newSTTConnector(STTConfig{
		APIKey: "k", FillerWords: &filler, Format: &format, VADThreshold: &vad, SmartTurnTimeout: &timeout,
	}.withDefaults())

	q := parseQuery(t, c.endpoint(16000))

	for key, want := range map[string]string{
		"filler_words": "true", "format": "true", "vad_threshold": "0.2", "smart_turn_timeout": "1500",
	} {
		if got := q.Get(key); got != want {
			t.Errorf("%s = %q, want %q", key, got, want)
		}
	}
	for _, key := range []string{"keyterm", "smart_turn", "speaker_format"} {
		if q.Has(key) {
			t.Errorf("%s = %q, want it omitted", key, q.Get(key))
		}
	}
}

// A setting changed while the pipeline runs reaches the next session, which the
// change asks for. The speaker format is applied locally, so changing it does
// not.
func TestSTTSettingsChange(t *testing.T) {
	c := newSTTConnector(STTConfig{APIKey: "k"}.withDefaults())

	changed, err := settings.Apply(c.live, &STTSettings{SpeakerFormat: settings.Set("{speaker}: {text}")})
	if err != nil {
		t.Fatal(err)
	}
	if reopen, _ := c.UpdateSettings(context.Background(), changed); reopen {
		t.Error("a speaker format change asked for a new session")
	}
	if parseQuery(t, c.endpoint(16000)).Has("speaker_format") {
		t.Error("the speaker format reached the session")
	}

	changed, err = settings.Apply(c.live, &STTSettings{
		Endpointing: settings.Set(800), InterimResults: settings.Set(false), Diarize: settings.Set(true),
	})
	if err != nil {
		t.Fatal(err)
	}
	if reopen, _ := c.UpdateSettings(context.Background(), changed); !reopen {
		t.Error("a session setting change asked for no new session")
	}
	q := parseQuery(t, c.endpoint(16000))
	for key, want := range map[string]string{"endpointing": "800", "interim_results": "false", "diarize": "true"} {
		if got := q.Get(key); got != want {
			t.Errorf("%s = %q, want %q", key, got, want)
		}
	}
}

func TestSTTLanguageIsNamedTheXAIWay(t *testing.T) {
	c := newSTTConnector(STTConfig{APIKey: "k", Language: language.PortugueseBR})
	if got := c.live.Language.Or(""); got != "pt" {
		t.Errorf("language = %q, want pt", got)
	}
	if got := c.ServiceLanguage(language.Language("nl")); got != "nl" {
		t.Errorf("an unverified language = %q, want its base code", got)
	}
}

// diarizedFinal is an utterance final whose words carry the speakers diarization
// detected.
func diarizedFinal() map[string]any {
	m := partialEvent("Hi there. Hello.", true, true)
	m["words"] = []map[string]any{
		{"text": "Hi", "speaker": 0},
		{"text": "there.", "speaker": 0},
		{"text": "Hello.", "speaker": 1},
	}
	return m
}

func TestSTTDiarizedUtteranceFinalEmitsOneResultPerSpeakerRun(t *testing.T) {
	session := newSTTSession(t, []map[string]any{{"type": "transcript.created"}, diarizedFinal()})
	on := true
	conn := newSTTConnector(STTConfig{APIKey: "k", URL: session.url, Encoding: defaultSTTEncoding, Diarize: &on})
	stream, err := conn.Connect(context.Background(), 16000)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.Close() }()

	got, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	// Every run carries the message it came in.
	for i := range got {
		if raw, ok := got[i].Raw.(map[string]any); !ok || raw["text"] != "Hi there. Hello." {
			t.Errorf("run %d raw = %v, want the utterance final", i, got[i].Raw)
		}
		got[i].Raw = nil
	}

	want := []stt.Result{
		{Text: "Hi there.", Final: true, Language: "en", Speaker: "0", MoreRuns: true},
		{Text: "Hello.", Final: true, EndOfTurn: true, Language: "en", Speaker: "1"},
	}
	if !slices.Equal(got, want) {
		t.Errorf("results = %+v, want %+v", got, want)
	}
}

func TestSTTTranscriptIsNotSplitWithoutDiarization(t *testing.T) {
	got := recvResults(t, []map[string]any{diarizedFinal()}, 1)
	got[0].Raw = nil

	want := []stt.Result{{Text: "Hi there. Hello.", Final: true, EndOfTurn: true, Language: "en"}}
	if !slices.Equal(got, want) {
		t.Errorf("results = %+v, want %+v", got, want)
	}
}
