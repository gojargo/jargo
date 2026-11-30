package soniox

import (
	"context"
	"encoding/json"
	"reflect"
	"slices"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/service/settings"
)

// transcriptRow is what a test reads off a transcription frame.
type transcriptRow struct {
	speaker   string
	number    int
	text      string
	finalized bool
}

// finalTranscriptsFor runs the service, has Soniox send the tokens with an
// endpoint behind them, and returns the transcripts that reached the end.
func finalTranscriptsFor(t *testing.T, cfg Config, tokens []map[string]any) []transcriptRow {
	t.Helper()
	r := runSonioxSTT(t, cfg)
	defer r.stop(t)
	msg, _ := json.Marshal(map[string]any{"tokens": append(tokens, map[string]any{"text": endToken, "is_final": true})})
	r.got.send <- string(msg)
	r.got.send <- `{"tokens":[],"finished":true}`
	waitFor(t, "the transcript never reached the end of the pipeline", func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return slices.ContainsFunc(r.transcripts, func(f *frames.TranscriptionFrame) bool { return f.Finalized })
	})
	r.mu.Lock()
	defer r.mu.Unlock()
	rows := make([]transcriptRow, 0, len(r.transcripts))
	for _, f := range r.transcripts {
		row := transcriptRow{text: f.Text, finalized: f.Finalized}
		if f.Speaker != nil {
			row.speaker, row.number = f.Speaker.Label, f.Speaker.Number
		}
		rows = append(rows, row)
	}
	return rows
}

// The transcript carries the tokens it was built from, as Soniox sent them and
// without the endpoint marker.
func TestFinalTranscriptCarriesItsTokens(t *testing.T) {
	r := runSonioxSTT(t, Config{})
	defer r.stop(t)
	r.got.send <- `{"tokens":[{"text":"Ik","is_final":true,"language":"nl"},` +
		`{"text":" zoek","is_final":true,"language":"nl"},` +
		`{"text":" computer","is_final":true,"language":"en"},{"text":"<end>","is_final":true}]}`
	r.got.send <- `{"tokens":[],"finished":true}`
	var final *frames.TranscriptionFrame
	waitFor(t, "the transcript never reached the end of the pipeline", func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		for _, f := range r.transcripts {
			if f.Finalized {
				final = f
			}
		}
		return final != nil
	})

	want := []map[string]any{
		{"text": "Ik", "is_final": true, "language": "nl"},
		{"text": " zoek", "is_final": true, "language": "nl"},
		{"text": " computer", "is_final": true, "language": "en"},
	}
	if final.Text != "Ik zoek computer" || !reflect.DeepEqual(final.Result, want) {
		t.Errorf("transcript = %q carrying %v, want the tokens %v", final.Text, final.Result, want)
	}
}

func TestDiarizedTranscriptEmitsOneFramePerSpeakerRun(t *testing.T) {
	on := true
	rows := finalTranscriptsFor(t, Config{EnableSpeakerDiarization: &on, SpeakerFormat: "{speaker}: {text}"},
		[]map[string]any{
			{"text": "Hel", "is_final": true, "speaker": "1"},
			{"text": "lo.", "is_final": true, "speaker": "1"},
			{"text": " Hi", "is_final": true, "speaker": "2"},
			{"text": " there.", "is_final": true, "speaker": "2"},
		})

	want := []transcriptRow{{"1", 1, "1: Hello.", false}, {"2", 2, "2: Hi there.", true}}
	if !slices.Equal(rows, want) {
		t.Errorf("transcripts = %+v, want %+v", rows, want)
	}
}

func TestTranscriptIsNotSplitWithoutDiarization(t *testing.T) {
	rows := finalTranscriptsFor(t, Config{}, []map[string]any{
		{"text": "Hello.", "is_final": true, "speaker": "1"},
		{"text": " Hi.", "is_final": true, "speaker": "2"},
	})

	if want := []transcriptRow{{text: "Hello. Hi.", finalized: true}}; !slices.Equal(rows, want) {
		t.Errorf("transcripts = %+v, want %+v", rows, want)
	}
}

func TestSpeakerFormatUpdateDoesNotReconnect(t *testing.T) {
	cfg := sttConfig()
	c := &connector{cfg: cfg, live: newSTTSettings(cfg)}

	changed, err := settings.Apply(c.live, &Settings{SpeakerFormat: settings.Set("{speaker}: {text}")})
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if _, ok := changed["speaker_format"]; !ok {
		t.Fatalf("changed = %v, want speaker_format", changed)
	}
	reopen, err := c.UpdateSettings(context.Background(), changed)
	if err != nil {
		t.Fatalf("update settings: %v", err)
	}
	if reopen {
		t.Error("a speaker format change asked for a new session")
	}
}
