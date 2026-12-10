package transcribe

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/transcribestreaming/types"
	"github.com/gojargo/jargo/service/settings"
)

// finalResult is a settled result whose alternative carries items.
func finalResult(transcript string, items ...types.Item) types.Result {
	return types.Result{Alternatives: []types.Alternative{{Transcript: &transcript, Items: items}}}
}

func word(content, speaker string) types.Item {
	return types.Item{Type: types.ItemTypePronunciation, Content: aws.String(content), Speaker: aws.String(speaker)}
}

func punctuation(content string) types.Item {
	return types.Item{Type: types.ItemTypePunctuation, Content: aws.String(content)}
}

// TestDiarizedFinalResultEmitsOneResultPerSpeakerRun checks a labeled final
// result is split by speaker, punctuation staying with the word before it, and
// every run but the last says more runs follow.
func TestDiarizedFinalResultEmitsOneResultPerSpeakerRun(t *testing.T) {
	s := &stream{lang: "en-US", speakers: true}
	got := s.results([]types.Result{finalResult("Hi there. Hello.",
		word("Hi", "0"), word("there", "0"), punctuation("."), word("Hello", "1"), punctuation("."),
	)})

	type run struct {
		speaker, text string
		moreRuns      bool
	}
	var runs []run
	for _, r := range got {
		if !r.Final {
			t.Errorf("run %q is not final", r.Text)
		}
		runs = append(runs, run{r.Speaker, r.Text, r.MoreRuns})
	}
	want := []run{{"0", "Hi there.", true}, {"1", "Hello.", false}}
	if len(runs) != len(want) || runs[0] != want[0] || runs[1] != want[1] {
		t.Errorf("runs = %+v, want %+v", runs, want)
	}
}

// TestFinalResultIsNotSplitWithoutSpeakerLabels checks a session that does not
// label speakers leaves a result whole and unlabeled.
func TestFinalResultIsNotSplitWithoutSpeakerLabels(t *testing.T) {
	s := &stream{lang: "en-US"}
	got := s.results([]types.Result{finalResult("Hi. Hello.", word("Hi", "0"), word("Hello", "1"))})
	if len(got) != 1 || got[0].Text != "Hi. Hello." || got[0].Speaker != "" {
		t.Errorf("results = %+v, want one unlabeled result", got)
	}
}

// TestSpeakerFormatUpdateDoesNotReconnect checks the speaker format is applied
// locally, while turning diarization on reopens the session.
func TestSpeakerFormatUpdateDoesNotReconnect(t *testing.T) {
	c := &connector{live: newSTTSettings(Config{})}
	changed, err := settings.Apply(c.live, &STTSettings{SpeakerFormat: settings.Set("{speaker}: {text}")})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if !changed.Has("speaker_format") {
		t.Fatalf("changed = %v, want speaker_format", changed)
	}
	if reopen, _ := c.UpdateSettings(context.Background(), changed); reopen {
		t.Error("a speaker format change reopens the session")
	}

	changed, _ = settings.Apply(c.live, &STTSettings{ShowSpeakerLabel: settings.Set(true)})
	if reopen, _ := c.UpdateSettings(context.Background(), changed); !reopen {
		t.Error("turning diarization on does not reopen the session")
	}
	in, err := c.request(16000)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	if !in.ShowSpeakerLabel {
		t.Error("the session is not asked to label speakers")
	}
}
