package tts

import (
	"context"
	"testing"

	"github.com/gojargo/jargo/frames"
)

// TestAContextForgottenKeepsNoSpeaker checks a context an interruption forgets
// while its speakers' parts are spoken is not recorded again by the next part.
func TestAContextForgottenKeepsNoSpeaker(t *testing.T) {
	b := newTestBase("TwoVoiceTTS", twoVoices{})
	src := frames.NewAggregatedTextFrame("<s0>Hi.<s1>Hello.", frames.TextTypeSentence)
	parts := 0
	for range b.speakerParts(src, "ctx") {
		parts++
		b.deleteTTSContext("ctx")
	}
	if parts != 2 {
		t.Errorf("%d parts, want 2", parts)
	}
	if c, ok := b.ttsContextFor("ctx"); ok {
		t.Errorf("the forgotten context is back as %+v", c)
	}
}

// twoVoices voices two speakers.
type twoVoices struct{}

func (twoVoices) SampleRate() int { return alignSampleRate }

func (twoVoices) RunTTS(context.Context, string, string, func(frames.Frame) error) error { return nil }

func (twoVoices) Speakers() []string { return []string{"Ana", "Bo"} }
