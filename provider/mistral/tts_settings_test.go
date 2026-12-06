package mistral

import (
	"testing"

	"github.com/gojargo/jargo/service/settings"
)

// TestTTSModelIsASetting checks the model can be changed while the pipeline
// runs, and the expression adapter follows it.
func TestTTSModelIsASetting(t *testing.T) {
	s := newTTSSynthesizer(TTSConfig{Model: ttsDefaultModel, Voice: "amy"}, nil)
	delta := &settings.TTS{}
	delta.Model = settings.Set("voxtral-mini-tts-3")
	if _, err := settings.Apply(s.Settings(), delta); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if _, ok := s.ExpressionAdapter().(ExpressionAdapter); !ok {
		t.Errorf("adapter = %T, want the Voxtral 3 one", s.ExpressionAdapter())
	}
	if s.live.Voice.Or("") != "amy" {
		t.Errorf("voice = %v, want it kept", s.live.Voice)
	}
}

// TestTheRateFollowsThePipelineByDefault checks a service configured with no
// rate takes the pipeline's, while its audio is stamped with Mistral's 24 kHz
// for the base to resample.
func TestTheRateFollowsThePipelineByDefault(t *testing.T) {
	if got := newTTSSynthesizer(TTSConfig{}, nil).SampleRate(); got != 0 {
		t.Errorf("SampleRate() = %d, want 0 for the pipeline's rate", got)
	}
	if got := newTTSSynthesizer(TTSConfig{SampleRate: 16000}, nil).SampleRate(); got != 16000 {
		t.Errorf("SampleRate() = %d, want the configured 16000", got)
	}
}
