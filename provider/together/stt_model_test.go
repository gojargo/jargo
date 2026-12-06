package together

import (
	"testing"

	"github.com/gojargo/jargo/service/stt"
)

// TestSTTMetadataReportsTheModel checks the connector names the model it is
// transcribing with, which is what labels the service's metrics and spans.
func TestSTTMetadataReportsTheModel(t *testing.T) {
	c := &connector{cfg: STTConfig{Model: "openai/whisper-custom"}}
	if got := c.Metadata().Model; got != "openai/whisper-custom" {
		t.Errorf("Model = %q, want the configured model", got)
	}
	def := &connector{cfg: STTConfig{Model: defaultSTTModel}}
	if got := def.Metadata().Model; got != defaultSTTModel {
		t.Errorf("Model = %q, want the default %q", got, defaultSTTModel)
	}
	if *c.Metadata().TTFSP99 != stt.TogetherTTFSP99 {
		t.Errorf("TTFSP99 = %v, want the measured figure", *c.Metadata().TTFSP99)
	}
}

// TestSTTIsSentAudioAt16kHz checks the service is asked for audio at the 16 kHz
// the endpoint takes, whatever rate the pipeline runs at.
func TestSTTIsSentAudioAt16kHz(t *testing.T) {
	var c stt.SendRater = &connector{}
	for _, rate := range []int{8000, 16000, 24000, 48000} {
		if got := c.SendSampleRate(rate); got != 16000 {
			t.Errorf("at %d Hz the service sends audio at %d Hz, want 16000", rate, got)
		}
	}
}
