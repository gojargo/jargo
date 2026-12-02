package frames_test

import (
	"testing"

	"github.com/gojargo/jargo/frames"
)

// TestAsTextFrameMatchesEveryTextKind checks every frame that is a text frame,
// of whatever kind, gives up its text, and a frame that is not gives none.
func TestAsTextFrameMatchesEveryTextKind(t *testing.T) {
	for _, f := range []frames.Frame{
		frames.NewTextFrame("a"),
		frames.NewLLMTextFrame("a"),
		frames.NewAggregatedTextFrame("a", frames.TextTypeSentence),
		frames.NewTTSTextFrame("a", frames.TextTypeWord),
		frames.NewTranscriptionFrame("a", "u", "now"),
		frames.NewInterimTranscriptionFrame("a", "u", "now"),
	} {
		if tf, ok := frames.AsTextFrame(f); !ok || tf.Text != "a" {
			t.Errorf("%T: AsTextFrame = %v, %v, want its text", f, tf, ok)
		}
	}
	if _, ok := frames.AsTextFrame(frames.NewEndFrame()); ok {
		t.Error("AsTextFrame matched an EndFrame")
	}
}
