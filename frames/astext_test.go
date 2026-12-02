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
		frames.NewInputTextRawFrame("a"),
	} {
		if tf, ok := frames.AsTextFrame(f); !ok || tf.Text != "a" {
			t.Errorf("%T: AsTextFrame = %v, %v, want its text", f, tf, ok)
		}
	}
	if _, ok := frames.AsTextFrame(frames.NewEndFrame()); ok {
		t.Error("AsTextFrame matched an EndFrame")
	}
}

// TestTextFramesAppendToContextByDefault checks every kind of text frame starts
// out appended to the LLM context, an eager transcription included.
func TestTextFramesAppendToContextByDefault(t *testing.T) {
	for _, f := range []frames.Frame{
		frames.NewTextFrame("a"),
		frames.NewLLMTextFrame("a"),
		frames.NewVisionTextFrame("a"),
		frames.NewAggregatedTextFrame("a", frames.TextTypeSentence),
		frames.NewTTSTextFrame("a", frames.TextTypeWord),
		frames.NewTranscriptionFrame("a", "u", "now"),
		frames.NewInterimTranscriptionFrame("a", "u", "now"),
		frames.NewEagerTranscriptionFrame("a", "u", "now"),
		frames.NewTranslationFrame("a", "u", "now"),
		frames.NewInputTextRawFrame("a"),
	} {
		if tf, _ := frames.AsTextFrame(f); !tf.AppendToContext {
			t.Errorf("%T: AppendToContext = false, want true by default", f)
		}
	}
}

// TestTTSTextFrameTextTypeByPosition checks a TTSTextFrame keeps the text type
// it was built with.
func TestTTSTextFrameTextTypeByPosition(t *testing.T) {
	if got := frames.NewTTSTextFrame("Hello.", frames.TextTypeWord).TextType; got != frames.TextTypeWord {
		t.Errorf("TextType = %q, want %q", got, frames.TextTypeWord)
	}
}

// TestVisionTextFrameIsAnLLMToken checks a vision service's text carries its
// own inter-frame spacing, as an LLM's does.
func TestVisionTextFrameIsAnLLMToken(t *testing.T) {
	if f := frames.NewVisionTextFrame("a cat"); !f.IncludesInterFrameSpaces || f.Text != "a cat" {
		t.Errorf("VisionTextFrame = %+v, want its text with inter-frame spaces included", f)
	}
}
