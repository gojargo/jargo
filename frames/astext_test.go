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

// TestSubclassFramesMatchTheirParent checks every frame that is a kind of
// another matches its parent's interface, so a consumer matching the parent
// handles it as well, and a frame of an unrelated kind does not.
func TestSubclassFramesMatchTheirParent(t *testing.T) {
	cases := []struct {
		name    string
		matches func(frames.Frame) bool
		kinds   []frames.Frame
	}{
		{
			"LLMTextFrame",
			func(f frames.Frame) bool { _, ok := f.(frames.AnyLLMTextFrame); return ok },
			[]frames.Frame{frames.NewLLMTextFrame("a"), frames.NewVisionTextFrame("a")},
		},
		{
			"AggregatedTextFrame",
			func(f frames.Frame) bool { _, ok := f.(frames.AnyAggregatedTextFrame); return ok },
			[]frames.Frame{
				frames.NewAggregatedTextFrame("a", frames.TextTypeSentence),
				frames.NewTTSTextFrame("a", frames.TextTypeWord),
			},
		},
		{
			"TTSSpeakFrame",
			func(f frames.Frame) bool { _, ok := f.(frames.AnyTTSSpeakFrame); return ok },
			[]frames.Frame{frames.NewTTSSpeakFrame("a"), frames.NewBotBackchannelFrame("a")},
		},
		{
			"LLMFullResponseStartFrame",
			func(f frames.Frame) bool { _, ok := f.(frames.AnyLLMFullResponseStartFrame); return ok },
			[]frames.Frame{frames.NewLLMFullResponseStartFrame(), frames.NewVisionFullResponseStartFrame()},
		},
		{
			"LLMFullResponseEndFrame",
			func(f frames.Frame) bool { _, ok := f.(frames.AnyLLMFullResponseEndFrame); return ok },
			[]frames.Frame{frames.NewLLMFullResponseEndFrame(), frames.NewVisionFullResponseEndFrame()},
		},
		{
			"ErrorFrame",
			func(f frames.Frame) bool { _, ok := f.(frames.ErrorReport); return ok },
			[]frames.Frame{frames.NewErrorFrame("a"), frames.NewFatalErrorFrame("a")},
		},
	}
	for _, c := range cases {
		for _, f := range c.kinds {
			if !c.matches(f) {
				t.Errorf("%T does not match %s", f, c.name)
			}
		}
		if c.matches(frames.NewTextFrame("a")) {
			t.Errorf("a plain TextFrame matches %s", c.name)
		}
	}
	if got := frames.NewVisionTextFrame("a").LLMText().Text; got != "a" {
		t.Errorf("VisionTextFrame LLMText().Text = %q, want a", got)
	}
}
