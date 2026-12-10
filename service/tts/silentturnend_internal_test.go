package tts

// A reply ends downstream exactly once, with its own end frame, whether or not
// it said anything, so an observer tracking frames by id sees every reply end.
// A TTSSpeakFrame is not a reply and ends none.

import (
	"reflect"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/frames"
)

// runInlineReplies runs send through a service without word timings answering
// inline, whose contexts end shortly after their audio.
func runInlineReplies(t *testing.T, send ...frames.Frame) []frames.Frame {
	t.Helper()
	b := newTestBase("InlineTTS", &slowSynth{})
	b.stopFrameTimeout = 100 * time.Millisecond
	return runBase(t, b, send...)
}

func responseEnds(down []frames.Frame) []*frames.LLMFullResponseEndFrame {
	var out []*frames.LLMFullResponseEndFrame
	for _, f := range down {
		if end, ok := f.(*frames.LLMFullResponseEndFrame); ok {
			out = append(out, end)
		}
	}
	return out
}

func TestAReplyWithoutTextEndsDownstream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		end := frames.NewLLMFullResponseEndFrame()
		down := runInlineReplies(t, frames.NewLLMFullResponseStartFrame(), end, sleepFor(300*time.Millisecond))

		if got := responseEnds(down); len(got) != 1 || got[0] != end {
			t.Fatalf("reply ends = %v, want the one sent", got)
		}
	})
}

func TestAReplyWithoutTextBetweenSpokenOnesEndsOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		down := runInlineReplies(t,
			frames.NewLLMFullResponseStartFrame(),
			frames.NewTextFrame("First."),
			frames.NewLLMFullResponseEndFrame(),
			sleepFor(300*time.Millisecond),
			frames.NewLLMFullResponseStartFrame(),
			frames.NewLLMFullResponseEndFrame(),
			sleepFor(300*time.Millisecond),
			frames.NewLLMFullResponseStartFrame(),
			frames.NewTextFrame("Third."),
			frames.NewLLMFullResponseEndFrame(),
			sleepFor(300*time.Millisecond),
		)

		var got []string
		for _, f := range down {
			switch f.(type) {
			case *frames.LLMFullResponseStartFrame, *frames.LLMFullResponseEndFrame:
				got = append(got, reflect.TypeOf(f).Elem().Name())
			}
		}
		pair := []string{"LLMFullResponseStartFrame", "LLMFullResponseEndFrame"}
		if want := slices.Concat(pair, pair, pair); !slices.Equal(got, want) {
			t.Fatalf("reply boundaries = %v, want %v", got, want)
		}
	})
}

func TestASpeakFrameDoesNotEndAReply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		down := runInlineReplies(t, frames.NewTTSSpeakFrame("Standalone."), sleepFor(300*time.Millisecond))

		if got := responseEnds(down); len(got) != 0 {
			t.Fatalf("a speak frame pushed %d reply ends", len(got))
		}
	})
}
