package aggregators_test

import (
	"slices"
	"testing"
	"testing/synctest"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor/aggregators"
)

// replyFrameTypes runs a reply through an assistant aggregator and returns the
// types of what reached the end, lifecycle frames and the messages the worker
// sends its client left out.
func replyFrameTypes(t *testing.T, in ...frames.Frame) []string {
	t.Helper()
	convo := frames.NewLLMContext("")
	task, seen, runDone := runProcessor(t, aggregators.New(convo).Assistant())
	task.QueueFrames(in)
	got := drainAfterGrace(seen)
	task.StopWhenDone()
	<-runDone
	return downstreamTypes(got)
}

// The reply's text and the response around it become conversation at the
// assistant aggregator and go no further: what is past it is the context and
// the turn.
func TestAssistantAggregatorConsumesTheReply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		got := replyFrameTypes(t,
			frames.NewLLMFullResponseStartFrame(),
			frames.NewLLMTextFrame("Hello from jargo!"),
			frames.NewLLMFullResponseEndFrame(),
		)
		want := []string{
			"*frames.LLMContextFrame",
			"*frames.LLMContextAssistantTimestampFrame",
			"*frames.LLMContextAssistantTurnFrame",
		}
		if !slices.Equal(got, want) {
			t.Errorf("reached the end %v, want %v", got, want)
		}
	})
}

// Spoken text and the push that records it stop at the aggregator too.
func TestAssistantAggregatorConsumesSpokenTextAndThePush(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started := frames.NewTTSStartedFrame()
		started.AppendToContext = true
		got := replyFrameTypes(t,
			started,
			frames.NewTTSTextFrame("Hello", frames.TextTypeSentence),
			frames.NewLLMAssistantPushAggregationFrame(),
		)
		for _, ty := range got {
			if ty == "*frames.TTSTextFrame" || ty == "*frames.LLMAssistantPushAggregationFrame" {
				t.Errorf("reached the end %v, want the spoken text and the push consumed", got)
			}
		}
	})
}

// A vision response is an LLM response: its brackets and text become
// conversation and are consumed like any other reply's.
func TestAssistantAggregatorConsumesAVisionReply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		got := replyFrameTypes(t,
			frames.NewVisionFullResponseStartFrame(),
			frames.NewVisionTextFrame("A cat on a sofa."),
			frames.NewVisionFullResponseEndFrame(),
		)
		want := []string{
			"*frames.LLMContextFrame",
			"*frames.LLMContextAssistantTimestampFrame",
			"*frames.LLMContextAssistantTurnFrame",
		}
		if !slices.Equal(got, want) {
			t.Errorf("reached the end %v, want %v", got, want)
		}
	})
}

// Every kind of text reaching the assistant aggregator stops there, the user's
// transcriptions included, which are no part of the assistant's turn.
func TestAssistantAggregatorConsumesEveryTextKind(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		got := replyFrameTypes(t,
			frames.NewTranscriptionFrame("hi", "u", "now"),
			frames.NewTranslationFrame("salut", "u", "now"),
		)
		for _, ty := range got {
			if ty == "*frames.TranscriptionFrame" || ty == "*frames.TranslationFrame" {
				t.Errorf("reached the end %v, want the text consumed", got)
			}
		}
	})
}
