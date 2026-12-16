package aggregators_test

import (
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline/pipelinetest"
	"github.com/gojargo/jargo/processor/aggregators"
)

// Tests for a run a tool result or an appended message holds for the bot to
// stop speaking. Closing the assistant turn records it downstream, which is not
// a run, so the held run survives it; only a response that starts, or an
// upstream push, settles it.

// upstreamContextFrames counts the context frames pushed upstream, each of which
// runs the LLM.
func upstreamContextFrames(up []frames.Frame) int {
	n := 0
	for _, f := range up {
		if _, ok := f.(*frames.LLMContextFrame); ok {
			n++
		}
	}
	return n
}

// A TTS holds the reply's end frame behind its audio, so the turn can close
// before the bot stops.
func TestAResultHeldForTheBotSurvivesTheReplyClosingFirst(t *testing.T) {
	assistant := aggregators.New(frames.NewLLMContext("")).Assistant()
	_, up := pipelinetest.RunTest(t, assistant, pipelinetest.Options{
		FramesToSend: []frames.Frame{
			frames.NewBotStartedSpeakingFrame(),
			frames.NewLLMFullResponseStartFrame(),
			frames.NewTTSTextFrame("Let me check on that.", frames.TextTypeSentence),
			frames.NewFunctionCallInProgressFrame("1", "lookup", nil, true, ""),
			pipelinetest.NewSleepFrame(),
			// Arrives while the bot speaks, so the push waits for it to stop.
			frames.NewFunctionCallResultFrame("1", "lookup", nil, `{"answer": 42}`),
			pipelinetest.NewSleepFrame(),
			frames.NewLLMFullResponseEndFrame(),
			pipelinetest.NewSleepFrame(),
			frames.NewBotStoppedSpeakingFrame(),
			pipelinetest.NewSleepFrame(),
		},
	})
	if got := upstreamContextFrames(up); got != 1 {
		t.Fatalf("context frames upstream = %d, want 1", got)
	}
}

// Committing a turn a TTSSpeakFrame drove leaves the held run in place.
func TestAnAppendHeldForTheBotSurvivesASpokenTurnClosingFirst(t *testing.T) {
	assistant := aggregators.New(frames.NewLLMContext("")).Assistant()
	_, up := pipelinetest.RunTest(t, assistant, pipelinetest.Options{
		FramesToSend: []frames.Frame{
			frames.NewBotStartedSpeakingFrame(),
			frames.NewTTSStartedFrame(),
			frames.NewTTSTextFrame("One moment.", frames.TextTypeSentence),
			appendFrame("Backend: Done.", true),
			pipelinetest.NewSleepFrame(),
			frames.NewLLMAssistantPushAggregationFrame(),
			pipelinetest.NewSleepFrame(),
			frames.NewBotStoppedSpeakingFrame(),
			pipelinetest.NewSleepFrame(),
		},
	})
	if got := upstreamContextFrames(up); got != 1 {
		t.Fatalf("context frames upstream = %d, want 1", got)
	}
}

// A user turn that does not interrupt runs the LLM, and that response answers
// the result.
func TestAResponseStartedElsewhereSettlesAHeldResult(t *testing.T) {
	assistant := aggregators.New(frames.NewLLMContext("")).Assistant()
	_, up := pipelinetest.RunTest(t, assistant, pipelinetest.Options{
		FramesToSend: []frames.Frame{
			frames.NewBotStartedSpeakingFrame(),
			frames.NewLLMFullResponseStartFrame(),
			frames.NewTTSTextFrame("Let me check.", frames.TextTypeSentence),
			frames.NewFunctionCallInProgressFrame("1", "lookup", nil, false, ""),
			pipelinetest.NewSleepFrame(),
			frames.NewFunctionCallResultFrame("1", "lookup", nil, `{"answer": 42}`),
			pipelinetest.NewSleepFrame(),
			frames.NewUserStartedSpeakingFrame(),
			frames.NewLLMFullResponseEndFrame(),
			pipelinetest.NewSleepFrame(),
			// The user is speaking, so the held push waits.
			frames.NewBotStoppedSpeakingFrame(),
			pipelinetest.NewSleepFrame(),
			// The user's turn runs the LLM from the user aggregator.
			frames.NewUserStoppedSpeakingFrame(),
			frames.NewBotStartedSpeakingFrame(),
			frames.NewLLMFullResponseStartFrame(),
			frames.NewTTSTextFrame("The answer is 42.", frames.TextTypeSentence),
			frames.NewLLMFullResponseEndFrame(),
			pipelinetest.NewSleepFrame(),
			frames.NewBotStoppedSpeakingFrame(),
			pipelinetest.NewSleepFrame(),
		},
	})
	if got := upstreamContextFrames(up); got != 0 {
		t.Fatalf("context frames upstream = %d, want 0", got)
	}
}

// Closing a turn only keeps a run that was already waiting; it never starts one.
func TestATurnClosingWithNothingHeldRunsNoLLM(t *testing.T) {
	assistant := aggregators.New(frames.NewLLMContext("")).Assistant()
	_, up := pipelinetest.RunTest(t, assistant, pipelinetest.Options{
		FramesToSend: []frames.Frame{
			frames.NewBotStartedSpeakingFrame(),
			frames.NewLLMFullResponseStartFrame(),
			frames.NewTTSTextFrame("Have a great day.", frames.TextTypeSentence),
			frames.NewLLMFullResponseEndFrame(),
			pipelinetest.NewSleepFrame(),
			frames.NewBotStoppedSpeakingFrame(),
			pipelinetest.NewSleepFrame(),
		},
	})
	if got := upstreamContextFrames(up); got != 0 {
		t.Fatalf("context frames upstream = %d, want 0", got)
	}
}
