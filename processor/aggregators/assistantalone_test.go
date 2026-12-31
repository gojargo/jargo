package aggregators_test

import (
	"context"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/pipeline/pipelinetest"
	"github.com/gojargo/jargo/processor/aggregators"
	"github.com/gojargo/jargo/workers"
)

// noPairedUserErrors counts the errors saying the assistant aggregator has no
// user aggregator paired with it.
func noPairedUserErrors(fs []frames.Frame) int {
	n := 0
	for _, f := range fs {
		if e, ok := f.(*frames.ErrorFrame); ok && strings.Contains(e.Error, "no paired user aggregator") {
			n++
		}
	}
	return n
}

// Realtime mode needs the assistant's reference to the user half to write the
// user's messages. An assistant aggregator built alone has none, so a realtime
// service describing itself is an error.
func TestRealtimeModeRequiresPairedUserAggregator(t *testing.T) {
	assistant := aggregators.NewAssistantAggregator(frames.NewLLMContext(""))
	_, up := pipelinetest.RunTest(t, assistant, pipelinetest.Options{
		FramesToSend: []frames.Frame{metadata("FakeRealtimeLLM", frames.LLMServiceKindRealtime)},
	})
	if n := noPairedUserErrors(up); n != 1 {
		t.Fatalf("errors about the missing user aggregator = %d, want 1 (upstream frames: %v)", n, up)
	}
}

// The same holds for an assistant aggregator told it serves a realtime service:
// it says so as the pipeline starts.
func TestRealtimeServiceModeRequiresPairedUserAggregatorAtStart(t *testing.T) {
	assistant := aggregators.NewAssistantAggregator(frames.NewLLMContext(""),
		aggregators.WithRealtimeServiceMode(true))
	_, up := pipelinetest.RunTest(t, assistant, pipelinetest.Options{})
	if n := noPairedUserErrors(up); n != 1 {
		t.Fatalf("errors about the missing user aggregator = %d, want 1 (upstream frames: %v)", n, up)
	}
}

// A cascade service needs no user half, so an assistant aggregator built alone
// starts without a word.
func TestACascadeServiceNeedsNoPairedUserAggregator(t *testing.T) {
	assistant := aggregators.NewAssistantAggregator(frames.NewLLMContext(""))
	_, up := pipelinetest.RunTest(t, assistant, pipelinetest.Options{
		FramesToSend: []frames.Frame{metadata("FakeLLM", frames.LLMServiceKindCascade)},
	})
	if n := noPairedUserErrors(up); n != 0 {
		t.Fatalf("errors about the missing user aggregator = %d, want none", n)
	}
}

// With no user half to have resolved them, the proposals travel on.
func TestProposedFramesPassThroughWithoutAPairedUserHalf(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		assistant := aggregators.NewAssistantAggregator(frames.NewLLMContext(""))
		task, seen, runDone := runPair(t, assistant)
		defer func() { task.StopWhenDone(); <-runDone }()

		task.QueueFrame(frames.NewProposedUserStartedSpeakingFrame())
		flushPipeline(t, task)
		task.QueueFrame(frames.NewProposedUserStoppedSpeakingFrame())

		if n := awaitMatching(seen, isProposal, 2); n != 2 {
			t.Errorf("proposals forwarded = %d, want 2 (no user half resolves them)", n)
		}
	})
}

// A thought that ends leaves nothing behind: an end with no start before it
// reports an empty thought, timed as the last one was, and writes nothing.
func TestAThoughtEndWithNoStartWritesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("")
		assistant := aggregators.NewAssistantAggregator(convo)

		var mu sync.Mutex
		var thoughts []aggregators.AssistantThought
		event.On(assistant.Events(), aggregators.EventAssistantThought,
			func(_ context.Context, th aggregators.AssistantThought) {
				mu.Lock()
				thoughts = append(thoughts, th)
				mu.Unlock()
			})

		task := pipeline.NewWorker(pipeline.New(assistant), pipeline.WorkerConfig{
			Params: pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
		})
		runDone := make(chan error, 1)
		go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()

		start, err := frames.NewLLMThoughtStartFrame(true, "anthropic")
		if err != nil {
			t.Fatal(err)
		}
		task.QueueFrame(start)
		task.QueueFrame(frames.NewLLMThoughtTextFrame("Let me work this out."))
		task.QueueFrame(frames.NewLLMThoughtEndFrame())
		task.QueueFrame(frames.NewLLMThoughtEndFrame())
		task.StopWhenDone()
		<-runDone
		settle()

		mu.Lock()
		defer mu.Unlock()
		if len(thoughts) != 2 {
			t.Fatalf("thoughts reported = %d, want two", len(thoughts))
		}
		if thoughts[1].Content != "" {
			t.Errorf("second thought = %q, want none", thoughts[1].Content)
		}
		if thoughts[1].Timestamp != thoughts[0].Timestamp {
			t.Errorf("second thought timed %q, want the first one's %q", thoughts[1].Timestamp, thoughts[0].Timestamp)
		}
		if msgs := convo.Messages(); len(msgs) != 1 {
			t.Fatalf("context messages = %+v, want only the thought that was started", msgs)
		}
	})
}

// A reply that is only spaces is still a reply: the turn's message is written,
// empty once the spaces around it are trimmed.
func TestAReplyOfSpacesWritesAnEmptyAssistantMessage(t *testing.T) {
	convo := frames.NewLLMContext("")
	assistant := aggregators.NewAssistantAggregator(convo)
	pipelinetest.RunTest(t, assistant, pipelinetest.Options{
		FramesToSend: []frames.Frame{
			frames.NewLLMFullResponseStartFrame(),
			frames.NewLLMTextFrame(" "),
			frames.NewLLMFullResponseEndFrame(),
			pipelinetest.NewSleepFrame(),
		},
	})
	messages := convo.Messages()
	if len(messages) != 1 || messages[0].Role != frames.RoleAssistant || messages[0].Text != "" {
		t.Fatalf("messages = %+v, want one empty assistant message", messages)
	}
}
