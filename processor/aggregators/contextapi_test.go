package aggregators_test

import (
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline/pipelinetest"
	"github.com/gojargo/jargo/processor/aggregators"
)

// An assistant aggregator built alone writes a reply to its conversation, which
// its own accessors read.
func TestAnAssistantAggregatorBuiltAloneWritesTheReply(t *testing.T) {
	convo := frames.NewLLMContext("")
	assistant := aggregators.NewAssistantAggregator(convo)
	if assistant.Context() != convo {
		t.Fatal("Context is not the conversation the aggregator was built around")
	}
	if got := assistant.Role(); got != frames.RoleAssistant {
		t.Fatalf("Role = %q, want %q", got, frames.RoleAssistant)
	}
	pipelinetest.RunTest(t, assistant, pipelinetest.Options{
		FramesToSend: []frames.Frame{
			frames.NewLLMFullResponseStartFrame(),
			frames.NewTTSTextFrame("Hello there.", frames.TextTypeSentence),
			frames.NewLLMFullResponseEndFrame(),
			pipelinetest.NewSleepFrame(),
		},
	})
	messages := assistant.Messages()
	if len(messages) != 1 || messages[0].Role != frames.RoleAssistant || messages[0].Text != "Hello there." {
		t.Fatalf("messages = %+v, want the one reply", messages)
	}
	if got := assistant.AggregationString(); got != "" {
		t.Fatalf("AggregationString = %q after the turn closed, want none", got)
	}
}

// A user aggregator built alone exposes its conversation, and what is added
// through it lands there.
func TestAUserAggregatorBuiltAloneSharesItsConversation(t *testing.T) {
	convo := frames.NewLLMContext("")
	user := aggregators.NewUserAggregator(convo)
	if user.Context() != convo {
		t.Fatal("Context is not the conversation the aggregator was built around")
	}
	if got := user.Role(); got != frames.RoleUser {
		t.Fatalf("Role = %q, want %q", got, frames.RoleUser)
	}
	user.AddMessages([]frames.Message{{Role: frames.RoleUser, Text: "Hi."}})
	if messages := convo.Messages(); len(messages) != 1 || messages[0].Text != "Hi." {
		t.Fatalf("messages = %+v, want the one added", messages)
	}
	user.SetMessages(nil)
	if messages := user.Messages(); len(messages) != 0 {
		t.Fatalf("messages = %+v after SetMessages(nil), want none", messages)
	}
}
