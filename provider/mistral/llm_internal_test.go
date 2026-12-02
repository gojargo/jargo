package mistral

import (
	"encoding/json"
	"testing"

	"github.com/gojargo/jargo/frames"
)

// answeredConvo is a conversation in which call_a has been made and answered
// and call_b has not been made at all.
func answeredConvo() *frames.LLMContext {
	convo := frames.NewLLMContext("be brief")
	convo.AddUserMessage("weather in Paris?")
	convo.AddAssistantToolCall(frames.ToolCall{ID: "call_a", Name: "get_weather"})
	convo.AddToolResult(frames.ToolResult{ID: "call_a", Name: "get_weather", Content: "sunny"})
	return convo
}

func toolCall(convo *frames.LLMContext, id, name string) frames.FunctionCallFromLLM {
	return frames.FunctionCallFromLLM{ToolCallID: id, FunctionName: name, Arguments: json.RawMessage(`{}`), Context: convo}
}

// TestDropAnsweredCalls checks the completion that answers a tool result does
// not run that tool a second time, while a call the conversation has no result
// for is left alone.
func TestDropAnsweredCalls(t *testing.T) {
	convo := answeredConvo()

	kept := dropAnsweredCalls([]frames.FunctionCallFromLLM{
		toolCall(convo, "call_a", "get_weather"),
		toolCall(convo, "call_b", "get_time"),
	})
	if len(kept) != 1 || kept[0].ToolCallID != "call_b" {
		t.Errorf("kept = %+v, want only the call the conversation has no result for", kept)
	}

	if kept := dropAnsweredCalls([]frames.FunctionCallFromLLM{toolCall(convo, "call_a", "get_weather")}); len(kept) != 0 {
		t.Errorf("kept = %+v, want nothing: every call was answered already", kept)
	}

	fresh := []frames.FunctionCallFromLLM{toolCall(frames.NewLLMContext(""), "call_c", "get_time")}
	if kept := dropAnsweredCalls(fresh); len(kept) != 1 {
		t.Errorf("kept = %+v, want the call: an empty conversation has answered nothing", kept)
	}

	// An id is what pairs a call to its result. Without one there is nothing to
	// match, so the call runs rather than being swallowed by the first result.
	if kept := dropAnsweredCalls([]frames.FunctionCallFromLLM{toolCall(convo, "", "get_time")}); len(kept) != 1 {
		t.Errorf("kept = %+v, want a call with no id to run", kept)
	}
}
