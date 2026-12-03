package responses

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/service/llm/adapter"
)

// itemJSON is an input item as it goes on the wire, decoded back into a map.
func itemJSON(t *testing.T, item InputItem) map[string]any {
	t.Helper()
	raw, err := json.Marshal(item)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var got map[string]any
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	return got
}

// A reasoning message becomes a reasoning item.
func TestReasoningMessageBecomesReasoningItem(t *testing.T) {
	t.Parallel()
	convo := frames.NewLLMContext("")
	convo.AddMessage(NewReasoningMessage("rs_1",
		[]SummaryPart{{Type: SummaryTypeText, Text: "Let me think."}}, "ENCRYPTED"))

	got := itemJSON(t, paramsOf(t, convo, adapter.Options{}).Input[0])
	want := map[string]any{
		"type":              "reasoning",
		"id":                "rs_1",
		"summary":           []any{map[string]any{"type": "summary_text", "text": "Let me think."}},
		"encrypted_content": "ENCRYPTED",
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("item = %v, want %v", got, want)
	}
}

// Reasoning precedes the assistant message.
func TestReasoningPrecedesAssistantMessage(t *testing.T) {
	t.Parallel()
	convo := frames.NewLLMContext("")
	convo.AddMessage(NewReasoningMessage("rs_1", nil, "ENCRYPTED"))
	convo.AddAssistantMessage("Hello!")

	items := paramsOf(t, convo, adapter.Options{}).Input
	if len(items) != 2 || items[0].Type != ItemReasoning || items[1].Role != RoleAssistant {
		t.Errorf("input = %+v, want the reasoning item then the assistant message", items)
	}
}

// The summary is sent even when empty: the API requires one.
func TestReasoningWithoutEncryptedContentOmitsField(t *testing.T) {
	t.Parallel()
	convo := frames.NewLLMContext("")
	convo.AddMessage(NewReasoningMessage("rs_2", nil, ""))

	got := itemJSON(t, paramsOf(t, convo, adapter.Options{}).Input[0])
	if got["type"] != "reasoning" || got["id"] != "rs_2" {
		t.Errorf("item = %v, want reasoning rs_2", got)
	}
	if _, ok := got["encrypted_content"]; ok {
		t.Errorf("item = %v carries encrypted_content", got)
	}
	if summary, ok := got["summary"].([]any); !ok || len(summary) != 0 {
		t.Errorf("summary = %v, want an empty list", got["summary"])
	}
}

// reasoningSummary is the summary of the reasoning item reasoningConvo holds.
func reasoningSummary() []SummaryPart {
	return []SummaryPart{{Type: SummaryTypeText, Text: "thinking about the weather"}}
}

// reasoningConvo is a turn whose reply came with a reasoning item.
func reasoningConvo(encrypted string) *frames.LLMContext {
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("hello")
	convo.AddMessage(NewReasoningMessage("rs_123", reasoningSummary(), encrypted))
	convo.AddAssistantMessage("hi")
	return convo
}

// Encrypted reasoning content is elided from the logs.
func TestReasoningEncryptedContentIsElidedFromLogs(t *testing.T) {
	t.Parallel()
	msgs := (&Adapter{}).MessagesForLogging(reasoningConvo(strings.Repeat("gAAAA", 300)))
	if len(msgs) != 3 {
		t.Fatalf("messages = %v, want 3", msgs)
	}
	reasoning := msgs[1]
	if reasoning["type"] != "reasoning" || reasoning["id"] != "rs_123" {
		t.Errorf("reasoning = %v, want rs_123", reasoning)
	}
	want := []any{map[string]any{"type": SummaryTypeText, "text": "thinking about the weather"}}
	if !reflect.DeepEqual(reasoning["summary"], want) {
		t.Errorf("summary = %v, want %v", reasoning["summary"], want)
	}
	if reasoning["encrypted_content"] != "..." {
		t.Errorf("encrypted content = %.20v, want it elided", reasoning["encrypted_content"])
	}
}

// What is logged feeds the generation span's input attribute, so it must
// serialize.
func TestMessagesForLoggingAreJSONSerializable(t *testing.T) {
	t.Parallel()
	msgs := (&Adapter{}).MessagesForLogging(reasoningConvo(strings.Repeat("gAAAA", 300)))
	if _, err := json.Marshal(msgs); err != nil {
		t.Errorf("messages are not serializable: %v", err)
	}
}

// The conversation's universal messages are logged as they stand.
func TestStandardMessagesPassThroughToLogs(t *testing.T) {
	t.Parallel()
	msgs := (&Adapter{}).MessagesForLogging(reasoningConvo(strings.Repeat("gAAAA", 300)))
	if len(msgs) != 3 {
		t.Fatalf("messages = %v, want 3", msgs)
	}
	if want := (map[string]any{"role": "user", "content": "hello"}); !reflect.DeepEqual(msgs[0], want) {
		t.Errorf("message 0 = %v, want %v", msgs[0], want)
	}
	if want := (map[string]any{"role": "assistant", "content": "hi"}); !reflect.DeepEqual(msgs[2], want) {
		t.Errorf("message 2 = %v, want %v", msgs[2], want)
	}
}

// Eliding for the log leaves the conversation's reasoning item whole.
func TestContextNotMutatedByElision(t *testing.T) {
	t.Parallel()
	encrypted := strings.Repeat("gAAAA", 300)
	convo := reasoningConvo(encrypted)
	(&Adapter{}).MessagesForLogging(convo)
	stored, ok := convo.MessagesFor(LLMSpecificID)[1].Native.(InputItem)
	if !ok || stored.EncryptedContent != encrypted {
		t.Error("eliding for the log changed the conversation")
	}
}

// Reasoning without encrypted content is logged as is.
func TestReasoningWithoutEncryptedContentLoggedAsIs(t *testing.T) {
	t.Parallel()
	convo := frames.NewLLMContext("")
	convo.AddMessage(NewReasoningMessage("rs_9", nil, ""))
	msgs := (&Adapter{}).MessagesForLogging(convo)
	want := map[string]any{"type": "reasoning", "id": "rs_9", "summary": []any{}}
	if len(msgs) != 1 || !reflect.DeepEqual(msgs[0], want) {
		t.Errorf("messages = %v, want [%v]", msgs, want)
	}
	if _, err := json.Marshal(msgs); err != nil {
		t.Errorf("messages are not serializable: %v", err)
	}
}
