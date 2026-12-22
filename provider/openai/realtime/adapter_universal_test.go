package realtime

import (
	"encoding/json"
	"testing"

	"github.com/gojargo/jargo/frames"
)

// A message made of parts goes in with its text parts joined, whatever else it
// holds.
func TestAUserMessageOfPartsJoinsItsText(t *testing.T) {
	m := frames.Message{Role: frames.RoleUser, Content: []frames.ContentPart{
		{Type: frames.ContentPartText, Text: "What is"},
		{Type: frames.ContentPartImageURL, ImageURL: "https://example.com/cat.jpg"},
		{Type: frames.ContentPartText, Text: "this?"},
	}}
	items := (&Adapter{}).ToConversationItems(m)
	if len(items) != 1 || items[0].Content[0].Text != m.StandardText() || m.StandardText() == "" {
		t.Errorf("items = %+v, want one with the parts' text %q", items, m.StandardText())
	}
}

// An assistant message calling functions goes in as an item for each call, after
// what it says.
func TestAnAssistantToolCallGoesInAsAFunctionCallEach(t *testing.T) {
	items := (&Adapter{}).ToConversationItems(frames.Message{
		Role: frames.RoleAssistant, Text: "Let me check.", ToolCalls: []frames.ToolCall{
			{ID: "call_1", Name: "get_weather", Args: json.RawMessage(`{"location":"Paris"}`)},
			{ID: "call_2", Name: "get_time", Args: json.RawMessage(`{}`)},
		},
	})
	if len(items) != 3 || items[0].Role != roleAssistant || items[1].CallID != "call_1" || items[2].CallID != "call_2" {
		t.Errorf("items = %+v, want the text and both calls", items)
	}
}
