package realtime

import (
	"testing"

	"github.com/gojargo/jargo/frames"
)

// A speech-to-speech service adds each message of an LLMMessagesAppendFrame
// to the provider's conversation as an item, with the message's role and the
// content type the API takes for that role.

// appendOne appends a message with role and returns the item it put in.
func appendOne(t *testing.T, s *LLMService, srv *recordingSession, role frames.Role) map[string]any {
	t.Helper()
	f := frames.NewLLMMessagesAppendFrame([]frames.Message{{Role: role, Text: "Hello!"}})
	onLoop(s, func() { s.handleMessagesAppend(t.Context(), f) })
	settle()
	items := srv.items()
	if len(items) != 1 {
		t.Fatalf("items = %v, want one", items)
	}
	return items[0]
}

// contentType is the type of an item's first content part.
func contentType(item map[string]any) string {
	content, _ := item["content"].([]any)
	if len(content) == 0 {
		return ""
	}
	part, _ := content[0].(map[string]any)
	kind, _ := part["type"].(string)
	return kind
}

func TestAnAppendedAssistantMessageGoesInAsOutputText(t *testing.T) {
	srv := newRecordingSession(t)
	s := startedService(t, srv)

	item := appendOne(t, s, srv, frames.RoleAssistant)

	if item["role"] != "assistant" || contentType(item) != "output_text" {
		t.Errorf("item = %v, want an assistant output_text message", item)
	}
}

func TestAnAppendedUserMessageGoesInAsInputText(t *testing.T) {
	srv := newRecordingSession(t)
	s := startedService(t, srv)

	item := appendOne(t, s, srv, frames.RoleUser)

	if item["role"] != "user" || contentType(item) != "input_text" {
		t.Errorf("item = %v, want a user input_text message", item)
	}
}

func TestAnAppendedAssistantMessageDoesNotStartAResponse(t *testing.T) {
	srv := newRecordingSession(t)
	s := startedService(t, srv)
	item := appendOne(t, s, srv, frames.RoleAssistant)
	id, _ := item["id"].(string)

	// The API reports every item it adds, this one included.
	onLoop(s, func() {
		s.handleEvent(t.Context(), &ServerEvent{
			Type: "conversation.item.added", Item: &ConversationItem{ID: id, Type: ItemMessage, Role: roleAssistant},
		})
	})

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.assistantResponse != nil {
		t.Error("the echo of an appended assistant message was taken for the model's response")
	}
}
