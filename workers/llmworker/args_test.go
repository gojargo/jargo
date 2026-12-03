package llmworker_test

import (
	"reflect"
	"testing"
	"time"

	"github.com/gojargo/jargo/bus"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/workers/llmworker"
)

// richMessages are messages carrying more than text: an image with the text
// that goes with it, and an assistant turn that called a tool.
func richMessages() []frames.Message {
	return []frames.Message{
		frames.CreateImageURLMessage(frames.RoleUser, "https://example.com/menu.png", "What is on the menu?"),
		{Role: frames.RoleAssistant, ToolCalls: []frames.ToolCall{
			{ID: "call_1", Name: "book", Args: []byte(`{"people":2}`)},
		}},
	}
}

// TestActivationMessagesReachTheConversationAsGiven checks the messages an
// activation carries are appended as they are, so an image part or a message
// written for one provider is not lost on the way.
func TestActivationMessagesReachTheConversationAsGiven(t *testing.T) {
	var h *harness
	h = newHarness(t, &h, nil, nil)
	want := append(richMessages(), frames.NewLLMSpecificMessage("openai", map[string]any{"role": "user"}))

	if err := h.worker.OnActivated(h.ctx, llmworker.ActivationArgs{Messages: want}.ToMap()); err != nil {
		t.Fatal(err)
	}

	if !waitFor(3*time.Second, func() bool { return len(h.sink.lastAppended()) == len(want) }) {
		t.Fatalf("appended %+v, want the activation's messages", h.sink.lastAppended())
	}
	if got := h.sink.lastAppended(); !reflect.DeepEqual(got, want) {
		t.Errorf("appended %+v, want %+v", got, want)
	}
}

// TestActivationMessagesCrossTheBus checks the messages survive being written
// to a network bus and read back, which is how a worker in another process is
// activated.
func TestActivationMessagesCrossTheBus(t *testing.T) {
	want := richMessages()
	s := bus.NewJSONSerializer(nil)
	data, err := s.Serialize(&bus.ActivateWorkerMessage{Args: llmworker.ActivationArgs{Messages: want}.ToMap()})
	if err != nil {
		t.Fatal(err)
	}
	m, err := s.Deserialize(data)
	if err != nil {
		t.Fatal(err)
	}
	activate, ok := m.(*bus.ActivateWorkerMessage)
	if !ok {
		t.Fatalf("read back a %T", m)
	}
	if got := llmworker.ActivationArgsFrom(activate.Args).Messages; !reflect.DeepEqual(got, want) {
		t.Errorf("messages = %+v, want %+v", got, want)
	}
}
