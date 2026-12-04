package chat

import (
	"reflect"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/service/llm/adapter"
)

// audioMessage is a user message holding text and a WAV header as audio.
func audioMessage() frames.Message {
	return frames.Message{Role: frames.RoleUser, Content: []frames.ContentPart{
		{Type: frames.ContentPartText, Text: "Can you transcribe this audio?"},
		{Type: frames.ContentPartInputAudio, InputAudio: frames.ContentInputAudio{
			Data: "UklGRiQAAABXQVZFZm10IBAAAAABAAEARKwAAIhYAQACABAAZGF0YQAAAAA=", Format: "wav",
		}},
	}}
}

// TestInputAudioIsSentAsItStands checks an input_audio part keeps the shape it
// has in the conversation, which is the one the API takes.
func TestInputAudioIsSentAsItStands(t *testing.T) {
	t.Parallel()
	c := frames.NewLLMContext("")
	c.SetMessages([]frames.Message{audioMessage()})
	params, err := (&Adapter{}).LLMInvocationParams(t.Context(), c, adapter.Options{})
	if err != nil {
		t.Fatal(err)
	}
	content, _ := encoded(t, params.Messages[0])["content"].([]any)
	want := map[string]any{"type": "input_audio", "input_audio": map[string]any{
		"data": "UklGRiQAAABXQVZFZm10IBAAAAABAAEARKwAAIhYAQACABAAZGF0YQAAAAA=", "format": "wav",
	}}
	if len(content) != 2 || !reflect.DeepEqual(content[1], want) {
		t.Errorf("content %v, want the text then %v", content, want)
	}
}

// TestLoggingElidesAudioData checks a logged conversation shows that audio was
// sent without carrying its data.
func TestLoggingElidesAudioData(t *testing.T) {
	t.Parallel()
	c := frames.NewLLMContext("")
	c.SetMessages([]frames.Message{audioMessage()})
	logged := (&Adapter{}).MessagesForLogging(c)
	if len(logged) != 1 {
		t.Fatalf("logged %v, want one message", logged)
	}
	content, _ := logged[0]["content"].([]any)
	want := map[string]any{"type": "input_audio", "input_audio": map[string]any{"data": "...", "format": "wav"}}
	if len(content) != 2 || !reflect.DeepEqual(content[1], want) {
		t.Errorf("content %v, want the text then %v", content, want)
	}
	if got := c.Messages()[0].Content[1].InputAudio.Data; got != audioMessage().Content[1].InputAudio.Data {
		t.Errorf("conversation audio %q after logging", got)
	}
}
