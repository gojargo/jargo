package responses

import (
	"reflect"
	"testing"

	"github.com/gojargo/jargo/frames"
)

// TestInputAudioIsSentAsItStands checks an input_audio part keeps the shape it
// has in the conversation.
func TestInputAudioIsSentAsItStands(t *testing.T) {
	t.Parallel()
	input := inputFor(t, frames.Message{Role: frames.RoleUser, Content: []frames.ContentPart{
		{Type: frames.ContentPartInputAudio, InputAudio: frames.ContentInputAudio{Data: "UklGRg==", Format: "wav"}},
	}})
	want := map[string]any{"type": "input_audio", "input_audio": map[string]any{"data": "UklGRg==", "format": "wav"}}
	if content := encodedParts(t, input[0]); len(content) != 1 || !reflect.DeepEqual(content[0], want) {
		t.Errorf("content %v, want %v", content, want)
	}
}

// TestLoggingElidesAudioData checks a logged conversation shows that audio was
// sent without carrying its data.
func TestLoggingElidesAudioData(t *testing.T) {
	t.Parallel()
	c := frames.NewLLMContext("")
	c.SetMessages([]frames.Message{{Role: frames.RoleUser, Content: []frames.ContentPart{
		{Type: frames.ContentPartInputAudio, InputAudio: frames.ContentInputAudio{Data: "UklGRg==", Format: "wav"}},
	}}})
	logged := (&Adapter{}).MessagesForLogging(c)
	want := map[string]any{"type": "input_audio", "input_audio": map[string]any{"data": "...", "format": "wav"}}
	if len(logged) != 1 {
		t.Fatalf("logged %v, want one message", logged)
	}
	if content, _ := logged[0]["content"].([]any); len(content) != 1 || !reflect.DeepEqual(content[0], want) {
		t.Errorf("content %v, want %v", content, want)
	}
}
