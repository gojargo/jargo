package anthropic

import (
	"reflect"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/service/llm/adapter"
)

// TestInputAudioIsSentAsItStands checks an input_audio part, which Anthropic
// does not take, reaches the request unchanged rather than being lost.
func TestInputAudioIsSentAsItStands(t *testing.T) {
	c := frames.NewLLMContext("")
	c.SetMessages([]frames.Message{{Role: frames.RoleUser, Content: []frames.ContentPart{
		{Type: frames.ContentPartText, Text: "Audio follows"},
		{Type: frames.ContentPartInputAudio, InputAudio: frames.ContentInputAudio{Data: "UklGRg==", Format: "wav"}},
	}}})
	params, err := (&Adapter{}).LLMInvocationParams(t.Context(), c, adapter.Options{})
	if err != nil {
		t.Fatal(err)
	}
	content := encodedContent(t, params.Messages[0])
	want := map[string]any{"type": "input_audio", "input_audio": map[string]any{"data": "UklGRg==", "format": "wav"}}
	if len(content) != 2 || !reflect.DeepEqual(content[1], want) {
		t.Errorf("content %v, want the text then %v", content, want)
	}
}
