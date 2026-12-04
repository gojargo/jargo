package gemini

import (
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/service/llm/adapter"
)

// wavHeader is a WAV file holding no samples.
const wavHeader = "UklGRiQAAABXQVZFZm10IBAAAAABAAEARKwAAIhYAQACABAAZGF0YQAAAAA="

const tinyPNG = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg=="

func TestComplexMessageContentPreserved(t *testing.T) {
	c := frames.NewLLMContext("You are a helpful assistant that can analyze images and audio.")
	c.SetMessages([]frames.Message{
		frames.CreateImageURLMessage(frames.RoleUser, "data:image/jpeg;base64,"+tinyPNG, "What's in this image?"),
		{Role: frames.RoleAssistant, Content: []frames.ContentPart{
			{Type: frames.ContentPartText, Text: "Let me analyze this step by step:"},
			{Type: frames.ContentPartText, Text: "1. First, I'll examine the visual elements"},
			{Type: frames.ContentPartText, Text: "2. Then I'll provide my conclusions"},
		}},
		{Role: frames.RoleUser, Content: []frames.ContentPart{
			{Type: frames.ContentPartText, Text: "Can you transcribe this audio?"},
			{Type: frames.ContentPartInputAudio, InputAudio: frames.ContentInputAudio{Data: wavHeader, Format: "wav"}},
		}},
	})
	params, err := (&Adapter{}).LLMInvocationParams(t.Context(), c, adapter.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if params.SystemInstruction != "You are a helpful assistant that can analyze images and audio." {
		t.Errorf("system instruction %q", params.SystemInstruction)
	}
	if len(params.Contents) < 3 {
		t.Fatalf("contents %v, want the three messages", params.Contents)
	}

	user := params.Contents[0]
	parts := contentParts(user)
	if user[adapterKeyRole] != roleUser || len(parts) != 2 {
		t.Fatalf("user content %v, want text and an image", user)
	}
	if parts[0][adapterKeyText] != "What's in this image?" {
		t.Errorf("first part %v, want the text", parts[0])
	}
	blob, _ := parts[1][keyInlineData].(map[string]any)
	if blob[keyMIMEType] != "image/jpeg" || blob[keyData] != tinyPNG {
		t.Errorf("second part %v, want the inline image", parts[1])
	}

	model := params.Contents[1]
	if parts := contentParts(model); model[adapterKeyRole] != roleModel || len(parts) != 3 {
		t.Errorf("model content %v, want three text parts", model)
	}

	audio := params.Contents[2]
	parts = contentParts(audio)
	if audio[adapterKeyRole] != roleUser || len(parts) != 2 {
		t.Fatalf("audio content %v, want text and audio", audio)
	}
	if parts[0][adapterKeyText] != "Can you transcribe this audio?" {
		t.Errorf("first part %v, want the text", parts[0])
	}
	blob, _ = parts[1][keyInlineData].(map[string]any)
	if blob[keyMIMEType] != "audio/wav" || blob[keyData] != wavHeader {
		t.Errorf("second part %v, want the inline audio", parts[1])
	}
}

func TestImageURLBecomesFileData(t *testing.T) {
	c := frames.NewLLMContext("")
	c.SetMessages([]frames.Message{
		frames.CreateImageURLMessage(frames.RoleUser, "gs://bucket/a.jpg", ""),
	})
	params, err := (&Adapter{}).LLMInvocationParams(t.Context(), c, adapter.Options{})
	if err != nil {
		t.Fatal(err)
	}
	parts := contentParts(params.Contents[0])
	file, _ := parts[0][keyFileData].(map[string]any)
	if file[keyFileURI] != "gs://bucket/a.jpg" {
		t.Errorf("part %v, want file data for the URL", parts[0])
	}
}

func TestLoggingElidesInlineImageData(t *testing.T) {
	c := frames.NewLLMContext("")
	c.SetMessages([]frames.Message{
		frames.CreateImageURLMessage(frames.RoleUser, "data:image/png;base64,"+tinyPNG, "look"),
	})
	logged := (&Adapter{}).MessagesForLogging(c)
	parts := contentParts(logged[0])
	blob, _ := parts[1][keyInlineData].(map[string]any)
	if blob[keyData] != "..." {
		t.Errorf("logged part %v, want its data elided", parts[1])
	}
	// The conversation keeps its image.
	if got := c.Messages()[0].Content[1].ImageURL; got != "data:image/png;base64,"+tinyPNG {
		t.Errorf("conversation url %q after logging", got)
	}
}
