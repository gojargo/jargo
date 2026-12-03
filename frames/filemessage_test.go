package frames_test

import (
	"testing"

	"github.com/gojargo/jargo/frames"
)

const pdf = "data:application/pdf;base64,abc123"

func TestCreateFileMessageBytesProducesAFileItem(t *testing.T) {
	m := frames.CreateFileMessage("", frames.FileSourceBytes, "application/pdf",
		"data:application/pdf;base64,JVBERi0xLjQ=", "", "")
	if m.Role != frames.RoleUser || len(m.Content) != 1 {
		t.Fatalf("message = %+v, want one user part", m)
	}
	p := m.Content[0]
	if p.Type != frames.ContentPartFileBase64 || p.File.FileData != "data:application/pdf;base64,JVBERi0xLjQ=" ||
		p.File.MIMEType != "application/pdf" {
		t.Errorf("part = %+v, want the inline file", p)
	}
	if p.File.Filename != "" {
		t.Errorf("filename = %q, want empty when not given", p.File.Filename)
	}
}

func TestCreateFileMessageBytesKeepsFilenameAndText(t *testing.T) {
	m := frames.CreateFileMessage("", frames.FileSourceBytes, "application/pdf", pdf, "report.pdf",
		"Please summarize this document")
	if len(m.Content) != 2 || m.Content[0].Type != frames.ContentPartText ||
		m.Content[0].Text != "Please summarize this document" || m.Content[1].Type != frames.ContentPartFileBase64 {
		t.Fatalf("content = %+v, want the text then the file", m.Content)
	}
	if m.Content[1].File.Filename != "report.pdf" {
		t.Errorf("filename = %q, want report.pdf", m.Content[1].File.Filename)
	}
}

func TestCreateFileMessageURLDelegatesToFileURLMessage(t *testing.T) {
	m := frames.CreateFileMessage("", frames.FileSourceURL, "application/pdf", "https://example.com/doc.pdf",
		"doc.pdf", "")
	if len(m.Content) != 1 {
		t.Fatalf("content = %+v, want one part", m.Content)
	}
	p := m.Content[0]
	if p.Type != frames.ContentPartFileURL || p.File.URL != "https://example.com/doc.pdf" ||
		p.File.Filename != "doc.pdf" || p.File.MIMEType != "application/pdf" {
		t.Errorf("part = %+v, want the file by URL", p)
	}
}

func TestCreateFileURLMessageStructure(t *testing.T) {
	m := frames.CreateFileURLMessage("", "image/jpeg", "https://example.com/photo.jpg", "photo.jpg",
		"What is in this image?")
	if len(m.Content) != 2 || m.Content[0].Text != "What is in this image?" {
		t.Fatalf("content = %+v, want the text then the file", m.Content)
	}
	p := m.Content[1]
	if p.Type != frames.ContentPartFileURL || p.File.URL != "https://example.com/photo.jpg" ||
		p.File.Filename != "photo.jpg" || p.File.MIMEType != "image/jpeg" {
		t.Errorf("part = %+v, want the file by URL", p)
	}
}

func TestAddFileFrameMessageAppendsToContext(t *testing.T) {
	c := frames.NewLLMContext("")
	c.AddFileFrameMessage(frames.FileSourceBytes, "application/pdf", pdf, "", "test.pdf", "")
	msgs := c.Messages()
	if len(msgs) != 1 || msgs[0].Role != frames.RoleUser || msgs[0].Content[0].File.Filename != "test.pdf" {
		t.Errorf("messages = %+v, want the user's file", msgs)
	}
}

func addPDF(c *frames.LLMContext, data string) {
	c.AddFileFrameMessage(frames.FileSourceBytes, "application/pdf", data, "", "", "")
}

func TestRemoveInvalidFileMessageRemovesTheOnlyFileMessage(t *testing.T) {
	c := frames.NewLLMContext("")
	c.AddUserMessage("hello")
	addPDF(c, pdf)

	if !c.RemoveInvalidFileMessage() {
		t.Fatal("removed = false, want true")
	}
	if msgs := c.Messages(); len(msgs) != 1 || msgs[0].Text != "hello" {
		t.Errorf("messages = %+v, want only hello", msgs)
	}
}

func TestRemoveInvalidFileMessageRecognizesFileURL(t *testing.T) {
	c := frames.NewLLMContext("")
	c.AddMessage(frames.CreateFileURLMessage("", "", "https://example.com/doc.pdf", "", ""))

	if !c.RemoveInvalidFileMessage() || len(c.Messages()) != 0 {
		t.Errorf("messages = %+v, want the file by URL removed", c.Messages())
	}
}

func TestRemoveInvalidFileMessageRemovesAnImageMessage(t *testing.T) {
	c := frames.NewLLMContext("")
	c.AddUserMessage("hello")
	if err := c.AddImageFrameMessage("image/png", 2, 2, []byte("\x89PNG fake"), "", ""); err != nil {
		t.Fatal(err)
	}

	if !c.RemoveInvalidFileMessage() {
		t.Fatal("removed = false, want true")
	}
	if msgs := c.Messages(); len(msgs) != 1 || msgs[0].Text != "hello" {
		t.Errorf("messages = %+v, want only hello", msgs)
	}
}

func TestRemoveInvalidFileMessageLeavesAConfirmedImage(t *testing.T) {
	c := frames.NewLLMContext("")
	if err := c.AddImageFrameMessage("image/png", 2, 2, []byte("\x89PNG fake"), "", ""); err != nil {
		t.Fatal(err)
	}
	c.AddAssistantMessage("Nice photo.")
	c.AddUserMessage("thanks")

	if c.RemoveInvalidFileMessage() || len(c.Messages()) != 3 {
		t.Errorf("messages = %+v, want all three kept", c.Messages())
	}
}

// Audio in a conversation is ordinary conversation appended every turn, not an
// attachment: removing it on an unrelated rejection would lose what was said.
func TestRemoveInvalidFileMessageDoesNotRemoveAnAudioMessage(t *testing.T) {
	c := frames.NewLLMContext("")
	c.AddMessage(frames.Message{Role: frames.RoleUser, Content: []frames.ContentPart{{
		Type:       frames.ContentPartInputAudio,
		InputAudio: frames.ContentInputAudio{Data: "aGk=", Format: "wav"},
	}}})

	if c.RemoveInvalidFileMessage() || len(c.Messages()) != 1 {
		t.Errorf("messages = %+v, want the audio message kept", c.Messages())
	}
}

func TestRemoveInvalidFileMessageRemovesTheOldestPendingFile(t *testing.T) {
	c := frames.NewLLMContext("")
	addPDF(c, "data:application/pdf;base64,first")
	addPDF(c, "data:application/pdf;base64,second")

	if !c.RemoveInvalidFileMessage() {
		t.Fatal("removed = false, want true")
	}
	msgs := c.Messages()
	if len(msgs) != 1 || msgs[0].Content[0].File.FileData != "data:application/pdf;base64,second" {
		t.Errorf("messages = %+v, want only the second file", msgs)
	}
}

func TestRemoveInvalidFileMessageLeavesAConfirmedFile(t *testing.T) {
	c := frames.NewLLMContext("")
	addPDF(c, pdf)
	c.AddAssistantMessage("Here's a summary.")
	c.AddUserMessage("what does it say?")

	if c.RemoveInvalidFileMessage() || len(c.Messages()) != 3 {
		t.Errorf("messages = %+v, want all three kept", c.Messages())
	}
}

func TestRemoveInvalidFileMessageDespiteANewerNonFileMessage(t *testing.T) {
	c := frames.NewLLMContext("")
	addPDF(c, pdf)
	c.AddUserMessage("what does it say?")

	if !c.RemoveInvalidFileMessage() {
		t.Fatal("removed = false, want true")
	}
	if msgs := c.Messages(); len(msgs) != 1 || msgs[0].Text != "what does it say?" {
		t.Errorf("messages = %+v, want only the question", msgs)
	}
}

func TestRemoveInvalidFileMessageFalseWithoutAFile(t *testing.T) {
	c := frames.NewLLMContext("")
	c.AddUserMessage("hello")

	if c.RemoveInvalidFileMessage() || len(c.Messages()) != 1 {
		t.Errorf("messages = %+v, want hello kept", c.Messages())
	}
}

func TestRemoveInvalidFileMessageSkipsLLMSpecificMessages(t *testing.T) {
	c := frames.NewLLMContext("")
	c.AddMessage(frames.NewLLMSpecificMessage("openai", map[string]any{
		"role": "user", "content": []any{map[string]any{"type": "file_base64", "file": map[string]any{}}},
	}))
	c.AddUserMessage("plain text")

	if c.RemoveInvalidFileMessage() || len(c.Messages()) != 2 {
		t.Errorf("messages = %+v, want both kept", c.Messages())
	}
}
