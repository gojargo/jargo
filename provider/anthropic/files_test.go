package anthropic

import (
	"errors"
	"strings"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/resolvertest"
	"github.com/gojargo/jargo/service/llm/adapter"
)

// An unsupported file MIME type fails the conversion rather than silently
// dropping the file, which would leave its accompanying text referring to a
// file Anthropic never receives.
func TestUnsupportedFileMIMETypeRaisesConversionError(t *testing.T) {
	convo := frames.NewLLMContext("")
	convo.AddMessage(frames.Message{Role: frames.RoleUser, Content: []frames.ContentPart{
		{Type: frames.ContentPartText, Text: "please summarize"},
		{Type: frames.ContentPartFileBase64, File: frames.ContentFile{
			FileData: "data:text/plain;base64,aGVsbG8=", Filename: "notes.txt", MIMEType: "text/plain",
		}},
	}})
	_, err := (&Adapter{}).LLMInvocationParams(t.Context(), convo, adapter.Options{})
	if _, ok := errors.AsType[*adapter.ConversionError](err); !ok {
		t.Fatalf("error = %v, want a *adapter.ConversionError", err)
	}
	if !strings.Contains(err.Error(), "unsupported 'file' MIME type") {
		t.Errorf("error = %q", err)
	}
}

// An inline image file becomes a base64 image block.
func TestImageFileBase64ConvertedToImageBlock(t *testing.T) {
	convo := resolvertest.FileBase64Context("data:image/png;base64,aGVsbG8=", "image/png", "a.png")
	params, err := (&Adapter{}).LLMInvocationParams(t.Context(), convo, adapter.Options{})
	if err != nil {
		t.Fatal(err)
	}
	img := params.Messages[0].Content[0].OfImage
	if img == nil || img.Source.OfBase64 == nil {
		t.Fatalf("block = %+v, want a base64 image", params.Messages[0].Content[0])
	}
	if src := img.Source.OfBase64; string(src.MediaType) != "image/png" || src.Data != "aGVsbG8=" {
		t.Errorf("source = %+v", src)
	}
}

// Anthropic fetches image and PDF URLs over http(s), and nothing else.
func TestAnthropicSupportsHTTPImagesAndPDFs(t *testing.T) {
	a := &Adapter{}
	if !a.SupportsFileURL("https://x.com/a.png", "image/png") ||
		!a.SupportsFileURL("https://x.com/a.pdf", "application/pdf") ||
		a.SupportsFileURL("https://x.com/a.mp4", "video/mp4") ||
		a.SupportsFileURL("s3://bucket/a.pdf", "application/pdf") {
		t.Error("SupportsFileURL disagrees")
	}
}

// A PDF URL Anthropic fetches becomes a URL document block, moved ahead of the
// text that goes with it.
func TestAPDFURLPassesThroughAsADocumentAheadOfTheText(t *testing.T) {
	convo := frames.NewLLMContext("")
	convo.AddMessage(frames.CreateFileURLMessage(frames.RoleUser, "application/pdf",
		"https://example.com/a.pdf", "a.pdf", "summarize this"))
	params, err := (&Adapter{}).LLMInvocationParams(t.Context(), convo, adapter.Options{})
	if err != nil {
		t.Fatal(err)
	}
	content := params.Messages[0].Content
	doc := content[0].OfDocument
	if doc == nil || doc.Source.OfURL == nil || doc.Source.OfURL.URL != "https://example.com/a.pdf" {
		t.Fatalf("first block = %+v, want the URL document", content[0])
	}
	if content[1].OfText == nil {
		t.Errorf("second block = %+v, want the text", content[1])
	}
}
