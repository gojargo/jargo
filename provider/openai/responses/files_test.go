package responses

import (
	"testing"

	"github.com/gojargo/jargo/files"
	"github.com/gojargo/jargo/internal/resolvertest"
	"github.com/gojargo/jargo/service/llm/adapter"
)

func firstPart(t *testing.T, a *Adapter, url, mime, filename string) ContentPart {
	t.Helper()
	params, err := a.LLMInvocationParams(t.Context(), resolvertest.FileURLContext(url, mime, filename), adapter.Options{})
	if err != nil {
		t.Fatal(err)
	}
	return params.Input[0].ContentParts[0]
}

// An image given as a file URL becomes an input_image, not an input_file.
func TestImageFileURLConvertedToInputImage(t *testing.T) {
	part := firstPart(t, &Adapter{}, "https://example.com/photo.jpg", "image/jpeg", "")
	if part.Type != ContentInputImage || part.ImageURL != "https://example.com/photo.jpg" {
		t.Errorf("part = %+v", part)
	}
}

// Any other file given by URL becomes an input_file.
func TestNonImageFileURLConvertedToInputFile(t *testing.T) {
	part := firstPart(t, &Adapter{}, "https://example.com/doc.pdf", "application/pdf", "")
	if part.Type != ContentInputFile || part.FileURL != "https://example.com/doc.pdf" {
		t.Errorf("part = %+v", part)
	}
}

// An inline image file becomes an input_image carrying its data URL.
func TestImageFileBase64ConvertedToInputImage(t *testing.T) {
	const dataURL = "data:image/png;base64,aGVsbG8="
	params, err := (&Adapter{}).LLMInvocationParams(t.Context(),
		resolvertest.FileBase64Context(dataURL, "image/png", "a.png"), adapter.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if part := params.Input[0].ContentParts[0]; part.Type != ContentInputImage || part.ImageURL != dataURL {
		t.Errorf("part = %+v", part)
	}
}

// The Responses API fetches any http(s) URL itself.
func TestOpenAIResponsesSupportsHTTP(t *testing.T) {
	a := &Adapter{}
	if !a.SupportsFileURL("https://x.com/a.pdf", "application/pdf") ||
		!a.SupportsFileURL("https://x.com/a.png", "image/png") ||
		a.SupportsFileURL("gs://bucket/a.pdf", "application/pdf") {
		t.Error("SupportsFileURL disagrees")
	}
}

// A URL on a private network the API cannot reach is fetched here and inlined
// as an input_file with its name.
func TestAPrivateFileURLIsInlined(t *testing.T) {
	r := resolvertest.NewStubbedResolver(t, []byte("x"))
	r.Reachability["https://internal.example.com/a.pdf"] = files.ReachabilityAllowed
	a := &Adapter{}
	a.SetFileResolver(r.Resolver)
	part := firstPart(t, a, "https://internal.example.com/a.pdf", "application/pdf", "a.pdf")
	if part.Type != ContentInputFile || part.FileData != "data:application/pdf;base64,eA==" ||
		part.Filename == nil || *part.Filename != "a.pdf" {
		t.Errorf("part = %+v", part)
	}
}
