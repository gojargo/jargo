package chat

import (
	"encoding/base64"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/gojargo/jargo/files"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/resolvertest"
	"github.com/gojargo/jargo/service/llm/adapter"
)

var errNope = errors.New("nope") //nolint:gochecknoglobals // a fetch failure

func wantConversionError(t *testing.T, err error, contains string) {
	t.Helper()
	if _, ok := errors.AsType[*adapter.ConversionError](err); !ok {
		t.Fatalf("error = %v, want a *adapter.ConversionError", err)
	}
	if !strings.Contains(err.Error(), contains) {
		t.Errorf("error = %q, want it to mention %q", err, contains)
	}
}

// An unsupported file MIME type fails the conversion rather than silently
// dropping the file, which would leave its accompanying text referencing a file
// OpenAI never receives.
func TestUnsupportedFileMIMETypeRaisesConversionError(t *testing.T) {
	convo := frames.NewLLMContext("")
	convo.AddMessage(frames.Message{Role: frames.RoleUser, Content: []frames.ContentPart{
		{Type: frames.ContentPartText, Text: "please summarize"},
		{Type: frames.ContentPartFileBase64, File: frames.ContentFile{
			FileData: "data:text/plain;base64,aGVsbG8=", Filename: "notes.txt", MIMEType: "text/plain",
		}},
	}})
	_, err := (&Adapter{}).LLMInvocationParams(t.Context(), convo, adapter.Options{})
	wantConversionError(t, err, "unsupported 'file' MIME type")
}

// A file URL OpenAI cannot consume, with nothing resolved, fails the
// conversion.
func TestUnsupportedFileURLRaisesConversionError(t *testing.T) {
	convo := resolvertest.FileURLContext("https://example.com/doc.pdf", "application/pdf", "")
	_, err := (&Adapter{}).LLMInvocationParams(t.Context(), convo, adapter.Options{})
	wantConversionError(t, err, "unresolved file URL")
}

// An image given as a file URL becomes an image_url part, which OpenAI fetches.
func TestImageFileURLConvertedToImageURL(t *testing.T) {
	convo := resolvertest.FileURLContext("https://example.com/photo.jpg", "image/jpeg", "")
	params, err := (&Adapter{}).LLMInvocationParams(t.Context(), convo, adapter.Options{})
	if err != nil {
		t.Fatal(err)
	}
	part := params.Messages[0].ContentParts[0]
	if part.Type != ContentPartImageURL || part.ImageURL.URL != "https://example.com/photo.jpg" {
		t.Errorf("part = %+v, want the image URL", part)
	}
}

// An inline image file becomes an image_url part carrying its data URL.
func TestImageFileBase64ConvertedToImageURL(t *testing.T) {
	const dataURL = "data:image/png;base64,aGVsbG8="
	convo := resolvertest.FileBase64Context(dataURL, "image/png", "a.png")
	params, err := (&Adapter{}).LLMInvocationParams(t.Context(), convo, adapter.Options{})
	if err != nil {
		t.Fatal(err)
	}
	part := params.Messages[0].ContentParts[0]
	if part.Type != ContentPartImageURL || part.ImageURL.URL != dataURL {
		t.Errorf("part = %+v, want the data URL", part)
	}
}

// OpenAI chat completions fetches image URLs over http(s) only.
func TestOpenAISupportsHTTPImagesOnly(t *testing.T) {
	a := &Adapter{}
	if !a.SupportsFileURL("https://x.com/a.png", "image/png") ||
		a.SupportsFileURL("https://x.com/a.pdf", "application/pdf") ||
		a.SupportsFileURL("s3://bucket/a.png", "image/png") {
		t.Error("SupportsFileURL disagrees")
	}
}

// A URL OpenAI consumes, publicly reachable, passes through and the context is
// left untouched.
func TestSupportedPublicURLPassesThroughUntouched(t *testing.T) {
	convo := resolvertest.FileURLContext("https://example.com/a.png", "image/png", "doc.pdf")
	before := convo.Messages()
	r := resolvertest.NewStubbedResolver(t, []byte("%PDF-1.4 fetched"))
	r.Reachability["https://example.com/a.png"] = files.ReachabilityPublic
	a := &Adapter{}
	a.SetFileResolver(r.Resolver)
	if err := a.PrepareFileContent(t.Context(), a, convo); err != nil {
		t.Fatal(err)
	}
	if got := r.Fetched(); len(got) != 0 {
		t.Errorf("fetched %v, want nothing", got)
	}
	if !reflect.DeepEqual(convo.Messages(), before) {
		t.Error("the context changed")
	}
}

// A URL OpenAI cannot consume is fetched and inlined at conversion, while the
// context still holds the URL.
func TestUnsupportedURLIsFetchedAndInlinedAtConversion(t *testing.T) {
	raw := []byte("%PDF-1.4 fetched")
	convo := resolvertest.FileURLContext("https://example.com/a.pdf", "application/pdf", "doc.pdf")
	before := convo.Messages()
	r := resolvertest.NewStubbedResolver(t, raw)
	a := &Adapter{}
	a.SetFileResolver(r.Resolver)

	params, err := a.LLMInvocationParams(t.Context(), convo, adapter.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if got := r.Fetched(); !slices.Equal(got, []string{"https://example.com/a.pdf"}) {
		t.Errorf("fetched %v", got)
	}
	parts := params.Messages[0].ContentParts
	item := parts[len(parts)-1]
	want := "data:application/pdf;base64," + base64.StdEncoding.EncodeToString(raw)
	if item.Type != ContentPartFile || item.File.FileData != want || item.File.Filename != "doc.pdf" {
		t.Errorf("item = %+v, want the inlined PDF", item)
	}
	if !reflect.DeepEqual(convo.Messages(), before) {
		t.Error("the context changed")
	}
}

// Reachability is classified once per URL, however many passes run.
func TestReachabilityClassifiedOncePerURL(t *testing.T) {
	convo := resolvertest.FileURLContext("https://example.com/a.png", "image/png", "doc.pdf")
	r := resolvertest.NewStubbedResolver(t, []byte("x"))
	a := &Adapter{}
	a.SetFileResolver(r.Resolver)
	for range 2 {
		if err := a.PrepareFileContent(t.Context(), a, convo); err != nil {
			t.Fatal(err)
		}
	}
	if n := r.Classified(); n != 1 {
		t.Errorf("classifications = %d, want 1", n)
	}
}

// A failed fetch fails the conversion.
func TestFetchFailureRaisesConversionError(t *testing.T) {
	convo := resolvertest.FileURLContext("https://example.com/a.pdf", "application/pdf", "doc.pdf")
	r := resolvertest.NewStubbedResolver(t, nil)
	r.Err = errNope
	a := &Adapter{}
	a.SetFileResolver(r.Resolver)
	err := a.PrepareFileContent(t.Context(), a, convo)
	if _, ok := errors.AsType[*adapter.ConversionError](err); !ok {
		t.Errorf("error = %v, want a *adapter.ConversionError", err)
	}
}

// A text-only context fetches nothing.
func TestTextOnlyContextIsUntouched(t *testing.T) {
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("hello")
	r := resolvertest.NewStubbedResolver(t, []byte("x"))
	a := &Adapter{}
	a.SetFileResolver(r.Resolver)
	if err := a.PrepareFileContent(t.Context(), a, convo); err != nil {
		t.Fatal(err)
	}
	if got := r.Fetched(); len(got) != 0 {
		t.Errorf("fetched %v, want nothing", got)
	}
}
