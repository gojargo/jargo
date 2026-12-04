package gemini

import (
	"encoding/base64"
	"testing"

	"github.com/gojargo/jargo/internal/resolvertest"
	"github.com/gojargo/jargo/service/llm/adapter"
)

// A Files API URL, which the developer API reads itself, becomes a file data
// part rather than being inlined.
func TestFileURLConvertedToFileURIPart(t *testing.T) {
	const url = "https://generativelanguage.googleapis.com/v1beta/files/abc"
	convo := resolvertest.FileURLContext(url, "application/pdf", "report.pdf")
	params, err := (&Adapter{}).LLMInvocationParams(t.Context(), convo, adapter.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if len(params.Contents) != 1 {
		t.Fatalf("contents = %v, want one", params.Contents)
	}
	parts, _ := params.Contents[0][adapterKeyParts].([]map[string]any)
	fileData, _ := parts[0][keyFileData].(map[string]any)
	if fileData[keyFileURI] != url || fileData[keyMIMEType] != "application/pdf" {
		t.Errorf("part = %v, want the file URI", parts[0])
	}
}

// Conversion consumes the bytes the file resolution cached rather than decoding
// the data URL again on every turn.
func TestFileBase64UsesCachedRawBytes(t *testing.T) {
	const dataURL = "data:application/pdf;base64,aGVsbG8="
	cached := []byte("cached raw bytes")
	r := resolvertest.NewStubbedResolver(t, cached)
	a := &Adapter{}
	a.SetFileResolver(r.Resolver)
	params, err := a.LLMInvocationParams(t.Context(),
		resolvertest.FileBase64Context(dataURL, "application/pdf", "a.pdf"), adapter.Options{})
	if err != nil {
		t.Fatal(err)
	}
	parts, _ := params.Contents[0][adapterKeyParts].([]map[string]any)
	blob, _ := parts[0][keyInlineData].(map[string]any)
	if blob[keyData] != base64.StdEncoding.EncodeToString(cached) || blob[keyMIMEType] != "application/pdf" {
		t.Errorf("part = %v, want the cached bytes", parts[0])
	}
}

// The developer API needs a gs:// URI registered with the Files API first, so
// only Files API URIs pass through and gs:// is fetched and inlined.
func TestGeminiSupportsOwnFileAPIButNotGS(t *testing.T) {
	a := &Adapter{}
	if a.SupportsFileURL("gs://bucket/a.pdf", "application/pdf") ||
		!a.SupportsFileURL("https://generativelanguage.googleapis.com/v1beta/files/abc", "application/pdf") ||
		a.SupportsFileURL("https://x.com/a.pdf", "application/pdf") ||
		a.SupportsFileURL("s3://bucket/a.pdf", "application/pdf") {
		t.Error("SupportsFileURL disagrees")
	}
}

// Vertex additionally reads gs:// URIs.
func TestGeminiVertexAdditionallySupportsGS(t *testing.T) {
	a := &Adapter{Vertex: true}
	if !a.SupportsFileURL("gs://bucket/a.pdf", "application/pdf") ||
		!a.SupportsFileURL("https://generativelanguage.googleapis.com/v1beta/files/abc", "application/pdf") ||
		a.SupportsFileURL("https://x.com/a.pdf", "application/pdf") {
		t.Error("SupportsFileURL disagrees")
	}
}
