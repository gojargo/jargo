package bedrock

import (
	"bytes"
	"testing"

	"github.com/gojargo/jargo/internal/resolvertest"
	"github.com/gojargo/jargo/service/llm/adapter"
)

// Conversion consumes the bytes the file resolution cached rather than decoding
// the data URL again on every turn.
func TestFileBase64UsesCachedRawBytes(t *testing.T) {
	const dataURL = "data:application/pdf;base64,aGVsbG8="
	cached := []byte("cached raw bytes")
	r := resolvertest.NewStubbedResolver(t, cached)
	a := &Adapter{}
	a.SetFileResolver(r.Resolver)
	p, err := a.LLMInvocationParams(t.Context(),
		resolvertest.FileBase64Context(dataURL, "application/pdf", "a.pdf"), adapter.Options{})
	if err != nil {
		t.Fatal(err)
	}
	got, _ := field(block(t, p.Messages[0], 0), "document", "source", "bytes").([]byte)
	if !bytes.Equal(got, cached) {
		t.Errorf("bytes = %q, want the cached bytes", got)
	}
}
