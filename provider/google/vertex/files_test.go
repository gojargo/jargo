package vertex

import (
	"testing"

	"github.com/gojargo/jargo/provider/google/gemini"
	"github.com/gojargo/jargo/provider/google/interactions"
)

// gs:// file URLs pass through on Vertex, and not on the Gemini API.
func TestGSURLsReadByVertex(t *testing.T) {
	const url = "gs://bucket/cat.jpg"
	if !(&interactions.Adapter{Vertex: true}).SupportsFileURL(url, "image/jpeg") ||
		(&interactions.Adapter{}).SupportsFileURL(url, "image/jpeg") {
		t.Error("SupportsFileURL disagrees")
	}
	creds := Credentials{TokenSource: staticSource{"t"}}
	svc := NewInteractionsLLM(InteractionsLLMConfig{ProjectID: "p", Credentials: creds})
	if a, ok := svc.LLMAdapter().(*interactions.Adapter); !ok || !a.Vertex {
		t.Errorf("adapter = %T, want the Vertex Interactions adapter", svc.LLMAdapter())
	}
}

// The Vertex Gemini service converts through the Vertex adapter.
func TestTheVertexLLMUsesTheVertexAdapter(t *testing.T) {
	creds := Credentials{TokenSource: staticSource{"t"}}
	svc := NewLLM(LLMConfig{ProjectID: "p", Credentials: creds})
	if a, ok := svc.LLMAdapter().(*gemini.Adapter); !ok || !a.Vertex {
		t.Errorf("adapter = %T, want the Vertex Gemini adapter", svc.LLMAdapter())
	}
}
