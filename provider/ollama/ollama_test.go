package ollama_test

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/providertest"
	"github.com/gojargo/jargo/provider/ollama"
	"github.com/gojargo/jargo/provider/openai/chat"
	"github.com/gojargo/jargo/service/llm"
)

// TestNewLLM checks the Ollama shim wires the right service name and
// default model into the shared OpenAI-compatible client.
func TestNewLLM(t *testing.T) {
	providertest.CompatLLM(t, "OllamaLLM", "llama2", providertest.Builder(ollama.NewLLM))
}

// TestLocalOllamaNeedsNoAPIKey checks a service built with no key still sends a
// well-formed one, the placeholder a local server ignores, rather than an empty
// Bearer token.
func TestLocalOllamaNeedsNoAPIKey(t *testing.T) {
	var auth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth = r.Header.Get("Authorization")
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
	}))
	defer srv.Close()

	svc := ollama.NewLLM(chat.LLMConfig{BaseURL: srv.URL})
	if err := svc.Generate(t.Context(), frames.NewLLMContext(""), func(string) error { return nil }); err != nil {
		t.Fatalf("Generate: %v", err)
	}
	if auth != "Bearer ollama" {
		t.Errorf("Authorization = %q, want the placeholder key", auth)
	}
}

// TestRunInferenceCapsTheReplyWithMaxTokens checks the bound an inference is
// given reaches Ollama as max_tokens, the only cap it reads, and that
// max_completion_tokens, which it ignores, is left off.
func TestRunInferenceCapsTheReplyWithMaxTokens(t *testing.T) {
	var body map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decoding request body: %v", err)
		}
		_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"Hi!"}}]}`))
	}))
	defer srv.Close()

	svc := ollama.NewLLM(chat.LLMConfig{BaseURL: srv.URL})
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("Hello")

	got, err := svc.RunInference(t.Context(), convo, llm.InferenceOptions{MaxTokens: 50})
	if err != nil {
		t.Fatalf("RunInference: %v", err)
	}
	if got != "Hi!" {
		t.Errorf("answer = %q, want Hi!", got)
	}
	if body["max_tokens"] != float64(50) {
		t.Errorf("max_tokens = %v, want 50", body["max_tokens"])
	}
	if _, ok := body["max_completion_tokens"]; ok {
		t.Errorf("max_completion_tokens = %v, want it left off", body["max_completion_tokens"])
	}
}
