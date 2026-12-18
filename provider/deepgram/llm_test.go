package deepgram_test

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/gojargo/jargo"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/providertest"
	"github.com/gojargo/jargo/provider/deepgram"
	"github.com/gojargo/jargo/service/llm"
)

// thinkRequest is one request the stand-in endpoint received.
type thinkRequest struct {
	url    string
	header http.Header
	body   map[string]any
}

// mockThink answers every request the process makes, streamed or not, the way
// /v1/think would, recording each. It stands in for the default transport, so
// the service's default base URL is what is addressed.
func mockThink(t *testing.T) func() []thinkRequest {
	t.Helper()
	var mu sync.Mutex
	var requests []thinkRequest
	prev := http.DefaultTransport
	http.DefaultTransport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decoding request body: %v", err)
		}
		mu.Lock()
		requests = append(requests, thinkRequest{url: r.URL.String(), header: r.Header.Clone(), body: body})
		mu.Unlock()
		resp := &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Request: r}
		if body["stream"] == true {
			chunk := `{"id":"chatcmpl-1","object":"chat.completion.chunk","created":0,"model":"think-fast",` +
				`"choices":[{"index":0,"delta":{"role":"assistant","content":"hi"}}]}`
			resp.Header.Set("Content-Type", "text/event-stream")
			resp.Body = io.NopCloser(strings.NewReader("data: " + chunk + "\n\ndata: [DONE]\n\n"))
			return resp, nil
		}
		completion := `{"id":"chatcmpl-1","object":"chat.completion","created":0,"model":"think-fast",` +
			`"choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":"hi"}}]}`
		resp.Header.Set("Content-Type", "application/json")
		resp.Body = io.NopCloser(strings.NewReader(completion))
		return resp, nil
	})
	t.Cleanup(func() { http.DefaultTransport = prev })
	return func() []thinkRequest {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(requests)
	}
}

// nopSink takes a turn's output and drops it.
type nopSink struct{}

func (nopSink) Text(string) error          { return nil }
func (nopSink) Tool(frames.ToolCall) error { return nil }

// roundTripFunc is an http.RoundTripper made of a function.
type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func one(t *testing.T, requests []thinkRequest) thinkRequest {
	t.Helper()
	if len(requests) != 1 {
		t.Fatalf("sent %d requests, want one", len(requests))
	}
	return requests[0]
}

func keys(body map[string]any) []string {
	return slices.Sorted(maps.Keys(body))
}

// /v1/think rejects unknown fields, so max_tokens and top_p must be left out.
func TestRequestMatchesWhatThinkAccepts(t *testing.T) {
	requests := mockThink(t)
	temperature, topP := 0.2, 0.5
	svc := deepgram.NewLLM(deepgram.LLMConfig{
		APIKey: "test-key", Temperature: &temperature, MaxTokens: 20, TopP: &topP,
	})
	convo := frames.NewLLMContext("")
	convo.AddMessage(frames.Message{Role: frames.RoleDeveloper, Text: "Introduce yourself."})

	var text strings.Builder
	if err := svc.Generate(t.Context(), convo, func(s string) error {
		text.WriteString(s)
		return nil
	}); err != nil {
		t.Fatalf("Generate: %v", err)
	}

	request := one(t, requests())
	if request.url != "https://api.deepgram.com/v1/think" {
		t.Errorf("url = %s, want https://api.deepgram.com/v1/think", request.url)
	}
	if got := request.header.Get("Authorization"); got != "Token test-key" {
		t.Errorf("Authorization = %q, want Token test-key", got)
	}
	if got := request.header.Get("User-Agent"); got != jargo.UserAgent() {
		t.Errorf("User-Agent = %q, want %q", got, jargo.UserAgent())
	}
	want := []string{"messages", "model", "stream", "stream_options", "temperature"}
	if got := keys(request.body); !slices.Equal(got, want) {
		t.Errorf("body fields = %v, want %v", got, want)
	}
	if request.body["model"] != "think-fast" {
		t.Errorf("model = %v, want the default think-fast", request.body["model"])
	}
	if request.body["temperature"] != 0.2 {
		t.Errorf("temperature = %v, want 0.2", request.body["temperature"])
	}
	if got, _ := json.Marshal(request.body["stream_options"]); string(got) != `{"include_usage":true}` {
		t.Errorf("stream_options = %s, want include_usage", got)
	}
	wantMessages := `[{"content":"Introduce yourself.","role":"user"}]`
	if got, _ := json.Marshal(request.body["messages"]); string(got) != wantMessages {
		t.Errorf("messages = %s, want the developer message as a user one", got)
	}
	if text.String() != "hi" {
		t.Errorf("text = %q, want hi", text.String())
	}
}

func TestReasoningEffortMipOptOutAndToolsReachTheRequest(t *testing.T) {
	requests := mockThink(t)
	optOut := false
	svc := deepgram.NewLLM(deepgram.LLMConfig{
		APIKey: "test-key", ReasoningEffort: "none", MipOptOut: &optOut,
	})
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("Weather in Paris?")
	convo.SetTools([]frames.Tool{{
		Name:        "get_weather",
		Description: "Get the weather.",
		Parameters: json.RawMessage(`{"type":"object","properties":{"location":{"type":"string"}},` +
			`"required":["location"]}`),
	}})
	convo.SetToolChoice(frames.ToolChoiceAuto)

	if err := svc.GenerateWithTools(t.Context(), convo, nopSink{}); err != nil {
		t.Fatalf("GenerateWithTools: %v", err)
	}

	body := one(t, requests()).body
	if body["reasoning_effort"] != "none" {
		t.Errorf("reasoning_effort = %v, want none", body["reasoning_effort"])
	}
	if body["mip_opt_out"] != false {
		t.Errorf("mip_opt_out = %v, want false", body["mip_opt_out"])
	}
	tools, _ := body["tools"].([]any)
	tool, _ := func() (map[string]any, bool) {
		if len(tools) == 0 {
			return nil, false
		}
		m, ok := tools[0].(map[string]any)
		return m, ok
	}()
	if fn, _ := tool["function"].(map[string]any); fn["name"] != "get_weather" {
		t.Errorf("tools = %v, want get_weather", body["tools"])
	}
	if _, ok := body["tool_choice"]; ok {
		t.Errorf("tool_choice = %v, want it left out", body["tool_choice"])
	}
}

func TestRunInferenceLeavesOutMaxTokensAndResponseFormat(t *testing.T) {
	requests := mockThink(t)
	svc := deepgram.NewLLM(deepgram.LLMConfig{APIKey: "test-key"})
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("Say hi.")

	result, err := svc.RunInference(t.Context(), convo, llm.InferenceOptions{
		MaxTokens: 10, ResponseSchema: json.RawMessage(`{"type":"object"}`),
	})
	if err != nil {
		t.Fatalf("RunInference: %v", err)
	}

	request := one(t, requests())
	if result != "hi" {
		t.Errorf("result = %q, want hi", result)
	}
	if !strings.HasSuffix(request.url, "/v1/think") {
		t.Errorf("url = %s, want /v1/think", request.url)
	}
	if got, want := keys(request.body), []string{"messages", "model", "stream"}; !slices.Equal(got, want) {
		t.Errorf("body fields = %v, want %v", got, want)
	}
	if request.body["stream"] != false {
		t.Errorf("stream = %v, want false", request.body["stream"])
	}
}

// TestNewLLM checks the constructor returns a service under the label that
// identifies it in logs, metrics and traces.
func TestNewLLM(t *testing.T) {
	providertest.Service(t, "DeepgramLLM", deepgram.NewLLM(deepgram.LLMConfig{APIKey: "k"}))
}

// What /v1/think does not take is warned about once, however many requests
// leave it out; an inference's bound is warned about as max_tokens.
func TestUnsupportedFieldsAreWarnedAboutOnce(t *testing.T) {
	mockThink(t)
	var logs bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(prev) })

	topP := 0.5
	svc := deepgram.NewLLM(deepgram.LLMConfig{APIKey: "test-key", TopP: &topP})
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("Say hi.")
	for range 2 {
		if _, err := svc.RunInference(t.Context(), convo, llm.InferenceOptions{MaxTokens: 10}); err != nil {
			t.Fatalf("RunInference: %v", err)
		}
	}

	for _, name := range []string{"top_p", "max_tokens"} {
		want := "DeepgramLLM: Deepgram /v1/think does not support " + name + "; ignoring"
		if n := strings.Count(logs.String(), want); n != 1 {
			t.Errorf("warned about %s %d times, want once; logs:\n%s", name, n, logs.String())
		}
	}
}
