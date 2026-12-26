package modal_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/providertest"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/provider/modal"
	"github.com/gojargo/jargo/provider/openai/chat"
	"github.com/gojargo/jargo/workers"
)

const testModel = "my-endpoint.us-west.modal.direct"

const affinityHeader = "Modal-Routing-Affinity-Key"

func newLLM(cfg chat.LLMConfig) *modal.LLMService {
	return modal.NewLLM(modal.LLMConfig{LLMConfig: cfg})
}

// TestNewLLM checks the Modal service against the shared OpenAI-compatible
// client, with the model Modal has no default for.
func TestNewLLM(t *testing.T) {
	providertest.CompatLLM(t, "ModalLLM", testModel, providertest.Builder(
		func(cfg chat.LLMConfig) *modal.LLMService {
			if cfg.Model == "" {
				cfg.Model = testModel
			}
			return newLLM(cfg)
		}))
}

func TestLLMConfigValidate(t *testing.T) {
	providertest.Configs(t, []providertest.ConfigCase{
		{
			Name:  "model and key",
			Cfg:   modal.LLMConfig{LLMConfig: chat.LLMConfig{APIKey: "k", Model: testModel}},
			Valid: true,
		},
		{Name: "missing model", Cfg: modal.LLMConfig{LLMConfig: chat.LLMConfig{APIKey: "k"}}},
		{Name: "missing API key", Cfg: modal.LLMConfig{LLMConfig: chat.LLMConfig{Model: testModel}}},
	})
}

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// sentRequest runs one generation and returns the request it sent. The default
// transport is replaced, so the gateway URL can be seen without reaching it.
func sentRequest(t *testing.T, svc *modal.LLMService) *http.Request {
	t.Helper()

	var sent *http.Request
	original := http.DefaultTransport
	http.DefaultTransport = roundTripper(func(r *http.Request) (*http.Response, error) {
		sent = r
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": {"text/event-stream"}},
			Body:       io.NopCloser(strings.NewReader("data: [DONE]\n\n")),
		}, nil
	})
	defer func() { http.DefaultTransport = original }()

	err := svc.Generate(t.Context(), frames.NewLLMContext(""), func(string) error { return nil })
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	return sent
}

// Not parallel: sentRequest replaces the default transport.
func TestBaseURL(t *testing.T) {
	for _, c := range []struct {
		name, model, baseURL, want string
	}{
		{
			name:  "region from the hostname",
			model: "my-endpoint.eu-west.modal.direct",
			want:  "https://inference.eu-west.modal.direct/v1",
		},
		{
			name:  "workspace-prefixed hostname",
			model: "workspace-env--my-endpoint.us-east.modal.direct",
			want:  "https://inference.us-east.modal.direct/v1",
		},
		{
			name:  "no region segment",
			model: "foo.modal.direct",
			want:  "https://inference.us-west.modal.direct/v1",
		},
		{
			name:  "not a hostname",
			model: "my-endpoint",
			want:  "https://inference.us-west.modal.direct/v1",
		},
		{
			name:  "slash in the region",
			model: "x.example.com/.modal.direct",
			want:  "https://inference.us-west.modal.direct/v1",
		},
		{
			name:  "at sign in the region",
			model: "x.a@example.modal.direct",
			want:  "https://inference.us-west.modal.direct/v1",
		},
		{
			name:  "colon in the region",
			model: "x.example:80.modal.direct",
			want:  "https://inference.us-west.modal.direct/v1",
		},
		{
			name:  "question mark in the region",
			model: "x.example?.modal.direct",
			want:  "https://inference.us-west.modal.direct/v1",
		},
		{
			name:  "hash in the region",
			model: "x.example#.modal.direct",
			want:  "https://inference.us-west.modal.direct/v1",
		},
		{
			name:  "empty label in the region",
			model: "x..modal.direct",
			want:  "https://inference.us-west.modal.direct/v1",
		},
		{
			name:    "explicit base URL",
			model:   "my-endpoint.eu-west.modal.direct",
			baseURL: "https://dedicated.example.com/v1",
			want:    "https://dedicated.example.com/v1",
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			svc := newLLM(chat.LLMConfig{APIKey: "k", Model: c.model, BaseURL: c.baseURL})
			req := sentRequest(t, svc)
			if got, want := req.URL.String(), c.want+"/chat/completions"; got != want {
				t.Errorf("URL = %q, want %q", got, want)
			}
		})
	}
}

// Not parallel: sentRequest replaces the default transport.
func TestAffinityKey(t *testing.T) {
	cfg := chat.LLMConfig{APIKey: "k", Model: testModel}

	first := newLLM(cfg)
	key := sentRequest(t, first).Header.Get(affinityHeader)
	if key == "" {
		t.Fatal("no affinity key was sent")
	}
	if got := sentRequest(t, first).Header.Get(affinityHeader); got != key {
		t.Errorf("second request key = %q, want the service's %q", got, key)
	}
	if got := sentRequest(t, newLLM(cfg)).Header.Get(affinityHeader); got == key {
		t.Errorf("two services share the key %q", got)
	}
}

// Not parallel: sentRequest replaces the default transport.
func TestDefaultHeadersOverrideTheAffinityKey(t *testing.T) {
	for _, name := range []string{affinityHeader, strings.ToLower(affinityHeader)} {
		headers := map[string]string{"X-Custom": "kept", name: "conversation"}
		cfg := chat.LLMConfig{APIKey: "k", Model: testModel, DefaultHeaders: headers}
		sent := sentRequest(t, newLLM(cfg))
		if got := sent.Header.Get(affinityHeader); got != "conversation" {
			t.Errorf("%s: affinity key = %q, want the caller's", name, got)
		}
		if got := sent.Header.Get("X-Custom"); got != "kept" {
			t.Errorf("%s: X-Custom = %q, want it kept", name, got)
		}
	}
}

// reportedUsage returns the token usage the service reports for a completion
// that is answered with usage.
func reportedUsage(t *testing.T, usage map[string]int) frames.LLMTokenUsage {
	t.Helper()

	chunk, err := json.Marshal(map[string]any{"choices": []any{}, "usage": usage})
	if err != nil {
		t.Fatalf("encoding the chunk: %v", err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: " + string(chunk) + "\n\ndata: [DONE]\n\n"))
	}))
	t.Cleanup(srv.Close)

	svc := newLLM(chat.LLMConfig{APIKey: "k", Model: testModel, BaseURL: srv.URL})
	task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{
		ReachedDownstreamFilter: pipeline.AnyFrame,
		Params:                  pipeline.Params{EnableUsageMetrics: new(true)},
	})
	reported := make(chan frames.LLMTokenUsage, 1)
	ended := make(chan struct{}, 1)
	event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
		switch fr := f.(type) {
		case *frames.MetricsFrame:
			for _, d := range fr.Data {
				if u, ok := d.(frames.LLMUsageMetricsData); ok {
					reported <- u.Value
				}
			}
		case *frames.LLMFullResponseEndFrame:
			ended <- struct{}{}
		}
	})
	done := make(chan error, 1)
	go func() { done <- task.Run(t.Context(), workers.Params{}) }()

	task.QueueFrame(frames.NewLLMContextFrame(frames.NewLLMContext("")))
	select {
	case <-ended:
	case <-time.After(3 * time.Second):
		t.Fatal("the response did not complete")
	}
	task.StopWhenDone()
	if err := <-done; err != nil {
		t.Fatalf("Run: %v", err)
	}

	select {
	case u := <-reported:
		return u
	default:
		t.Fatal("no usage was reported")
		return frames.LLMTokenUsage{}
	}
}

func TestReasoningTokensAreReadFromTopLevelUsage(t *testing.T) {
	t.Parallel()
	got := reportedUsage(t, map[string]int{
		"prompt_tokens": 24, "completion_tokens": 45, "total_tokens": 69, "reasoning_tokens": 43,
	})
	if n, ok := frames.TokenCount(got.ReasoningTokens); !ok || n != 43 {
		t.Errorf("reasoning tokens = %d (reported: %v), want 43", n, ok)
	}
	if got.CompletionTokens != 45 {
		t.Errorf("completion tokens = %d, want 45", got.CompletionTokens)
	}
}

func TestReasoningTokensAreUnreportedWhenAbsent(t *testing.T) {
	t.Parallel()
	got := reportedUsage(t, map[string]int{"prompt_tokens": 24, "completion_tokens": 2, "total_tokens": 26})
	if n, ok := frames.TokenCount(got.ReasoningTokens); ok {
		t.Errorf("reasoning tokens = %d, want unreported", n)
	}
}
