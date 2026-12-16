package anthropic

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	sdk "github.com/anthropics/anthropic-sdk-go"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/workers"
)

// usageReports runs one generation through a service streaming body, with usage
// metrics on, and returns the usage it reported.
func usageReports(t *testing.T, body string) []frames.LLMTokenUsage {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	svc := NewLLM(Config{APIKey: "k", BaseURL: srv.URL})

	noInitial := false
	var mu sync.Mutex
	var got []frames.LLMTokenUsage
	done := make(chan struct{})
	worker := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{
		ReachedDownstreamFilter: pipeline.AnyFrame,
		Params: pipeline.Params{
			EnableMetrics:           new(false),
			EnableUsageMetrics:      new(true),
			SendInitialEmptyMetrics: &noInitial,
		},
	})
	event.On(&worker.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
		switch f := f.(type) {
		case *frames.MetricsFrame:
			for _, d := range f.Data {
				if u, ok := d.(frames.LLMUsageMetricsData); ok {
					mu.Lock()
					got = append(got, u.Value)
					mu.Unlock()
				}
			}
		case *frames.LLMFullResponseEndFrame:
			close(done)
		}
	})
	runDone := make(chan error, 1)
	go func() { runDone <- worker.Run(context.Background(), workers.Params{}) }()
	t.Cleanup(func() {
		worker.StopWhenDone()
		<-runDone
	})
	convo := frames.NewLLMContext("sys")
	convo.AddUserMessage("hi")
	worker.QueueFrame(frames.NewLLMContextFrame(convo))
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("the response never ended")
	}
	mu.Lock()
	defer mu.Unlock()
	return append([]frames.LLMTokenUsage(nil), got...)
}

func sseEvent(name, data string) string { return "event: " + name + "\ndata: " + data + "\n\n" }

// usageStream is a reply of "Hi" whose message_start reports start, and whose
// message_delta reports delta.
func usageStream(start, delta string) string {
	return sseEvent("message_start", `{"type":"message_start","message":{"id":"m1","type":"message",`+
		`"role":"assistant","model":"claude","content":[],"stop_reason":null,"usage":`+start+`}}`) +
		sseEvent("content_block_start",
			`{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`) +
		sseEvent("content_block_delta",
			`{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Hi"}}`) +
		sseEvent("content_block_stop", `{"type":"content_block_stop","index":0}`) +
		sseEvent("message_delta", `{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":`+delta+`}`) +
		sseEvent("message_stop", `{"type":"message_stop"}`)
}

// message_delta's counts are cumulative, so they replace message_start's, and
// the thinking tokens it reports are the reasoning tokens.
func TestReportsThinkingTokensFromTheFinalUsage(t *testing.T) {
	got := usageReports(t, usageStream(
		`{"input_tokens":40,"output_tokens":2,"cache_creation_input_tokens":0,"cache_read_input_tokens":100}`,
		`{"input_tokens":40,"output_tokens":130,"cache_read_input_tokens":100,`+
			`"output_tokens_details":{"thinking_tokens":120}}`,
	))
	if len(got) != 1 {
		t.Fatalf("got %d usage reports, want one", len(got))
	}
	u := got[0]
	cacheRead, _ := frames.TokenCount(u.CacheReadTokens)
	if u.PromptTokens != 40 || u.CompletionTokens != 130 || cacheRead != 100 || u.TotalTokens != 270 {
		t.Errorf("usage = %+v (cache read %d), want prompt 40, completion 130, cache read 100, total 270", u, cacheRead)
	}
	if reasoning, ok := frames.TokenCount(u.ReasoningTokens); !ok || reasoning != 120 {
		t.Errorf("reasoning tokens = %d (reported %v), want 120", reasoning, ok)
	}
}

// A count message_delta leaves out keeps message_start's, and a response that
// reports no thinking tokens has no reasoning count.
func TestKeepsInputCountsAMessageDeltaLeavesOut(t *testing.T) {
	got := usageReports(t, usageStream(
		`{"input_tokens":40,"output_tokens":2,"cache_read_input_tokens":100}`,
		`{"output_tokens":15}`,
	))
	if len(got) != 1 {
		t.Fatalf("got %d usage reports, want one", len(got))
	}
	u := got[0]
	cacheRead, _ := frames.TokenCount(u.CacheReadTokens)
	if u.PromptTokens != 40 || u.CompletionTokens != 15 || cacheRead != 100 {
		t.Errorf("usage = %+v (cache read %d), want prompt 40, completion 15, cache read 100", u, cacheRead)
	}
	if _, ok := frames.TokenCount(u.ReasoningTokens); ok {
		t.Error("reasoning tokens reported, want none")
	}
}

// A response that counted no tokens at all is not reported.
func TestAnEmptyUsageReportIsSkipped(t *testing.T) {
	if got := usageReports(t, usageStream(`{"input_tokens":0,"output_tokens":0}`, `{"output_tokens":0}`)); len(got) != 0 {
		t.Errorf("got %+v, want no report for a usage that counted nothing", got)
	}
}

// A response that fails part way still reports the counts the stream had
// reached: the tokens were spent.
func TestUsageIsReportedWhenTheStreamFails(t *testing.T) {
	body := sseEvent("message_start", `{"type":"message_start","message":{"id":"m1","type":"message",`+
		`"role":"assistant","model":"claude","content":[],"stop_reason":null,`+
		`"usage":{"input_tokens":40,"output_tokens":3,"cache_read_input_tokens":100}}}`) +
		sseEvent("content_block_start",
			`{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`) +
		sseEvent("content_block_delta",
			`{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Hi"}}`) +
		sseEvent("error", `{"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}`)
	got := usageReports(t, body)
	if len(got) != 1 {
		t.Fatalf("got %d usage reports, want one", len(got))
	}
	u := got[0]
	cacheRead, _ := frames.TokenCount(u.CacheReadTokens)
	if u.PromptTokens != 40 || u.CompletionTokens != 3 || cacheRead != 100 || u.TotalTokens != 143 {
		t.Errorf("usage = %+v (cache read %d), want prompt 40, completion 3, cache read 100, total 143", u, cacheRead)
	}
}

// An interrupted response never gets its final usage report, so its completion
// count is the estimate from the output streamed until then, and it reports no
// reasoning count.
func TestInterruptedUsageCountsTheEstimatedCompletion(t *testing.T) {
	var u sdk.Usage
	if err := json.Unmarshal([]byte(`{"input_tokens":40,"output_tokens":1,"cache_read_input_tokens":100,`+
		`"output_tokens_details":{"thinking_tokens":1}}`), &u); err != nil {
		t.Fatal(err)
	}
	got, ok := turnUsage(u, 9, true)
	if !ok {
		t.Fatal("an interrupted response that counted tokens was not reported")
	}
	if got.PromptTokens != 40 || got.CompletionTokens != 9 || got.TotalTokens != 149 {
		t.Errorf("usage = %+v, want prompt 40, completion 9 (the estimate), total 149", got)
	}
	if _, ok := frames.TokenCount(got.ReasoningTokens); ok {
		t.Error("reasoning tokens reported for an interrupted response, want none")
	}
	if got, _ := turnUsage(u, 9, false); got.CompletionTokens != 1 {
		t.Errorf("completion = %d for a response that completed, want the reported 1", got.CompletionTokens)
	}
}

// TestEstimateTokens checks the estimate an interrupted response's completion
// is counted from: 1.3 tokens a word, words split on anything but letters,
// digits and underscores.
func TestEstimateTokens(t *testing.T) {
	for in, want := range map[string]int64{"Hello, world!": 3, "": 1, "one two three four": 5} {
		if got := estimateTokens(in); got != want {
			t.Errorf("estimateTokens(%q) = %d, want %d", in, got, want)
		}
	}
}
