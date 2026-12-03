package bedrock

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/protocol/eventstream"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/bedrockruntime"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/workers"
)

// streamEvent is one ConverseStream event: its type and its JSON payload.
type streamEvent struct {
	kind    string
	payload string
}

// encodeEvents writes events in the AWS event-stream encoding ConverseStream
// answers with.
func encodeEvents(t *testing.T, events ...streamEvent) []byte {
	t.Helper()
	var buf bytes.Buffer
	enc := eventstream.NewEncoder()
	for _, e := range events {
		var msg eventstream.Message
		msg.Headers.Set(":message-type", eventstream.StringValue("event"))
		msg.Headers.Set(":event-type", eventstream.StringValue(e.kind))
		msg.Headers.Set(":content-type", eventstream.StringValue("application/json"))
		msg.Payload = []byte(e.payload)
		if err := enc.Encode(&buf, msg); err != nil {
			t.Fatalf("encoding %s: %v", e.kind, err)
		}
	}
	return buf.Bytes()
}

// The ConverseStream events the tests are made of.
func messageStart() streamEvent {
	return streamEvent{"messageStart", `{"role":"assistant"}`}
}

func textDelta(index int, text string) streamEvent {
	return deltaEvent(index, map[string]any{"text": text})
}

func deltaEvent(index int, delta map[string]any) streamEvent {
	raw, _ := json.Marshal(map[string]any{"contentBlockIndex": index, "delta": delta})
	return streamEvent{"contentBlockDelta", string(raw)}
}

func blockStop(index int) streamEvent {
	raw, _ := json.Marshal(map[string]any{"contentBlockIndex": index})
	return streamEvent{"contentBlockStop", string(raw)}
}

func toolStart(index int, id, name string) streamEvent {
	raw, _ := json.Marshal(map[string]any{
		"contentBlockIndex": index,
		"start":             map[string]any{"toolUse": map[string]any{"toolUseId": id, "name": name}},
	})
	return streamEvent{"contentBlockStart", string(raw)}
}

func toolInput(index int, input string) streamEvent {
	return deltaEvent(index, map[string]any{"toolUse": map[string]any{"input": input}})
}

func messageStop(reason string) streamEvent {
	return streamEvent{"messageStop", `{"stopReason":"` + reason + `"}`}
}

func usage(input, output, cacheRead, cacheWrite int) streamEvent {
	raw, _ := json.Marshal(map[string]any{
		"usage": map[string]any{
			"inputTokens": input, "outputTokens": output, "totalTokens": input + output,
			"cacheReadInputTokens": cacheRead, "cacheWriteInputTokens": cacheWrite,
		},
		"metrics": map[string]any{"latencyMs": 1},
	})
	return streamEvent{"metadata", string(raw)}
}

// recorded is what the stub saw of one request.
type recorded struct {
	path string
	body map[string]any
	auth string
}

// stub stands in for the Bedrock runtime, recording every request and
// answering it with handle.
func stub(t *testing.T, handle http.HandlerFunc) (*httptest.Server, func() []recorded) {
	t.Helper()
	var mu sync.Mutex
	var seen []recorded
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var body map[string]any
		_ = json.Unmarshal(raw, &body)
		mu.Lock()
		seen = append(seen, recorded{path: r.URL.Path, body: body, auth: r.Header.Get("Authorization")})
		mu.Unlock()
		r.Body = io.NopCloser(bytes.NewReader(raw))
		handle(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv, func() []recorded {
		mu.Lock()
		defer mu.Unlock()
		return append([]recorded(nil), seen...)
	}
}

// streaming answers a ConverseStream request with events.
func streaming(t *testing.T, events ...streamEvent) http.HandlerFunc {
	t.Helper()
	body := encodeEvents(t, events...)
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.amazon.eventstream")
		_, _ = w.Write(body)
	}
}

// staticAWS is an AWS config that signs with fixed credentials, touching
// neither the environment nor instance metadata.
func staticAWS() aws.Config {
	return aws.Config{
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider("AKIATEST", "secret", ""),
	}
}

// atStub points the client at srv and makes it try each request once.
func atStub(srv *httptest.Server) func(*bedrockruntime.Options) {
	return func(o *bedrockruntime.Options) {
		o.BaseEndpoint = aws.String(srv.URL)
		o.Retryer = aws.NopRetryer{}
	}
}

// newStubbed builds a service with cfg talking to srv.
func newStubbed(srv *httptest.Server, cfg Config) *LLMService {
	cfg.ClientOptions = append(cfg.ClientOptions, atStub(srv))
	return newLLM(cfg, staticAWS())
}

// runTurn runs convo through svc in a pipeline and returns every frame that
// reached the end of it, once the response has ended.
func runTurn(t *testing.T, svc *LLMService, convo *frames.LLMContext) []frames.Frame {
	t.Helper()
	return runTurnWith(t, svc, convo, pipeline.Params{})
}

// runTurnWith is runTurn in a pipeline run with params.
func runTurnWith(t *testing.T, svc *LLMService, convo *frames.LLMContext, params pipeline.Params) []frames.Frame {
	t.Helper()
	var mu sync.Mutex
	var got []frames.Frame
	done := make(chan struct{})
	worker := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{
		ReachedDownstreamFilter: pipeline.AnyFrame, Params: params,
	})
	event.On(&worker.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
		mu.Lock()
		defer mu.Unlock()
		got = append(got, f)
		if _, ok := f.(*frames.LLMFullResponseEndFrame); ok {
			close(done)
		}
	})
	runDone := make(chan error, 1)
	go func() { runDone <- worker.Run(context.Background(), workers.Params{}) }()
	worker.QueueFrame(frames.NewLLMContextFrame(convo))
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("the response never ended")
	}
	worker.StopWhenDone()
	<-runDone
	mu.Lock()
	defer mu.Unlock()
	return got
}

// ofType keeps the frames of type T.
func ofType[T frames.Frame](fs []frames.Frame) []T {
	var out []T
	for _, f := range fs {
		if t, ok := f.(T); ok {
			out = append(out, t)
		}
	}
	return out
}

// spoken joins the text frames' text.
func spoken(fs []frames.Frame) string {
	var out string
	for _, f := range ofType[*frames.LLMTextFrame](fs) {
		out += f.Text
	}
	return out
}

// thoughtText joins the thought text frames' text.
func thoughtText(fs []frames.Frame) string {
	var out string
	for _, f := range ofType[*frames.LLMThoughtTextFrame](fs) {
		out += f.Text
	}
	return out
}

// calls is the tool calls the response asked for, in order.
func calls(fs []frames.Frame) []frames.FunctionCallFromLLM {
	var out []frames.FunctionCallFromLLM
	for _, f := range ofType[*frames.FunctionCallsStartedFrame](fs) {
		out = append(out, f.FunctionCalls...)
	}
	return out
}

// weatherConvo is a user asking for the weather, with a get_weather tool.
func weatherConvo(question string) *frames.LLMContext {
	convo := frames.NewLLMContext("")
	convo.AddUserMessage(question)
	convo.SetTools([]frames.Tool{{
		Name: "get_weather", Description: "Get the weather.",
		Parameters: []byte(`{"type":"object","properties":{"city":{"type":"string"}},"required":["city"]}`),
	}})
	return convo
}
