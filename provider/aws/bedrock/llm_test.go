package bedrock

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/bedrockruntime"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/service/settings"
)

func TestConfigValidate(t *testing.T) {
	if err := (Config{}).Validate(); err != nil {
		t.Errorf("Validate() with no model: %v, want the default model to stand", err)
	}
	if err := (Config{MaxTokens: -1}).Validate(); err == nil {
		t.Error("Validate() with a negative MaxTokens: want error, got nil")
	}
}

// TestExplicitCredentialsTakePriority checks static keys, when given, are what
// the service signs with, and that without both of them the AWS chain is left
// to supply its own.
func TestExplicitCredentialsTakePriority(t *testing.T) {
	full := Config{Region: "eu-west-1", AccessKeyID: "AKIA", SecretAccessKey: "secret", SessionToken: "token"}
	if got := len(full.loadOptions()); got != 2 {
		t.Errorf("loadOptions with region and keys = %d, want 2", got)
	}
	if got := len((Config{}).loadOptions()); got != 0 {
		t.Errorf("loadOptions with nothing set = %d, want 0", got)
	}
	if got := len((Config{AccessKeyID: "AKIA"}).loadOptions()); got != 0 {
		t.Errorf("loadOptions with an access key alone = %d, want 0", got)
	}
}

// TestNewLLMDefaults checks a service built with nothing set runs Amazon Nova
// Lite in us-east-1, with prompt caching off.
func TestNewLLMDefaults(t *testing.T) {
	empty := filepath.Join(t.TempDir(), "empty")
	if err := os.WriteFile(empty, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AWS_CONFIG_FILE", empty)
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", empty)
	t.Setenv("AWS_REGION", "")
	t.Setenv("AWS_DEFAULT_REGION", "")
	t.Setenv("AWS_PROFILE", "")

	svc, err := NewLLM(t.Context(), Config{AccessKeyID: "AKIATEST", SecretAccessKey: "secret"})
	if err != nil {
		t.Fatalf("NewLLM: %v", err)
	}
	if got := svc.client.Options().Region; got != "us-east-1" {
		t.Errorf("region = %q, want us-east-1", got)
	}
	if got := svc.Model(); got != "us.amazon.nova-lite-v1:0" {
		t.Errorf("model = %q, want Nova Lite", got)
	}
	if rs := svc.requestSettings(); rs.cachePrompt || rs.maxTokens != nil || rs.temperature != nil {
		t.Errorf("settings = %+v, want caching off and no inference parameters", rs)
	}
}

// renewing hands out a new key on every retrieval, each expiring at once, as
// the AWS chain's temporary credentials do.
type renewing struct{ n atomic.Int32 }

func (r *renewing) Retrieve(context.Context) (aws.Credentials, error) {
	n := r.n.Add(1) - 1
	return aws.Credentials{
		AccessKeyID: fmt.Sprintf("key-%d", n), SecretAccessKey: "secret", SessionToken: fmt.Sprintf("token-%d", n),
		CanExpire: true, Expires: time.Now(),
	}, nil
}

// TestClientsSignWithRenewedDefaultChainCredentials checks each request signs
// with the credentials as they stand, not a copy taken when the service was
// built.
func TestClientsSignWithRenewedDefaultChainCredentials(t *testing.T) {
	srv, seen := stub(t, converseAnswer("ok"))
	awsCfg := aws.Config{Region: "us-east-1", Credentials: aws.NewCredentialsCache(&renewing{})}
	svc := newLLM(Config{ClientOptions: []func(*bedrockruntime.Options){atStub(srv)}}, awsCfg)

	for range 2 {
		if _, err := svc.RunInference(t.Context(), helloConvo(), llm.InferenceOptions{}); err != nil {
			t.Fatalf("RunInference: %v", err)
		}
	}
	reqs := seen()
	if len(reqs) != 2 || !strings.Contains(reqs[0].auth, "Credential=key-") ||
		credential(reqs[0].auth) == credential(reqs[1].auth) {
		t.Errorf("signing keys = %q, %q, want two renewed keys", credential(reqs[0].auth), credential(reqs[1].auth))
	}
}

// credential is the access key an Authorization header was signed with.
func credential(auth string) string {
	_, after, _ := strings.Cut(auth, "Credential=")
	key, _, _ := strings.Cut(after, "/")
	return key
}

// converseAnswer answers a Converse request with text.
func converseAnswer(text string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		raw, _ := json.Marshal(map[string]any{
			"output": map[string]any{"message": map[string]any{
				"role": "assistant", "content": []any{map[string]any{"text": text}},
			}},
			"stopReason": "end_turn",
			"usage":      map[string]any{"inputTokens": 1, "outputTokens": 1, "totalTokens": 2},
			"metrics":    map[string]any{"latencyMs": 1},
		})
		_, _ = w.Write(raw)
	}
}

// helloConvo is a user saying hello.
func helloConvo() *frames.LLMContext {
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("Hello, world!")
	return convo
}

// near reports whether v is the number want, within float32 precision.
func near(v any, want float64) bool {
	f, ok := v.(float64)
	return ok && math.Abs(f-want) < 1e-6
}

// TestRunInferenceWithLLMContext checks a one-shot inference goes through
// Converse with the configured parameters and returns the answer's text.
func TestRunInferenceWithLLMContext(t *testing.T) {
	srv, seen := stub(t, converseAnswer("Hello! How can I help you today?"))
	svc := newStubbed(srv, Config{
		Model: "anthropic.claude-3-sonnet-20240229-v1:0", MaxTokens: 1024,
		Temperature: new(0.5), TopP: new(0.85),
	})
	convo := frames.NewLLMContext("You are a helpful assistant")
	convo.AddUserMessage("Hello, world!")

	got, err := svc.RunInference(t.Context(), convo, llm.InferenceOptions{})
	if err != nil || got != "Hello! How can I help you today?" {
		t.Fatalf("RunInference = %q, %v, want the answer", got, err)
	}
	req := seen()[0]
	if req.path != "/model/anthropic.claude-3-sonnet-20240229-v1:0/converse" {
		t.Errorf("path = %q, want the model's converse path", req.path)
	}
	wantMessages := []any{map[string]any{"role": "user", "content": []any{map[string]any{"text": "Hello, world!"}}}}
	if !reflect.DeepEqual(req.body["messages"], wantMessages) {
		t.Errorf("messages = %v, want %v", req.body["messages"], wantMessages)
	}
	if !reflect.DeepEqual(req.body["system"], []any{map[string]any{"text": "You are a helpful assistant"}}) {
		t.Errorf("system = %v, want the conversation's prompt", req.body["system"])
	}
	if !reflect.DeepEqual(req.body["additionalModelRequestFields"], map[string]any{}) {
		t.Errorf("additionalModelRequestFields = %v, want an empty object", req.body["additionalModelRequestFields"])
	}
	ic, _ := req.body["inferenceConfig"].(map[string]any)
	if !near(ic["maxTokens"], 1024) || !near(ic["temperature"], 0.5) || !near(ic["topP"], 0.85) {
		t.Errorf("inferenceConfig = %v, want the configured parameters", ic)
	}
	if _, ok := req.body["toolConfig"]; ok {
		t.Errorf("toolConfig = %v, want none on a one-shot inference", req.body["toolConfig"])
	}
}

// TestRunInferenceClientError checks a failure from Bedrock is returned.
func TestRunInferenceClientError(t *testing.T) {
	srv, _ := stub(t, refuse(http.StatusInternalServerError, "InternalServerException"))
	svc := newStubbed(srv, Config{Model: "anthropic.claude-3-sonnet-20240229-v1:0"})

	if _, err := svc.RunInference(t.Context(), helloConvo(), llm.InferenceOptions{}); err == nil {
		t.Error("RunInference: want the error Bedrock answered with, got nil")
	}
}

// TestRunInferenceSystemInstructionOverridesContext checks the call's own
// instruction replaces the conversation's prompt.
func TestRunInferenceSystemInstructionOverridesContext(t *testing.T) {
	srv, seen := stub(t, converseAnswer("Response"))
	svc := newStubbed(srv, Config{Model: "anthropic.claude-3-sonnet-20240229-v1:0"})
	convo := frames.NewLLMContext("Original system")
	convo.AddUserMessage("Hello")

	got, err := svc.RunInference(t.Context(), convo, llm.InferenceOptions{SystemInstruction: "New system instruction"})
	if err != nil || got != "Response" {
		t.Fatalf("RunInference = %q, %v", got, err)
	}
	if sys := seen()[0].body["system"]; !reflect.DeepEqual(sys, []any{map[string]any{"text": "New system instruction"}}) {
		t.Errorf("system = %v, want the call's instruction", sys)
	}
}

func TestRunInferenceSystemInstructionNoneUnchanged(t *testing.T) {
	srv, seen := stub(t, converseAnswer("Response"))
	svc := newStubbed(srv, Config{Model: "anthropic.claude-3-sonnet-20240229-v1:0"})
	convo := frames.NewLLMContext("Original system")
	convo.AddUserMessage("Hello")

	if _, err := svc.RunInference(t.Context(), convo, llm.InferenceOptions{}); err != nil {
		t.Fatal(err)
	}
	if sys := seen()[0].body["system"]; !reflect.DeepEqual(sys, []any{map[string]any{"text": "Original system"}}) {
		t.Errorf("system = %v, want the conversation's prompt", sys)
	}
}

// TestRunInferenceIgnoresResponseSchema checks a response schema, which
// Converse has no field for, is left off.
func TestRunInferenceIgnoresResponseSchema(t *testing.T) {
	if _, ok := any(&LLMService{}).(llm.ResponseSchemaSupporter); ok {
		t.Error("the service claims to support a response schema")
	}
	srv, seen := stub(t, converseAnswer("yes"))
	svc := newStubbed(srv, Config{Model: "anthropic.claude-3-sonnet-20240229-v1:0"})
	convo := frames.NewLLMContext("Answer.")
	convo.AddUserMessage("Is water wet?")

	got, err := svc.RunInference(t.Context(), convo, llm.InferenceOptions{
		ResponseSchema: json.RawMessage(`{"type":"object","properties":{"answer":{"type":"string"}}}`),
	})
	if err != nil || got != "yes" {
		t.Fatalf("RunInference = %q, %v", got, err)
	}
	if _, ok := seen()[0].body["toolConfig"]; ok {
		t.Error("the schema was sent as a tool")
	}
}

// recordingSink records what a tool-capable generation reported.
type recordingSink struct {
	text  strings.Builder
	calls []frames.ToolCall
}

func (r *recordingSink) Text(s string) error          { r.text.WriteString(s); return nil }
func (r *recordingSink) Tool(c frames.ToolCall) error { r.calls = append(r.calls, c); return nil }

// TestStreamingCapturesAllToolCalls checks every tool call of a response is
// reported, each its own content block, not only the last.
func TestStreamingCapturesAllToolCalls(t *testing.T) {
	srv, _ := stub(t, streaming(t,
		toolStart(0, "id-0", "get_weather"), toolInput(0, `{"city": "SF"}`), blockStop(0),
		toolStart(1, "id-1", "get_weather"), toolInput(1, `{"city": "NY"}`), blockStop(1),
		messageStop("tool_use"),
	))
	svc := newStubbed(srv, Config{Model: "anthropic.claude-3-sonnet-20240229-v1:0"})
	var sink recordingSink

	if err := svc.GenerateWithTools(t.Context(), weatherConvo("What's the weather?"), &sink); err != nil {
		t.Fatalf("GenerateWithTools: %v", err)
	}
	want := []frames.ToolCall{
		{ID: "id-0", Name: "get_weather", Args: json.RawMessage(`{"city": "SF"}`)},
		{ID: "id-1", Name: "get_weather", Args: json.RawMessage(`{"city": "NY"}`)},
	}
	if !reflect.DeepEqual(sink.calls, want) {
		t.Errorf("calls = %+v, want %+v", sink.calls, want)
	}
}

// usageOf runs one streamed response ending with a usage report and returns
// the usage the service reported.
func usageOf(t *testing.T, input, output, cacheRead, cacheWrite int) []frames.LLMTokenUsage {
	t.Helper()
	srv, _ := stub(t, streaming(t, messageStart(), textDelta(0, "Hi."), blockStop(0),
		messageStop("end_turn"), usage(input, output, cacheRead, cacheWrite)))
	svc := newStubbed(srv, Config{Model: "us.anthropic.claude-sonnet-4-20250514-v1:0"})
	noInitial := false
	got := runTurnWith(t, svc, helloConvo(),
		pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(true), SendInitialEmptyMetrics: &noInitial})
	var out []frames.LLMTokenUsage
	for _, f := range ofType[*frames.MetricsFrame](got) {
		for _, d := range f.Data {
			if u, ok := d.(frames.LLMUsageMetricsData); ok {
				out = append(out, u.Value)
			}
		}
	}
	return out
}

// TestCachedReadsAreCountedInTheTotal checks the total adds the cached input
// back, since Bedrock reports inputTokens net of the cache.
func TestCachedReadsAreCountedInTheTotal(t *testing.T) {
	got := usageOf(t, 100, 50, 2000, 300)
	if len(got) != 1 || got[0].TotalTokens != 2450 || got[0].PromptTokens != 100 ||
		*got[0].CacheReadTokens != 2000 || *got[0].CacheCreationTokens != 300 {
		t.Errorf("usage = %+v, want a total of 2450 with the breakdown beside it", got)
	}
}

func TestACacheOnlyReportIsNotDropped(t *testing.T) {
	if got := usageOf(t, 0, 0, 2000, 0); len(got) != 1 || got[0].TotalTokens != 2000 {
		t.Errorf("usage = %+v, want a total of 2000", got)
	}
}

func TestAnEmptyReportIsSkipped(t *testing.T) {
	if got := usageOf(t, 0, 0, 0, 0); len(got) != 0 {
		t.Errorf("usage = %+v, want none", got)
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

// TestBedrockGateByModel checks the trailing user message goes to the Claude
// models without assistant prefill, matched as substrings of Bedrock ids, and
// never to another model.
func TestBedrockGateByModel(t *testing.T) {
	for model, want := range map[string]bool{
		"us.anthropic.claude-sonnet-4-6-v1:0":       true,
		"anthropic.claude-opus-4-8-v1:0":            true,
		"us.anthropic.claude-haiku-4-5-v1:0":        false,
		"anthropic.claude-3-7-sonnet-20250219-v1:0": false,
		"amazon.nova-pro-v1:0":                      false,
	} {
		if got := shouldInjectTrailingUserMessage(model); got != want {
			t.Errorf("shouldInjectTrailingUserMessage(%q) = %v, want %v", model, got, want)
		}
	}
}

// TestTrailingUserMessageAppendedToTheRequest checks a conversation ending on
// the assistant gets a user message on the request alone.
func TestTrailingUserMessageAppendedToTheRequest(t *testing.T) {
	srv, seen := stub(t, streaming(t, messageStart(), messageStop("end_turn")))
	svc := newStubbed(srv, Config{Model: "us.anthropic.claude-sonnet-4-6"})
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("Hold on a second.")
	convo.AddAssistantMessage("◐")

	runTurn(t, svc, convo)
	msgs, _ := seen()[0].body["messages"].([]any)
	last, _ := msgs[len(msgs)-1].(map[string]any)
	if last["role"] != "user" || !reflect.DeepEqual(last["content"], []any{map[string]any{"text": "."}}) {
		t.Errorf("last message = %v, want a user message saying %q", last, ".")
	}
	if got := convo.Messages(); got[len(got)-1].Role != frames.RoleAssistant {
		t.Errorf("conversation = %+v, want it untouched", got)
	}
}

// TestStreamRequest checks what a streamed request carries: the inference
// parameters set and no others, the performance and output configuration, the
// tool choice, and cache points after the system prompt and the tools.
func TestStreamRequest(t *testing.T) {
	srv, seen := stub(t, streaming(t, messageStart(), messageStop("end_turn")))
	svc := newStubbed(srv, Config{
		Model: "us.anthropic.claude-sonnet-4-6", Temperature: new(0.2), StopSequences: []string{"END"},
		Latency: "optimized", Effort: "low", ServiceTier: "flex", EnablePromptCaching: true,
		AdditionalModelRequestFields: map[string]any{"top_k": 5},
	})
	svc.SetSystemInstruction("Be brief.")
	convo := weatherConvo("What's the weather?")
	convo.SetToolChoice(frames.ToolChoiceFunction("get_weather"))

	runTurn(t, svc, convo)
	body := seen()[0].body
	ic, _ := body["inferenceConfig"].(map[string]any)
	if len(ic) != 2 || !near(ic["temperature"], 0.2) || !reflect.DeepEqual(ic["stopSequences"], []any{"END"}) {
		t.Errorf("inferenceConfig = %v, want the temperature and stop sequences alone", body["inferenceConfig"])
	}
	if !reflect.DeepEqual(body["performanceConfig"], map[string]any{"latency": "optimized"}) {
		t.Errorf("performanceConfig = %v", body["performanceConfig"])
	}
	if !reflect.DeepEqual(body["outputConfig"], map[string]any{"effort": "low"}) {
		t.Errorf("outputConfig = %v", body["outputConfig"])
	}
	if !reflect.DeepEqual(body["serviceTier"], map[string]any{"type": "flex"}) {
		t.Errorf("serviceTier = %v", body["serviceTier"])
	}
	if !reflect.DeepEqual(body["additionalModelRequestFields"], map[string]any{"top_k": float64(5)}) {
		t.Errorf("additionalModelRequestFields = %v", body["additionalModelRequestFields"])
	}
	cachePoint := map[string]any{"cachePoint": map[string]any{"type": "default"}}
	if !reflect.DeepEqual(body["system"], []any{map[string]any{"text": "Be brief."}, cachePoint}) {
		t.Errorf("system = %v, want the prompt then a cache point", body["system"])
	}
	tc, _ := body["toolConfig"].(map[string]any)
	tools, _ := tc["tools"].([]any)
	if len(tools) != 2 || !reflect.DeepEqual(tools[1], cachePoint) {
		t.Errorf("tools = %v, want get_weather then a cache point", tools)
	}
	if !reflect.DeepEqual(tc["toolChoice"], map[string]any{"tool": map[string]any{"name": "get_weather"}}) {
		t.Errorf("toolChoice = %v, want get_weather", tc["toolChoice"])
	}
}

// TestNoOpToolWhenToolContentHasNoTools checks a conversation holding tool use
// but advertising no tools is sent the no-op tool, with no tool choice, and a
// call to it is ignored.
func TestNoOpToolWhenToolContentHasNoTools(t *testing.T) {
	srv, seen := stub(t, streaming(t, messageStart(),
		toolStart(0, "id-0", "no_operation"), toolInput(0, `{}`), blockStop(0), messageStop("tool_use")))
	svc := newStubbed(srv, Config{Model: "us.amazon.nova-pro-v1:0"})
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("What's the weather?")
	convo.AddMessage(frames.Message{Role: frames.RoleAssistant, ToolCalls: []frames.ToolCall{
		{ID: "t1", Name: "get_weather", Args: []byte(`{"city":"Paris"}`)},
	}})
	convo.AddMessage(frames.Message{Role: frames.RoleUser, ToolResults: []frames.ToolResult{
		{ID: "t1", Name: "get_weather", Content: `{"sky":"clear"}`},
	}})

	got := runTurn(t, svc, convo)
	body := seen()[0].body
	tc, _ := body["toolConfig"].(map[string]any)
	tools, _ := tc["tools"].([]any)
	tool, _ := tools[0].(map[string]any)
	if len(tools) != 1 || field(tool, "toolSpec", "name") != "no_operation" {
		t.Errorf("tools = %v, want the no-op tool alone", tools)
	}
	if _, ok := tc["toolChoice"]; ok {
		t.Errorf("toolChoice = %v, want none", tc["toolChoice"])
	}
	msgs, _ := body["messages"].([]any)
	resultMsg, _ := msgs[2].(map[string]any)
	result := resultMsg["content"]
	if !reflect.DeepEqual(result, []any{map[string]any{"toolResult": map[string]any{
		"toolUseId": "t1", "content": []any{map[string]any{"json": map[string]any{"sky": "clear"}}},
	}}}) {
		t.Errorf("tool result = %v, want the JSON result", result)
	}
	if c := calls(got); len(c) != 0 {
		t.Errorf("calls = %+v, want the no-op call ignored", c)
	}
}

// TestSettingsUpdateReachesTheNextRequest checks a settings update changes what
// the next request asks for, and that a cleared control is omitted again.
func TestSettingsUpdateReachesTheNextRequest(t *testing.T) {
	srv, seen := stub(t, streaming(t, messageStart(), messageStop("end_turn")))
	svc := newStubbed(srv, Config{Model: "us.amazon.nova-lite-v1:0", Temperature: new(0.8)})
	update := func(f frames.Frame) {
		t.Helper()
		if err := svc.ProcessFrame(context.Background(), f, processor.Downstream); err != nil {
			t.Fatalf("update: %v", err)
		}
	}
	generate := func() map[string]any {
		t.Helper()
		if err := svc.Generate(t.Context(), helloConvo(), func(string) error { return nil }); err != nil {
			t.Fatalf("Generate: %v", err)
		}
		reqs := seen()
		return reqs[len(reqs)-1].body
	}

	if body := generate(); !near(field(body, "inferenceConfig", "temperature"), 0.8) {
		t.Fatalf("first request = %v, want the configured temperature", body)
	}

	delta := &LLMSettings{Latency: settings.Set("optimized"), EnablePromptCaching: settings.Set(true)}
	delta.Model = settings.Set("us.amazon.nova-pro-v1:0")
	delta.MaxTokens = settings.Set(300)
	delta.Temperature = settings.Cleared[float64]()
	update(frames.NewLLMUpdateSettingsFrame(delta))
	svc.SetSystemInstruction("Be brief.")

	body := generate()
	if path := seen()[1].path; path != "/model/us.amazon.nova-pro-v1:0/converse-stream" {
		t.Errorf("path = %q, want the updated model", path)
	}
	if !reflect.DeepEqual(body["inferenceConfig"], map[string]any{"maxTokens": float64(300)}) {
		t.Errorf("inferenceConfig = %v, want the token bound alone", body["inferenceConfig"])
	}
	if field(body, "performanceConfig", "latency") != "optimized" {
		t.Errorf("performanceConfig = %v, want the updated latency", body["performanceConfig"])
	}
	if sys, _ := body["system"].([]any); len(sys) != 2 {
		t.Errorf("system = %v, want a cache point after the prompt", body["system"])
	}

	update(frames.NewLLMEnablePromptCachingFrame(false))
	if sys, _ := generate()["system"].([]any); len(sys) != 1 {
		t.Errorf("system = %v, want no cache point once caching is off", sys)
	}
	if got := svc.Model(); got != "us.amazon.nova-pro-v1:0" {
		t.Errorf("model = %q, want the updated one", got)
	}
}
