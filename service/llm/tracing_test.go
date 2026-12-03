package llm_test

import (
	"context"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/workers"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestGenerationEmitsSpan(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rec := tracetest.NewSpanRecorder()
		tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
		prev := otel.GetTracerProvider()
		otel.SetTracerProvider(tp)
		defer otel.SetTracerProvider(prev)

		gen := &fakeGen{deltas: []string{"Hi"}}
		svc := llm.New("FakeLLM", gen)
		svc.SetModel("test-model")

		done := make(chan struct{}, 1)
		task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{
			EnableTracing:           true,
			ReachedDownstreamFilter: pipeline.AnyFrame,
		})
		event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
			if _, ok := f.(*frames.LLMFullResponseEndFrame); ok {
				select {
				case done <- struct{}{}:
				default:
				}
			}
		})
		runDone := make(chan error, 1)
		go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()

		convo := frames.NewLLMContext("be brief")
		convo.AddUserMessage("hi")
		task.QueueFrame(frames.NewLLMContextFrame(convo))

		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("llm did not complete")
		}
		task.StopWhenDone()
		<-runDone

		var span sdktrace.ReadOnlySpan
		for _, s := range rec.Ended() {
			if s.Name() == "llm" {
				span = s
			}
		}
		if span == nil {
			t.Fatalf("no llm span recorded; got %d spans", len(rec.Ended()))
		}
		attrs := map[string]string{}
		for _, kv := range span.Attributes() {
			attrs[string(kv.Key)] = kv.Value.String()
		}
		for key, want := range map[string]string{
			"gen_ai.provider.name":       "fake",
			"gen_ai.request.model":       "test-model",
			"gen_ai.operation.name":      "chat",
			"gen_ai.output.type":         "text",
			"stream":                     "true",
			"output":                     "Hi",
			"gen_ai.system_instructions": "be brief",
		} {
			if attrs[key] != want {
				t.Errorf("%s = %q, want %q (attrs: %v)", key, attrs[key], want, attrs)
			}
		}
		if !strings.Contains(attrs["input"], "be brief") || !strings.Contains(attrs["input"], "hi") {
			t.Fatalf("input missing system/user content: %q", attrs["input"])
		}
	})
}

// llmSpanAttrs runs one traced generation over convo and returns the
// attributes of the LLM span it recorded.
func llmSpanAttrs(t *testing.T, convo *frames.LLMContext) map[string]string {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	defer otel.SetTracerProvider(prev)

	svc := llm.New("FakeLLM", &fakeGen{deltas: []string{"Hi"}})
	done := make(chan struct{}, 1)
	task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{
		EnableTracing:           true,
		ReachedDownstreamFilter: pipeline.AnyFrame,
	})
	event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
		if _, ok := f.(*frames.LLMFullResponseEndFrame); ok {
			select {
			case done <- struct{}{}:
			default:
			}
		}
	})
	runDone := make(chan error, 1)
	go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()
	task.QueueFrame(frames.NewLLMContextFrame(convo))
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("llm did not complete")
	}
	task.StopWhenDone()
	<-runDone

	for _, s := range rec.Ended() {
		if s.Name() == "llm" {
			attrs := map[string]string{}
			for _, kv := range s.Attributes() {
				attrs[string(kv.Key)] = kv.Value.String()
			}
			return attrs
		}
	}
	t.Fatalf("no llm span recorded; got %d spans", len(rec.Ended()))
	return nil
}

// With no instruction of the service's own and no system field, a system
// message at the head of the conversation's messages is what the span names.
func TestTraceFallsBackToContextSystemMessage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("")
		convo.SetMessages([]frames.Message{
			{Role: frames.RoleSystem, Text: "from context"},
			{Role: frames.RoleUser, Text: "x"},
		})
		if got := llmSpanAttrs(t, convo)["gen_ai.system_instructions"]; got != "from context" {
			t.Errorf("gen_ai.system_instructions = %q, want the leading system message", got)
		}
	})
}

// TestUntracedPipelineEmitsNoSpan checks that a pipeline which was not asked to
// trace raises no service spans, even with a TracerProvider installed for the
// application's own tracing. Without the check they would be exported as orphans,
// with no conversation or turn to hang from.
func TestUntracedPipelineEmitsNoSpan(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rec := tracetest.NewSpanRecorder()
		tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
		prev := otel.GetTracerProvider()
		otel.SetTracerProvider(tp)
		defer otel.SetTracerProvider(prev)

		gen := &fakeGen{deltas: []string{"Hi"}}
		svc := llm.New("FakeLLM", gen)
		svc.SetModel("test-model")

		done := make(chan struct{}, 1)
		task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{
			ReachedDownstreamFilter: pipeline.AnyFrame,
		})
		event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
			if _, ok := f.(*frames.LLMFullResponseEndFrame); ok {
				select {
				case done <- struct{}{}:
				default:
				}
			}
		})
		runDone := make(chan error, 1)
		go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()

		convo := frames.NewLLMContext("be brief")
		convo.AddUserMessage("hi")
		task.QueueFrame(frames.NewLLMContextFrame(convo))

		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("llm did not complete")
		}
		task.StopWhenDone()
		<-runDone

		for _, s := range rec.Ended() {
			t.Errorf("untraced pipeline recorded a %q span", s.Name())
		}
	})
}
