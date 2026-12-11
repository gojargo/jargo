package llm_test

import (
	"context"
	"errors"
	"fmt"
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
	"go.opentelemetry.io/otel/codes"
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
	return llmSpanAttrsWith(t, convo, func(*llm.Base) {})
}

// llmSpanAttrsWith is llmSpanAttrs with the service set up by setup first.
func llmSpanAttrsWith(t *testing.T, convo *frames.LLMContext, setup func(*llm.Base)) map[string]string {
	t.Helper()
	svc := llm.New("FakeLLM", &fakeGen{deltas: []string{"Hi"}})
	setup(svc)
	attrs := map[string]string{}
	for _, kv := range llmSpan(t, svc, convo).Attributes() {
		attrs[string(kv.Key)] = kv.Value.String()
	}
	return attrs
}

// llmSpan runs one traced generation of svc over convo and returns the LLM
// span it recorded.
func llmSpan(t *testing.T, svc *llm.Base, convo *frames.LLMContext) sdktrace.ReadOnlySpan {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	defer otel.SetTracerProvider(prev)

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
			return s
		}
	}
	t.Fatalf("no llm span recorded; got %d spans", len(rec.Ended()))
	return nil
}

// brokenGen fails every generation, with tools or without.
type brokenGen struct{}

//nolint:gochecknoglobals // sentinel error
var errProviderDown = errors.New("provider down")

func (brokenGen) Generate(context.Context, *frames.LLMContext, llm.Emit) error {
	return errProviderDown
}

func (brokenGen) GenerateWithTools(context.Context, *frames.LLMContext, llm.Sink) error {
	return errProviderDown
}

// A failed generation marks its span as an error, with the error recorded on
// it, on the path with tools as on the one without.
func TestAFailedGenerationMarksItsSpanAsAnError(t *testing.T) {
	for _, tools := range []bool{false, true} {
		t.Run(fmt.Sprintf("tools=%t", tools), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				convo := frames.NewLLMContext("")
				convo.SetMessages([]frames.Message{{Role: frames.RoleUser, Text: "x"}})
				if tools {
					convo.SetTools([]frames.Tool{{Name: "lookup"}})
				}
				span := llmSpan(t, llm.New("FailingLLM", brokenGen{}), convo)
				if got := span.Status(); got.Code != codes.Error || !strings.Contains(got.Description, "provider down") {
					t.Errorf("status = %+v, want an error naming the failure", got)
				}
				var recorded bool
				for _, e := range span.Events() {
					recorded = recorded || e.Name == "exception"
				}
				if !recorded {
					t.Error("the failure was not recorded on the span")
				}
			})
		})
	}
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

// The service's own instruction takes priority over a system message in the
// conversation, matching what the service sends.
func TestTraceSettingsSystemInstructionTakesPriority(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("")
		convo.SetMessages([]frames.Message{
			{Role: frames.RoleSystem, Text: "from context"},
			{Role: frames.RoleUser, Text: "x"},
		})
		attrs := llmSpanAttrsWith(t, convo, func(svc *llm.Base) { svc.SetSystemInstruction("from settings") })
		if got := attrs["gen_ai.system_instructions"]; got != "from settings" {
			t.Errorf("gen_ai.system_instructions = %q, want the service's own", got)
		}
	})
}

// A system message whose content is a list of parts names the text of each
// text part, joined with a space.
func TestTraceContextMultipartSystemMessage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("")
		convo.SetMessages([]frames.Message{
			{Role: frames.RoleSystem, Content: []frames.ContentPart{
				{Type: frames.ContentPartText, Text: "part one."},
				{Type: frames.ContentPartText, Text: "part two."},
			}},
			{Role: frames.RoleUser, Text: "x"},
		})
		if got := llmSpanAttrs(t, convo)["gen_ai.system_instructions"]; got != "part one. part two." {
			t.Errorf("gen_ai.system_instructions = %q, want the parts joined", got)
		}
	})
}

// With no instruction anywhere, the span carries none.
func TestTraceNoneWhenNoInstructionAnywhere(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("")
		convo.SetMessages([]frames.Message{{Role: frames.RoleUser, Text: "x"}})
		if got, ok := llmSpanAttrs(t, convo)["gen_ai.system_instructions"]; ok {
			t.Errorf("gen_ai.system_instructions = %q, want none", got)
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
