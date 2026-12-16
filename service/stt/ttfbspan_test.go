package stt_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/service/stt"
	"github.com/gojargo/jargo/workers"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// segmentRun is a traced and measured streaming STT service in a pipeline, fed
// results by the test.
type segmentRun struct {
	rec     *tracetest.SpanRecorder
	task    *pipeline.Worker
	results chan []stt.Result
	runDone chan error
}

func startSegmentRun(t *testing.T) *segmentRun {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	t.Cleanup(func() { otel.SetTracerProvider(prev) })

	stream := &handedStream{results: make(chan []stt.Result)}
	svc := stt.NewStream("HandedSTT", &handedConnector{stream: stream}, 16000)
	svc.SetTTFBTimeout(time.Second)
	no := false
	r := &segmentRun{
		rec: rec,
		task: pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{
			EnableTracing: true,
			Params: pipeline.Params{
				EnableUsageMetrics:      new(false),
				EnableMetrics:           new(true),
				SendInitialEmptyMetrics: &no,
			},
		}),
		results: stream.results,
		runDone: make(chan error, 1),
	}
	go func() { r.runDone <- r.task.Run(context.Background(), workers.Params{}) }()
	synctest.Wait()
	return r
}

// queue hands the service a frame and waits for it to be handled.
func (r *segmentRun) queue(f frames.Frame) {
	r.task.QueueFrame(f)
	synctest.Wait()
}

// transcribe hands the service a transcript that does not finalize the segment,
// and returns when it arrived.
func (r *segmentRun) transcribe(text string) time.Time {
	at := time.Now()
	r.results <- []stt.Result{{Text: text, Final: true}}
	synctest.Wait()
	return at
}

// span stops the run and returns the one stt span it recorded.
func (r *segmentRun) span(t *testing.T) sdktrace.ReadOnlySpan {
	t.Helper()
	r.task.StopWhenDone()
	<-r.runDone
	var spans []sdktrace.ReadOnlySpan
	for _, s := range r.rec.Ended() {
		if s.Name() == "stt" {
			spans = append(spans, s)
		}
	}
	if len(spans) != 1 {
		t.Fatalf("stt spans = %d, want 1", len(spans))
	}
	return spans[0]
}

func spanAttrs(s sdktrace.ReadOnlySpan) map[attribute.Key]attribute.Value {
	attrs := map[attribute.Key]attribute.Value{}
	for _, kv := range s.Attributes() {
		attrs[kv.Key] = kv.Value
	}
	return attrs
}

// The deadline for the closing transcript passing stops the measurement at the
// last transcript that arrived, and the segment closes there. Its wait was
// measured, so it is not marked incomplete.
func TestStreamServiceSpanClosesAtTheLastTranscriptWhenTheWaitTimesOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := startSegmentRun(t)
		r.queue(frames.NewVADUserStartedSpeakingFrame(0.2, time.Now()))
		r.queue(frames.NewVADUserStoppedSpeakingFrame(0.2, time.Now()))
		time.Sleep(300 * time.Millisecond)
		last := r.transcribe("hello there")

		time.Sleep(2 * time.Second)
		synctest.Wait()

		span := r.span(t)
		attrs := spanAttrs(span)
		if got, ok := attrs["metrics.ttfb"]; !ok || got.AsFloat64() != 0.5 {
			t.Errorf("metrics.ttfb = %v, want 0.5 (all: %v)", got.String(), attrs)
		}
		if _, ok := attrs["stt.incomplete"]; ok {
			t.Errorf("the span was marked incomplete (all: %v)", attrs)
		}
		if !span.EndTime().Equal(last) {
			t.Errorf("span ended at %v, want the last transcript at %v", span.EndTime(), last)
		}
	})
}

// The user turn ending with the measurement still running stops it at the last
// transcript, so the segment gets its metrics.ttfb and closes there rather than
// as one that never finalized.
func TestStreamServiceSpanTakesTheTTFBWhenTheUserTurnEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := startSegmentRun(t)
		r.queue(frames.NewVADUserStartedSpeakingFrame(0.2, time.Now()))
		r.queue(frames.NewVADUserStoppedSpeakingFrame(0.2, time.Now()))
		time.Sleep(300 * time.Millisecond)
		last := r.transcribe("hello there")

		time.Sleep(100 * time.Millisecond)
		r.queue(frames.NewUserStoppedSpeakingFrame())

		span := r.span(t)
		attrs := spanAttrs(span)
		if got, ok := attrs["metrics.ttfb"]; !ok || got.AsFloat64() != 0.5 {
			t.Errorf("metrics.ttfb = %v, want 0.5 (all: %v)", got.String(), attrs)
		}
		if _, ok := attrs["stt.incomplete"]; ok {
			t.Errorf("the span was marked incomplete (all: %v)", attrs)
		}
		if !span.EndTime().Equal(last) {
			t.Errorf("span ended at %v, want the last transcript at %v", span.EndTime(), last)
		}
	})
}

// With no measurement running, the user turn ending closes the segment as one
// that never finalized.
func TestStreamServiceSpanIsIncompleteWhenTheUserTurnEndsUnmeasured(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := startSegmentRun(t)
		r.queue(frames.NewVADUserStartedSpeakingFrame(0.2, time.Now()))
		r.transcribe("hello there")
		r.queue(frames.NewUserStoppedSpeakingFrame())

		attrs := spanAttrs(r.span(t))
		if got, ok := attrs["stt.incomplete"]; !ok || !got.AsBool() {
			t.Errorf("stt.incomplete = %v, want true (all: %v)", got.String(), attrs)
		}
		if _, ok := attrs["metrics.ttfb"]; ok {
			t.Errorf("the span carries a metrics.ttfb with nothing measured (all: %v)", attrs)
		}
	})
}
