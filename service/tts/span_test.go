package tts_test

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/service/tts"
	"github.com/gojargo/jargo/workers"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// pacedSynth answers on its own receive loop. The first request is answered a
// chunk at a time and slowly; every later one is answered at once, ending with
// the provider's own TTSStoppedFrame and the removal of its context.
type pacedSynth struct {
	mu       sync.Mutex
	host     tts.AudioContextHost
	requests int
	wg       sync.WaitGroup
}

func (s *pacedSynth) SampleRate() int { return orderingSampleRate }

func (s *pacedSynth) SetAudioContextHost(h tts.AudioContextHost) {
	s.mu.Lock()
	s.host = h
	s.mu.Unlock()
}

func (s *pacedSynth) RunTTS(_ context.Context, _, contextID string, _ func(frames.Frame) error) error {
	s.mu.Lock()
	host := s.host
	s.requests++
	slow := s.requests == 1
	s.mu.Unlock()
	chunk := func() *frames.TTSAudioRawFrame {
		audio := frames.NewTTSAudioRawFrame(make([]byte, orderingChunkBytes), orderingSampleRate, 1)
		audio.ContextID = contextID
		return audio
	}
	s.wg.Go(func() {
		for range 10 {
			if slow {
				time.Sleep(20 * time.Millisecond)
			}
			if !host.AudioContextAvailable(contextID) {
				return
			}
			host.AppendToAudioContext(contextID, chunk())
		}
		host.AppendToAudioContext(contextID, frames.NewTTSStoppedFrame())
		host.RemoveAudioContext(contextID)
	})
	return nil
}

// blockingSynth yields one chunk of audio and then holds the synthesis open
// until it is canceled, as a provider streaming a long sentence does.
type blockingSynth struct{}

func (blockingSynth) SampleRate() int { return orderingSampleRate }

func (blockingSynth) RunTTS(ctx context.Context, _, _ string, yield func(frames.Frame) error) error {
	if err := yield(frames.NewTTSAudioRawFrame(make([]byte, orderingChunkBytes), orderingSampleRate, 1)); err != nil {
		return err
	}
	<-ctx.Done()
	return ctx.Err()
}

// tracedTTS runs svc traced and measured, and returns the tts spans it ended
// once feed has run and the pipeline has ended.
func tracedTTS(t *testing.T, svc *tts.Base, feed func(task *pipeline.Worker)) []sdktrace.ReadOnlySpan {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	defer otel.SetTracerProvider(prev)

	no := false
	task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{
		EnableTracing: true,
		Params: pipeline.Params{
			EnableUsageMetrics:      new(false),
			EnableMetrics:           new(true),
			SendInitialEmptyMetrics: &no,
		},
	})
	done := make(chan error, 1)
	go func() { done <- task.Run(context.Background(), workers.Params{}) }()
	feed(task)
	task.QueueFrame(frames.NewEndFrame())
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("pipeline did not end")
	}
	var spans []sdktrace.ReadOnlySpan
	for _, s := range rec.Ended() {
		if s.Name() == "tts" {
			spans = append(spans, s)
		}
	}
	return spans
}

// spanWithText finds the span that spoke text.
func spanWithText(
	t *testing.T, spans []sdktrace.ReadOnlySpan, text string,
) (sdktrace.ReadOnlySpan, map[attribute.Key]attribute.Value) {
	t.Helper()
	for _, s := range spans {
		attrs := map[attribute.Key]attribute.Value{}
		for _, kv := range s.Attributes() {
			attrs[kv.Key] = kv.Value
		}
		if attrs["text"].AsString() == text {
			return s, attrs
		}
	}
	t.Fatalf("no tts span spoke %q among %d", text, len(spans))
	return nil, nil
}

// instantSynth answers every request with 10 ms of silence.
type instantSynth struct{}

func (instantSynth) SampleRate() int { return orderingSampleRate }

func (instantSynth) RunTTS(_ context.Context, _, _ string, yield func(frames.Frame) error) error {
	return yield(frames.NewTTSAudioRawFrame(make([]byte, orderingSampleRate/100*2), orderingSampleRate, 1))
}

// speakTokens speaks one LLM response, streamed as tokens, and returns the
// attributes of its span.
func speakTokens(t *testing.T, mode tts.TextAggregationMode, tokens ...string) map[attribute.Key]attribute.Value {
	t.Helper()
	svc := newTestTTS("TracedTTS", instantSynth{}, tts.WithTextAggregationMode(mode))
	spans := tracedTTS(t, svc, func(task *pipeline.Worker) {
		task.QueueFrame(frames.NewLLMFullResponseStartFrame())
		for _, token := range tokens {
			task.QueueFrame(frames.NewLLMTextFrame(token))
		}
		task.QueueFrame(frames.NewLLMFullResponseEndFrame())
	})
	if len(spans) != 1 {
		t.Fatalf("%d tts spans, want 1", len(spans))
	}
	attrs := map[attribute.Key]attribute.Value{}
	for _, kv := range spans[0].Attributes() {
		attrs[kv.Key] = kv.Value
	}
	return attrs
}

// The span of a reply reads as it was spoken, whether its text was streamed a
// token at a time or sent a sentence at a time.
func TestTheSpanTextReadsAsItWasSpoken(t *testing.T) {
	const want = "That's unbelievable! See you."
	for name, mode := range map[string]tts.TextAggregationMode{
		"streamed tokens": tts.TextAggregationModeToken,
		"sentences":       tts.TextAggregationModeSentence,
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				attrs := speakTokens(t, mode, "That's", " un", "believ", "able", "!", " See", " you", ".")
				if got := attrs["text"].AsString(); got != want {
					t.Errorf("text = %q, want %q", got, want)
				}
				if got := attrs["metrics.character_count"].AsInt64(); mode == tts.TextAggregationModeToken &&
					got != int64(len(want)) {
					t.Errorf("character count = %d, want %d", got, len(want))
				}
			})
		})
	}
}

// An utterance the user cut into keeps the time to first byte measured while it
// played, and is marked as cut off.
func TestAnInterruptedSpanKeepsItsTTFB(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		synth := &pacedSynth{}
		spans := tracedTTS(t, newTestTTS("PacedTTS", synth), func(task *pipeline.Worker) {
			task.QueueFrame(frames.NewTTSSpeakFrame("Hello there."))
			time.Sleep(80 * time.Millisecond)
			task.QueueFrame(frames.NewInterruptionFrame())
			time.Sleep(50 * time.Millisecond)
		})
		synth.wg.Wait()

		_, attrs := spanWithText(t, spans, "Hello there.")
		if _, ok := attrs["metrics.ttfb"]; !ok {
			t.Errorf("the interrupted span lost its metrics.ttfb (all: %v)", attrs)
		}
		if !attrs["tts.interrupted"].AsBool() {
			t.Errorf("tts.interrupted = %v, want true (all: %v)", attrs["tts.interrupted"].String(), attrs)
		}
	})
}

// A synthesis the user cut into while the provider was still producing it
// keeps the text it was given, and the characters it cost.
func TestAnInterruptedSynthesisKeepsItsText(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		spans := tracedTTS(t, newTestTTS("BlockingTTS", blockingSynth{}), func(task *pipeline.Worker) {
			task.QueueFrame(frames.NewTTSSpeakFrame("Hello there."))
			time.Sleep(50 * time.Millisecond)
			task.QueueFrame(frames.NewInterruptionFrame())
			time.Sleep(50 * time.Millisecond)
		})

		_, attrs := spanWithText(t, spans, "Hello there.")
		if got := attrs["metrics.character_count"].AsInt64(); got != 12 {
			t.Errorf("metrics.character_count = %d, want 12 (all: %v)", got, attrs)
		}
	})
}

// A span covers the synthesis: it ends when the provider reports it over, not
// when the audio queued behind earlier speech has finally played.
func TestASpanEndsWithItsSynthesis(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		synth := &pacedSynth{}
		spans := tracedTTS(t, newTestTTS("PacedTTS", synth), func(task *pipeline.Worker) {
			task.QueueFrame(frames.NewTTSSpeakFrame("First, slowly."))
			task.QueueFrame(frames.NewTTSSpeakFrame("Second."))
			time.Sleep(500 * time.Millisecond)
		})
		synth.wg.Wait()

		first, _ := spanWithText(t, spans, "First, slowly.")
		second, _ := spanWithText(t, spans, "Second.")
		if !second.EndTime().Before(first.EndTime()) {
			t.Errorf("the second span ended at %v, want before the first one played out at %v",
				second.EndTime(), first.EndTime())
		}
	})
}
