package tts_test

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	ttstext "github.com/gojargo/jargo/text"
	"github.com/gojargo/jargo/workers"
)

// collectTextAggregation runs a TTS base over feed and returns every text
// aggregation time it reported.
func collectTextAggregation(
	t *testing.T,
	metricsEnabled bool,
	aggregator ttstext.Aggregator,
	feed func(task *pipeline.Worker),
) []frames.TextAggregationMetricsData {
	t.Helper()

	syn := &fakeSynth{rate: 24000, chunk: []byte{1, 2, 3, 4}, spoken: make(chan string, 8)}
	go func() {
		for range syn.spoken {
		}
	}()
	base := newTestTTS("AggTTS", syn, aggregatedAs(aggregator)...)
	if aggregator != nil {
		base.SetTextAggregator(aggregator)
	}

	var mu sync.Mutex
	var got []frames.TextAggregationMetricsData
	off := false
	task := pipeline.NewWorker(pipeline.New(base), pipeline.WorkerConfig{
		ReachedDownstreamFilter: pipeline.AnyFrame,
		Params: pipeline.Params{
			EnableUsageMetrics:      new(false),
			EnableMetrics:           new(metricsEnabled),
			SendInitialEmptyMetrics: &off,
		},
	})
	event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
		mf, ok := f.(*frames.MetricsFrame)
		if !ok {
			return
		}
		mu.Lock()
		for _, d := range mf.Data {
			if agg, ok := d.(frames.TextAggregationMetricsData); ok {
				got = append(got, agg)
			}
		}
		mu.Unlock()
	})

	runDone := make(chan error, 1)
	go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()
	feed(task)
	task.StopWhenDone()

	select {
	case <-runDone:
		// The pipeline has stopped, so nothing is spoken any more: end the drain.
		close(syn.spoken)
	case <-time.After(5 * time.Second):
		t.Fatal("task did not finish")
	}

	mu.Lock()
	defer mu.Unlock()
	return append([]frames.TextAggregationMetricsData(nil), got...)
}

// speakOneSentence feeds a turn whose text completes a sentence.
func speakOneSentence(task *pipeline.Worker) {
	task.QueueFrame(frames.NewLLMFullResponseStartFrame())
	task.QueueFrame(frames.NewLLMTextFrame("Hello "))
	task.QueueFrame(frames.NewLLMTextFrame("world. "))
	task.QueueFrame(frames.NewLLMTextFrame("And more."))
	task.QueueFrame(frames.NewLLMFullResponseEndFrame())
}

// This test runs on the real clock rather than in a synctest bubble: what it
// checks is a measured duration, and in a bubble time stands still while code
// runs.
func TestTextAggregationMeasuredPerSentence(t *testing.T) {
	got := collectTextAggregation(t, true, nil, speakOneSentence)

	// One report for the sentence the response completed.
	if len(got) != 1 {
		t.Fatalf("got %d text aggregation reports, want 1: %+v", len(got), got)
	}
	if got[0].Processor == "" {
		t.Error("report does not name the processor that measured it")
	}
	if got[0].Value <= 0 {
		t.Errorf("aggregation time = %v, want a positive duration", got[0].Value)
	}
}

func TestTextAggregationMeasuredFromTheFirstToken(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Text keeps arriving while the sentence is being waited for. The wait runs
		// from the first of it, so a later token must not push the clock forward.
		const gap = 200 * time.Millisecond

		// What separates the two readings is the whole gap, so the bound is set at
		// half of it. The clock is started and stopped by the service as it
		// processes the tokens, not by the test as it queues them, and the first
		// token crosses a pipeline that has only just started where the last
		// crosses a warm one. That difference lands on the measurement, and it is
		// enough to read a few hundred microseconds under the gap. A bound at the
		// gap itself tests the scheduler; the defect this test is for, a clock
		// restarted by every token, reports the wait before the last token instead,
		// which is near zero.
		const least = gap / 2

		got := collectTextAggregation(t, true, nil, func(task *pipeline.Worker) {
			task.QueueFrame(frames.NewLLMFullResponseStartFrame())
			task.QueueFrame(frames.NewLLMTextFrame("Hello "))
			time.Sleep(gap)
			task.QueueFrame(frames.NewLLMTextFrame("world. "))
			// A following non-whitespace character is what confirms the boundary.
			task.QueueFrame(frames.NewLLMTextFrame("Next"))
			task.QueueFrame(frames.NewLLMFullResponseEndFrame())
		})

		if len(got) == 0 {
			t.Fatal("no text aggregation reported")
		}
		if got[0].Value < least {
			t.Errorf("aggregation time = %v, want at least %v: it must run from the first token, not the last",
				got[0].Value, least)
		}
	})
}

func TestTextAggregationNotMeasuredWhenMetricsDisabled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		if got := collectTextAggregation(t, false, nil, speakOneSentence); len(got) != 0 {
			t.Errorf("got %d reports with metrics off, want none: %+v", len(got), got)
		}
	})
}

func TestTextAggregationNotMeasuredWhenStreamingTokens(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Grouping by token completes no sentences, so there is no aggregation delay
		// to measure and none is reported, not even at the end of the response.
		byToken := ttstext.NewSimpleAggregator(frames.TextTypeToken, "")

		if got := collectTextAggregation(t, true, byToken, speakOneSentence); len(got) != 0 {
			t.Errorf("got %d reports while streaming tokens, want none: %+v", len(got), got)
		}
	})
}

func TestTextAggregationReportedWhenNoSentenceCompletes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// A response that never terminates a sentence still gets measured, when the
		// end of the response flushes what is left.
		got := collectTextAggregation(t, true, nil, func(task *pipeline.Worker) {
			task.QueueFrame(frames.NewLLMFullResponseStartFrame())
			task.QueueFrame(frames.NewLLMTextFrame("no terminator here"))
			task.QueueFrame(frames.NewLLMFullResponseEndFrame())
		})

		if len(got) != 1 {
			t.Fatalf("got %d reports, want 1: %+v", len(got), got)
		}
	})
}
