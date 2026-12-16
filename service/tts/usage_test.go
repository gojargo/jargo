package tts_test

import (
	"context"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/expressive"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/service/tts"
)

// usageSynth reports each sentence it is sent as usage, as a provider does once
// the text is sent, then speaks it as toneSynth does.
type usageSynth struct{ toneSynth }

func (s *usageSynth) RunTTS(ctx context.Context, text, contextID string, yield func(f frames.Frame) error) error {
	tts.StartUsageMetrics(ctx, text)
	return s.toneSynth.RunTTS(ctx, text, contextID, yield)
}

// usageOf speaks a reply through svc with the given metrics switches, and
// returns the character counts it reported.
func usageOf(t *testing.T, svc *tts.Base, metrics, usage bool, tokens ...string) []int {
	t.Helper()
	w, r, stop := runRecorded(t, svc, metrics, usage)
	w.QueueFrame(frames.NewLLMFullResponseStartFrame())
	for _, tok := range tokens {
		w.QueueFrame(frames.NewLLMTextFrame(tok))
	}
	w.QueueFrame(frames.NewLLMFullResponseEndFrame())
	waitFor(t, "the stop frame", func() bool { _, ok := firstArrived[*frames.TTSStoppedFrame](r); return ok })
	time.Sleep(100 * time.Millisecond)
	stop()
	got, _ := metricsArrived[frames.TTSUsageMetricsData](r)
	counts := make([]int, 0, len(got))
	for _, u := range got {
		counts = append(counts, u.Value)
	}
	return counts
}

// TestTTSUsageFollowsTheUsageMetricsSwitch checks TTS usage is reported when
// usage metrics are on, whatever the metrics switch says, and not otherwise.
func TestTTSUsageFollowsTheUsageMetricsSwitch(t *testing.T) {
	for _, tc := range []struct {
		name           string
		metrics, usage bool
		want           bool
	}{
		{"usage on, metrics off", false, true, true},
		{"usage off, metrics on", true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				got := usageOf(t, newTestTTS("FakeTTS", &usageSynth{}), tc.metrics, tc.usage, "Hello there.")
				if (len(got) > 0) != tc.want {
					t.Errorf("usage reported = %v, want %v", got, tc.want)
				}
			})
		})
	}
}

// TestTTSUsageIsReportedPerSentence checks each sentence sent to the provider
// reports its own characters, rather than the reply reporting them once.
func TestTTSUsageIsReportedPerSentence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		got := usageOf(t, newTestTTS("FakeTTS", &usageSynth{}), false, true, "One. ", "Three.")
		if len(got) != 2 || got[0] != 4 || got[1] != 6 {
			t.Errorf("usage = %v, want [4 6]: one report per sentence sent", got)
		}
	})
}

// TestTTSUsageIsNotReportedForAProviderThatDoesNot checks the base reports no
// usage of its own: a provider that does not report what it sends, reports
// nothing.
func TestTTSUsageIsNotReportedForAProviderThatDoesNot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		if got := usageOf(t, newTestTTS("FakeTTS", &toneSynth{}), false, true, "Hello there."); len(got) != 0 {
			t.Errorf("usage = %v, want none", got)
		}
	})
}

// TestTTSUsageStreamingTokensIsReportedOncePerReply checks that, streaming
// tokens, the provider's per-call reports are skipped, and the reply's whole
// text is reported once it ends.
func TestTTSUsageStreamingTokensIsReportedOncePerReply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := newTestTTS("FakeTTS", &usageSynth{}, tts.WithTextAggregationMode(tts.TextAggregationModeToken))
		got := usageOf(t, svc, false, true, "Hello", " there", ".")
		if len(got) != 1 || got[0] != len("Hello there.") {
			t.Errorf("usage = %v, want [%d]: the whole reply, once", got, len("Hello there."))
		}
	})
}

// expressiveUsageSynth is usageSynth for a service that performs expression
// tags.
type expressiveUsageSynth struct{ usageSynth }

func (s *expressiveUsageSynth) ExpressionAdapter() expressive.ExpressionAdapter {
	return bracketAdapter{}
}

// TestTTSUsageStreamingTokensWithExpressionIsReportedOncePerReply checks a reply
// streamed token by token with expressive conversation on is reported as one
// without it is: its text is gathered as it is spoken, and reported once it
// ends.
func TestTTSUsageStreamingTokensWithExpressionIsReportedOncePerReply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := newTestTTS("FakeTTS", &expressiveUsageSynth{}, tts.WithTextAggregationMode(tts.TextAggregationModeToken))
		w, r, stop := runRecordedWith(t, svc, pipeline.Params{
			EnableMetrics:                new(false),
			EnableUsageMetrics:           new(true),
			EnableExpressiveConversation: true,
		})
		w.QueueFrame(frames.NewLLMFullResponseStartFrame())
		for _, tok := range []string{"Hello", " there", "."} {
			w.QueueFrame(frames.NewLLMTextFrame(tok))
		}
		w.QueueFrame(frames.NewLLMFullResponseEndFrame())
		waitFor(t, "the stop frame", func() bool { _, ok := firstArrived[*frames.TTSStoppedFrame](r); return ok })
		time.Sleep(100 * time.Millisecond)
		stop()
		got, _ := metricsArrived[frames.TTSUsageMetricsData](r)
		if len(got) != 1 || got[0].Value != len("Hello there.") {
			t.Errorf("usage = %v, want one report of %d characters", got, len("Hello there."))
		}
	})
}

const usageGreeting = "Thanks for calling. How can I help?"

// reportedCharacters sends steps (frames, and durations to wait) to a service
// streaming tokens and reporting usage as providers do, and returns the
// character counts it reported.
func reportedCharacters(t *testing.T, steps ...any) []int {
	t.Helper()
	svc := newTestTTS("FakeTTS", &usageSynth{}, tts.WithTextAggregationMode(tts.TextAggregationModeToken))
	w, r, stop := runRecorded(t, svc, false, true)
	for _, step := range steps {
		switch s := step.(type) {
		case time.Duration:
			time.Sleep(s)
		case frames.Frame:
			w.QueueFrame(s)
		}
	}
	time.Sleep(100 * time.Millisecond)
	stop()
	got, _ := metricsArrived[frames.TTSUsageMetricsData](r)
	counts := make([]int, 0, len(got))
	for _, u := range got {
		counts = append(counts, u.Value)
	}
	return counts
}

func TestTTSUsageOfInterruptedTextIsReportedOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		got := reportedCharacters(t,
			frames.NewTTSSpeakFrame(usageGreeting), 100*time.Millisecond,
			frames.NewInterruptionFrame(), 100*time.Millisecond,
			frames.NewLLMFullResponseStartFrame(), frames.NewLLMTextFrame("Sure, "), 100*time.Millisecond,
			frames.NewInterruptionFrame(), 100*time.Millisecond,
			frames.NewCancelFrame())
		if want := []int{len(usageGreeting), len("Sure, ")}; !slices.Equal(got, want) {
			t.Errorf("usage = %v, want %v", got, want)
		}
	})
}

func TestTTSUsageOfCanceledTextIsReported(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		got := reportedCharacters(t,
			frames.NewTTSSpeakFrame(usageGreeting), 100*time.Millisecond, frames.NewCancelFrame())
		if want := []int{len(usageGreeting)}; !slices.Equal(got, want) {
			t.Errorf("usage = %v, want %v", got, want)
		}
	})
}
