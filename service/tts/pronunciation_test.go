package tts_test

import (
	"context"
	"log/slog"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/service/tts"
	ttstext "github.com/gojargo/jargo/text"
	"github.com/gojargo/jargo/workers"
)

// pronouncingSynth records the text it is asked to speak; pronunciations are
// wrapped in <>.
type pronouncingSynth struct {
	spacedSynth
	supported atomic.Bool
}

func (s *pronouncingSynth) FormatPronunciation(_, ipa string) (string, bool) {
	return "<" + ipa + ">", true
}

func (s *pronouncingSynth) SupportsPronunciations() bool { return s.supported.Load() }

// speak runs each text through a service with an upper-casing transform ahead
// of the pronunciation one, and returns what the provider was given.
func speak(t *testing.T, supported bool, texts ...string) []string {
	t.Helper()
	return speakWith(t, supported, func(base *tts.Base) tts.TextTransformer {
		return base.PronunciationTransformIPA(map[string]string{"crete": "kriːt"})
	}, texts...)
}

// speakWith is speak with the pronunciation transform pronounce builds.
func speakWith(
	t *testing.T, supported bool, pronounce func(*tts.Base) tts.TextTransformer, texts ...string,
) []string {
	t.Helper()
	syn := &pronouncingSynth{}
	syn.supported.Store(supported)
	base := newTestTTS("PronounceTTS", syn)
	upper := tts.TextTransformer{
		Transform: func(_ context.Context, text string, _ frames.TextType) (string, error) {
			return strings.ToUpper(text), nil
		},
	}
	base.SetTextTransformers(upper, pronounce(base))

	task := pipeline.NewWorker(pipeline.New(base), pipeline.WorkerConfig{IdleTimeout: -1})
	done := make(chan error, 1)
	go func() { done <- task.Run(context.Background(), workers.Params{}) }()
	for _, text := range texts {
		task.QueueFrame(frames.NewTTSSpeakFrame(text))
		time.Sleep(200 * time.Millisecond)
	}
	task.StopWhenDone()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("task did not finish")
	}
	out := syn.texts()
	for i := range out {
		out[i] = strings.TrimSpace(out[i])
	}
	return out
}

func TestPronunciationsAreAppliedWhenTheProviderReadsThem(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		if got := speak(t, true, "Visit Crete"); len(got) != 1 || got[0] != "VISIT <kriːt>" {
			t.Fatalf("spoken = %q, want VISIT <kriːt>", got)
		}
	})
}

// Other transforms still run, and the warning is logged once.
func TestPronunciationsAreSkippedWhenTheProviderCannotReadThem(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logs syncBuffer
		prev := slog.Default()
		slog.SetDefault(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn})))
		t.Cleanup(func() { slog.SetDefault(prev) })

		got := speak(t, false, "Visit Crete", "Crete again")
		if len(got) != 2 || got[0] != "VISIT CRETE" || got[1] != "CRETE AGAIN" {
			t.Fatalf("spoken = %q, want the words as written", got)
		}
		if n := strings.Count(logs.String(), "pronunciation markup"); n != 1 {
			t.Fatalf("warned %d times, want once:\n%s", n, logs.String())
		}
	})
}

// A pronunciation transform built without the service is skipped the same way.
func TestAPronunciationTransformBuiltDirectlyIsSkippedWhenTheProviderCannotReadIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		direct := func(*tts.Base) tts.TextTransformer {
			format := func(_, ipa string) (string, bool) { return "<" + ipa + ">", true }
			return tts.PronunciationTransformer(
				ttstext.NewPronunciationTransform(map[string]string{"crete": "kriːt"}, format, ""))
		}
		if got := speakWith(t, true, direct, "Visit Crete"); len(got) != 1 || got[0] != "VISIT <kriːt>" {
			t.Fatalf("spoken = %q, want VISIT <kriːt>", got)
		}
		if got := speakWith(t, false, direct, "Visit Crete"); len(got) != 1 || got[0] != "VISIT CRETE" {
			t.Fatalf("spoken = %q, want the words as written", got)
		}
	})
}

// A pronunciation transform built from an application's own pattern is skipped
// the same way.
func TestAPronunciationTransformFromAPatternIsSkippedWhenTheProviderCannotReadIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		custom := func(*tts.Base) tts.TextTransformer {
			return tts.PronunciationTransformer(ttstext.NewPronunciationTransformFromPattern(
				regexp.MustCompile(`CRETE`), func([]string) string { return "<kriːt>" }))
		}
		if got := speakWith(t, true, custom, "Visit Crete"); len(got) != 1 || got[0] != "VISIT <kriːt>" {
			t.Fatalf("spoken = %q, want VISIT <kriːt>", got)
		}
		if got := speakWith(t, false, custom, "Visit Crete"); len(got) != 1 || got[0] != "VISIT CRETE" {
			t.Fatalf("spoken = %q, want the words as written", got)
		}
	})
}

// A transform registered with no text type applies to every unit, and one
// removed no longer runs. The transform removes itself once it has run, so the
// removal happens on the session's loop, as any change to a running service
// must.
func TestATextTransformerCanBeAddedForEveryTypeAndRemoved(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		syn := &pronouncingSynth{}
		base := newTestTTS("TransformTTS", syn)
		var remove func()
		remove = base.AddTextTransformer(tts.TextTransformer{
			Transform: func(_ context.Context, text string, _ frames.TextType) (string, error) {
				remove()
				return strings.ToUpper(text), nil
			},
		})
		task := pipeline.NewWorker(pipeline.New(base), pipeline.WorkerConfig{IdleTimeout: -1})
		done := make(chan error, 1)
		go func() { done <- task.Run(context.Background(), workers.Params{}) }()
		task.QueueFrame(frames.NewTTSSpeakFrame("Visit Crete"))
		time.Sleep(200 * time.Millisecond)
		task.QueueFrame(frames.NewTTSSpeakFrame("Crete again"))
		time.Sleep(200 * time.Millisecond)
		task.StopWhenDone()
		<-done
		got := syn.texts()
		for i := range got {
			got[i] = strings.TrimSpace(got[i])
		}
		if len(got) != 2 || got[0] != "VISIT CRETE" || got[1] != "Crete again" {
			t.Fatalf("spoken = %q, want the first upper-cased and the second as written", got)
		}
	})
}

// A service whose provider takes no pronunciations speaks every word as written.
func TestAServiceWithoutAFormatterPronouncesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		base := newTestTTS("PlainTTS", &spacedSynth{})
		tr := base.PronunciationTransformIPA(map[string]string{"Metformin": "mɛtˈfɔɹmɪn"})
		got, err := tr.Transform(context.Background(), "Metformin", frames.AnyTextType)
		if err != nil || got != "Metformin" {
			t.Fatalf("got %q, %v; want the word as written", got, err)
		}
	})
}
