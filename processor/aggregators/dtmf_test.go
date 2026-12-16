package aggregators_test

import (
	"context"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor/aggregators"
	"github.com/gojargo/jargo/workers"
)

func TestAggregatorFlushesOnTerminator(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		got := make(chan string, 1)
		agg := aggregators.NewDTMFAggregator(aggregators.DTMFAggregatorConfig{Prefix: new("digits: ")})
		task := pipeline.NewWorker(pipeline.New(agg), pipeline.WorkerConfig{
			Params:                  pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
			ReachedDownstreamFilter: pipeline.AnyFrame,
		})
		event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
			if tf, ok := f.(*frames.TranscriptionFrame); ok {
				select {
				case got <- tf.Text:
				default:
				}
			}
		})
		runDone := make(chan error, 1)
		go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()

		for _, b := range []frames.KeypadEntry{frames.KeypadFour, frames.KeypadTwo, frames.KeypadPound} {
			task.QueueFrame(frames.NewInputDTMFFrame(b))
		}

		select {
		case text := <-got:
			if text != "digits: 42#" {
				t.Fatalf("aggregated text = %q, want %q", text, "digits: 42#")
			}
		case <-time.After(3 * time.Second):
			t.Fatal("aggregator never flushed")
		}
		task.StopWhenDone()
		<-runDone
	})
}

// dtmfRun is what reached the end of a pipeline running one aggregator.
type dtmfRun struct {
	mu        sync.Mutex
	names     []string
	texts     []string
	finalized []bool
}

// runKeys runs an aggregator built from cfg, feeding it each step: a key, or a
// pause. With end set, the pipeline is ended with an EndFrame once the steps are
// fed; otherwise it is stopped as the test ends.
func runKeys(t *testing.T, cfg aggregators.DTMFAggregatorConfig, end bool, steps ...any) *dtmfRun {
	t.Helper()
	r := &dtmfRun{}
	task := pipeline.NewWorker(pipeline.New(aggregators.NewDTMFAggregator(cfg)), pipeline.WorkerConfig{
		Params:                  pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
		ReachedDownstreamFilter: pipeline.AnyFrame,
	})
	event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
		r.mu.Lock()
		defer r.mu.Unlock()
		switch fr := f.(type) {
		case *frames.InputDTMFFrame:
			r.names = append(r.names, "key")
		case *frames.InterruptionFrame:
			r.names = append(r.names, "interruption")
		case *frames.TranscriptionFrame:
			r.names = append(r.names, "text")
			r.texts = append(r.texts, fr.Text)
			r.finalized = append(r.finalized, fr.Finalized)
		}
	})
	runDone := make(chan error, 1)
	go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()
	for _, s := range steps {
		switch v := s.(type) {
		case frames.KeypadEntry:
			task.QueueFrame(frames.NewInputDTMFFrame(v))
		case time.Duration:
			time.Sleep(v)
		}
	}
	time.Sleep(50 * time.Millisecond)
	if end {
		task.StopWhenDone()
	} else {
		task.Cancel(context.Background(), "test over")
	}
	<-runDone
	return r
}

func (r *dtmfRun) gotTexts() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.texts...)
}

// TestAggregatorDefaults checks the zero config is the defaults: an entry with
// no terminator is flushed after two idle seconds, and the transcription says it
// came from the keypad.
func TestAggregatorDefaults(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := runKeys(t, aggregators.DTMFAggregatorConfig{}, false, frames.KeypadOne, 2300*time.Millisecond)
		if got := r.gotTexts(); len(got) != 1 || got[0] != "DTMF: 1" {
			t.Errorf("transcriptions = %q, want the entry flushed by the default timeout", got)
		}
	})
}

// TestAggregatorKeepsTheTerminator checks the terminator is part of the entry,
// as the caller pressed it, so a lone terminator is an entry too.
func TestAggregatorKeepsTheTerminator(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := runKeys(t, aggregators.DTMFAggregatorConfig{Terminator: frames.KeypadStar}, true,
			frames.KeypadOne, frames.KeypadTwo, frames.KeypadStar, 50*time.Millisecond, frames.KeypadStar)
		if got := r.gotTexts(); len(got) != 2 || got[0] != "DTMF: 12*" || got[1] != "DTMF: *" {
			t.Errorf("transcriptions = %q, want the terminator kept in each entry", got)
		}
	})
}

// TestAggregatorInterruptsOnTheFirstKey checks the first key of an entry
// interrupts the bot, and the keys after it do not.
func TestAggregatorInterruptsOnTheFirstKey(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := runKeys(t, aggregators.DTMFAggregatorConfig{}, true,
			frames.KeypadOne, frames.KeypadTwo, frames.KeypadPound)
		r.mu.Lock()
		defer r.mu.Unlock()
		want := []string{"key", "interruption", "key", "key", "text"}
		if !slices.Equal(r.names, want) {
			t.Errorf("frames = %v, want %v", r.names, want)
		}
	})
}

// TestAggregatorFlushesAtTheEnd checks an entry still waiting on its terminator
// or its timeout goes out when the session ends, rather than being lost.
func TestAggregatorFlushesAtTheEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := runKeys(t, aggregators.DTMFAggregatorConfig{Timeout: time.Second}, true, frames.KeypadOne, frames.KeypadTwo)
		if got := r.gotTexts(); len(got) != 1 || got[0] != "DTMF: 12" {
			t.Errorf("transcriptions = %q, want the pending entry flushed at the end", got)
		}
	})
}

// TestAggregatorFlushesEachEntryOnItsTimeout checks an entry with no
// terminator goes out when the keys stop coming, each as a finalized
// transcription, and that the next entry interrupts the bot again.
func TestAggregatorFlushesEachEntryOnItsTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := runKeys(t, aggregators.DTMFAggregatorConfig{Timeout: 100 * time.Millisecond}, true,
			frames.KeypadOne, frames.KeypadTwo, 250*time.Millisecond, frames.KeypadThree, 250*time.Millisecond)
		r.mu.Lock()
		defer r.mu.Unlock()
		want := []string{"key", "interruption", "key", "text", "key", "interruption", "text"}
		if !slices.Equal(r.names, want) {
			t.Errorf("frames = %v, want %v", r.names, want)
		}
		if !slices.Equal(r.texts, []string{"DTMF: 12", "DTMF: 3"}) {
			t.Errorf("transcriptions = %q, want [DTMF: 12 DTMF: 3]", r.texts)
		}
		if slices.Contains(r.finalized, false) {
			t.Errorf("finalized = %v, want every transcription finalized", r.finalized)
		}
	})
}

// TestAggregatorTakesOneEntryAfterAnother checks an entry ended by the
// terminator is followed by one ended by the timeout.
func TestAggregatorTakesOneEntryAfterAnother(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := runKeys(t, aggregators.DTMFAggregatorConfig{Timeout: 200 * time.Millisecond}, true,
			frames.KeypadOne, frames.KeypadTwo, frames.KeypadPound, 100*time.Millisecond,
			frames.KeypadFour, frames.KeypadFive, 400*time.Millisecond)
		r.mu.Lock()
		defer r.mu.Unlock()
		want := []string{"key", "interruption", "key", "key", "text", "key", "interruption", "key", "text"}
		if !slices.Equal(r.names, want) {
			t.Errorf("frames = %v, want %v", r.names, want)
		}
		if !slices.Equal(r.texts, []string{"DTMF: 12#", "DTMF: 45"}) {
			t.Errorf("transcriptions = %q, want [DTMF: 12# DTMF: 45]", r.texts)
		}
	})
}

// TestAggregatorTakesEveryKey checks every key of the keypad is collected.
func TestAggregatorTakesEveryKey(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		keys := []any{
			frames.KeypadZero, frames.KeypadOne, frames.KeypadTwo, frames.KeypadThree,
			frames.KeypadFour, frames.KeypadFive, frames.KeypadSix, frames.KeypadSeven,
			frames.KeypadEight, frames.KeypadNine, frames.KeypadStar, frames.KeypadPound,
		}
		r := runKeys(t, aggregators.DTMFAggregatorConfig{}, true, keys...)
		r.mu.Lock()
		defer r.mu.Unlock()
		if !slices.Equal(r.texts, []string{"DTMF: 0123456789*#"}) {
			t.Errorf("transcriptions = %q, want [DTMF: 0123456789*#]", r.texts)
		}
		if n := len(r.names); n != len(keys)+2 {
			t.Errorf("%d frames came out, want every key, one interruption and the transcription", n)
		}
	})
}
