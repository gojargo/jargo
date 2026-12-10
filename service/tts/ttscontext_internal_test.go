package tts

// What the base records for a context (whether it is interruptible, whether its
// text belongs in the conversation) lives until the context's stop frame is
// pushed or an interruption drops it, not until its audio ends.

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
)

// quietThenLateSynth delivers a chunk of audio at once and another after a pause
// longer than the stop frame timeout, so the context goes quiet and ends between
// the two.
type quietThenLateSynth struct {
	b     *Base
	pause time.Duration
}

func (s *quietThenLateSynth) SampleRate() int { return alignSampleRate }
func (s *quietThenLateSynth) AwaitsIO() bool  { return true }

func (s *quietThenLateSynth) RunTTS(ctx context.Context, _, contextID string, _ func(frames.Frame) error) error {
	s.b.CreateTask(context.WithoutCancel(ctx), "deliver", func(ctx context.Context) {
		s.b.AppendToAudioContext(contextID, quietAudio(contextID))
		if tasks.Sleep(ctx, s.pause) != nil {
			return
		}
		s.b.AppendToAudioContext(contextID, quietAudio(contextID))
	})
	return nil
}

// Audio arriving on a turn's context after the context went quiet and ended
// reopens it, and is spoken as the context asked: uninterruptible text stays
// uninterruptible.
func TestLateAudioOfAQuietContextKeepsItsInterruptibility(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		syn := &quietThenLateSynth{pause: 400 * time.Millisecond}
		// No stop frame, so nothing but an interruption forgets the context.
		b := newTestBase("LateAudioTTS", syn, WithPushStopFrames(false))
		syn.b = b
		b.stopFrameTimeout = 200 * time.Millisecond

		keep := frames.NewAggregatedTextFrame("Keep this.", frames.TextTypeSentence)
		keep.SetInterruptible(false)
		down := runBase(t, b,
			frames.NewLLMFullResponseStartFrame(),
			keep,
			sleepFor(600*time.Millisecond),
			frames.NewLLMFullResponseEndFrame(),
		)

		if got := interruptibility[*frames.TTSAudioRawFrame](down); !slices.Equal(got, []bool{false, false}) {
			t.Fatalf("audio interruptible %v, want [false false]: %s", got, frameNames(down))
		}
	})
}

// sideContextSynth speaks on a context of its own as well as the one it was
// asked for, opening it with a started frame that keeps its text out of the
// conversation.
type sideContextSynth struct{ b *Base }

func (s *sideContextSynth) SampleRate() int { return alignSampleRate }

func (s *sideContextSynth) RunTTS(_ context.Context, _, _ string, _ func(frames.Frame) error) error {
	s.b.CreateAudioContext("side")
	started := frames.NewTTSStartedFrame()
	started.AppendToContext = false
	s.b.AppendToAudioContext("side", started)
	s.b.AppendToAudioContext("side", quietAudio("side"))
	s.b.RemoveAudioContext("side")
	return nil
}

// A started frame on a context the base recorded nothing for keeps what its
// provider said about the conversation.
func TestAStartedFrameOnAnUnrecordedContextKeepsItsAppendToContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		syn := &sideContextSynth{}
		b := newTestBase("SideContextTTS", syn)
		syn.b = b

		down := runBase(t, b,
			frames.NewLLMFullResponseStartFrame(),
			frames.NewTextFrame("Hello there."),
			frames.NewLLMFullResponseEndFrame(),
		)

		found := false
		for _, f := range down {
			started, ok := f.(*frames.TTSStartedFrame)
			if !ok || started.ContextID != "side" {
				continue
			}
			found = true
			if started.AppendToContext {
				t.Errorf("the provider's started frame appends to the context, want it kept out")
			}
		}
		if !found {
			t.Fatalf("no started frame on the provider's context: %s", frameNames(down))
		}
	})
}

// flushRecordingSynth records which turn the base reports while the turn's
// audio is flushed, and once the turn has completed.
type flushRecordingSynth struct {
	b *Base

	mu          sync.Mutex
	flushed     []string
	atFlush     []string
	atBefore    []string
	atCompleted []string
}

func (s *flushRecordingSynth) SampleRate() int { return alignSampleRate }
func (s *flushRecordingSynth) AwaitsIO() bool  { return true }

func (s *flushRecordingSynth) RunTTS(_ context.Context, _, _ string, _ func(frames.Frame) error) error {
	return nil
}

func (s *flushRecordingSynth) FlushAudio(_ context.Context, contextID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.flushed = append(s.flushed, contextID)
	s.atFlush = append(s.atFlush, s.b.TurnContextID())
}

func (s *flushRecordingSynth) OnTurnContextCompleted(_ context.Context, contextID string, complete func()) {
	if contextID == "" {
		// The end of the pipeline ends a turn that is already over.
		complete()
		return
	}
	s.mu.Lock()
	s.atBefore = append(s.atBefore, s.b.TurnContextID())
	s.mu.Unlock()
	complete()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.atCompleted = append(s.atCompleted, s.b.TurnContextID())
}

// The turn is still the base's while its audio is flushed, so audio the flush
// brings in reopens the turn's context. A provider handling the turn's end sees
// it open before the base's handling, and over after it.
func TestTheTurnIsOpenWhileItsAudioIsFlushed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		syn := &flushRecordingSynth{}
		b := newTestBase("FlushRecordingTTS", syn)
		syn.b = b

		runBase(t, b,
			frames.NewLLMFullResponseStartFrame(),
			frames.NewTextFrame("Hello there."),
			frames.NewLLMFullResponseEndFrame(),
		)

		syn.mu.Lock()
		defer syn.mu.Unlock()
		if len(syn.flushed) != 1 {
			t.Fatalf("flushed %v, want one turn", syn.flushed)
		}
		if !slices.Equal(syn.atFlush, syn.flushed) {
			t.Errorf("turn while flushing %q, want %q", syn.atFlush, syn.flushed)
		}
		if !slices.Equal(syn.atBefore, syn.flushed) {
			t.Errorf("turn before the base's handling %q, want %q", syn.atBefore, syn.flushed)
		}
		if !slices.Equal(syn.atCompleted, []string{""}) {
			t.Errorf("turn once completed %q, want it over", syn.atCompleted)
		}
	})
}

// pushRecordingSynth records the frames the service tells it it pushed.
type pushRecordingSynth struct {
	mu     sync.Mutex
	pushed []frames.Frame
}

func (s *pushRecordingSynth) SampleRate() int { return alignSampleRate }

func (s *pushRecordingSynth) RunTTS(_ context.Context, _, contextID string, yield func(frames.Frame) error) error {
	audio := quietAudio(contextID)
	return yield(audio)
}

func (s *pushRecordingSynth) OnPushFrame(_ context.Context, f frames.Frame, _ processor.Direction) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pushed = append(s.pushed, f)
}

// A provider is told of every frame the service pushes, in the order it pushes
// them, its own speech and the interruption that cuts it off included.
func TestAProviderIsToldOfEveryFramePushed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		syn := &pushRecordingSynth{}
		down := runBase(t, newTestBase("PushRecordingTTS", syn),
			frames.NewTTSSpeakFrame("Hello there."),
			sleepFor(100*time.Millisecond),
			frames.NewInterruptionFrame(),
		)

		syn.mu.Lock()
		defer syn.mu.Unlock()
		// Each frame the provider is told of is one that went out.
		for _, f := range syn.pushed {
			if _, isAudio := f.(*frames.TTSAudioRawFrame); isAudio {
				continue // resampled or split on its way out
			}
			if !slices.Contains(down, f) {
				t.Errorf("told of %s, which never went out: %s", f.Name(), frameNames(down))
			}
		}
		var order []string
		for _, f := range syn.pushed {
			switch f.(type) {
			case *frames.TTSStartedFrame, *frames.TTSStoppedFrame, *frames.InterruptionFrame:
				order = append(order, fmt.Sprintf("%T", f))
			}
		}
		want := []string{"*frames.TTSStartedFrame", "*frames.TTSStoppedFrame", "*frames.InterruptionFrame"}
		if !slices.Equal(order, want) {
			t.Errorf("told of %v, want %v: %s", order, want, frameNames(syn.pushed))
		}
	})
}

// interruptionCountingSynth counts the interruptions it is told of.
type interruptionCountingSynth struct {
	pushRecordingSynth
	interruptions atomic.Int32
}

func (s *interruptionCountingSynth) OnInterruption(context.Context) { s.interruptions.Add(1) }

// The provider is told of every interruption once, whether or not a context
// was open.
func TestAProviderIsToldOfEveryInterruption(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		syn := &interruptionCountingSynth{}
		runBase(t, newTestBase("InterruptionTTS", syn),
			frames.NewInterruptionFrame(),
			sleepFor(50*time.Millisecond),
			frames.NewTTSSpeakFrame("Hello there."),
			sleepFor(100*time.Millisecond),
			frames.NewInterruptionFrame(),
			sleepFor(50*time.Millisecond),
		)
		if n := syn.interruptions.Load(); n != 2 {
			t.Errorf("told of %d interruptions, want 2", n)
		}
	})
}
