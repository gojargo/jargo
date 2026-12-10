package tts

// From the frame-ordering suite: providers whose contexts end on their own
// terms, or never, and frames held while audio is in flight. A context a
// provider never ends goes quiet and ends with the stop-frame timeout; one it
// ends when flushed ends at the end of its turn. Neither may hold the frames
// behind it for longer than its audio is in flight, and neither may cost speech
// its place or its interruptibility.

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
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/text/align"
	"github.com/gojargo/jargo/workers"
)

// runBaseBothWays is runBase, also returning what reached the start of the
// pipeline.
func runBaseBothWays(t *testing.T, base *Base, send ...frames.Frame) (down, up []frames.Frame) {
	t.Helper()
	task := pipeline.NewWorker(pipeline.New(base), pipeline.WorkerConfig{
		ReachedDownstreamFilter: pipeline.AnyFrame,
		ReachedUpstreamFilter:   pipeline.AnyFrame,
	})
	var mu sync.Mutex
	event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
		mu.Lock()
		down = append(down, f)
		mu.Unlock()
	})
	event.On(&task.Registry, pipeline.EventFrameReachedUpstream, func(_ context.Context, f frames.Frame) {
		mu.Lock()
		up = append(up, f)
		mu.Unlock()
	})
	runDone := make(chan error, 1)
	go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()
	for _, f := range send {
		if sleep, ok := f.(*sleepFrame); ok {
			time.Sleep(sleep.d)
			continue
		}
		task.QueueFrame(f)
	}
	task.StopWhenDone()
	select {
	case <-runDone:
	case <-time.After(5 * time.Second):
		t.Fatal("task did not finish")
	}
	mu.Lock()
	defer mu.Unlock()
	return slices.Clone(down), slices.Clone(up)
}

func quietAudio(contextID string) *frames.TTSAudioRawFrame {
	f := frames.NewTTSAudioRawFrame(make([]byte, 640), alignSampleRate, 1)
	f.ContextID = contextID
	return f
}

// activeContextSynth labels its audio with the context playing rather than the
// one it was asked for, and never ends a context, so each ends with the
// stop-frame timeout a while after its audio arrives.
type activeContextSynth struct{ b *Base }

func (s *activeContextSynth) SampleRate() int { return alignSampleRate }
func (s *activeContextSynth) AwaitsIO() bool  { return true }

func (s *activeContextSynth) RunTTS(ctx context.Context, _, _ string, _ func(frames.Frame) error) error {
	id := s.b.ActiveAudioContextID()
	s.b.CreateTask(context.WithoutCancel(ctx), "deliver", func(context.Context) {
		s.b.AppendToAudioContext(id, quietAudio(id))
	})
	return nil
}

func newActiveContextBase() *Base {
	syn := &activeContextSynth{}
	b := newTestBase("ActiveContextTTS", syn)
	syn.b = b
	b.stopFrameTimeout = 200 * time.Millisecond
	b.SetPauseFrameProcessing(PauseOptions{Enabled: true})
	return b
}

// The bot stopping before uninterruptible speech has ended does not let a reply
// start on its context: the reply waits for it to end, and stays interruptible.
func TestReplyAfterUninterruptibleSpeechWaitsForItsContextToEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		down, _ := runBaseBothWays(t, newActiveContextBase(),
			uninterruptibleSpeak("Keep this.", false),
			sleepFor(50*time.Millisecond),
			frames.NewBotStartedSpeakingFrame(),
			frames.NewBotStoppedSpeakingFrame(),
			frames.NewLLMFullResponseStartFrame(),
			frames.NewTextFrame("Hello there."),
			frames.NewLLMFullResponseEndFrame(),
			sleepFor(400*time.Millisecond),
			frames.NewBotStoppedSpeakingFrame(),
		)

		if got := interruptibility[*frames.TTSAudioRawFrame](down); !slices.Equal(got, []bool{false, true}) {
			t.Fatalf("audio interruptible %v, want [false true]: %s", got, frameNames(down))
		}
	})
}

// An interruption does not let a reply start while uninterruptible speech is
// still open.
func TestInterruptionKeepsThePauseWhileUninterruptibleSpeechIsOpen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		down, _ := runBaseBothWays(t, newActiveContextBase(),
			uninterruptibleSpeak("Keep this.", false),
			sleepFor(50*time.Millisecond),
			frames.NewBotStartedSpeakingFrame(),
			frames.NewInterruptionFrame(),
			frames.NewLLMFullResponseStartFrame(),
			frames.NewTextFrame("Hello there."),
			frames.NewLLMFullResponseEndFrame(),
			sleepFor(400*time.Millisecond),
			frames.NewBotStoppedSpeakingFrame(),
		)

		if got := interruptibility[*frames.TTSAudioRawFrame](down); !slices.Equal(got, []bool{false, true}) {
			t.Fatalf("audio interruptible %v, want [false true]: %s", got, frameNames(down))
		}
	})
}

// Back-to-back utterances each get their own audio, though the bot stops
// between them: the second waits for the first's context to end.
func TestNextRequestWaitsForOpenContextsToEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		down, up := runBaseBothWays(t, newActiveContextBase(),
			unrecordedSpeak("One."),
			sleepFor(50*time.Millisecond),
			frames.NewBotStartedSpeakingFrame(),
			frames.NewBotStoppedSpeakingFrame(),
			unrecordedSpeak("Two."),
			sleepFor(600*time.Millisecond),
		)

		contexts := map[string]bool{}
		for _, a := range audioOf(down) {
			contexts[a.ContextID] = true
		}
		if len(contexts) != 2 {
			t.Fatalf("audio on %d contexts, want 2: %s", len(contexts), frameNames(down))
		}
		for _, f := range append(down, up...) {
			if _, ok := f.(*frames.ErrorFrame); ok {
				t.Fatalf("an error was pushed: %v", f)
			}
		}
	})
}

// untimedWordsSynth reports word timings but sends none, and never ends its
// contexts, so they go quiet.
type untimedWordsSynth struct{ b *Base }

func (s *untimedWordsSynth) SampleRate() int { return alignSampleRate }
func (s *untimedWordsSynth) AwaitsIO() bool  { return true }

func (s *untimedWordsSynth) RunTTS(context.Context, string, string, func(frames.Frame) error) error {
	return nil
}

func (s *untimedWordsSynth) RunTTSTimed(
	_ context.Context, _, contextID string,
	_ func(frames.Frame) error,
	_ func([]align.WordTiming, WordTimingOptions) error,
) error {
	s.b.AppendToAudioContext(contextID, quietAudio(contextID))
	return nil
}

// The text a provider never timed is pushed before its quiet context's stop
// frame, and the assistant turn is closed between them.
func TestUntimedWordsComeBeforeTheStopFrameOfAQuietContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		syn := &untimedWordsSynth{}
		b := newTestBase("UntimedTTS", syn)
		syn.b = b
		b.stopFrameTimeout = 100 * time.Millisecond

		down, _ := runBaseBothWays(t, b, frames.NewTTSSpeakFrame("Hello there."), sleepFor(400*time.Millisecond))

		var order []string
		for _, f := range down {
			switch f.(type) {
			case *frames.TTSTextFrame:
				order = append(order, "text")
			case *frames.LLMAssistantPushAggregationFrame:
				order = append(order, "push")
			case *frames.TTSStoppedFrame:
				order = append(order, "stopped")
			}
		}
		if want := []string{"text", "push", "stopped"}; !slices.Equal(order, want) {
			t.Fatalf("frames = %v, want %v: %s", order, want, frameNames(down))
		}
	})
}

// flushedContextSynth appends its audio to the context it was asked for, and
// ends a context only when it is flushed.
type flushedContextSynth struct{ b *Base }

func (s *flushedContextSynth) SampleRate() int { return alignSampleRate }
func (s *flushedContextSynth) AwaitsIO() bool  { return true }

func (s *flushedContextSynth) RunTTS(_ context.Context, _, contextID string, _ func(frames.Frame) error) error {
	s.b.AppendToAudioContext(contextID, quietAudio(contextID))
	return nil
}

func (s *flushedContextSynth) FlushAudio(_ context.Context, contextID string) {
	s.b.AppendToAudioContext(contextID, frames.NewTTSStoppedFrame())
	s.b.RemoveAudioContext(contextID)
}

// A TTSSpeakFrame in the middle of a reply does not hold the reply: the reply
// goes on, and each context ends with its own stop frame.
func TestSpeakFrameInTheMiddleOfAReplyDoesNotHoldTheReply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		syn := &flushedContextSynth{}
		b := newTestBase("FlushedTTS", syn)
		syn.b = b
		b.stopFrameTimeout = time.Second
		b.SetPauseFrameProcessing(PauseOptions{Enabled: true})

		down, _ := runBaseBothWays(t, b,
			frames.NewLLMFullResponseStartFrame(),
			frames.NewAggregatedTextFrame("Sure, checking.", frames.TextTypeSentence),
			unrecordedSpeak("Let me check."),
			frames.NewAggregatedTextFrame("One moment.", frames.TextTypeSentence),
			frames.NewLLMFullResponseEndFrame(),
			sleepFor(200*time.Millisecond),
		)

		audio := audioOf(down)
		if len(audio) != 3 {
			t.Fatalf("%d audio frames, want 3: %s", len(audio), frameNames(down))
		}
		reply := audio[0].ContextID
		got := []bool{audio[0].ContextID == reply, audio[1].ContextID == reply, audio[2].ContextID == reply}
		if !slices.Equal(got, []bool{true, true, false}) {
			t.Errorf("audio on the reply's context %v, want the reply's two sentences then the utterance", got)
		}
		stopped := map[string]bool{}
		ends := 0
		for _, f := range down {
			switch fr := f.(type) {
			case *frames.TTSStoppedFrame:
				stopped[fr.ContextID] = true
			case *frames.LLMFullResponseEndFrame:
				ends++
			}
		}
		if len(stopped) != 2 {
			t.Errorf("stop frames on %d contexts, want 2", len(stopped))
		}
		if ends != 1 {
			t.Errorf("the reply ended %d times, want once", ends)
		}
	})
}

// labelsOf is the labels of the markers that reached the output.
func labelsOf(down []frames.Frame) []string {
	var out []string
	for _, f := range down {
		if m, ok := f.(*markerFrame); ok {
			out = append(out, m.label)
		}
	}
	return out
}

// An interruption before any audio arrived releases the frames held for it,
// even with an uninterruptible frame queued behind the reply, which keeps the
// frame handling going through the interruption.
func TestInterruptionBeforeAudioReleasesFramesHeldBehindAnUninterruptibleFrame(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBase("SilentTTS", silentSynth{})
		// Long enough that only the interruption can release the frames.
		b.stopFrameTimeout = time.Minute
		b.SetPauseFrameProcessing(PauseOptions{Enabled: true})

		down := runBase(t, b,
			frames.NewLLMFullResponseStartFrame(),
			frames.NewTextFrame("Hello."),
			frames.NewLLMFullResponseEndFrame(),
			newMarkerFrame("uninterruptible", false),
			sleepFor(100*time.Millisecond),
			frames.NewInterruptionFrame(),
			sleepFor(100*time.Millisecond),
			newMarkerFrame("after_interrupt", true),
		)

		if !slices.Contains(labelsOf(down), "after_interrupt") {
			t.Fatalf("the frame after the interruption never arrived: %s", frameNames(down))
		}
	})
}

// A transform that strips a reply to nothing opens no context, so nothing holds
// the frames that follow it.
func TestTextStrippedByATransformDoesNotHoldTheFramesBehindIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBase("SilentTTS", silentSynth{})
		b.stopFrameTimeout = time.Minute
		b.SetPauseFrameProcessing(PauseOptions{Enabled: true})
		b.SetTextTransformers(TextTransformer{
			TextType:  frames.AnyTextType,
			Transform: func(context.Context, string, frames.TextType) (string, error) { return "", nil },
		})

		down := runBase(t, b,
			frames.NewLLMFullResponseStartFrame(),
			frames.NewTextFrame("Leaked reasoning tokens."),
			frames.NewLLMFullResponseEndFrame(),
			sleepFor(100*time.Millisecond),
			newMarkerFrame("after_stripped_response", true),
		)

		if !slices.Contains(labelsOf(down), "after_stripped_response") {
			t.Fatalf("the frame after the stripped reply never arrived: %s", frameNames(down))
		}
	})
}

// deliveringSynth answers on a task of the session a moment after each
// request, and ends the context.
type deliveringSynth struct{ b *Base }

func (s *deliveringSynth) SampleRate() int                      { return alignSampleRate }
func (s *deliveringSynth) AwaitsIO() bool                       { return true }
func (s *deliveringSynth) SetAudioContextHost(AudioContextHost) {}

func (s *deliveringSynth) RunTTS(ctx context.Context, _, contextID string, _ func(frames.Frame) error) error {
	s.b.CreateTask(context.WithoutCancel(ctx), "deliver", func(ctx context.Context) {
		if tasks.Sleep(ctx, 10*time.Millisecond) != nil {
			return
		}
		s.b.AppendToAudioContext(contextID, quietAudio(contextID))
		s.b.AppendToAudioContext(contextID, frames.NewTTSStoppedFrame())
		s.b.RemoveAudioContext(contextID)
	})
	return nil
}

// A long reply whose audio is still playing reports no error while the frames
// behind it wait, and lets them go once the bot stops speaking.
func TestALongStreamingTurnReportsNoError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		syn := &deliveringSynth{}
		b := newTestBase("StreamingTTS", syn)
		syn.b = b
		b.SetPauseFrameProcessing(PauseOptions{Enabled: true})

		down, up := runBaseBothWays(t, b,
			frames.NewLLMFullResponseStartFrame(),
			frames.NewTextFrame("Hello, this is a long multi-sentence response."),
			sleepFor(50*time.Millisecond),
			frames.NewBotStartedSpeakingFrame(),
			sleepFor(50*time.Millisecond),
			frames.NewLLMFullResponseEndFrame(),
			sleepFor(300*time.Millisecond),
			frames.NewBotStoppedSpeakingFrame(),
			newMarkerFrame("after_stop", true),
		)

		for _, f := range up {
			if _, ok := f.(*frames.ErrorFrame); ok {
				t.Fatalf("an error was pushed while the audio was playing: %v", f)
			}
		}
		if !slices.Contains(labelsOf(down), "after_stop") {
			t.Fatalf("the frame after the bot stopped never arrived: %s", frameNames(down))
		}
	})
}
