package tts

// Text reaches the conversation only once audio shows it was spoken. A context
// that produces no audio adds none of its text, and frames queued behind text
// still waiting for its audio keep their place.

import (
	"context"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/frames"
	ttstext "github.com/gojargo/jargo/text"
)

// noAudioStopTimeout is how long a context in these tests waits for more audio
// before it is taken as finished.
const noAudioStopTimeout = 100 * time.Millisecond

// utteranceSynth answers inline, the way an HTTP provider does, with audio only
// for the chosen utterances. Every other request is accepted and answered with
// nothing, like a provider given a voice it doesn't know.
type utteranceSynth struct {
	mu      sync.Mutex
	n       int
	speakOn map[int]bool
}

func (s *utteranceSynth) SampleRate() int { return alignSampleRate }

func (s *utteranceSynth) RunTTS(_ context.Context, _, contextID string, yield func(frames.Frame) error) error {
	s.mu.Lock()
	s.n++
	speak := s.speakOn[s.n]
	s.mu.Unlock()
	if !speak {
		return nil
	}
	f := frames.NewTTSAudioRawFrame(make([]byte, 640), alignSampleRate, 1)
	f.ContextID = contextID
	return yield(f)
}

// lateAudioSynth stands in for a WebSocket provider without word timestamps,
// whose audio arrives later on a receive loop of its own. The spoken text is
// queued as soon as RunTTS returns, ahead of its audio.
type lateAudioSynth struct {
	speaks bool
	host   AudioContextHost
	wg     sync.WaitGroup
}

func (s *lateAudioSynth) SampleRate() int { return alignSampleRate }

func (s *lateAudioSynth) SetAudioContextHost(h AudioContextHost) { s.host = h }

func (s *lateAudioSynth) RunTTS(_ context.Context, _, contextID string, _ func(frames.Frame) error) error {
	if !s.speaks {
		return nil
	}
	s.wg.Go(func() {
		time.Sleep(noAudioStopTimeout / 2)
		f := frames.NewTTSAudioRawFrame(make([]byte, 640), alignSampleRate, 1)
		f.ContextID = contextID
		s.host.AppendToAudioContext(contextID, f)
	})
	return nil
}

func newNoAudioBase(syn Synthesizer) *Base {
	b := New("NoAudioTTS", syn)
	b.stopFrameTimeout = noAudioStopTimeout
	return b
}

// speakEach speaks each text in its own context, waiting for each to complete.
func speakEach(texts ...string) []frames.Frame {
	var out []frames.Frame
	for _, text := range texts {
		out = append(out, frames.NewTTSSpeakFrame(text), sleepFor(3*noAudioStopTimeout))
	}
	return out
}

// contextText is the spoken text that reaches the conversation.
func contextText(down []frames.Frame) []string {
	var out []string
	for _, f := range down {
		if tf, ok := f.(*frames.TTSTextFrame); ok && tf.AppendToContext {
			out = append(out, tf.Text)
		}
	}
	return out
}

func hasTTSText(down []frames.Frame) bool {
	return slices.ContainsFunc(down, func(f frames.Frame) bool {
		_, ok := f.(*frames.TTSTextFrame)
		return ok
	})
}

func TestASilentContextAddsNoTextToTheContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		down := runBase(t, newNoAudioBase(&utteranceSynth{}), speakEach("Hello there.")...)

		if hasTTSText(down) {
			t.Errorf("text reached the context: %q", contextText(down))
		}
	})
}

func TestASpokenContextAddsItsTextToTheContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		syn := &utteranceSynth{speakOn: map[int]bool{1: true}}
		down := runBase(t, newNoAudioBase(syn), speakEach("Hello there.")...)

		if got := strings.TrimSpace(strings.Join(contextText(down), "")); got != "Hello there." {
			t.Errorf("context text = %q, want %q", got, "Hello there.")
		}
	})
}

func TestTextQueuedBeforeItsAudioIsPushedAheadOfIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		syn := &lateAudioSynth{speaks: true}
		down := runBase(t, newNoAudioBase(syn), speakEach("Hello there.")...)
		syn.wg.Wait()

		if got := contextText(down); !slices.Equal(got, []string{"Hello there."}) {
			t.Fatalf("context text = %q, want the sentence", got)
		}
		text := slices.IndexFunc(down, func(f frames.Frame) bool { _, ok := f.(*frames.TTSTextFrame); return ok })
		audio := slices.IndexFunc(down, func(f frames.Frame) bool { _, ok := f.(*frames.TTSAudioRawFrame); return ok })
		if audio < 0 || text > audio {
			t.Errorf("text at %d, audio at %d: want the text ahead of its audio", text, audio)
		}
	})
}

// The first silent context writes the service off, so the second, which would
// have produced audio, is never synthesized.
func TestAnUnusableServiceAddsNoTextToTheContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newNoAudioBase(&utteranceSynth{speakOn: map[int]bool{2: true}})
		b.SetZeroAudioContextLimit(1)

		down := runBase(t, b, speakEach("one", "two")...)

		if b.Usable() {
			t.Error("the service is still usable after a silent context")
		}
		if hasTTSText(down) {
			t.Errorf("text reached the context: %q", contextText(down))
		}
	})
}

// skippedCodeType is the kind of unit the service below leaves out of speech.
const skippedCodeType = frames.TextType("code")

// codeReply is a streamed reply with a block the service leaves out between two
// sentences.
func codeReply() []frames.Frame {
	return []frames.Frame{
		frames.NewLLMFullResponseStartFrame(),
		frames.NewLLMTextFrame("Here is the code."),
		frames.NewAggregatedTextFrame("some code", skippedCodeType),
		frames.NewLLMTextFrame(" Done."),
		frames.NewLLMFullResponseEndFrame(),
		sleepFor(4 * noAudioStopTimeout),
	}
}

// newCodeReplyBase streams tokens to syn and leaves code out of speech.
func newCodeReplyBase(syn Synthesizer) *Base {
	b := newNoAudioBase(syn)
	b.SetTextAggregator(ttstext.NewTokenAggregator())
	b.SetSkipTextTypes(skippedCodeType)
	return b
}

// contextEntries is the text reaching the conversation, spoken and skipped, in
// order.
func contextEntries(down []frames.Frame) []string {
	var out []string
	for _, f := range down {
		switch fr := f.(type) {
		case *frames.TTSTextFrame:
			if fr.AppendToContext {
				out = append(out, fr.Text)
			}
		case *frames.AggregatedTextFrame:
			if fr.AppendToContext && !fr.WillBeSpoken {
				out = append(out, fr.Text)
			}
		}
	}
	return out
}

func TestSkippedTextKeepsItsPlaceBehindTextAwaitingAudio(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		syn := &lateAudioSynth{speaks: true}
		down := runBase(t, newCodeReplyBase(syn), codeReply()...)
		syn.wg.Wait()

		var got []string
		for _, e := range contextEntries(down) {
			got = append(got, strings.TrimSpace(e))
		}
		if want := []string{"Here is the code.", "some code", "Done."}; !slices.Equal(got, want) {
			t.Fatalf("context entries = %q, want %q", got, want)
		}
	})
}

func TestASilentStreamingContextKeepsOnlyItsSkippedText(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		down := runBase(t, newCodeReplyBase(&lateAudioSynth{}), codeReply()...)

		if hasTTSText(down) {
			t.Errorf("spoken text reached the conversation from a silent context: %s", frameNames(down))
		}
		if got := contextEntries(down); !slices.Equal(got, []string{"some code"}) {
			t.Fatalf("context entries = %q, want only the skipped text", got)
		}
		skipped := slices.IndexFunc(down, func(f frames.Frame) bool {
			af, ok := f.(*frames.AggregatedTextFrame)
			return ok && af.SkipTTS != nil && *af.SkipTTS
		})
		stopped := slices.IndexFunc(down, func(f frames.Frame) bool { _, ok := f.(*frames.TTSStoppedFrame); return ok })
		if skipped < 0 || stopped < 0 || skipped > stopped {
			t.Errorf("skipped text at %d, stop frame at %d: want the skipped text first: %s",
				skipped, stopped, frameNames(down))
		}
	})
}

// A request still synthesizing keeps its context open past the stop timeout:
// slowSynth's first audio takes longer than the timeout, like a local model
// synthesizing a long sentence before returning any audio.
func TestSlowFirstAudioIsNotASilentContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		down, up := runBaseBothWays(t, newNoAudioBase(&slowSynth{delay: noAudioStopTimeout * 5 / 2}),
			frames.NewTTSSpeakFrame("Hello there."), sleepFor(6*noAudioStopTimeout))

		for _, f := range up {
			if e, ok := f.(*frames.ErrorFrame); ok {
				t.Errorf("error pushed: %v", e)
			}
		}
		if got := strings.TrimSpace(strings.Join(contextText(down), "")); got != "Hello there." {
			t.Errorf("context text = %q, want %q", got, "Hello there.")
		}
		var kinds []string
		for _, f := range down {
			switch f.(type) {
			case *frames.TTSAudioRawFrame:
				kinds = append(kinds, "audio")
			case *frames.TTSStoppedFrame:
				kinds = append(kinds, "stopped")
			}
		}
		if !slices.Equal(kinds, []string{"audio", "stopped"}) {
			t.Errorf("audio and stop frames = %v, want [audio stopped]", kinds)
		}
	})
}
