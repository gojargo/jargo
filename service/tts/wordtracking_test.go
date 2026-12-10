package tts_test

// From the frame-ordering suite: how the words a provider reports are matched
// back to the text that was sent, whichever way the provider answers. A provider
// answering inline reports its words before the audio of the call; one reading
// its connection on a receive loop reports them later, on a task of its own. The
// words have to come out timed, in order and attributed to the right unit, and
// text that is not spoken has to keep its place among them.

import (
	"context"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline/pipelinetest"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/aggregators"
	"github.com/gojargo/jargo/service/tts"
	"github.com/gojargo/jargo/tasks"
	ttstext "github.com/gojargo/jargo/text"
	"github.com/gojargo/jargo/text/align"
)

const (
	trackingRate  = 16000
	trackingChunk = 640
)

// wordsBy says which words a provider reports for a request.
type wordsBy func(text string) []align.WordTiming

// splitWords reports each word of the request, a tenth of a second apart.
func splitWords(text string) []align.WordTiming {
	var out []align.WordTiming
	for i, w := range strings.Fields(text) {
		out = append(out, align.WordTiming{Word: w, Offset: float64(i) * 0.1})
	}
	return out
}

// sameWords reports the same words for every request.
func sameWords(words ...align.WordTiming) wordsBy {
	return func(string) []align.WordTiming { return words }
}

// wordsPerCall reports the next list for each request, and none once they run
// out. An empty list reports no words for that request.
func wordsPerCall(calls ...[]align.WordTiming) wordsBy {
	var mu sync.Mutex
	return func(string) []align.WordTiming {
		mu.Lock()
		defer mu.Unlock()
		if len(calls) == 0 {
			return nil
		}
		next := calls[0]
		calls = calls[1:]
		return next
	}
}

func word(w string, offset float64) align.WordTiming {
	return align.WordTiming{Word: w, Offset: offset}
}

func trackingAudio() *frames.TTSAudioRawFrame {
	return frames.NewTTSAudioRawFrame(make([]byte, trackingChunk), trackingRate, 1)
}

// inlineWordSynth answers within the call, the way an HTTP provider does: it
// reports the request's words, then yields its audio.
type inlineWordSynth struct {
	words wordsBy
	opts  tts.WordTimingOptions
}

func (s *inlineWordSynth) SampleRate() int { return trackingRate }

// AwaitsIO says the provider is called on the loop. It does no I/O, so nothing
// it does lets the other tasks run in the middle of a call, which is how a
// provider awaiting its answer on the loop behaves until the answer comes.
func (s *inlineWordSynth) AwaitsIO() bool { return true }

func (s *inlineWordSynth) RunTTS(_ context.Context, _, _ string, yield func(frames.Frame) error) error {
	return yield(trackingAudio())
}

func (s *inlineWordSynth) RunTTSTimed(
	ctx context.Context, text, contextID string,
	yield func(frames.Frame) error,
	report func([]align.WordTiming, tts.WordTimingOptions) error,
) error {
	if words := s.words(text); len(words) > 0 {
		if err := report(words, s.opts); err != nil {
			return err
		}
	}
	return s.RunTTS(ctx, text, contextID, yield)
}

// receiveSynth answers on a task of the session a moment after each request,
// the way a provider reading its connection on a receive loop does: RunTTS
// returns having yielded nothing, and the audio and the end of the context are
// appended afterwards, in the order the requests were made. It reports no words;
// timedReceiveSynth does.
type receiveSynth struct {
	base *tts.Base
	// keepOpen leaves each context open until the base flushes it at the end of
	// the turn, the way a provider streaming tokens into one context does.
	keepOpen bool
	words    wordsBy
	opts     tts.WordTimingOptions

	mu   sync.Mutex
	host tts.AudioContextHost
	// last is set once the delivery queued last is done.
	last *tasks.Event
}

// timedReceiveSynth is a receiveSynth that reports the words of each request
// before its audio.
type timedReceiveSynth struct{ *receiveSynth }

// newReceiveService builds a service around s and hands s the service, whose
// tasks it delivers on.
func newReceiveService(name string, s *receiveSynth, timed bool, opts ...tts.Option) *tts.Base {
	var syn tts.Synthesizer = s
	if timed {
		syn = timedReceiveSynth{s}
	}
	s.base = newTestTTS(name, syn, opts...)
	return s.base
}

func (s *receiveSynth) SampleRate() int { return trackingRate }

// AwaitsIO says the provider is called on the loop, which is where it creates
// the task its answer arrives on.
func (s *receiveSynth) AwaitsIO() bool { return true }

func (s *receiveSynth) SetAudioContextHost(h tts.AudioContextHost) {
	s.mu.Lock()
	s.host = h
	s.mu.Unlock()
}

// deliver runs fn on a task after delay, behind every delivery queued before
// it, as a single receive loop would.
func (s *receiveSynth) deliver(ctx context.Context, delay time.Duration, fn func(host tts.AudioContextHost)) {
	s.mu.Lock()
	prev, done, host := s.last, &tasks.Event{}, s.host
	s.last = done
	s.mu.Unlock()
	s.base.CreateTask(context.WithoutCancel(ctx), "deliver", func(ctx context.Context) {
		defer done.Set()
		if prev != nil {
			prev.Wait(ctx, tasks.Current())
		}
		if tasks.Sleep(ctx, delay) != nil {
			return
		}
		fn(host)
	})
}

func (s *receiveSynth) answer(ctx context.Context, text, contextID string, timed bool) {
	var words []align.WordTiming
	if timed && s.words != nil {
		words = s.words(text)
	}
	s.deliver(ctx, 10*time.Millisecond, func(host tts.AudioContextHost) {
		if len(words) > 0 {
			host.AddWordTimestamps(contextID, words, s.opts)
		}
		host.AppendToAudioContext(contextID, trackingAudio())
		if !s.keepOpen {
			host.AppendToAudioContext(contextID, frames.NewTTSStoppedFrame())
			host.RemoveAudioContext(contextID)
		}
	})
}

func (s *receiveSynth) RunTTS(ctx context.Context, text, contextID string, _ func(frames.Frame) error) error {
	s.answer(ctx, text, contextID, false)
	return nil
}

// FlushAudio ends a context left open once the audio still on its way has
// landed, the way a provider ends a context it was told no more text is coming
// for.
func (s *receiveSynth) FlushAudio(ctx context.Context, contextID string) {
	if !s.keepOpen {
		return
	}
	s.deliver(ctx, 20*time.Millisecond, func(host tts.AudioContextHost) {
		if !host.AudioContextAvailable(contextID) {
			return
		}
		host.AppendToAudioContext(contextID, frames.NewTTSStoppedFrame())
		host.RemoveAudioContext(contextID)
	})
}

func (s timedReceiveSynth) RunTTSTimed(
	ctx context.Context, text, contextID string,
	_ func(frames.Frame) error,
	_ func([]align.WordTiming, tts.WordTimingOptions) error,
) error {
	s.answer(ctx, text, contextID, true)
	return nil
}

// speakOnly is a TTSSpeakFrame kept out of the conversation.
func speakOnly(text string) *frames.TTSSpeakFrame {
	f := frames.NewTTSSpeakFrame(text)
	f.AppendToContext = false
	return f
}

// runSpeech runs feed through procs, honoring the pauses in it, and returns
// what reached the end of the pipeline.
func runSpeech(t *testing.T, feed []frames.Frame, procs ...processor.Processor) []frames.Frame {
	t.Helper()
	down, _ := runExpressive(t, true, feed, procs...)
	return down
}

func wordFrames(down []frames.Frame) []*frames.TTSTextFrame {
	var out []*frames.TTSTextFrame
	for _, f := range down {
		if tf, ok := f.(*frames.TTSTextFrame); ok {
			out = append(out, tf)
		}
	}
	return out
}

func wordTexts(ws []*frames.TTSTextFrame) []string {
	out := make([]string, len(ws))
	for i, w := range ws {
		out[i] = w.Text
	}
	return out
}

// anchorsOf is the sentences announced as about to be spoken.
func anchorsOf(down []frames.Frame) []*frames.AggregatedTextFrame {
	var out []*frames.AggregatedTextFrame
	for _, f := range down {
		if af, ok := f.(*frames.AggregatedTextFrame); ok && af.WillBeSpoken {
			out = append(out, af)
		}
	}
	return out
}

func progressOf(down []frames.Frame) []*frames.AggregatedTextProgressFrame {
	var out []*frames.AggregatedTextProgressFrame
	for _, f := range down {
		if p, ok := f.(*frames.AggregatedTextProgressFrame); ok {
			out = append(out, p)
		}
	}
	return out
}

// assembled joins the words that reach the conversation the way the assistant
// aggregator does.
func assembled(ws []*frames.TTSTextFrame) string {
	var parts []ttstext.Part
	for _, w := range ws {
		if w.AppendToContext {
			parts = append(parts, ttstext.Part{Text: w.Text, IncludesInterPartSpaces: w.IncludesInterFrameSpaces})
		}
	}
	return ttstext.Concatenate(parts)
}

func indexOf(down []frames.Frame, f frames.Frame) int { return slices.Index(down, f) }

// checkTimedBeforeAudio checks the words are the ones wanted, timed in strictly
// increasing order and pushed ahead of the audio they are heard in.
func checkTimedBeforeAudio(t *testing.T, down []frames.Frame, want []string) {
	t.Helper()
	ws := wordFrames(down)
	if got := wordTexts(ws); !slices.Equal(got, want) {
		t.Fatalf("words = %q, want %q", got, want)
	}
	var last int64 = -1
	for _, w := range ws {
		pts, _ := w.PTS()
		if pts <= last {
			t.Fatalf("word %q at %d does not follow the one before at %d", w.Text, pts, last)
		}
		last = pts
	}
	firstAudio := slices.IndexFunc(down, func(f frames.Frame) bool { _, ok := f.(*frames.TTSAudioRawFrame); return ok })
	if firstAudio < 0 {
		t.Fatal("no audio reached the pipeline")
	}
	if lastWord := indexOf(down, ws[len(ws)-1]); lastWord > firstAudio {
		t.Fatalf("the last word came at %d, after the audio at %d", lastWord, firstAudio)
	}
}

// A provider answering inline reports its words before the audio of the call.
// They are pushed ahead of that audio, each timed after the one before it.
func TestWordsAnsweredInlineAreTimedAndPushedAheadOfTheAudio(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		syn := &inlineWordSynth{
			words: sameWords(word("hello", 0), word("world", 0.2)),
			opts:  tts.WordTimingOptions{IncludesInterFrameSpaces: true},
		}
		down := runSpeech(t, []frames.Frame{speakOnly("hello world")}, newTestTTS("InlineTTS", syn))

		checkTimedBeforeAudio(t, down, []string{"hello", " world"})
	})
}

// The same holds for a provider reporting its words later, on its receive loop:
// they arrive before the audio and are held until it sets their timing.
func TestWordsAnsweredLaterAreTimedAndPushedAheadOfTheAudio(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		syn := &receiveSynth{
			words: sameWords(word("hello", 0), word("world", 0.2)),
			opts:  tts.WordTimingOptions{IncludesInterFrameSpaces: true},
		}
		down := runSpeech(t, []frames.Frame{speakOnly("hello world")}, newReceiveService("ReceiveTTS", syn, true))

		checkTimedBeforeAudio(t, down, []string{"hello", " world"})
	})
}

// punctuationTokens is how a provider reporting spaces and punctuation as tokens
// of their own reports "hello world! How are you?".
func punctuationTokens() wordsBy {
	return sameWords(
		word("hello", 0), word(" world", 0.15), word("! ", 0.3), word("How", 0.45),
		word(" are", 0.6), word(" you", 0.75), word("?", 0.9),
	)
}

// Asked to, the base merges punctuation-only tokens into the word before them,
// and otherwise reports them as the provider did, stripped of their spacing.
func TestPunctuationTokensAreMergedIntoTheWordBeforeWhenAsked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const said = "hello world! How are you?"
		merged := runSpeech(t, []frames.Frame{speakOnly(said)}, newTestTTS("InlineTTS", &inlineWordSynth{
			words: punctuationTokens(), opts: tts.WordTimingOptions{PreMergeTokens: true},
		}))
		if got := wordTexts(wordFrames(merged)); !slices.Equal(got, []string{"hello", "world!", "How", "are", "you?"}) {
			t.Errorf("merged words = %q, want the punctuation on the word before it", got)
		}

		plain := runSpeech(t, []frames.Frame{speakOnly(said)}, newTestTTS("InlineTTS", &inlineWordSynth{
			words: punctuationTokens(),
		}))
		want := []string{"hello", "world", "!", "How", "are", "you", "?"}
		if got := wordTexts(wordFrames(plain)); !slices.Equal(got, want) {
			t.Errorf("words = %q, want the tokens as reported", got)
		}
	})
}

// The same merge applies to words reported later, on a receive loop.
func TestPunctuationTokensAnsweredLaterAreMergedIntoTheWordBefore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		syn := &receiveSynth{words: punctuationTokens(), opts: tts.WordTimingOptions{PreMergeTokens: true}}
		down := runSpeech(t, []frames.Frame{speakOnly("hello world! How are you?")},
			newReceiveService("ReceiveTTS", syn, true))

		if got := wordTexts(wordFrames(down)); !slices.Equal(got, []string{"hello", "world!", "How", "are", "you?"}) {
			t.Errorf("words = %q, want the punctuation on the word before it", got)
		}
	})
}

// skippedCode is the unit that is not spoken in the tests below.
func skippedCode(down []frames.Frame) []*frames.AggregatedTextFrame {
	var out []*frames.AggregatedTextFrame
	for _, f := range down {
		if af, ok := f.(*frames.AggregatedTextFrame); ok && af.Text == "some code" {
			out = append(out, af)
		}
	}
	return out
}

// Text that is not spoken waits for the words spoken before it, even when they
// are reported later on a receive loop: it reaches the pipeline before them
// otherwise, and the conversation reads out of order.
func TestSkippedTextWaitsForTheWordsSpokenBeforeItOnAReceiveLoop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		syn := &receiveSynth{words: splitWords}
		base := newReceiveService("ReceiveTTS", syn, true)
		base.SetSkipTextTypes(codeType)

		down := runSpeech(t, []frames.Frame{
			frames.NewAggregatedTextFrame("hello world", frames.TextTypeSentence),
			frames.NewAggregatedTextFrame("some code", codeType),
		}, base)

		ws := wordFrames(down)
		if got := wordTexts(ws); !slices.Equal(got, []string{"hello", "world"}) {
			t.Fatalf("words = %q, want [hello world]", got)
		}
		skipped := skippedCode(down)
		if len(skipped) != 1 || !skipped[0].AppendToContext {
			t.Fatalf("skipped units = %v, want one going into the conversation", skipped)
		}
		if indexOf(down, skipped[0]) < indexOf(down, ws[len(ws)-1]) {
			t.Fatalf("the skipped unit came ahead of the last word spoken before it: %s", names(down))
		}
	})
}

// Text that is not spoken with nothing spoken before it has nothing to wait for.
func TestSkippedTextWithNothingSpokenBeforeItIsPushedAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		base := newTestTTS("InlineTTS", &inlineWordSynth{words: splitWords})
		base.SetSkipTextTypes(codeType)

		down := runSpeech(t, []frames.Frame{
			frames.NewAggregatedTextFrame("some code", codeType),
			frames.NewAggregatedTextFrame("hello world", frames.TextTypeSentence),
		}, base)

		skipped := skippedCode(down)
		if len(skipped) != 1 {
			t.Fatalf("skipped units = %v, want one", skipped)
		}
		if !skipped[0].AppendToContext || skipped[0].SkipTTS == nil || !*skipped[0].SkipTTS {
			t.Errorf("the skipped unit goes into the conversation %v, marked skipped %v; want both",
				skipped[0].AppendToContext, skipped[0].SkipTTS)
		}
		ws := wordFrames(down)
		if len(ws) == 0 {
			t.Fatal("no word reached the pipeline")
		}
		if indexOf(down, skipped[0]) > indexOf(down, ws[0]) {
			t.Fatalf("the skipped unit waited behind words spoken after it: %s", names(down))
		}
	})
}

// A provider that drops some of a unit's words still ends its context, and the
// text waiting behind the unit is released then rather than held forever.
func TestSkippedTextIsReleasedWhenTheProviderDropsWords(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		base := newTestTTS("InlineTTS", &inlineWordSynth{words: sameWords(word("hello", 0))})
		base.SetSkipTextTypes(codeType)

		down := runSpeech(t, []frames.Frame{
			frames.NewAggregatedTextFrame("hello world", frames.TextTypeSentence),
			frames.NewAggregatedTextFrame("some code", codeType),
		}, base)

		if skipped := skippedCode(down); len(skipped) != 1 || !skipped[0].AppendToContext {
			t.Fatalf("skipped units = %v, want one going into the conversation", skipped)
		}
	})
}

// cardFrame is a unit whose text as written carries markup the provider is not
// sent.
func cardFrame() *frames.AggregatedTextFrame {
	f := frames.NewAggregatedTextFrame("4111 1111", frames.TextTypeSentence)
	f.RawText = "<card>4111 1111</card>"
	return f
}

// Each spoken word carries the part of the text as written that it stands for,
// markup included, so the conversation records the unit as it was written.
func TestWordsCarryTheTextAsWrittenThatTheyStandFor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		down := runSpeech(t, []frames.Frame{cardFrame()}, newTestTTS("InlineTTS", &inlineWordSynth{words: splitWords}))

		checkRawText(t, wordFrames(down))
	})
}

func checkRawText(t *testing.T, ws []*frames.TTSTextFrame) {
	t.Helper()
	if got := wordTexts(ws); !slices.Equal(got, []string{"4111", "1111"}) {
		t.Fatalf("words = %q, want [4111 1111]", got)
	}
	if ws[0].RawText != "<card>4111" || ws[1].RawText != "1111</card>" {
		t.Errorf("written forms = %q, %q; want %q, %q", ws[0].RawText, ws[1].RawText, "<card>4111", "1111</card>")
	}
}

// A token the provider reports across two units of one turn is split between
// them: each unit gets its own part, on the turn's context.
func TestATokenSpanningTwoUnitsIsSplitBetweenThem(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		syn := &inlineWordSynth{words: wordsPerCall([]align.WordTiming{word("abcdef", 0)}, nil)}
		down := runSpeech(t, []frames.Frame{
			frames.NewLLMFullResponseStartFrame(),
			frames.NewAggregatedTextFrame("abc", frames.TextTypeSentence),
			frames.NewAggregatedTextFrame("def", frames.TextTypeSentence),
			frames.NewLLMFullResponseEndFrame(),
		}, newTestTTS("InlineTTS", syn))

		ws := wordFrames(down)
		if got := wordTexts(ws); !slices.Equal(got, []string{"abc", "def"}) {
			t.Fatalf("words = %q, want [abc def]", got)
		}
		if ws[0].ContextID != ws[1].ContextID {
			t.Errorf("the parts are on contexts %q and %q, want the turn's one", ws[0].ContextID, ws[1].ContextID)
		}
	})
}

// The words a provider never reports are pushed once its context ends, so the
// conversation still gets the whole unit.
func TestWordsTheProviderDropsArePushedWhenItsContextEnds(t *testing.T) {
	for _, tc := range []struct {
		name  string
		words func() wordsBy
		want  []string
	}{
		{"some reported", func() wordsBy { return sameWords(word("hello", 0)) }, []string{"hello", "world"}},
		{"none reported", func() wordsBy { return wordsPerCall(nil) }, []string{"hello world"}},
	} {
		t.Run("inline/"+tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				down := runSpeech(t, []frames.Frame{speakOnly("hello world")},
					newTestTTS("InlineTTS", &inlineWordSynth{words: tc.words()}))
				if got := wordTexts(wordFrames(down)); !slices.Equal(got, tc.want) {
					t.Fatalf("words = %q, want %q", got, tc.want)
				}
			})
		})
		t.Run("receive loop/"+tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				syn := &receiveSynth{words: tc.words()}
				down := runSpeech(t, []frames.Frame{speakOnly("hello world")}, newReceiveService("ReceiveTTS", syn, true))
				if got := wordTexts(wordFrames(down)); !slices.Equal(got, tc.want) {
					t.Fatalf("words = %q, want %q", got, tc.want)
				}
			})
		})
	}
}

// The words pushed for a provider that dropped them carry the text as written
// they stand for, like the words it reported.
func TestWordsTheProviderDropsCarryTheTextAsWritten(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		syn := &inlineWordSynth{words: wordsPerCall([]align.WordTiming{word("4111", 0)})}
		down := runSpeech(t, []frames.Frame{cardFrame()}, newTestTTS("InlineTTS", syn))

		checkRawText(t, wordFrames(down))
	})
}

// Two sentences in a language written without spaces assemble with none
// between them or inside them.
func TestTwoSentencesCarryingTheirOwnSpacingAssembleWithNone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const first = "こんにちは、私はあなたのお手伝いをするAIアシスタントです。"
		const second = "どんなことでも気軽に話しかけてくださいね。"
		syn := &receiveSynth{
			words: wordsPerCall(
				[]align.WordTiming{word("こんにちは、私はあなたのお手伝いをする", 0), word("AIアシスタントです。", 0.5)},
				[]align.WordTiming{word("どんなことでも気", 0), word("軽に話しかけてくださいね。", 0.3)},
			),
			opts: tts.WordTimingOptions{IncludesInterFrameSpaces: true},
		}
		down := runSpeech(t, []frames.Frame{
			speakOnly(first), pipelinetest.NewSleepFrame(50 * time.Millisecond),
			speakOnly(second), pipelinetest.NewSleepFrame(50 * time.Millisecond),
		}, newReceiveService("CJKTTS", syn, true))

		var parts []ttstext.Part
		for _, w := range wordFrames(down) {
			parts = append(parts, ttstext.Part{Text: w.Text, IncludesInterPartSpaces: w.IncludesInterFrameSpaces})
		}
		if got := ttstext.Concatenate(parts); got != first+second {
			t.Fatalf("assembled %q, want %q", got, first+second)
		}
	})
}

// Streamed tokens cut across a sentence boundary are split at it: the first
// sentence is announced whole, its progress grows across all of it, and the
// conversation keeps its spacing.
func TestATokenCrossingASentenceBoundaryIsSplitAtIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		synth := &tokenStreamingSynth{wordTimes: [][]align.WordTiming{
			{word("Hey", 0)},
			{word("there!", 0.2), word("I'm", 0.4), word("here.", 0.6)},
		}}
		down := runTokenMode(t, synth,
			frames.NewLLMFullResponseStartFrame(),
			frames.NewTextFrame("Hey"),
			frames.NewTextFrame(" there! I'm here."),
			frames.NewLLMFullResponseEndFrame(),
		)

		var sentences []*frames.AggregatedTextFrame
		for _, a := range anchorsOf(down) {
			if a.TextType == frames.TextTypeSentence {
				sentences = append(sentences, a)
			}
		}
		var texts []string
		for _, s := range sentences {
			texts = append(texts, s.Text)
		}
		if !slices.Equal(texts, []string{"Hey there!", " I'm here."}) {
			t.Fatalf("sentences announced = %q, want the boundary cut inside the token", texts)
		}
		var first []string
		for _, p := range progressOf(down) {
			if p.SegmentID == sentences[0].ID() {
				first = append(first, p.AccumulatedText)
			}
		}
		if !slices.Equal(first, []string{"Hey", "Hey there!"}) {
			t.Errorf("first sentence progress = %q, want it to grow across the whole sentence", first)
		}
		if got := assembled(wordFrames(down)); got != "Hey there! I'm here." {
			t.Errorf("the conversation assembles %q, want the spacing kept", got)
		}
	})
}

// Two utterances spoken back to back while streaming tokens each keep their own
// words, on their own context, in order.
func TestBackToBackUtterancesKeepTheirWordsApart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		synth := &tokenStreamingSynth{wordTimes: [][]align.WordTiming{
			{word("Comment", 0), word("ça", 0.2), word("va", 0.4)},
			{word("Bom", 0), word("jour", 0.2)},
		}}
		down := runTokenMode(t, synth, speakOnly("Comment ça va"), speakOnly("Bom jour"))

		checkWordsByContext(t, wordFrames(down), [][]string{{"Comment", "ça", "va"}, {"Bom", "jour"}})
	})
}

// checkWordsByContext checks the words grouped by the context they were spoken
// on, in the order the contexts first appear.
func checkWordsByContext(t *testing.T, ws []*frames.TTSTextFrame, want [][]string) {
	t.Helper()
	var order []string
	byContext := map[string][]string{}
	for _, w := range ws {
		if _, seen := byContext[w.ContextID]; !seen {
			order = append(order, w.ContextID)
		}
		byContext[w.ContextID] = append(byContext[w.ContextID], w.Text)
	}
	var got [][]string
	for _, id := range order {
		got = append(got, byContext[id])
	}
	if len(got) != len(want) {
		t.Fatalf("words by context = %q, want %q", got, want)
	}
	for i := range want {
		if !slices.Equal(got[i], want[i]) {
			t.Fatalf("words by context = %q, want %q", got, want)
		}
	}
}

// runTokenStream streams feed through a service aggregating by token whose
// provider reports no words and keeps each context open until it is flushed.
func runTokenStream(t *testing.T, feed ...frames.Frame) []frames.Frame {
	t.Helper()
	syn := &receiveSynth{keepOpen: true}
	base := newReceiveService("TokenTTS", syn, false, tts.WithTextAggregationMode(tts.TextAggregationModeToken))
	return runSpeech(t, feed, base)
}

// A provider reporting no words, streaming tokens, still has them tracked as
// the sentence they make: one announcement, and one spoken frame carrying the
// whole sentence into the conversation.
func TestTokensWithoutWordTimingsAreTrackedAsTheSentenceTheyMake(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		down := runTokenStream(t,
			frames.NewLLMFullResponseStartFrame(),
			frames.NewTextFrame("Hi"),
			frames.NewTextFrame(" there."),
			frames.NewLLMFullResponseEndFrame(),
		)

		var sentences []*frames.AggregatedTextFrame
		for _, f := range down {
			if af, ok := f.(*frames.AggregatedTextFrame); ok &&
				af.TextType == frames.TextTypeSentence {
				sentences = append(sentences, af)
			}
		}
		if len(sentences) != 1 || sentences[0].Text != "Hi there." {
			t.Fatalf("sentences = %v, want one for %q", sentences, "Hi there.")
		}
		if !sentences[0].WillBeSpoken || sentences[0].AppendToContext {
			t.Errorf("the sentence will be spoken %v and goes into the conversation %v; want spoken, kept out",
				sentences[0].WillBeSpoken, sentences[0].AppendToContext)
		}
		var recorded []*frames.TTSTextFrame
		for _, w := range wordFrames(down) {
			if w.AppendToContext {
				recorded = append(recorded, w)
			}
		}
		if got := wordTexts(recorded); !slices.Equal(got, []string{"Hi there."}) {
			t.Fatalf("spoken frames into the conversation = %q, want the whole sentence once", got)
		}
		if !recorded[0].WillBeSpoken {
			t.Error("the spoken frame is not marked as spoken")
		}
	})
}

// A TTSSpeakFrame streamed as tokens by a provider reporting no words is
// announced once and spoken as one frame.
func TestAnUtteranceWithoutWordTimingsIsAnnouncedOnceWhenStreamingTokens(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		down := runTokenStream(t, speakOnly("hello world"))

		var anchors int
		for _, a := range anchorsOf(down) {
			if a.Text == "hello world" {
				anchors++
			}
		}
		if anchors != 1 {
			t.Errorf("announced %d times, want once", anchors)
		}
		var spoken int
		for _, w := range wordFrames(down) {
			if w.Text == "hello world" {
				spoken++
			}
		}
		if spoken != 1 {
			t.Errorf("spoken as %d whole frames, want one", spoken)
		}
	})
}

// Two utterances spoken back to back by a provider reporting no words keep to
// their own contexts, each spoken as one frame.
func TestBackToBackUtterancesWithoutWordTimingsKeepApart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		down := runTokenStream(t, speakOnly("Comment ça va"), speakOnly("Bom jour"))

		checkWordsByContext(t, wordFrames(down), [][]string{{"Comment ça va"}, {"Bom jour"}})
	})
}

// markupResponse is a reply whose last word is wrapped in a tag the provider
// interprets, split across tokens the way an LLM streams it.
func markupResponse() []frames.Frame {
	return []frames.Frame{
		frames.NewLLMFullResponseStartFrame(),
		frames.NewTextFrame("I"),
		frames.NewTextFrame(" love"),
		frames.NewTextFrame(" to count <spell>"),
		frames.NewTextFrame("1234</spell>."),
		frames.NewLLMFullResponseEndFrame(),
	}
}

const markupSentence = "I love to count <spell>1234</spell>."

// checkMarkupTracked checks a sentence with a tag in it is still tracked word
// by word: only the tagged span is committed whole, with its tag.
func checkMarkupTracked(t *testing.T, down []frames.Frame) {
	t.Helper()
	var accumulated []string
	for _, p := range progressOf(down) {
		accumulated = append(accumulated, p.AccumulatedText)
	}
	want := []string{"I", "I love", "I love to", "I love to count", markupSentence}
	if !slices.Equal(accumulated, want) {
		t.Fatalf("progress = %q, want %q", accumulated, want)
	}
	anchors := anchorsOf(down)
	if len(anchors) != 1 || anchors[0].Text != markupSentence {
		t.Fatalf("announced = %v, want the sentence once", anchors)
	}
	for _, p := range progressOf(down) {
		if p.SegmentID != anchors[0].ID() {
			t.Errorf("progress %q names segment %d, want %d", p.AccumulatedText, p.SegmentID, anchors[0].ID())
		}
	}
	ws := wordFrames(down)
	if got := wordTexts(ws); !slices.Equal(got, []string{"I", "love", "to", "count", "1234."}) {
		t.Fatalf("words = %q", got)
	}
	for _, w := range ws {
		if !w.AppendToContext {
			t.Errorf("word %q is kept out of the conversation", w.Text)
		}
	}
	if raw := ws[len(ws)-1].RawText; raw != "<spell>1234</spell>." {
		t.Errorf("the word completing the tagged span carries %q, want it with its tag", raw)
	}
}

// spellTags are the tags the services below keep whole.
func spellTags() []ttstext.StartEndTags {
	return []ttstext.StartEndTags{{Start: "<spell>", End: "</spell>"}}
}

// A tag inline in a sentence does not cost the words around it their tracking.
func TestATagInsideASentenceKeepsTheWordsAroundItTracked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		syn := &receiveSynth{words: wordsPerCall([]align.WordTiming{
			word("I", 0), word("love", 0.2), word("to", 0.4), word("count", 0.6), word("1234.", 0.8),
		})}
		base := newReceiveService("MarkupTTS", syn, true)
		base.SetTextAggregator(ttstext.NewSkipTagsAggregator(frames.TextTypeSentence, "", spellTags()))

		checkMarkupTracked(t, runSpeech(t, markupResponse(), base))
	})
}

// The same sentence streamed as tokens is regrouped and tracked the same way.
func TestATagInsideStreamedTokensKeepsTheWordsAroundItTracked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		synth := &tokenStreamingSynth{wordTimes: [][]align.WordTiming{
			{word("I", 0)},
			{word("love", 0.2)},
			{word("to", 0.4), word("count", 0.6), word("1234.", 0.8)},
		}}
		base := newTestTTS("MarkupTTS", synth, tts.WithTextAggregationMode(tts.TextAggregationModeToken))
		base.SetTextAggregator(ttstext.NewSkipTagsAggregator(frames.TextTypeToken, "", spellTags()))

		down := runSpeech(t, markupResponse(), base)
		synth.wg.Wait()
		checkMarkupTracked(t, down)
	})
}

// What a TTSSpeakFrame is spoken as carries its text type and names its
// segment, streaming tokens too.
func TestASpeakFrameStreamedAsTokensKeepsItsTypeAndSegment(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		base := newTestTTS("PlainTTS", &plainSynth{rate: 24000, chunk: []byte{1, 2, 3, 4}},
			tts.WithTextAggregationMode(tts.TextAggregationModeToken))
		speak := speakOnly("One moment, please.")
		speak.TextType = "status"

		down := runSpeech(t, []frames.Frame{speak}, base)

		var segment *frames.AggregatedTextFrame
		for _, f := range down {
			if af, ok := f.(*frames.AggregatedTextFrame); ok {
				if af.TextType != "status" {
					t.Errorf("%q is spoken as %q, want the speak frame's type", af.Text, af.TextType)
				}
				if segment == nil {
					segment = af
				}
			}
		}
		ws := wordFrames(down)
		if segment == nil || len(ws) == 0 {
			t.Fatalf("no announcement or no spoken text: %s", names(down))
		}
		if ws[0].SegmentID != segment.ID() {
			t.Errorf("the spoken text names segment %d, want the one announced (%d)", ws[0].SegmentID, segment.ID())
		}
	})
}

// An utterance's answer about the conversation applies to its own speech, and
// only the one recorded closes the assistant turn, whether each unit gets a
// context of its own or not.
func TestASpeakFramesSettingsReachItsSpeech(t *testing.T) {
	for _, reuse := range []bool{true, false} {
		t.Run(map[bool]string{true: "turn context", false: "context per unit"}[reuse], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				base := newTestTTS("InlineTTS", &inlineWordSynth{words: splitWords})
				base.SetReuseContextIDWithinTurn(reuse)

				down := runSpeech(t, []frames.Frame{speakOnly("secret note"), frames.NewTTSSpeakFrame("hello there")}, base)

				var started []bool
				pushes := 0
				for _, f := range down {
					switch fr := f.(type) {
					case *frames.TTSStartedFrame:
						started = append(started, fr.AppendToContext)
					case *frames.LLMAssistantPushAggregationFrame:
						pushes++
					}
				}
				if !slices.Equal(started, []bool{false, true}) {
					t.Errorf("started frames append %v, want [false true]", started)
				}
				want := map[string]bool{"secret": false, "note": false, "hello": true, "there": true}
				got := map[string]bool{}
				for _, w := range wordFrames(down) {
					got[w.Text] = w.AppendToContext
				}
				if len(got) != len(want) {
					t.Fatalf("words = %v, want %v", got, want)
				}
				for w, a := range want {
					if got[w] != a {
						t.Errorf("word %q goes into the conversation %v, want %v", w, got[w], a)
					}
				}
				if pushes != 1 {
					t.Errorf("the assistant turn was closed %d times, want once", pushes)
				}
			})
		})
	}
}

// A reply's end follows its words reported on a receive loop, timed with the
// last of them, whether each unit gets a context of its own or not.
func TestResponseEndFollowsTheWordsReportedOnAReceiveLoop(t *testing.T) {
	for _, reuse := range []bool{true, false} {
		t.Run(map[bool]string{true: "turn context", false: "context per unit"}[reuse], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				syn := &receiveSynth{words: splitWords}
				base := newReceiveService("ReceiveTTS", syn, true)
				base.SetReuseContextIDWithinTurn(reuse)
				end := frames.NewLLMFullResponseEndFrame()

				down := runSpeech(t, []frames.Frame{
					frames.NewLLMFullResponseStartFrame(),
					frames.NewTextFrame("Hello there."),
					end,
					pipelinetest.NewSleepFrame(200 * time.Millisecond),
				}, base)

				var seq []frames.Frame
				for _, f := range down {
					switch f.(type) {
					case *frames.TTSTextFrame, *frames.LLMFullResponseEndFrame:
						seq = append(seq, f)
					}
				}
				if got := typesOf(seq); !slices.Equal(got, []string{"TTSTextFrame", "TTSTextFrame", "LLMFullResponseEndFrame"}) {
					t.Fatalf("frames = %v, want the two words then the end", got)
				}
				if seq[2] != frames.Frame(end) {
					t.Fatal("the end pushed is not the one queued")
				}
				endPTS, _ := end.PTS()
				lastWord, _ := seq[1].(*frames.TTSTextFrame) // checked by the types above
				lastPTS, _ := lastWord.PTS()
				if endPTS != lastPTS {
					t.Errorf("the end is timed at %d, want the last word's %d", endPTS, lastPTS)
				}
			})
		})
	}
}

// A reply that is not spoken reaches the conversation once, even while earlier
// speech from a provider answering on its receive loop is still playing.
func TestASkippedReplyAfterSpeechReachesTheContextOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("")
		pair := aggregators.New(convo)
		feed := append([]frames.Frame{speakOnly("One moment.")}, skipTTSResponse("Hello there. How", " are you?")...)

		runSpeech(t, feed, newReceiveService("ReceiveTTS", &receiveSynth{}, false), pair.Assistant())

		msgs := convo.Messages()
		if len(msgs) != 1 || msgs[0].Role != frames.RoleAssistant || msgs[0].Text != "Hello there. How are you?" {
			t.Errorf("messages = %+v, want the reply once", msgs)
		}
	})
}

// A reply that is not spoken waits for the audio a provider answering on its
// receive loop is still playing, then comes out in order.
func TestASkippedReplyComesOutAfterAudioStillArriving(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		feed := append([]frames.Frame{frames.NewTTSSpeakFrame("One moment.")}, skipTTSResponse("Hello there.")...)

		down := runSpeech(t, feed, newReceiveService("ReceiveTTS", &receiveSynth{}, false))

		index := func(match func(frames.Frame) bool) int { return slices.IndexFunc(down, match) }
		audio := index(func(f frames.Frame) bool { _, ok := f.(*frames.TTSAudioRawFrame); return ok })
		start := index(func(f frames.Frame) bool { _, ok := f.(*frames.LLMFullResponseStartFrame); return ok })
		sentence := index(func(f frames.Frame) bool {
			af, ok := f.(*frames.AggregatedTextFrame)
			return ok && af.SkipTTS != nil && *af.SkipTTS
		})
		end := index(func(f frames.Frame) bool { _, ok := f.(*frames.LLMFullResponseEndFrame); return ok })
		if audio < 0 || audio >= start || start >= sentence || sentence >= end {
			t.Errorf("audio %d, start %d, sentence %d, end %d: want them in that order (%s)",
				audio, start, sentence, end, names(down))
		}
	})
}

// With frames held while audio is in flight, each unit still comes out whole
// and in order, the frame sent behind it last.
func TestFrameOrderingAsyncProviderPausing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		syn := &receiveSynth{}
		base := newReceiveService("OrderingTTS", syn, false)
		base.SetPauseFrameProcessing(tts.PauseOptions{Enabled: true})

		down := runSpeech(t, []frames.Frame{
			speakOnly("test 1"), newFooFrame("1"), speakOnly("test 2"), newFooFrame("2"),
		}, base)

		assertGroupOrdering(t, down, []string{"1", "2"})
	})
}

// The end of the speech is stamped with the moment its last word is spoken, so
// it lands behind that word.
func TestTheStopFrameFollowsTheLastWord(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		syn := &inlineWordSynth{
			words: sameWords(word("hello", 0), word("world", 0.2)),
			opts:  tts.WordTimingOptions{IncludesInterFrameSpaces: true},
		}
		down := runSpeech(t, []frames.Frame{speakOnly("hello world")}, newTestTTS("InlineTTS", syn))

		ws := wordFrames(down)
		if len(ws) == 0 {
			t.Fatal("no words reached the pipeline")
		}
		lastWord, _ := ws[len(ws)-1].PTS()
		for _, f := range down {
			if stop, ok := f.(*frames.TTSStoppedFrame); ok {
				pts, has := stop.PTS()
				if !has || pts < lastWord {
					t.Errorf("stop frame at %d (stamped: %v), want at or after the last word at %d", pts, has, lastWord)
				}
				return
			}
		}
		t.Fatal("no stop frame reached the pipeline")
	})
}

// Text that arrives already aggregated is announced as the frame it arrived
// as, so what it carries (its id among it) reaches the listeners.
func TestAggregatedTextIsAnnouncedAsTheFrameItArrivedAs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		syn := &inlineWordSynth{
			words: sameWords(word("hello", 0), word("world", 0.2)),
			opts:  tts.WordTimingOptions{IncludesInterFrameSpaces: true},
		}
		in := frames.NewAggregatedTextFrame("hello world", frames.TextTypeSentence)
		down := runSpeech(t, []frames.Frame{
			frames.NewLLMFullResponseStartFrame(), in, frames.NewLLMFullResponseEndFrame(),
		}, newTestTTS("InlineTTS", syn))

		for _, f := range down {
			if a, ok := f.(*frames.AggregatedTextFrame); ok {
				if a != in {
					t.Errorf("announced frame %s, want the one that arrived, %s", a.Name(), in.Name())
				}
				if !a.WillBeSpoken || a.ContextID == "" {
					t.Errorf("announced frame = %+v, want it marked to be spoken, in its context", a)
				}
				return
			}
		}
		t.Fatal("the text was never announced")
	})
}

// Without word timings, the text reported spoken is the text the service spoke:
// the newlines a sentence started with are not part of it.
func TestSpokenTextLeavesOutLeadingNewlines(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		down := runSpeech(t, []frames.Frame{
			frames.NewLLMFullResponseStartFrame(),
			frames.NewAggregatedTextFrame("\n\nHello there.", frames.TextTypeSentence),
			frames.NewLLMFullResponseEndFrame(),
		}, newTestTTS("PlainTTS", &inlineSynth{}))

		for _, f := range down {
			if tf, ok := f.(*frames.TTSTextFrame); ok {
				if tf.Text != "Hello there." {
					t.Errorf("spoken text = %q, want it without the leading newlines", tf.Text)
				}
				return
			}
		}
		t.Fatal("no spoken text reached the pipeline")
	})
}
