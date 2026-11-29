package align

import (
	"slices"
	"strings"
	"testing"

	"github.com/gojargo/jargo/frames"
	ttstext "github.com/gojargo/jargo/text"
)

// The tests in this file follow the sequencer's reference suite class by class,
// with the same inputs and the same checks. They sit inside the package because
// several of them check the queue and buffers the sequencer keeps.

// seqSpoken is a sentence frame to register as spoken, with raw as its original
// text ("" for none).
func seqSpoken(text, raw string) *frames.AggregatedTextFrame {
	f := frames.NewAggregatedTextFrame(text, frames.TextTypeSentence)
	f.RawText = raw
	return f
}

// seqStream registers each token on a streaming sequencer, the way a service
// feeding it token by token does, and returns what that pushed.
func seqStream(s *AggregatedFrameSequencer, ctx string, tokens ...string) []frames.Frame {
	var out []frames.Frame
	for _, tok := range tokens {
		out = append(out, s.RegisterSpoken(seqSpoken(tok, ""), ctx, tok, true, true, false, "")...)
	}
	return out
}

func seqWords(fs []frames.Frame) []*frames.TTSTextFrame {
	var out []*frames.TTSTextFrame
	for _, f := range fs {
		if w, ok := f.(*frames.TTSTextFrame); ok {
			out = append(out, w)
		}
	}
	return out
}

func seqWordTexts(fs []frames.Frame) []string {
	var out []string
	for _, w := range seqWords(fs) {
		out = append(out, w.Text)
	}
	return out
}

func seqProgress(fs []frames.Frame) []*frames.AggregatedTextProgressFrame {
	var out []*frames.AggregatedTextProgressFrame
	for _, f := range fs {
		if p, ok := f.(*frames.AggregatedTextProgressFrame); ok {
			out = append(out, p)
		}
	}
	return out
}

func seqAggs(fs []frames.Frame) []*frames.AggregatedTextFrame {
	var out []*frames.AggregatedTextFrame
	for _, f := range fs {
		if a, ok := f.(*frames.AggregatedTextFrame); ok {
			out = append(out, a)
		}
	}
	return out
}

// seqContext reassembles what the context aggregator would write for the word
// frames: each contributes its original text when it has one, its spoken text
// otherwise. onlyAppended leaves out the frames not meant for the context.
func seqContext(fs []frames.Frame, onlyAppended bool) string {
	var parts []ttstext.Part
	for _, w := range seqWords(fs) {
		if onlyAppended && !w.AppendToContext {
			continue
		}
		text := w.RawText
		if text == "" {
			text = w.Text
		}
		parts = append(parts, ttstext.Part{Text: text, IncludesInterPartSpaces: w.IncludesInterFrameSpaces})
	}
	return ttstext.Concatenate(parts)
}

// seqSpokenContext reassembles the spoken text of the word frames.
func seqSpokenContext(fs []frames.Frame) string {
	var parts []ttstext.Part
	for _, w := range seqWords(fs) {
		parts = append(parts, ttstext.Part{Text: w.Text, IncludesInterPartSpaces: w.IncludesInterFrameSpaces})
	}
	return ttstext.Concatenate(parts)
}

func seqSlotTexts(s *AggregatedFrameSequencer) []string {
	out := []string{}
	for _, slot := range s.slots {
		out = append(out, slot.frame.Text)
	}
	return out
}

func checkSlots(t *testing.T, s *AggregatedFrameSequencer, want ...string) {
	t.Helper()
	if want == nil {
		want = []string{}
	}
	if got := seqSlotTexts(s); !slices.Equal(got, want) {
		t.Fatalf("slots = %q, want %q", got, want)
	}
}

func checkProgress(t *testing.T, fs []frames.Frame, accumulated, remaining string) {
	t.Helper()
	p := seqProgress(fs)
	if len(p) != 1 {
		t.Fatalf("got %d progress frames, want 1", len(p))
	}
	if p[0].AccumulatedText != accumulated || p[0].RemainingText != remaining {
		t.Fatalf("progress = %q / %q, want %q / %q",
			p[0].AccumulatedText, p[0].RemainingText, accumulated, remaining)
	}
}

func skipped(text string) *frames.AggregatedTextFrame {
	return frames.NewAggregatedTextFrame(text, "code")
}

// Complete spoken slots come off the queue.
func TestFlushSweepsCompleteSpokenSlots(t *testing.T) {
	s := NewAggregatedFrameSequencer("test", false)
	s.RegisterSpoken(seqSpoken("hello", ""), "ctx1", "hello", true, false, false, "")
	s.CompleteSpokenSlot()
	checkSlots(t, s)
}

// The frames a word produces, and what the queue looks like after.
func TestProcessWordBasicShapes(t *testing.T) {
	t.Run("a word that does not finish the unit gives a word and a progress frame", func(t *testing.T) {
		s := NewAggregatedFrameSequencer("test", false)
		s.RegisterSpoken(seqSpoken("hello world", ""), "ctx1", "hello world", true, true, false, "")
		s.RegisterSkipped(skipped("code"), "ctx2", "")
		out := s.ProcessWord("hello", 10, "ctx1", false)
		if len(out) != 2 {
			t.Fatalf("got %d frames, want 2", len(out))
		}
		if _, ok := out[0].(*frames.TTSTextFrame); !ok {
			t.Fatalf("first frame is %T, want the word", out[0])
		}
		if _, ok := out[1].(*frames.AggregatedTextProgressFrame); !ok {
			t.Fatalf("second frame is %T, want the progress", out[1])
		}
	})

	t.Run("the word finishing the unit gives a word, a progress frame and what waited", func(t *testing.T) {
		s := NewAggregatedFrameSequencer("test", false)
		s.RegisterSpoken(seqSpoken("hello", ""), "ctx1", "hello", true, true, false, "")
		code := skipped("code")
		s.RegisterSkipped(code, "ctx2", "")
		out := s.ProcessWord("hello", 50, "ctx1", false)
		if len(out) != 3 {
			t.Fatalf("got %d frames, want 3", len(out))
		}
		if _, ok := out[0].(*frames.TTSTextFrame); !ok {
			t.Fatalf("first frame is %T, want the word", out[0])
		}
		if _, ok := out[1].(*frames.AggregatedTextProgressFrame); !ok {
			t.Fatalf("second frame is %T, want the progress", out[1])
		}
		if out[2] != frames.Frame(code) {
			t.Fatal("the third frame is not the frame that waited")
		}
	})

	t.Run("an unnamed word completes the unit waiting for it", func(t *testing.T) {
		s := NewAggregatedFrameSequencer("test", false)
		s.RegisterSpoken(seqSpoken("hello", ""), "ctx1", "hello", true, true, false, "")
		ws := seqWords(s.ProcessWord("hello", 1, "", false))
		if len(ws) != 1 || ws[0].Text != "hello" || ws[0].ContextID != "ctx1" {
			t.Fatalf("words = %+v, want hello on ctx1", ws)
		}
		checkSlots(t, s)
	})
}

// Both halves of a token straddling two units name the context they were
// spoken on.
func TestProcessWordOverflowStaysWithinContext(t *testing.T) {
	s := NewAggregatedFrameSequencer("test", false)
	s.RegisterSpoken(seqSpoken("abc", ""), "ctx1", "abc", true, true, false, "")
	s.RegisterSpoken(seqSpoken("def", ""), "ctx1", "def", true, true, false, "")
	ws := seqWords(s.ProcessWord("abcdef", 100, "ctx1", false))
	if len(ws) < 2 {
		t.Fatalf("got %d words, want both halves", len(ws))
	}
	if ws[0].ContextID != "ctx1" || ws[1].ContextID != "ctx1" {
		t.Fatalf("contexts = %q, %q, want ctx1 for both", ws[0].ContextID, ws[1].ContextID)
	}
}

// Words that carry their own spacing get no space put before them, so the
// remainder of a closed-out slot keeps the space it starts with.
func TestForceCompleteRemainderKeepsItsSpaceWhenWordsCarrySpacing(t *testing.T) {
	const sentence = "สวัสดีค่ะ คุณต้องการอะไรคะ"
	s := NewAggregatedFrameSequencer("test", false)
	s.RegisterSpoken(seqSpoken(sentence, ""), "ctx1", sentence, true, true, true, "")
	out := s.ProcessWord("สวัสดีค่ะ", 10, "ctx1", true)
	out = append(out, s.ForceComplete("ctx1", 50, true)...) // the rest never arrives

	if got, want := seqWordTexts(out), []string{"สวัสดีค่ะ", " คุณต้องการอะไรคะ"}; !slices.Equal(got, want) {
		t.Fatalf("words = %q, want %q", got, want)
	}
	if got := seqContext(out, false); got != sentence {
		t.Fatalf("the context assembles to %q, want %q", got, sentence)
	}
}

// A provider that does not repeat the punctuation the word before carried:
// every word after the comma is attributed to the slot.
func TestWordsAfterUnrepeatedPunctuation(t *testing.T) {
	const sentence = "Yeah, I can do that. "
	words := []string{"Yeah", "I", "can", "do", "that"}
	setup := func() *AggregatedFrameSequencer {
		s := NewAggregatedFrameSequencer("test", false)
		s.RegisterSpoken(seqSpoken(sentence, sentence), "ctx1", sentence, true, true, false, "")
		return s
	}

	t.Run("every word is attributed to the slot", func(t *testing.T) {
		s := setup()
		var out []frames.Frame
		for _, w := range words {
			out = append(out, s.ProcessWord(w, 10, "ctx1", false)...)
		}
		if got := seqWordTexts(out); !slices.Equal(got, words) {
			t.Fatalf("words = %q, want %q", got, words)
		}
		for _, w := range seqWords(out) {
			if w.RawText == "" {
				t.Fatalf("%q was not attributed to the slot", w.Text)
			}
		}
	})

	t.Run("force-complete has nothing left to emit", func(t *testing.T) {
		s := setup()
		for _, w := range words {
			s.ProcessWord(w, 10, "ctx1", false)
		}
		if out := s.ForceComplete("ctx1", 20, true); len(out) != 0 {
			t.Fatalf("force-complete emitted %d frames, want none", len(out))
		}
	})
}

// One sentence tokenized the many ways providers report it, merged as the
// service merges punctuation tokens. The context always reassembles the
// sentence.
func TestTokenizationShapeResilience(t *testing.T) {
	const sentence = "Yeah, I can do that. "
	shapes := []struct {
		name  string
		words []string
	}{
		{"punctuation omitted entirely", []string{"Yeah", "I", "can", "do", "that"}},
		{"punctuation attached to word", []string{"Yeah,", "I", "can", "do", "that."}},
		{"tokens carry leading spaces", []string{"Yeah,", " I", " can", " do", " that."}},
		{"tokens carry trailing spaces", []string{"Yeah, ", "I ", "can ", "do ", "that. "}},
		{"punctuation as its own token", []string{"Yeah", ",", "I", "can", "do", "that", "."}},
		{"punctuation leads next token", []string{"Yeah", ", I", "can", "do", "that", "."}},
		{"lowercased by provider", []string{"yeah", "i", "can", "do", "that"}},
		{"uppercased by provider", []string{"YEAH", "I", "CAN", "DO", "THAT"}},
		{"trailing period only", []string{"Yeah", "I", "can", "do", "that."}},
	}
	for _, shape := range shapes {
		t.Run(shape.name, func(t *testing.T) {
			s := NewAggregatedFrameSequencer("test", false)
			s.RegisterSpoken(seqSpoken(sentence, sentence), "ctx1", sentence, true, true, false, "")
			timings := make([]WordTiming, 0, len(shape.words))
			for _, w := range shape.words {
				timings = append(timings, WordTiming{Word: w})
			}
			var out []frames.Frame
			for _, w := range MergePunctTokens(timings) {
				out = append(out, s.ProcessWord(w.Word, 10, "ctx1", false)...)
			}
			out = append(out, s.ForceComplete("ctx1", 20, true)...)
			if got := seqContext(out, false); got != "Yeah, I can do that." {
				t.Fatalf("context = %q, want %q", got, "Yeah, I can do that.")
			}
		})
	}
}

// A service forwarding raw tokens, so a mark reaches the sequencer on its own,
// after the word it trails already carried it into the context.
func TestPunctuationTokensWithoutPreMerge(t *testing.T) {
	run := func(text string, tokens ...string) []frames.Frame {
		s := NewAggregatedFrameSequencer("test", false)
		s.RegisterSpoken(seqSpoken(text, text), "ctx1", text, true, true, false, "")
		var out []frames.Frame
		for _, w := range tokens {
			out = append(out, s.ProcessWord(w, 10, "ctx1", false)...)
		}
		return out
	}

	t.Run("the mark reaches the context once", func(t *testing.T) {
		out := run("Yeah, I can help", "Yeah", ",", "I", "can", "help")
		if got := seqContext(out, true); got != "Yeah, I can help" {
			t.Fatalf("context = %q", got)
		}
	})

	t.Run("the mark is still emitted as a word", func(t *testing.T) {
		out := run("Yeah, I can help", "Yeah", ",", "I", "can", "help")
		if got, want := seqWordTexts(out), []string{"Yeah", ",", "I", "can", "help"}; !slices.Equal(got, want) {
			t.Fatalf("words = %q, want %q", got, want)
		}
	})

	t.Run("a mark carrying its own spacing", func(t *testing.T) {
		const text = "hello world! How are you"
		out := run(text, "hello", " world", "! ", "How", " are", " you")
		if got := seqContext(out, true); got != text {
			t.Fatalf("context = %q, want %q", got, text)
		}
	})

	t.Run("a symbol the text spells differently", func(t *testing.T) {
		const text = "Step one → step two"
		out := run(text, "Step", "one", "-", "step", "two")
		if got := seqContext(out, true); got != text {
			t.Fatalf("context = %q, want %q", got, text)
		}
	})
}

// Clearing empties the queue and the live contexts.
func TestClearEmptiesTheState(t *testing.T) {
	t.Run("the slots", func(t *testing.T) {
		s := NewAggregatedFrameSequencer("test", false)
		s.RegisterSpoken(seqSpoken("hello", ""), "ctx1", "hello", true, true, false, "")
		s.RegisterSkipped(skipped("code"), "ctx2", "")
		s.Clear()
		checkSlots(t, s)
	})

	t.Run("the live contexts", func(t *testing.T) {
		s := NewAggregatedFrameSequencer("test", false)
		s.RegisterSpoken(seqSpoken("hello", ""), "ctx1", "hello", true, true, false, "")
		s.Clear()
		if len(s.contextAppend) != 0 {
			t.Fatalf("live contexts = %v, want none", s.contextAppend)
		}
	})
}

// Scripts written without spaces: Korean word by word, Japanese and Chinese in
// merged groups.
func TestSequencerCJKLanguages(t *testing.T) {
	completes := func(t *testing.T, sentence string, words ...string) {
		t.Helper()
		s := NewAggregatedFrameSequencer("test", false)
		s.RegisterSpoken(seqSpoken(sentence, ""), "ctx1", sentence, true, true, false, "")
		code := skipped("[code]")
		s.RegisterSkipped(code, "ctx2", "")
		for _, w := range words[:len(words)-1] {
			if slices.Contains(s.ProcessWord(w, 100, "ctx1", false), frames.Frame(code)) {
				t.Fatalf("the skipped frame went out on %q, before the last word", w)
			}
		}
		if !slices.Contains(s.ProcessWord(words[len(words)-1], 200, "ctx1", false), frames.Frame(code)) {
			t.Fatal("the skipped frame did not go out on the last word")
		}
	}
	remainder := func(t *testing.T, sentence, first, want string) {
		t.Helper()
		s := NewAggregatedFrameSequencer("test", false)
		s.RegisterSpoken(seqSpoken(sentence, ""), "ctx1", sentence, true, true, false, "")
		s.ProcessWord(first, 10, "ctx1", false)
		ws := seqWords(s.ForceComplete("ctx1", 50, true))
		if len(ws) != 1 || ws[0].Text != want {
			t.Fatalf("remainder = %q, want %q", seqWordTexts(s.ForceComplete("ctx1", 50, true)), want)
		}
		if pts, _ := ws[0].PTS(); pts != 50 {
			t.Fatalf("remainder at %d, want 50", pts)
		}
	}

	t.Run("Korean word by word completes the slot and releases what waited", func(t *testing.T) {
		completes(t, "저는 여러분의 AI 어시스턴트입니다.", "저는", "여러분의", "AI", "어시스턴트입니다.")
	})
	t.Run("Korean, closing out emits the rest", func(t *testing.T) {
		remainder(t, "저는 여러분의 AI 어시스턴트입니다.", "저는", "여러분의 AI 어시스턴트입니다.")
	})
	t.Run("Japanese groups complete the slot", func(t *testing.T) {
		completes(t, "こんにちは、私はあなたの", "こんにちは、私", "はあなたの")
	})
	t.Run("Japanese, closing out emits the rest", func(t *testing.T) {
		remainder(t, "こんにちは、私はあなたの", "こんにちは、私", "はあなたの")
	})
	t.Run("Chinese groups complete the slot", func(t *testing.T) {
		completes(t, "你好，我是你的智能", "你好，我是", "你的智能")
	})
	t.Run("Chinese, closing out emits the rest", func(t *testing.T) {
		remainder(t, "你好，我是你的智能", "你好，我是", "你的智能")
	})
}

// A slot registered as carrying its own spacing assembles without spaces put
// between its words.
func TestCJKContextAssembly(t *testing.T) {
	chunks := func(t *testing.T, sentence string, ifs bool, words ...string) string {
		t.Helper()
		s := NewAggregatedFrameSequencer("test", false)
		s.RegisterSpoken(seqSpoken(sentence, ""), "ctx1", sentence, true, true, ifs, "")
		var out []frames.Frame
		for i, w := range words {
			out = append(out, s.ProcessWord(w, int64(100*(i+1)), "ctx1", false)...)
		}
		return seqSpokenContext(out)
	}

	t.Run("Japanese chunks", func(t *testing.T) {
		const sentence = "どんなことでも気軽に相談してくださいね。"
		if got := chunks(t, sentence, true, "どんなことでも気", "軽に相談してくださいね。"); got != sentence {
			t.Fatalf("context = %q, want %q", got, sentence)
		}
	})

	t.Run("Chinese chunks", func(t *testing.T) {
		const sentence = "你好，我是你的智能助手。"
		if got := chunks(t, sentence, true, "你好，我是", "你的智能助手。"); got != sentence {
			t.Fatalf("context = %q, want %q", got, sentence)
		}
	})

	t.Run("English words still get spaces", func(t *testing.T) {
		if got := chunks(t, "Hello world.", false, "Hello", "world."); got != "Hello world." {
			t.Fatalf("context = %q", got)
		}
	})

	t.Run("closing out keeps the slot's spacing", func(t *testing.T) {
		const sentence = "こんにちは、私はあなたの"
		s := NewAggregatedFrameSequencer("test", false)
		s.RegisterSpoken(seqSpoken(sentence, ""), "ctx1", sentence, true, true, true, "")
		s.ProcessWord("こんにちは、私", 10, "ctx1", false)
		ws := seqWords(s.ForceComplete("ctx1", 50, true))
		if len(ws) != 1 || !ws[0].IncludesInterFrameSpaces {
			t.Fatalf("remainder = %+v, want one frame carrying its own spacing", ws)
		}
	})
}

// The progress frame paired with each word.
func TestAggregatedTextProgressFrame(t *testing.T) {
	t.Run("it is emitted alongside the word", func(t *testing.T) {
		s := NewAggregatedFrameSequencer("test", false)
		source := seqSpoken("hello", "")
		s.RegisterSpoken(source, "ctx1", "hello", true, true, false, "")
		p := seqProgress(s.ProcessWord("hello", 100, "ctx1", false))
		if len(p) != 1 {
			t.Fatalf("got %d progress frames, want 1", len(p))
		}
		pts, _ := p[0].PTS()
		if p[0].Text != "hello" || p[0].TextType != frames.TextTypeSentence ||
			p[0].AccumulatedText != "hello" || p[0].RemainingText != "" ||
			p[0].ContextID != "ctx1" || p[0].SegmentID != source.ID() || pts != 100 {
			t.Fatalf("progress = %+v (pts %d)", p[0], pts)
		}
	})

	t.Run("midway it splits the text", func(t *testing.T) {
		s := NewAggregatedFrameSequencer("test", false)
		s.RegisterSpoken(seqSpoken("hello world", ""), "ctx1", "hello world", true, true, false, "")
		checkProgress(t, s.ProcessWord("hello", 10, "ctx1", false), "hello", " world")
	})

	cardSeq := func() *AggregatedFrameSequencer {
		s := NewAggregatedFrameSequencer("test", false)
		s.RegisterSpoken(seqSpoken("4111 1111 1111 1111", "<card>4111 1111 1111 1111</card>"), "ctx1",
			"<spell>4111 1111 1111 1111</spell>", true, true, false, "")
		return s
	}

	t.Run("it reports the user-facing text, not the text sent", func(t *testing.T) {
		checkProgress(t, cardSeq().ProcessWord("4111", 10, "ctx1", false), "4111", " 1111 1111 1111")
	})

	frenchSteps := []struct{ word, acc, rem string }{
		{"Comment", "Comment", " ça va ?"},
		{"ça", "Comment ça", " va ?"},
		{"va", "Comment ça va", " ?"},
		{"?", "Comment ça va ?", ""},
	}

	t.Run("French, a question mark set off by a space, word by word", func(t *testing.T) {
		s := NewAggregatedFrameSequencer("test", false)
		s.RegisterSpoken(seqSpoken("Comment ça va ?", ""), "ctx1", "Comment ça va ?", true, true, false, "")
		for _, st := range frenchSteps {
			out := s.ProcessWord(st.word, 10, "ctx1", false)
			if got := seqWordTexts(out); !slices.Equal(got, []string{st.word}) {
				t.Fatalf("words = %q, want %q", got, st.word)
			}
			checkProgress(t, out, st.acc, st.rem)
		}
		checkSlots(t, s)
	})

	t.Run("French, the same sentence twice", func(t *testing.T) {
		const sentence = "Comment ça va ?"
		s := NewAggregatedFrameSequencer("test", false)
		s.RegisterSpoken(seqSpoken(sentence, ""), "ctx1", sentence, true, true, false, "")
		s.RegisterSpoken(seqSpoken(sentence, ""), "ctx2", sentence, true, true, false, "")
		for i, ctx := range []string{"ctx1", "ctx2"} {
			for _, st := range frenchSteps {
				out := s.ProcessWord(st.word, int64(10*(i+1)), ctx, false)
				ws := seqWords(out)
				if got := seqWordTexts(out); !slices.Equal(got, []string{st.word}) {
					t.Fatalf("%s: words = %q, want %q", ctx, got, st.word)
				}
				for _, w := range ws {
					if w.ContextID != ctx {
						t.Fatalf("%s: word on context %q", ctx, w.ContextID)
					}
				}
				checkProgress(t, out, st.acc, st.rem)
				if p := seqProgress(out); p[0].ContextID != ctx {
					t.Fatalf("%s: progress on context %q", ctx, p[0].ContextID)
				}
			}
			if want := 1 - i; len(s.slots) != want {
				t.Fatalf("after %s, %d slots, want %d", ctx, len(s.slots), want)
			}
		}
	})

	t.Run("a card number group by group", func(t *testing.T) {
		s := cardSeq()
		for _, st := range []struct{ word, acc, rem string }{
			{"4111", "4111", " 1111 1111 1111"},
			{"1111", "4111 1111", " 1111 1111"},
			{"1111", "4111 1111 1111", " 1111"},
			{"1111", "4111 1111 1111 1111", ""},
		} {
			checkProgress(t, s.ProcessWord(st.word, 10, "ctx1", false), st.acc, st.rem)
		}
	})
}

// A transform that changes what is spoken ("$5," read as "five dollars,"), as
// the sequencer reports it.
func TestVoiceFormattingTransforms(t *testing.T) {
	setup := func() *AggregatedFrameSequencer {
		s := NewAggregatedFrameSequencer("test-billing", false)
		s.RegisterSpoken(seqSpoken(billingUserFacing, billingUserFacing), "ctx1", billingTTS, true, true, false, "")
		return s
	}
	advance := func(s *AggregatedFrameSequencer, words ...string) {
		for _, w := range words {
			s.ProcessWord(w, 10, "ctx1", false)
		}
	}
	oneWord := func(t *testing.T, out []frames.Frame) *frames.TTSTextFrame {
		t.Helper()
		ws := seqWords(out)
		if len(ws) != 1 {
			t.Fatalf("got %d words, want 1", len(ws))
		}
		return ws[0]
	}

	t.Run("words before it go to the context", func(t *testing.T) {
		s := setup()
		for _, w := range []string{"Your", "balance", "is"} {
			if ws := seqWords(s.ProcessWord(w, 10, "ctx1", false)); !ws[0].AppendToContext {
				t.Fatalf("%q kept out of the context", w)
			}
		}
	})

	t.Run("a word inside it is kept out of the context", func(t *testing.T) {
		s := setup()
		advance(s, "Your", "balance", "is")
		if oneWord(t, s.ProcessWord("five", 20, "ctx1", false)).AppendToContext {
			t.Fatal("the word inside the transform goes to the context")
		}
	})

	t.Run("the word completing it goes to the context", func(t *testing.T) {
		s := setup()
		advance(s, "Your", "balance", "is", "five")
		if !oneWord(t, s.ProcessWord("dollars,", 30, "ctx1", false)).AppendToContext {
			t.Fatal("the completing word is kept out of the context")
		}
	})

	t.Run("words after it go to the context", func(t *testing.T) {
		s := setup()
		advance(s, "Your", "balance", "is", "five", "dollars,")
		if !seqWords(s.ProcessWord("due", 40, "ctx1", false))[0].AppendToContext {
			t.Fatal("the word after the transform is kept out of the context")
		}
	})

	t.Run("a word inside it carries no original text", func(t *testing.T) {
		s := setup()
		advance(s, "Your", "balance", "is")
		if raw := seqWords(s.ProcessWord("five", 20, "ctx1", false))[0].RawText; raw != "" {
			t.Fatalf("original text = %q, want none", raw)
		}
	})

	t.Run("the word completing it carries the original", func(t *testing.T) {
		s := setup()
		advance(s, "Your", "balance", "is", "five")
		if raw := seqWords(s.ProcessWord("dollars,", 30, "ctx1", false))[0].RawText; raw != "$5," {
			t.Fatalf("original text = %q, want %q", raw, "$5,")
		}
	})

	t.Run("no progress inside it", func(t *testing.T) {
		s := setup()
		advance(s, "Your", "balance", "is")
		if p := seqProgress(s.ProcessWord("five", 20, "ctx1", false)); len(p) != 0 {
			t.Fatalf("got %d progress frames inside the transform", len(p))
		}
	})

	t.Run("progress jumps when it completes", func(t *testing.T) {
		s := setup()
		advance(s, "Your", "balance", "is", "five")
		p := seqProgress(s.ProcessWord("dollars,", 30, "ctx1", false))
		if len(p) != 1 || p[0].AccumulatedText != "Your balance is $5," {
			t.Fatalf("progress = %+v", p)
		}
	})

	t.Run("what is left after it", func(t *testing.T) {
		s := setup()
		advance(s, "Your", "balance", "is", "five")
		p := seqProgress(s.ProcessWord("dollars,", 30, "ctx1", false))
		if len(p) != 1 || !strings.HasPrefix(p[0].RemainingText, " due on 3/15.") {
			t.Fatalf("progress = %+v", p)
		}
	})

	t.Run("the whole sentence empties the queue", func(t *testing.T) {
		s := setup()
		advance(s, billingWords...)
		checkSlots(t, s)
	})

	t.Run("closing out inside it emits the text still to send", func(t *testing.T) {
		s := setup()
		advance(s, "Your", "balance", "is", "five")
		w := oneWord(t, s.ForceComplete("ctx1", 99, true))
		if !contains(w.Text, "dollars,") {
			t.Fatalf("remainder = %q, want it to hold %q", w.Text, "dollars,")
		}
	})

	t.Run("closing out after it emits the rest", func(t *testing.T) {
		s := setup()
		advance(s, "Your", "balance", "is", "five", "dollars,", "due", "on")
		w := oneWord(t, s.ForceComplete("ctx1", 99, true))
		if !contains(w.Text, "3/15.") || !contains(w.Text, "555-1234.") {
			t.Fatalf("remainder = %q", w.Text)
		}
	})
}

// Streaming: tokens are put back together into sentences, and a slot appears
// only once a boundary is confirmed.
func TestRegisterSpokenStreamingSlots(t *testing.T) {
	t.Run("streamed tokens promote as a sentence", func(t *testing.T) {
		s := NewAggregatedFrameSequencer("test", true)
		for _, tok := range []string{"Hi", " there", "!"} {
			s.RegisterSpoken(frames.NewAggregatedTextFrame(tok, frames.TextTypeToken), "ctx1", tok, true, true, false, "")
		}
		s.Finalize("ctx1")
		if len(s.slots) == 0 || s.slots[0].frame.TextType != frames.TextTypeSentence {
			t.Fatalf("slots = %q, want one sentence", seqSlotTexts(s))
		}
	})

	t.Run("tokens mid-sentence promote nothing", func(t *testing.T) {
		s := NewAggregatedFrameSequencer("test", true)
		seqStream(s, "ctx1", "Hi", " there")
		checkSlots(t, s)
	})

	t.Run("a terminal token alone promotes nothing", func(t *testing.T) {
		s := NewAggregatedFrameSequencer("test", true)
		seqStream(s, "ctx1", "Hi", " there", "!")
		checkSlots(t, s)
	})

	t.Run("the next sentence's token promotes the one before", func(t *testing.T) {
		s := NewAggregatedFrameSequencer("test", true)
		seqStream(s, "ctx1", "Hi", " there", "!", " How")
		checkSlots(t, s, "Hi there!")
		if s.slots[0].tracker == nil || s.slots[0].frame.TextType != frames.TextTypeSentence {
			t.Fatal("the promoted slot is not a tracked sentence")
		}
	})

	t.Run("the tokens' spacing is not the slot's", func(t *testing.T) {
		s := NewAggregatedFrameSequencer("test", true)
		seqStream(s, "ctx1", "Hi", " there", "!", " How")
		if s.slots[0].includesInterFrame {
			t.Fatal("the promoted slot says its words carry their own spacing")
		}
		out := s.ProcessWord("Hi", 10, "ctx1", false)
		out = append(out, s.ProcessWord("there!", 20, "ctx1", false)...)
		if got := seqSpokenContext(out); got != "Hi there!" {
			t.Fatalf("context = %q", got)
		}
	})

	t.Run("each sentence promotes on its own", func(t *testing.T) {
		s := NewAggregatedFrameSequencer("test", true)
		seqStream(s, "ctx1", "Hi", " there", "!", " How", " are", " you", "?")
		checkSlots(t, s, "Hi there!")
		s.Finalize("ctx1")
		checkSlots(t, s, "Hi there!", " How are you?")
	})

	t.Run("a transform survives the promotion", func(t *testing.T) {
		s := NewAggregatedFrameSequencer("test", true)
		for _, tok := range []struct{ tts, text string }{{"five dollars", "$5"}, {".", "."}, {" Ok", " Ok"}} {
			s.RegisterSpoken(seqSpoken(tok.text, ""), "ctx1", tok.tts, true, true, false, "")
		}
		checkSlots(t, s, "$5.")
		if ws := seqWordTexts(s.ProcessWord("five", 10, "ctx1", false)); len(ws) == 0 || ws[0] != "five" {
			t.Fatalf("words = %q, want five first", ws)
		}
	})

	t.Run("without tracking, tokens still group into sentences", func(t *testing.T) {
		s := NewAggregatedFrameSequencer("test", true)
		s.RegisterSpoken(seqSpoken("Hi", ""), "ctx1", "Hi", true, false, false, "")
		checkSlots(t, s)
		var out []frames.Frame
		for _, tok := range []string{" there", "!", " How"} {
			out = append(out, s.RegisterSpoken(seqSpoken(tok, ""), "ctx1", tok, true, false, false, "")...)
		}
		checkSlots(t, s)
		aggs := seqAggs(out)
		if len(aggs) != 1 || aggs[0].Text != "Hi there!" || !aggs[0].WillBeSpoken || aggs[0].AppendToContext {
			t.Fatalf("sentence frames = %+v", aggs)
		}
		ws := seqWords(out)
		if len(ws) != 1 || ws[0].Text != "Hi there!" || !ws[0].WillBeSpoken || !ws[0].AppendToContext {
			t.Fatalf("word frames = %+v", ws)
		}
	})
}

// Streaming: a word arriving before its sentence is promoted waits for it.
func TestRegisterSpokenBufferedWordState(t *testing.T) {
	t.Run("a word for a pending sentence is buffered", func(t *testing.T) {
		s := NewAggregatedFrameSequencer("test", true)
		seqStream(s, "ctx1", "Hi", " there")
		if out := s.ProcessWord("Hi", 10, "ctx1", false); len(out) != 0 {
			t.Fatalf("got %d frames, want none", len(out))
		}
		if len(s.buffered) != 1 {
			t.Fatalf("buffered %d words, want 1", len(s.buffered))
		}
	})

	t.Run("a word still unmatched after one promotion waits again", func(t *testing.T) {
		s := NewAggregatedFrameSequencer("test", true)
		seqStream(s, "ctx1", "Hi", " there", "!", " How")
		if len(s.slots) != 1 {
			t.Fatalf("%d slots, want 1", len(s.slots))
		}
		if out := s.ProcessWord("How", 5, "ctx1", false); len(out) != 0 {
			t.Fatalf("got %d frames, want none", len(out))
		}
		if len(s.buffered) != 1 {
			t.Fatalf("buffered %d words, want 1", len(s.buffered))
		}
		s.ProcessWord("Hi", 10, "ctx1", false)
		s.ProcessWord("there!", 20, "ctx1", false)
		checkSlots(t, s)
		if !slices.Contains(seqWordTexts(s.Finalize("ctx1")), "How") {
			t.Fatal("the buffered word was not replayed")
		}
	})

	t.Run("without streaming nothing is buffered", func(t *testing.T) {
		s := NewAggregatedFrameSequencer("test", false)
		s.RegisterSpoken(seqSpoken("hello world", ""), "ctx1", "hello world", true, true, false, "")
		if out := s.ProcessWord("zzz", 5, "ctx1", false); len(out) != 0 {
			t.Fatalf("got %d frames, want none", len(out))
		}
		if len(s.buffered) != 0 {
			t.Fatalf("buffered %d words, want none", len(s.buffered))
		}
	})
}

// A skipped frame finalizes the pending sentence first.
func TestRegisterSkippedFinalizesFirst(t *testing.T) {
	t.Run("the pending sentence takes a slot ahead of it", func(t *testing.T) {
		s := NewAggregatedFrameSequencer("test", true)
		seqStream(s, "ctx1", "Hi", " there")
		code := skipped("code")
		s.RegisterSkipped(code, "ctx1", "")
		if len(s.slots) != 2 || !s.slots[0].spoken || s.slots[0].frame.Text != "Hi there" ||
			s.slots[1].spoken || s.slots[1].frame != code {
			t.Fatalf("slots = %q", seqSlotTexts(s))
		}
	})

	t.Run("it waits until the sentence is spoken", func(t *testing.T) {
		s := NewAggregatedFrameSequencer("test", true)
		seqStream(s, "ctx1", "Hi", " there")
		code := skipped("code")
		if slices.Contains(s.RegisterSkipped(code, "ctx1", ""), frames.Frame(code)) {
			t.Fatal("the skipped frame went out ahead of the sentence")
		}
		out := s.ProcessWord("Hi", 10, "ctx1", false)
		out = append(out, s.ProcessWord("there", 20, "ctx1", false)...)
		if !slices.Contains(out, frames.Frame(code)) {
			t.Fatal("the skipped frame did not go out once the sentence was spoken")
		}
	})
}

// Finalizing at the end of the turn promotes what is pending.
func TestFinalizeEndOfTurn(t *testing.T) {
	t.Run("a sentence with no terminal punctuation is promoted", func(t *testing.T) {
		s := NewAggregatedFrameSequencer("test", true)
		seqStream(s, "ctx1", "Hi", " there")
		checkSlots(t, s)
		out := s.Finalize("ctx1")
		if len(out) != 1 {
			t.Fatalf("got %d frames, want the sentence", len(out))
		}
		a, ok := out[0].(*frames.AggregatedTextFrame)
		if !ok || a.Text != "Hi there" || !a.WillBeSpoken {
			t.Fatalf("frame = %+v", out[0])
		}
		checkSlots(t, s, "Hi there")
	})

	t.Run("with nothing pending it does nothing", func(t *testing.T) {
		s := NewAggregatedFrameSequencer("test", true)
		if out := s.Finalize("ctx1"); len(out) != 0 {
			t.Fatalf("got %d frames", len(out))
		}
		checkSlots(t, s)
	})

	t.Run("without streaming it does nothing", func(t *testing.T) {
		if out := NewAggregatedFrameSequencer("test", false).Finalize("ctx1"); len(out) != 0 {
			t.Fatalf("got %d frames", len(out))
		}
	})

	t.Run("whitespace alone takes no slot", func(t *testing.T) {
		s := NewAggregatedFrameSequencer("test", true)
		seqStream(s, "ctx1", "   ")
		if out := s.Finalize("ctx1"); len(out) != 0 {
			t.Fatalf("got %d frames", len(out))
		}
		checkSlots(t, s)
	})

	t.Run("the words then drain the slot", func(t *testing.T) {
		s := NewAggregatedFrameSequencer("test", true)
		seqStream(s, "ctx1", "Hi", " there")
		s.Finalize("ctx1")
		s.ProcessWord("Hi", 10, "ctx1", false)
		s.ProcessWord("there", 20, "ctx1", false)
		checkSlots(t, s)
	})

	t.Run("the context stays live for the words still to come", func(t *testing.T) {
		s := NewAggregatedFrameSequencer("test", true)
		seqStream(s, "ctx1", "Hi", " there")
		s.Finalize("ctx1")
		if !slices.Contains(seqWordTexts(s.ProcessWord("Hi", 10, "ctx1", false)), "Hi") {
			t.Fatal("the word was dropped")
		}
	})

	t.Run("it is per context", func(t *testing.T) {
		s := NewAggregatedFrameSequencer("test", true)
		seqStream(s, "ctx1", "Hello")
		seqStream(s, "ctx2", "World")
		s.Finalize("ctx1")
		checkSlots(t, s, "Hello")
		s.Finalize("ctx2")
		checkSlots(t, s, "Hello", "World")
	})
}

// A context closed mid-sentence finalizes its pending sentence, so the words of
// the prefix already heard land on a slot.
func TestFinalizeRescuesMidSentencePrefix(t *testing.T) {
	t.Run("a word after finalizing reports progress", func(t *testing.T) {
		s := NewAggregatedFrameSequencer("test", true)
		seqStream(s, "ctx1", "Hi", " there")
		checkSlots(t, s)
		s.Finalize("ctx1")
		out := s.ProcessWord("Hi", 10, "ctx1", false)
		if !slices.Contains(seqWordTexts(out), "Hi") {
			t.Fatal("the word was not emitted")
		}
		p := seqProgress(out)
		if len(p) != 1 || p[0].AccumulatedText != "Hi" {
			t.Fatalf("progress = %+v", p)
		}
	})

	t.Run("without finalizing the word waits", func(t *testing.T) {
		s := NewAggregatedFrameSequencer("test", true)
		seqStream(s, "ctx1", "Hi", " there")
		checkSlots(t, s)
		if out := s.ProcessWord("Hi", 10, "ctx1", false); len(out) != 0 {
			t.Fatalf("got %d frames, want none", len(out))
		}
		if len(s.buffered) != 1 {
			t.Fatalf("buffered %d words, want 1", len(s.buffered))
		}
	})
}

// Two contexts in flight at once do not bleed into each other.
func TestConcurrentContexts(t *testing.T) {
	t.Run("pending sentences stay apart", func(t *testing.T) {
		s := NewAggregatedFrameSequencer("test", true)
		seqStream(s, "ctx1", "Comment", " ça")
		seqStream(s, "ctx2", "Bom", " jour")
		a1 := seqAggs(s.Finalize("ctx1"))
		if len(a1) != 1 || a1[0].Text != "Comment ça" || a1[0].ContextID != "ctx1" {
			t.Fatalf("first = %+v", a1)
		}
		a2 := seqAggs(s.Finalize("ctx2"))
		if len(a2) == 0 || a2[0].Text != "Bom jour" || a2[0].ContextID != "ctx2" {
			t.Fatalf("second = %+v", a2)
		}
	})

	t.Run("a word goes to its own context's slot", func(t *testing.T) {
		s := NewAggregatedFrameSequencer("test", false)
		s.RegisterSpoken(seqSpoken("hello", ""), "ctx1", "hello", true, true, false, "")
		s.RegisterSpoken(seqSpoken("world", ""), "ctx2", "world", true, true, false, "")
		ws := seqWords(s.ProcessWord("world", 10, "ctx2", false))
		if len(ws) != 1 || ws[0].Text != "world" || ws[0].ContextID != "ctx2" {
			t.Fatalf("words = %+v", ws)
		}
		if s.slots[0].contextID != "ctx1" || s.slots[0].complete {
			t.Fatal("the first context's slot was touched")
		}
	})

	t.Run("closing one out leaves the other", func(t *testing.T) {
		s := NewAggregatedFrameSequencer("test", true)
		seqStream(s, "ctx1", "Hello")
		seqStream(s, "ctx2", "World")
		s.Finalize("ctx1")
		s.Finalize("ctx2")
		if got := seqWordTexts(s.ForceComplete("ctx1", 0, true)); !slices.Equal(got, []string{"Hello"}) {
			t.Fatalf("words = %q", got)
		}
		checkSlots(t, s, "World")
	})

	t.Run("an earlier pending context is not stale", func(t *testing.T) {
		s := NewAggregatedFrameSequencer("test", true)
		seqStream(s, "ctx1", "Comment", " ça")
		seqStream(s, "ctx2", "Bom", " jour")
		if out := s.ProcessWord("Comment", 10, "ctx1", false); len(out) != 0 {
			t.Fatalf("got %d frames, want none", len(out))
		}
		if len(s.buffered) != 1 || s.buffered[0].contextID != "ctx1" {
			t.Fatalf("buffered = %+v", s.buffered)
		}
	})
}

// Clearing resets the streaming state too.
func TestClearResetsStreamingState(t *testing.T) {
	t.Run("the pending sentence is dropped", func(t *testing.T) {
		s := NewAggregatedFrameSequencer("test", true)
		seqStream(s, "ctx1", "Hi", " there")
		s.Clear()
		if out := s.Finalize("ctx1"); len(out) != 0 {
			t.Fatalf("got %d frames", len(out))
		}
		if len(s.streaming) != 0 {
			t.Fatal("streaming state remains")
		}
	})

	t.Run("the buffered words are dropped", func(t *testing.T) {
		s := NewAggregatedFrameSequencer("test", true)
		seqStream(s, "ctx1", "Hi", " there")
		s.ProcessWord("Hi", 10, "ctx1", false)
		if len(s.buffered) != 1 {
			t.Fatalf("buffered %d words, want 1", len(s.buffered))
		}
		s.Clear()
		if len(s.buffered) != 0 {
			t.Fatal("buffered words remain")
		}
	})

	t.Run("it behaves fresh afterwards", func(t *testing.T) {
		s := NewAggregatedFrameSequencer("test", true)
		seqStream(s, "ctx1", "Hi")
		s.Clear()
		seqStream(s, "ctx1", "Bye", "!", " Ok")
		checkSlots(t, s, "Bye!")
	})

	t.Run("every context in flight is wiped", func(t *testing.T) {
		s := NewAggregatedFrameSequencer("test", true)
		seqStream(s, "ctx1", "Hello")
		seqStream(s, "ctx2", "World")
		s.Finalize("ctx1")
		s.ProcessWord("World", 1, "ctx2", false)
		if len(s.buffered) != 1 {
			t.Fatalf("buffered %d words, want 1", len(s.buffered))
		}
		s.Clear()
		checkSlots(t, s)
		if len(s.streaming) != 0 || len(s.contextAppend) != 0 || len(s.buffered) != 0 {
			t.Fatal("state remains after the clear")
		}
		if out := s.ProcessWord("Hello", 2, "ctx1", false); len(out) != 0 {
			t.Fatal("a word of the first context was not dropped")
		}
		if out := s.ProcessWord("World", 2, "ctx2", false); len(out) != 0 {
			t.Fatal("a word of the second context was not dropped")
		}
		if out := s.Finalize("ctx2"); len(out) != 0 {
			t.Fatal("finalizing a wiped context promoted something")
		}
	})
}

// aggFeed feeds same-text tokens through the aggregator and returns the
// sentences it emits, as (tts, llm, user-facing) triples.
func aggFeed(p *parallelSentenceAggregator, tokens ...string) []parallelAggregation {
	var out []parallelAggregation
	for _, tok := range tokens {
		out = append(out, p.aggregate(tok, tok, tok)...)
	}
	return out
}

func ttsOf(aggs []parallelAggregation) []string {
	out := []string{}
	for _, a := range aggs {
		out = append(out, a.tts)
	}
	return out
}

// The sequencer's token to sentence grouper: a sentence is emitted only once
// the next one's first token supplies the lookahead, and the three channels
// stay aligned.
func TestParallelSentenceAggregator(t *testing.T) {
	checkTTS := func(t *testing.T, got []parallelAggregation, want ...string) {
		t.Helper()
		if want == nil {
			want = []string{}
		}
		if g := ttsOf(got); !slices.Equal(g, want) {
			t.Fatalf("sentences = %q, want %q", g, want)
		}
	}
	checkFlush := func(t *testing.T, p *parallelSentenceAggregator, want string) {
		t.Helper()
		f, ok := p.flush()
		if !ok || f.tts != want {
			t.Fatalf("flush = %q (ok=%v), want %q", f.tts, ok, want)
		}
	}

	t.Run("no boundary yields nothing", func(t *testing.T) {
		checkTTS(t, aggFeed(newParallelSentenceAggregator(""), "Hi", " there"))
	})

	t.Run("a terminal token alone emits nothing", func(t *testing.T) {
		checkTTS(t, aggFeed(newParallelSentenceAggregator(""), "Hi", " there", "!"))
	})

	t.Run("the next sentence's token confirms only the first", func(t *testing.T) {
		checkTTS(t, aggFeed(newParallelSentenceAggregator(""), "Hi", " there", "!", " How"), "Hi there!")
	})

	t.Run("each sentence of a stream comes out cleanly", func(t *testing.T) {
		p := newParallelSentenceAggregator("")
		checkTTS(t, aggFeed(p, "Hi", " there", "!", " How", " are", " you", "?"), "Hi there!")
		checkFlush(t, p, " How are you?")
	})

	t.Run("a numbered list marker stays with its item", func(t *testing.T) {
		p := newParallelSentenceAggregator("")
		checkTTS(t, aggFeed(p, "1", ".", " Take", " a", " walk", ".", "\n", "2", ".", " Read"), "1. Take a walk.")
		checkFlush(t, p, "\n2. Read")
	})

	t.Run("flush emits the trailing partial sentence", func(t *testing.T) {
		p := newParallelSentenceAggregator("")
		aggFeed(p, "Just", " a", " fragment")
		f, ok := p.flush()
		if !ok || f.userFacing != "Just a fragment" {
			t.Fatalf("flush = %+v (ok=%v)", f, ok)
		}
	})

	t.Run("flush with nothing buffered gives nothing", func(t *testing.T) {
		if _, ok := newParallelSentenceAggregator("").flush(); ok {
			t.Fatal("flush gave something")
		}
	})

	t.Run("flush with only whitespace gives nothing", func(t *testing.T) {
		p := newParallelSentenceAggregator("")
		aggFeed(p, "   ")
		if _, ok := p.flush(); ok {
			t.Fatal("flush gave something")
		}
	})

	t.Run("an interruption resets it", func(t *testing.T) {
		p := newParallelSentenceAggregator("")
		aggFeed(p, "Hi", " there")
		p.reset()
		if _, ok := p.flush(); ok {
			t.Fatal("flush gave something after the reset")
		}
		checkTTS(t, aggFeed(p, "Bye", "!", " Next"), "Bye!")
	})

	t.Run("the channels stay token-aligned under a transform", func(t *testing.T) {
		p := newParallelSentenceAggregator("")
		var out []parallelAggregation
		for _, tr := range [][3]string{{"five dollars", "$5", "$5"}, {".", ".", "."}, {" Thanks", " Thanks", " Thanks"}} {
			out = append(out, p.aggregate(tr[0], tr[1], tr[2])...)
		}
		want := []parallelAggregation{{tts: "five dollars.", llm: "$5.", userFacing: "$5."}}
		if !slices.Equal(out, want) {
			t.Fatalf("sentences = %+v, want %+v", out, want)
		}
	})

	t.Run("a coarse chunk straddling a boundary is split inside it", func(t *testing.T) {
		p := newParallelSentenceAggregator("")
		checkTTS(t, aggFeed(p, "Hey", " there! I'm your friendly assistant, here to"), "Hey there!")
		checkFlush(t, p, " I'm your friendly assistant, here to")
	})

	t.Run("one chunk with two boundaries splits both", func(t *testing.T) {
		p := newParallelSentenceAggregator("")
		checkTTS(t, aggFeed(p, "One. Two. Three"), "One.", " Two.")
		checkFlush(t, p, " Three")
	})

	t.Run("a straddling split keeps the three channels equal", func(t *testing.T) {
		p := newParallelSentenceAggregator("")
		out := p.aggregate("Hi", "Hi", "Hi")
		out = append(out, p.aggregate(" there! Next", " there! Next", " there! Next")...)
		want := []parallelAggregation{{tts: "Hi there!", llm: "Hi there!", userFacing: "Hi there!"}}
		if !slices.Equal(out, want) {
			t.Fatalf("sentences = %+v, want %+v", out, want)
		}
	})

	feedTriples := func(p *parallelSentenceAggregator, triples ...[3]string) []parallelAggregation {
		var out []parallelAggregation
		for _, tr := range triples {
			out = append(out, p.aggregate(tr[0], tr[1], tr[2])...)
		}
		return out
	}

	t.Run("diverged channels fall back to the token boundary", func(t *testing.T) {
		out := feedTriples(newParallelSentenceAggregator(""),
			[3]string{"five dollars", "$5", "$5"},
			[3]string{" spent! More", " spent! More", " spent! More"})
		want := []parallelAggregation{{tts: "five dollars", llm: "$5", userFacing: "$5"}}
		if !slices.Equal(out, want) {
			t.Fatalf("sentences = %+v, want %+v", out, want)
		}
	})

	t.Run("a diverged cut does not spoil later sentences", func(t *testing.T) {
		out := feedTriples(newParallelSentenceAggregator(""),
			[3]string{"five dollars", "$5", "$5"},
			[3]string{" spent! More", " spent! More", " spent! More"},
			[3]string{" stuff.", " stuff.", " stuff."},
			[3]string{" X", " X", " X"})
		checkTTS(t, out, "five dollars", " spent! More stuff.")
	})

	t.Run("alignment recovers after a diverged cut", func(t *testing.T) {
		out := feedTriples(newParallelSentenceAggregator(""),
			[3]string{"five dollars", "$5", "$5"},
			[3]string{" spent!", " spent!", " spent!"},
			[3]string{" Buy", " Buy", " Buy"},
			[3]string{" more! Now", " more! Now", " more! Now"})
		checkTTS(t, out, "five dollars spent!", " Buy more!")
	})
}

// A garbled word no slot recognizes is dropped, and the next good one resyncs.
func TestProcessWordResyncPorted(t *testing.T) {
	const sentence = "This is how it is supposed to work"
	threeIn := func() *AggregatedFrameSequencer {
		s := NewAggregatedFrameSequencer("test", false)
		s.RegisterSpoken(seqSpoken(sentence, sentence), "ctx1", sentence, true, true, false, "")
		for _, w := range []string{"This", "is", "how"} {
			s.ProcessWord(w, 10, "ctx1", false)
		}
		return s
	}

	t.Run("the next word resyncs and carries the text skipped", func(t *testing.T) {
		s := threeIn()
		s.ProcessWord("ity", 20, "ctx1", false)
		ws := seqWords(s.ProcessWord("ís", 30, "ctx1", false))
		if len(ws) != 1 || ws[0].Text != "it is" || ws[0].RawText != "it is" {
			t.Fatalf("words = %+v", ws)
		}
	})

	t.Run("progress follows the resync", func(t *testing.T) {
		s := threeIn()
		s.ProcessWord("ity", 20, "ctx1", false)
		checkProgress(t, s.ProcessWord("ís", 30, "ctx1", false), "This is how it is", " supposed to work")
	})

	t.Run("the slot completes and leaves force-complete nothing", func(t *testing.T) {
		s := threeIn()
		s.ProcessWord("ity", 20, "ctx1", false)
		for _, w := range []string{"ís", "supposed", "to", "work"} {
			s.ProcessWord(w, 30, "ctx1", false)
		}
		if out := s.ForceComplete("ctx1", 40, true); len(out) != 0 {
			t.Fatalf("force-complete emitted %d frames", len(out))
		}
	})

	t.Run("a word both slots could take still rebuilds both", func(t *testing.T) {
		s := NewAggregatedFrameSequencer("test", false)
		for _, text := range []string{sentence, "Is that clear?"} {
			s.RegisterSpoken(seqSpoken(text, text), "ctx1", text, true, true, false, "")
		}
		for _, w := range []string{"This", "is", "how"} {
			s.ProcessWord(w, 10, "ctx1", false)
		}
		var out []frames.Frame
		for _, w := range []string{"Is", "that", "clear?"} {
			out = append(out, s.ProcessWord(w, 20, "ctx1", false)...)
		}
		out = append(out, s.ForceComplete("ctx1", 30, true)...)
		spoken := []string{"This", "is", "how"}
		for _, w := range seqWords(out) {
			spoken = append(spoken, w.RawText)
		}
		if got, want := strings.Join(spoken, " "), sentence+" Is that clear?"; got != want {
			t.Fatalf("context = %q, want %q", got, want)
		}
	})
}

// A resync in a slot whose text sent and original both carry markup.
func TestProcessWordResyncWithMarkupPorted(t *testing.T) {
	const (
		tts        = "Call <spell>4111</spell> when it is ready"
		llm        = "Call <card>4111</card> when it is ready"
		userFacing = "Call 4111 when it is ready"
	)
	pastTheTag := func() *AggregatedFrameSequencer {
		s := NewAggregatedFrameSequencer("test", false)
		s.RegisterSpoken(seqSpoken(userFacing, llm), "ctx1", tts, true, true, false, "")
		for _, w := range []string{"Call", "4111"} {
			s.ProcessWord(w, 10, "ctx1", false)
		}
		return s
	}

	t.Run("the resync carries the skipped words into the context", func(t *testing.T) {
		s := pastTheTag()
		s.ProcessWord("whenx", 20, "ctx1", false)
		ws := seqWords(s.ProcessWord("ís", 30, "ctx1", false))
		if len(ws) != 1 || ws[0].Text != "when it is" || ws[0].RawText != "when it is" {
			t.Fatalf("words = %+v", ws)
		}
	})

	t.Run("the slot completes after the resync", func(t *testing.T) {
		s := pastTheTag()
		s.ProcessWord("whenx", 20, "ctx1", false)
		s.ProcessWord("ís", 30, "ctx1", false)
		s.ProcessWord("ready", 40, "ctx1", false)
		checkSlots(t, s)
	})
}
