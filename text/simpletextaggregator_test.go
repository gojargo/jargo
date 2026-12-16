package text_test

import (
	"slices"
	"testing"
	"unicode/utf8"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/text"
)

// These tests follow tests/test_simple_text_aggregator.py.

// streamChunks feeds s to a, size characters at a time, and returns every
// aggregation's text followed by what the final Flush returns.
func streamChunks(t *testing.T, a *text.SimpleAggregator, s string, size int) []string {
	t.Helper()
	var results []string
	for _, chunk := range chunkBy(s, size) {
		for _, agg := range a.Aggregate(chunk) {
			results = append(results, agg.Text)
		}
	}
	tail, _ := a.Flush()
	return append(results, tail.Text)
}

func aggregateTexts(a *text.SimpleAggregator, s string) []string {
	var out []string
	for _, agg := range a.Aggregate(s) {
		out = append(out, agg.Text)
	}
	return out
}

func TestSimpleTextAggregatorResetAggregations(t *testing.T) {
	a := text.NewSimpleAggregator(frames.TextTypeSentence, "")
	// No complete sentences yet.
	if got := a.Aggregate("Hello "); len(got) != 0 {
		t.Fatalf("aggregations = %+v, want none", got)
	}
	if got := a.Text().Text; got != "Hello" {
		t.Fatalf("text = %q, want %q", got, "Hello")
	}
	a.Reset()
	if got := a.Text().Text; got != "" {
		t.Fatalf("text after reset = %q, want empty", got)
	}
}

func TestSimpleTextAggregatorSimpleSentence(t *testing.T) {
	a := text.NewSimpleAggregator(frames.TextTypeSentence, "")
	// No complete sentences yet: waiting for lookahead after "!".
	if got := a.Aggregate("Hello Pipecat!"); len(got) != 0 {
		t.Fatalf("aggregations = %+v, want none", got)
	}
	agg, _ := a.Flush()
	if agg.Text != "Hello Pipecat!" || agg.Type != frames.TextTypeSentence {
		t.Fatalf("flush = %+v, want the sentence", agg)
	}
	if got := a.Text().Text; got != "" {
		t.Fatalf("text after flush = %q, want empty", got)
	}
}

func TestSimpleTextAggregatorMultipleSentences(t *testing.T) {
	a := text.NewSimpleAggregator(frames.TextTypeSentence, "")
	// The first sentence is complete: the lookahead from "H" confirmed it.
	if got := aggregateTexts(a, "Hello Pipecat! How are you?"); !slices.Equal(got, []string{"Hello Pipecat!"}) {
		t.Fatalf("aggregations = %q, want the first sentence", got)
	}
	if agg, _ := a.Flush(); agg.Text != "How are you?" {
		t.Fatalf("flush = %q, want %q", agg.Text, "How are you?")
	}
}

func TestSimpleTextAggregatorNumberedList(t *testing.T) {
	s := "1. The morning sun warmed the quiet street.\n2. Birds sang."
	want := []string{"1. The morning sun warmed the quiet street.", "\n2. Birds sang."}
	for _, size := range []int{1, 3, utf8.RuneCountInString(s)} {
		got := streamChunks(t, text.NewSimpleAggregator(frames.TextTypeSentence, ""), s, size)
		if !slices.Equal(got, want) {
			t.Errorf("chunk size %d: results = %q, want %q", size, got, want)
		}
	}
}

func TestSimpleTextAggregatorEmphasisCloser(t *testing.T) {
	s := "**Great question!** Let me explain. **Note: _this matters!_** " +
		"I loved *Oklahoma!*. It was great. _Really?_"
	want := []string{
		"**Great question!**",
		"Let me explain.",
		"**Note: _this matters!_**",
		"I loved *Oklahoma!*.",
		"It was great.",
	}
	for _, size := range []int{1, 3, utf8.RuneCountInString(s)} {
		a := text.NewSimpleAggregator(frames.TextTypeSentence, "")
		var got []string
		for _, chunk := range chunkBy(s, size) {
			got = append(got, aggregateTexts(a, chunk)...)
		}
		if !slices.Equal(got, want) {
			t.Errorf("chunk size %d: results = %q, want %q", size, got, want)
		}
		if agg, _ := a.Flush(); agg.Text != "_Really?_" {
			t.Errorf("chunk size %d: flush = %q, want %q", size, agg.Text, "_Really?_")
		}
	}
	// A marker after a space, or with no opener before it, does not hold the
	// sentence back.
	for _, c := range []struct{ text, sentence string }{
		{"**Tip:** do it. **", "**Tip:** do it."},
		{"Set my_var now!_", "Set my_var now!"},
	} {
		a := text.NewSimpleAggregator(frames.TextTypeSentence, "")
		if got := aggregateTexts(a, c.text); !slices.Equal(got, []string{c.sentence}) {
			t.Errorf("Aggregate(%q) = %q, want %q", c.text, got, c.sentence)
		}
	}
}

// $29.95 is not split at $29.
func TestSimpleTextAggregatorLookaheadDecimalNumber(t *testing.T) {
	a := text.NewSimpleAggregator(frames.TextTypeSentence, "")
	if got := a.Aggregate("Ask me for only $29.95/month."); len(got) != 0 {
		t.Fatalf("aggregations = %+v, want none", got)
	}
	if agg, _ := a.Flush(); agg.Text != "Ask me for only $29.95/month." {
		t.Fatalf("flush = %q", agg.Text)
	}
}

// Mr. Smith is not split at Mr.
func TestSimpleTextAggregatorLookaheadAbbreviation(t *testing.T) {
	a := text.NewSimpleAggregator(frames.TextTypeSentence, "")
	if got := a.Aggregate("Hello Mr. Smith."); len(got) != 0 {
		t.Fatalf("aggregations = %+v, want none", got)
	}
	if agg, _ := a.Flush(); agg.Text != "Hello Mr. Smith." {
		t.Fatalf("flush = %q", agg.Text)
	}
}

// A real sentence end is detected after lookahead.
func TestSimpleTextAggregatorLookaheadActualSentenceEnd(t *testing.T) {
	a := text.NewSimpleAggregator(frames.TextTypeSentence, "")
	if got := aggregateTexts(a, "Hello world. Next sentence"); !slices.Equal(got, []string{"Hello world."}) {
		t.Fatalf("aggregations = %q, want %q", got, "Hello world.")
	}
}

// Flush returns the sentence waiting for lookahead.
func TestSimpleTextAggregatorFlushPendingSentence(t *testing.T) {
	a := text.NewSimpleAggregator(frames.TextTypeSentence, "")
	if got := a.Aggregate("Hello world."); len(got) != 0 {
		t.Fatalf("aggregations = %+v, want none", got)
	}
	agg, ok := a.Flush()
	if !ok || agg.Text != "Hello world." {
		t.Fatalf("flush = %+v (%v), want the sentence", agg, ok)
	}
	if _, ok := a.Flush(); ok {
		t.Fatal("a second flush returned text")
	}
}

// Flush returns any text left in the buffer.
func TestSimpleTextAggregatorFlushWithNoPending(t *testing.T) {
	a := text.NewSimpleAggregator(frames.TextTypeSentence, "")
	if got := a.Aggregate("Hello"); len(got) != 0 {
		t.Fatalf("aggregations = %+v, want none", got)
	}
	agg, ok := a.Flush()
	if !ok || agg.Text != "Hello" {
		t.Fatalf("flush = %+v (%v), want %q", agg, ok, "Hello")
	}
	if got := a.Text().Text; got != "" {
		t.Fatalf("text after flush = %q, want empty", got)
	}
}

// Flush after the lookahead has already confirmed a sentence.
func TestSimpleTextAggregatorFlushAfterLookaheadConfirmed(t *testing.T) {
	a := text.NewSimpleAggregator(frames.TextTypeSentence, "")
	if got := aggregateTexts(a, "Hello. W"); !slices.Equal(got, []string{"Hello."}) {
		t.Fatalf("aggregations = %q, want %q", got, "Hello.")
	}
	if agg, _ := a.Flush(); agg.Text != "W" {
		t.Fatalf("flush = %q, want %q", agg.Text, "W")
	}
}

// Marks written inside a word stay with it while text streams in.
func TestSimpleTextAggregatorMarksInsideWords(t *testing.T) {
	for _, c := range []struct {
		text     string
		expected []string
		language string
	}{
		// Armenian question and exclamation marks sit over the stressed vowel.
		{"Ո՞վ է նա։ Ի՜նչ գեղեցիկ է։", []string{"Ո՞վ է նա։", "Ի՜նչ գեղեցիկ է։"}, "hy"},
		// The Lao cancellation mark silences the consonant it sits on.
		{"ໃຊ້ໄຟລ໌ນີ້", []string{"ໃຊ້ໄຟລ໌ນີ້"}, "lo"},
	} {
		for _, language := range []string{"", c.language} {
			for _, size := range []int{1, 3, utf8.RuneCountInString(c.text)} {
				got := streamChunks(t, text.NewSimpleAggregator(frames.TextTypeSentence, language), c.text, size)
				if !slices.Equal(got, c.expected) {
					t.Errorf("language %q, chunk size %d: results = %q, want %q", language, size, got, c.expected)
				}
			}
		}
	}
}

// Japanese sentences are split while streaming.
func TestSimpleTextAggregatorJapaneseMultipleSentences(t *testing.T) {
	a := text.NewSimpleAggregator(frames.TextTypeSentence, "")
	// The first sentence is detected when 元 arrives as lookahead after 。.
	if got := aggregateTexts(a, "こんにちは。元気ですか？"); !slices.Equal(got, []string{"こんにちは。"}) {
		t.Fatalf("aggregations = %q", got)
	}
	if agg, _ := a.Flush(); agg.Text != "元気ですか？" {
		t.Fatalf("flush = %q", agg.Text)
	}
}

// A Japanese sentence is detected with a lookahead character.
func TestSimpleTextAggregatorJapaneseSentenceWithLookahead(t *testing.T) {
	a := text.NewSimpleAggregator(frames.TextTypeSentence, "")
	if got := aggregateTexts(a, "こんにちは。元"); !slices.Equal(got, []string{"こんにちは。"}) {
		t.Fatalf("aggregations = %q", got)
	}
	if agg, _ := a.Flush(); agg.Text != "元" {
		t.Fatalf("flush = %q", agg.Text)
	}
}

// Chinese text split across several streamed tokens.
func TestSimpleTextAggregatorChineseStreamingTokens(t *testing.T) {
	a := text.NewSimpleAggregator(frames.TextTypeSentence, "")
	var all []string
	for _, token := range []string{"你好", "世界", "。", "下一", "句话", "。"} {
		all = append(all, aggregateTexts(a, token)...)
	}
	// The first sentence is detected when 下 arrives after 。.
	if !slices.Equal(all, []string{"你好世界。"}) {
		t.Fatalf("aggregations = %q", all)
	}
	if agg, _ := a.Flush(); agg.Text != "下一句话。" {
		t.Fatalf("flush = %q", agg.Text)
	}
}

// A single Japanese sentence with no lookahead flushes.
func TestSimpleTextAggregatorJapaneseSingleSentenceFlush(t *testing.T) {
	a := text.NewSimpleAggregator(frames.TextTypeSentence, "")
	if got := a.Aggregate("こんにちは。"); len(got) != 0 {
		t.Fatalf("aggregations = %+v, want none", got)
	}
	if agg, _ := a.Flush(); agg.Text != "こんにちは。" {
		t.Fatalf("flush = %q", agg.Text)
	}
}

// Token mode yields text immediately without buffering.
func TestSimpleTextAggregatorTokenPassthrough(t *testing.T) {
	a := text.NewSimpleAggregator(frames.TextTypeToken, "")
	got := a.Aggregate("Hello")
	if len(got) != 1 || got[0].Text != "Hello" || got[0].Type != frames.TextTypeToken {
		t.Fatalf("aggregations = %+v, want one token %q", got, "Hello")
	}
}

// Each Aggregate call in token mode yields its text independently.
func TestSimpleTextAggregatorTokenMultipleCalls(t *testing.T) {
	a := text.NewSimpleAggregator(frames.TextTypeToken, "")
	if got := aggregateTexts(a, "Hello "); !slices.Equal(got, []string{"Hello "}) {
		t.Fatalf("first call = %q", got)
	}
	if got := aggregateTexts(a, "world."); !slices.Equal(got, []string{"world."}) {
		t.Fatalf("second call = %q", got)
	}
}

// Empty text yields nothing in token mode.
func TestSimpleTextAggregatorTokenEmptyText(t *testing.T) {
	a := text.NewSimpleAggregator(frames.TextTypeToken, "")
	if got := a.Aggregate(""); len(got) != 0 {
		t.Fatalf("aggregations = %+v, want none", got)
	}
}

// Flush returns nothing in token mode, since nothing is buffered.
func TestSimpleTextAggregatorTokenFlushReturnsNone(t *testing.T) {
	a := text.NewSimpleAggregator(frames.TextTypeToken, "")
	a.Aggregate("Hello")
	if _, ok := a.Flush(); ok {
		t.Fatal("flush returned text in token mode")
	}
}
