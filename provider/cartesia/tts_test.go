package cartesia

import (
	"slices"
	"strings"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/tts"
	ttstext "github.com/gojargo/jargo/text"
	"github.com/gojargo/jargo/text/align"
)

// timedSynthesizer must satisfy tts.WordTimestamps so the base takes the
// word-aligned path when a caller opts in.
func TestTimedSynthesizerImplementsWordTimestamps(t *testing.T) {
	t.Parallel()
	var _ tts.WordTimestamps = &timedSynthesizer{synthesizer: newSynthesizer(Config{})}
}

// A plain Cartesia service must not implement the word-timestamp interface, so
// existing callers keep the unchanged behavior.
func TestPlainConfigDoesNotOptIn(t *testing.T) {
	t.Parallel()
	var s tts.Synthesizer = newSynthesizer(Config{})
	if _, ok := s.(tts.WordTimestamps); ok {
		t.Fatal("plain synthesizer must not implement tts.WordTimestamps")
	}
}

// The tokens are reported as this provider timed them, with the markup it was
// given stripped back off and anything that was only markup or spacing dropped.
// Punctuation the writing separates from its word stays a token of its own,
// which is what the text says it is.
func TestEmitWordTimingsStripsMarkupAndKeepsTokens(t *testing.T) {
	t.Parallel()
	in := &wsWordTimings{
		Words: []string{"<spell>Hello</spell>", ",", " ", "world"},
		Start: []float64{0.0, 0.4, 0.45, 0.5},
	}
	type wt struct {
		word   string
		offset float64
	}
	var got []wt
	batch, asked := normalizeWordTimings(in, false)
	for _, w := range batch {
		got = append(got, wt{w.Word, w.Offset})
	}
	if asked.IncludesInterFrameSpaces {
		t.Error("a language written with spaces was reported as carrying its own")
	}
	want := []wt{{"Hello", 0.0}, {",", 0.4}, {"world", 0.5}}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v: the markup comes off and the spacing token is dropped", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("token %d = %v, want %v", i, got[i], want[i])
		}
	}
}

// Word ends Cartesia reports go along with their words, the markup stripped,
// and a message without them reports none.
func TestWordTimingsKeepTheirEnds(t *testing.T) {
	t.Parallel()
	got, _ := normalizeWordTimings(&wsWordTimings{
		Words: []string{"Hello", `<break time="1s"/>`, "world"},
		Start: []float64{0.0, 0.4, 1.4},
		End:   []float64{0.4, 1.4, 1.8},
	}, false)
	want := []align.WordTiming{{Word: "Hello", Offset: 0.0, End: 0.4}, {Word: "world", Offset: 1.4, End: 1.8}}
	if !slices.Equal(got, want) {
		t.Errorf("got %+v, want %+v", got, want)
	}

	got, _ = normalizeWordTimings(&wsWordTimings{Words: []string{"Hello"}, Start: []float64{0.0}}, false)
	if want := []align.WordTiming{{Word: "Hello", Offset: 0.0}}; !slices.Equal(got, want) {
		t.Errorf("got %+v, want %+v", got, want)
	}
}

// A language written without spaces is reported one character at a time, and
// each character keeps its own start: one entry in is one token out. The base
// is asked to merge punctuation into the character before it, and told the
// tokens carry their own spacing.
func TestEmitWordTimingsKeepsOneEntryPerCharacter(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		words []string
		start []float64
	}{
		{"Japanese", []string{"こ", "ん", "に", "ち", "は", "。"}, []float64{0.0, 0.1, 0.2, 0.3, 0.4, 0.5}},
		{"Chinese", []string{"你", "好", "。"}, []float64{0.0, 0.1, 0.2}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, asked := normalizeWordTimings(&wsWordTimings{Words: c.words, Start: c.start}, true)
			if len(got) != len(c.words) {
				t.Fatalf("got %v, want one token per character", got)
			}
			for i, w := range got {
				if w.Word != c.words[i] || w.Offset != c.start[i] {
					t.Errorf("token %d = %v, want %q at %v", i, w, c.words[i], c.start[i])
				}
			}
			if !asked.IncludesInterFrameSpaces || !asked.PreMergeTokens {
				t.Errorf("options = %+v, want the tokens merged and carrying their own spacing", asked)
			}
		})
	}
}

// A spaced language keeps its words as reported, a Latin word beside a Korean
// one included, and nothing is merged.
func TestEmitWordTimingsKeepsKoreanWords(t *testing.T) {
	t.Parallel()
	got, asked := normalizeWordTimings(&wsWordTimings{
		Words: []string{"AI", "어시스턴트입니다."}, Start: []float64{3.7026982, 4.1999383},
	}, false)
	if len(got) != 2 || got[0].Word != "AI" || got[1].Word != "어시스턴트입니다." ||
		got[1].Offset != 4.1999383 {
		t.Errorf("got %v, want both words as reported", got)
	}
	if asked.PreMergeTokens || asked.IncludesInterFrameSpaces {
		t.Errorf("options = %+v, want none for a spaced language", asked)
	}
}

// Merged as the base merges them, a sentence's final mark attaches to the
// character before it, and one that opens the next message is dropped rather
// than reported as a word of its own.
func TestJapaneseMarksAttachToThePrecedingCharacter(t *testing.T) {
	t.Parallel()
	var words []string
	for _, batch := range [][]string{{"で", "す", "。"}, {"歯", "科"}} {
		got, opts := normalizeWordTimings(&wsWordTimings{Words: batch, Start: make([]float64, len(batch))}, true)
		if opts.PreMergeTokens {
			got = align.MergePunctTokens(got)
		}
		for _, w := range got {
			words = append(words, w.Word)
		}
	}
	if want := []string{"で", "す。", "歯", "科"}; !slices.Equal(words, want) {
		t.Errorf("words = %q, want %q", words, want)
	}
}

// Cartesia reports Thai one character at a time, one message per word. Each
// vowel or tone mark and each punctuation mark is a token of its own, and the
// spaces between phrases are never reported. The batches below are Cartesia's
// output for these sentences.

// thaiQueuedWords is what the base queues for the batches, merged as it merges
// them.
func thaiQueuedWords(t *testing.T, batches [][]string) ([]align.WordTiming, []tts.WordTimingOptions) {
	t.Helper()
	s := newSynthesizer(Config{Language: language.Thai})
	var words []align.WordTiming
	var opts []tts.WordTimingOptions
	for _, batch := range batches {
		got, o := normalizeWordTimings(&wsWordTimings{Words: batch, Start: make([]float64, len(batch))},
			s.characterTimestampLanguage())
		if o.PreMergeTokens {
			got = align.MergePunctTokens(got)
		}
		for range got {
			opts = append(opts, o)
		}
		words = append(words, got...)
	}
	return words, opts
}

// thaiSpoken runs the words Cartesia reports for sentence through the
// sequencer, and returns the words it pushes.
func thaiSpoken(t *testing.T, sentence string, batches [][]string) []*frames.TTSTextFrame {
	t.Helper()
	queued, opts := thaiQueuedWords(t, batches)
	seq := align.NewAggregatedFrameSequencer("test", false)
	agg := frames.NewAggregatedTextFrame(sentence, frames.TextTypeSentence)
	agg.RawText = sentence
	seq.RegisterSpoken(agg, "ctx1", sentence, true, true, false, "")
	var out []*frames.TTSTextFrame
	for i, w := range queued {
		for _, f := range seq.ProcessWord(w.Word, int64(i+1)*10, "ctx1", opts[i].IncludesInterFrameSpaces) {
			if tf, ok := f.(*frames.TTSTextFrame); ok {
				out = append(out, tf)
			}
		}
	}
	return out
}

// thaiContextText is the text the words put in the conversation.
func thaiContextText(words []*frames.TTSTextFrame) string {
	var parts []ttstext.Part
	for _, w := range words {
		if !w.AppendToContext {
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

func thaiJoined(words []*frames.TTSTextFrame) string {
	var b strings.Builder
	for _, w := range words {
		b.WriteString(w.Text)
	}
	return b.String()
}

func TestThaiMarksAttachToThePrecedingCharacter(t *testing.T) {
	t.Parallel()
	queued, opts := thaiQueuedWords(t, [][]string{{"ส", "ว", "ั", "ส", "ด", "ี"}, {"ค", "่", "ะ", "!"}})
	var words []string
	for _, w := range queued {
		words = append(words, w.Word)
	}
	if want := []string{"ส", "วั", "ส", "ดี", "ค่", "ะ!"}; !slices.Equal(words, want) {
		t.Errorf("words = %q, want %q", words, want)
	}
	for i, o := range opts {
		if !o.IncludesInterFrameSpaces {
			t.Errorf("word %d does not carry its own spacing", i)
		}
	}
}

func TestThaiSpacesBetweenPhrasesReachTheTranscript(t *testing.T) {
	t.Parallel()
	const sentence = "สวัสดีค่ะ คุณต้องการความช่วยเหลืออะไรคะ"
	words := thaiSpoken(t, sentence, [][]string{
		{"ส", "ว", "ั", "ส", "ด", "ี"},
		{"ค", "่", "ะ"},
		{"ค", "ุ", "ณ"},
		{"ต", "้", "อ", "ง", "ก", "า", "ร"},
		{"ค", "ว", "า", "ม", "ช", "่", "ว", "ย", "เ", "ห", "ล", "ื", "อ"},
		{"อ", "ะ", "ไ", "ร"},
		{"ค", "ะ"},
	})
	if got := thaiContextText(words); got != sentence {
		t.Errorf("context text = %q, want %q", got, sentence)
	}
	if got := thaiJoined(words); got != sentence {
		t.Errorf("spoken text = %q, want %q", got, sentence)
	}
}

func TestThaiNumbersAndLatinLettersKeepTheirSpaces(t *testing.T) {
	t.Parallel()
	const sentence = "ราคา 500 บาท VAT"
	words := thaiSpoken(t, sentence, [][]string{{"ร", "า", "ค", "า"}, {"500"}, {"บ", "า", "ท"}, {"V", "A", "T"}})
	if got := thaiContextText(words); got != sentence {
		t.Errorf("context text = %q, want %q", got, sentence)
	}
	if got := thaiJoined(words); got != sentence {
		t.Errorf("spoken text = %q, want %q", got, sentence)
	}
}

// A message that was nothing but markup reports nothing.
func TestEmitWordTimingsDropsAMessageOfOnlyMarkup(t *testing.T) {
	t.Parallel()
	in := &wsWordTimings{Words: []string{"<break/>", " "}, Start: []float64{0.0, 0.1}}
	if got, _ := normalizeWordTimings(in, false); len(got) != 0 {
		t.Fatalf("a message holding no words reported %v", got)
	}
}

func TestEmitWordTimingsNilIsNoop(t *testing.T) {
	t.Parallel()
	if got, _ := normalizeWordTimings(nil, false); len(got) != 0 {
		t.Fatalf("nil timings reported %v", got)
	}
}
