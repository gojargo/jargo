package cartesia

import (
	"slices"
	"testing"

	"github.com/gojargo/jargo/service/tts"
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
