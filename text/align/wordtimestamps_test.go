package align

import (
	"slices"
	"testing"
)

func TestMergePunctTokens(t *testing.T) {
	in := []WordTiming{
		{Word: "questions", Offset: 1.0}, {Word: ", ", Offset: 1.2}, {Word: "explain", Offset: 1.4},
	}
	got := MergePunctTokens(in)
	want := []WordTiming{{Word: "questions,", Offset: 1.0}, {Word: "explain", Offset: 1.4}}
	if len(got) != len(want) {
		t.Fatalf("len = %d, want %d (%v)", len(got), len(want), got)
	}
	for i := range want {
		if got[i].Word != want[i].Word || got[i].Offset != want[i].Offset {
			t.Fatalf("token %d = %+v, want %+v", i, got[i], want[i])
		}
	}
}

// TestMergePunctTokensMergedWordEndsWhereItsPunctuationEnds checks a word
// keeps its own start and takes the end of the punctuation merged into it.
func TestMergePunctTokensMergedWordEndsWhereItsPunctuationEnds(t *testing.T) {
	got := MergePunctTokens([]WordTiming{
		{Word: "hello", Offset: 0.0, End: 0.4},
		{Word: ", ", Offset: 0.4, End: 0.5},
		{Word: "world", Offset: 0.6, End: 1.0},
	})
	want := []WordTiming{{Word: "hello,", Offset: 0.0, End: 0.5}, {Word: "world", Offset: 0.6, End: 1.0}}
	if !slices.Equal(got, want) {
		t.Errorf("got %+v, want %+v", got, want)
	}
}

func TestMergePunctTokensDropsLeadingPunct(t *testing.T) {
	got := MergePunctTokens([]WordTiming{{Word: ". ", Offset: 0.0}, {Word: "Hello", Offset: 0.1}})
	if len(got) != 1 || got[0].Word != "Hello" {
		t.Fatalf("got %v, want single 'Hello'", got)
	}
}

func TestMergePunctTokensTrimsWhitespace(t *testing.T) {
	got := MergePunctTokens([]WordTiming{{Word: " Hello ", Offset: 0.0}})
	if len(got) != 1 || got[0].Word != "Hello" {
		t.Fatalf("got %v, want trimmed 'Hello'", got)
	}
}

// TestMergePunctTokensKeepsAWordAfterALoneAngleBracket checks a lone '<' is
// not a tag: "<3" has a digit, so it stays a word of its own, while a complete
// tag is still stripped before the check.
func TestMergePunctTokensKeepsAWordAfterALoneAngleBracket(t *testing.T) {
	got := MergePunctTokens([]WordTiming{
		{Word: "I", Offset: 0}, {Word: "<3", Offset: 0.5}, {Word: "<break/>", Offset: 0.7},
	})
	if len(got) != 2 || got[0].Word != "I" || got[1].Word != "<3<break/>" {
		t.Errorf("got %+v, want I and <3, the tag merged into the word before it", got)
	}
}

// The cases of each upstream merge test, as a table.
func TestMergePunctTokensCases(t *testing.T) {
	w := func(word string, offset float64) WordTiming { return WordTiming{Word: word, Offset: offset} }
	cases := []struct {
		name    string
		in, out []WordTiming
	}{
		{"empty list", nil, nil},
		{
			"all alnum words pass through",
			[]WordTiming{w("hello", 0), w("world", 1)},
			[]WordTiming{w("hello", 0), w("world", 1)},
		},
		{"trailing space merged and stripped", []WordTiming{w("I", 0), w(" ", 0.2)}, []WordTiming{w("I", 0)}},
		{
			"comma space merged and stripped",
			[]WordTiming{w("questions", 1), w(", ", 1.2), w("explain", 1.4)},
			[]WordTiming{w("questions,", 1), w("explain", 1.4)},
		},
		{"leading space discarded", []WordTiming{w(" ", 0), w("hello", 0.5)}, []WordTiming{w("hello", 0.5)}},
		{"leading empty string discarded", []WordTiming{w("", 0), w("hello", 0.5)}, []WordTiming{w("hello", 0.5)}},
		{
			"consecutive punct tokens merged and stripped",
			[]WordTiming{w("word", 0), w(",", 0.1), w(" ", 0.2), w("next", 0.3)},
			[]WordTiming{w("word,", 0), w("next", 0.3)},
		},
		{"preceding word's timestamp kept", []WordTiming{w("hello", 2.5), w(",", 2.7)}, []WordTiming{w("hello,", 2.5)}},
		{
			"tag-only token treated as punct",
			[]WordTiming{w("word", 0), w("<break/>", 0.1), w("next", 0.3)},
			[]WordTiming{w("word<break/>", 0), w("next", 0.3)},
		},
		{
			"tag with alnum content passes through",
			[]WordTiming{w("<spell>123</spell>", 0), w("and", 0.5)},
			[]WordTiming{w("<spell>123</spell>", 0), w("and", 0.5)},
		},
		{
			"Inworld-style full stream",
			[]WordTiming{
				w("", 0), w("I", 0.1), w(" ", 0.2), w("can", 0.3), w(" ", 0.4), w("answer", 0.5), w(" ", 0.6),
				w("questions", 0.7), w(", ", 0.8), w("explain", 0.9), w(" ", 1.0), w("things", 1.1), w(".", 1.2),
			},
			[]WordTiming{
				w("I", 0.1), w("can", 0.3), w("answer", 0.5), w("questions,", 0.7), w("explain", 0.9), w("things.", 1.1),
			},
		},
		{"only punct tokens returns empty", []WordTiming{w(" ", 0), w(",", 0.1), w(".", 0.2)}, nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := MergePunctTokens(c.in); !slices.Equal(got, c.out) {
				t.Errorf("got %+v, want %+v", got, c.out)
			}
		})
	}
}
