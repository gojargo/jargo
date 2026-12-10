package align

import (
	"strings"
	"testing"
)

func TestGetOpcodesReplaceSpan(t *testing.T) {
	orig := tokenizeWS("Your balance is $42.50")
	tts := tokenizeWS("Your balance is forty two dollars and fifty cents")
	codes := getOpcodes(orig, tts)
	// Expect a leading equal span then a replace covering the currency.
	if len(codes) != 2 {
		t.Fatalf("opcodes = %d (%v), want 2", len(codes), codes)
	}
	if codes[0].tag != "equal" || codes[1].tag != "replace" {
		t.Fatalf("tags = %q,%q, want equal,replace", codes[0].tag, codes[1].tag)
	}
}

func TestSegmentTransformedClassification(t *testing.T) {
	cases := []struct {
		name     string
		tts      string
		orig     string
		wantXfrm bool
	}{
		{"identical", "hello world", "hello world", false},
		{"currency", "forty two dollars", "$42", true},
		{"acronym-spacing", "A P I", "API", true},
		{"markup-same-word", "<spell>SQL</spell>", "SQL", true},
		{"case-only-not-transformed", "hello", "hello", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			segs := buildSegments(c.tts, c.orig)
			if len(segs) != 1 {
				t.Fatalf("segments = %d, want 1 for a single replace/equal", len(segs))
			}
			if got := segs[0].isTransformed(); got != c.wantXfrm {
				t.Fatalf("isTransformed = %v, want %v", got, c.wantXfrm)
			}
		})
	}
}

func TestSegmentMapUnchangedCursorTracksOriginal(t *testing.T) {
	m := NewTextSegmentMap("Hello world", "Hello world", "")
	m.AdvanceWord("Hello")
	if got := string(m.origRunes[:m.UserFacingPos()]); got != "Hello" {
		t.Fatalf("after 'Hello' user-facing prefix = %q, want %q", got, "Hello")
	}
	m.AdvanceWord("world")
	if !m.IsComplete() {
		t.Fatal("map not complete after both words")
	}
}

func TestSegmentMapOverflowCarriesSuffix(t *testing.T) {
	// A single token that runs past the end of the TTS text reports the suffix as
	// overflow.
	m := NewTextSegmentMap("Hello", "Hello", "")
	m.AdvanceWord("HelloThere")
	if got := m.LastOverflow(); got != "There" {
		t.Fatalf("overflow = %q, want %q", got, "There")
	}
}

// TestSegmentMapLLMPosTakesTheClosingTagOnTheDigits checks "$42" spoken as
// "forty two dollars" counts the "4" and "2" of "<card>$42</card>", and then
// takes the "</card>" written against them.
func TestSegmentMapLLMPosTakesTheClosingTagOnTheDigits(t *testing.T) {
	m := NewTextSegmentMap("forty two dollars", "$42", "<card>$42</card>")
	m.AdvanceWord("forty")
	m.AdvanceWord("two")
	m.AdvanceWord("dollars")
	if got := m.LLMPos(); got != 16 {
		t.Fatalf("LLMPos() = %d, want 16", got)
	}
}

// TestSegmentMapLLMPosDefaultsToTheOriginalText checks "50%" spoken as "fifty
// percent" consumes "5" and "0" and then the "%" after them.
func TestSegmentMapLLMPosDefaultsToTheOriginalText(t *testing.T) {
	m := NewTextSegmentMap("fifty percent", "50%", "")
	m.AdvanceWord("fifty")
	m.AdvanceWord("percent")
	if got := m.LLMPos(); got != 3 {
		t.Fatalf("LLMPos() = %d, want 3", got)
	}
}

func currencyMap() *TextSegmentMap {
	return NewTextSegmentMap("Your balance is forty two dollars and fifty cents", "Your balance is $42.50", "")
}

func advanceAll(m *TextSegmentMap, words ...string) {
	for _, w := range words {
		m.AdvanceWord(w)
	}
}

func TestSegmentOriginalEndCoversFullText(t *testing.T) {
	original := "Your balance is $42.50"
	m := NewTextSegmentMap("Your balance is forty two dollars and fifty cents", original, "")
	if last := m.segments[len(m.segments)-1]; last.origEnd != len([]rune(original)) {
		t.Errorf("last segment ends at %d, want %d", last.origEnd, len([]rune(original)))
	}
}

func TestTTSAlnumCountCorrect(t *testing.T) {
	m := NewTextSegmentMap("forty two", "$42", "")
	for _, seg := range m.segments {
		if seg.isTransformed() {
			if got := seg.ttsAlnumCount(); got != len("fortytwo") {
				t.Errorf("ttsAlnumCount = %d, want %d", got, len("fortytwo"))
			}
			return
		}
	}
	t.Fatal("no transformed segment")
}

func TestLastCompletedSegmentOnTransformCompletion(t *testing.T) {
	m := currencyMap()
	advanceAll(m, "Your", "balance", "is", "forty", "two", "dollars", "and", "fifty", "cents")
	original, ok := m.LastCompletedSegment()
	if !ok || !m.lastCompleted.isTransformed() || !strings.Contains(original, "42") {
		t.Errorf("last completed = %q, %v; want the transformed currency segment", original, ok)
	}
}

func TestLastCompletedSegmentNoneBeforeCompletion(t *testing.T) {
	m := currencyMap()
	m.AdvanceWord("Your")
	if original, ok := m.LastCompletedSegment(); ok {
		t.Errorf("last completed = %q, want none", original)
	}
}

func TestInTransformedSegmentFalseBeforeSegment(t *testing.T) {
	if currencyMap().InTransformedSegment() {
		t.Error("in a transformed segment before any word")
	}
}

// The punctuation skip stops at '<' rather than scanning into a tag's name, or a
// tag name arriving as its own word would be placed as spoken content and
// consume the tag.
func TestTagNameIsNotMatchedAsASpokenWord(t *testing.T) {
	if h := classifyHop("<break/>hello", "break"); h.kind == hopPlaced {
		t.Error("'break' is the tag's name, not spoken content")
	}
}

// Accent folding works in both directions: the provider may report a
// diacritic the source text does not have.
func TestTokensCarryingAnAccentAbsentFromTheSource(t *testing.T) {
	m := NewTextSegmentMap("Visit the cafe today", "Visit the cafe today", "")
	advanceAll(m, "Visit", "the")
	if !m.WordBelongsCurrentSegment("café") {
		t.Error("'café' should belong")
	}
}

// The folded fallback must not place a short word that is only a
// case-insensitive prefix of a longer one.
func TestShortWordNotPlacedInsideLongerWordViaCaseFold(t *testing.T) {
	if h := classifyHop(" Accountant", "account"); h.kind == hopPlaced {
		t.Error("must not match 'account' mid-word inside 'Accountant'")
	}
	m := NewTextSegmentMap("Please talk to the Accountant", "Please talk to the Accountant", "")
	advanceAll(m, "Please", "talk", "to", "the")
	if m.WordBelongsCurrentSegment("account") {
		t.Error("'account' should not belong")
	}
}

const leadingDuplicateSentence = "Yeah, I can do that."

func mapAfterFirstWord() *TextSegmentMap {
	m := NewTextSegmentMap(leadingDuplicateSentence, leadingDuplicateSentence, leadingDuplicateSentence)
	m.AdvanceWord("Yeah")
	return m
}

func TestCursorsDisagreeAboutTheTrailingMark(t *testing.T) {
	m := mapAfterFirstWord()
	if m.RawPos() != 4 {
		t.Errorf("raw cursor at %d, want 4: before the comma", m.RawPos())
	}
	if m.LLMPos() != 5 {
		t.Errorf("llm cursor at %d, want 5: the comma swept into 'Yeah'", m.LLMPos())
	}
}

func TestUnconsumedOpeningPunctuationIsNotADuplicate(t *testing.T) {
	sentence := `He said "hello" today`
	m := NewTextSegmentMap(sentence, sentence, sentence)
	advanceAll(m, "He", "said", `"hello`)
	if m.LastLeadingDuplicate() != 0 {
		t.Errorf("leading duplicate = %d, want 0: the quote is new content", m.LastLeadingDuplicate())
	}
}

func TestResetClearsTheLeadingDuplicate(t *testing.T) {
	m := mapAfterFirstWord()
	m.AdvanceWord(", I")
	m.Reset()
	if m.LastLeadingDuplicate() != 0 {
		t.Errorf("leading duplicate = %d after reset, want 0", m.LastLeadingDuplicate())
	}
}

// A provider may punctuate a tagged span more than the source does: Cartesia
// reports "1234." for "<spell>1234</spell>\n\nHow ...". The markup-stripped
// strategy retries with the word's trailing punctuation removed.
func TestHopMatchesAWordWhosePunctuationTheSpanLacks(t *testing.T) {
	remaining := "<spell>1234</spell>\n\nHow can I help you today?"
	h := classifyHop(remaining, "1234.")
	if h.kind != hopPlaced {
		t.Fatalf("kind = %v, want placed", h.kind)
	}
	if got := string([]rune(remaining)[:h.segChars]); got != "<spell>1234" {
		t.Errorf("advanced over %q, want <spell>1234", got)
	}
}

func TestSentenceTracksThroughTheExtraPunctuation(t *testing.T) {
	text := "I love to count <spell>1234</spell>\n\nHow can I help you today?"
	m := NewTextSegmentMap(text, text, "")
	for _, w := range []string{"I", "love", "to", "count", "1234.", "How", "can", "I", "help", "you"} {
		m.AdvanceWord(w)
		if m.LastOverflow() != "" {
			t.Errorf("%q overflowed %q", w, m.LastOverflow())
		}
	}
	m.AdvanceWord("today?")
	if !m.IsComplete() {
		t.Error("map not complete")
	}
	if m.UserFacingPos() != len([]rune(text)) {
		t.Errorf("user-facing position %d, want %d", m.UserFacingPos(), len([]rune(text)))
	}
}

func TestCurlyQuotesMatchStraightQuotes(t *testing.T) {
	if h := classifyHop("“hello” there", `"hello"`); h.kind != hopPlaced {
		t.Errorf("kind = %v, want placed", h.kind)
	}
}

// Folding must not turn a genuine mismatch into a match.
func TestUnrelatedTokenStillDoesNotMatch(t *testing.T) {
	if h := classifyHop("hello world", "goodbye"); h.kind != hopNoMatch {
		t.Errorf("kind = %v, want no match", h.kind)
	}
}

// strings.ToLower("İ") is "i̇", two runes; folding must not inherit that.
func TestDottedCapitalIFoldsToOneCharacter(t *testing.T) {
	if got := foldForMatching("İ"); got != "i" {
		t.Errorf("fold(İ) = %q, want i", got)
	}
}

// Only the listed variants change: no blanket Unicode compatibility folding.
func TestFoldIsNarrow(t *testing.T) {
	for _, c := range []string{"ﬁ", "½", "１", "三", "′", " "} {
		if got := foldForMatching(c); got != c {
			t.Errorf("fold(%q) = %q, want it unchanged", c, got)
		}
	}
}
