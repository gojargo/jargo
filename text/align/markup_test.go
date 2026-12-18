package align

import (
	"reflect"
	"strings"
	"testing"
)

// A '<' or '>' used as a comparison is content, while a tag is markup whatever
// its body: Rime's numeric pauses, MiniMax's <#0.5#>, comments and closing tags.

func TestStripCompleteMarkupKeepsComparisons(t *testing.T) {
	for _, text := range []string{
		"Is 3 < 5 and 7 > 2?",
		"Is 3<5 and 7>2?",
		"Is a <= b and c >= d?",
		"I love you <3 and you > me",
	} {
		if got := stripCompleteMarkup(text); got != text {
			t.Errorf("stripCompleteMarkup(%q) = %q, want it unchanged", text, got)
		}
	}
}

func TestStripCompleteMarkupStripsEveryKindOfTag(t *testing.T) {
	for text, want := range map[string]string{
		"Hello <500.0> world":        "Hello  world",
		"Hello <500> world":          "Hello  world",
		"<400ms> <cheerful> Bye!":    "  Bye!",
		"Sure <#0.5#> one moment":    "Sure  one moment",
		"a <!-- note --> b </spell>": "a  b ",
	} {
		if got := stripCompleteMarkup(text); got != want {
			t.Errorf("stripCompleteMarkup(%q) = %q, want %q", text, got, want)
		}
	}
}

func TestStripCompleteMarkupStripsGradiumMarkup(t *testing.T) {
	text := "<[happy]>So <**>what<**>? <[[oh·no]]> Yes."
	if got, want := stripCompleteMarkup(text), "So what?  Yes."; got != want {
		t.Errorf("stripCompleteMarkup(%q) = %q, want %q", text, got, want)
	}
}

func TestStripCompleteMarkupStripsASingleWordTagOfAnyShape(t *testing.T) {
	if got, want := stripCompleteMarkup("Wait <%pause%> now"), "Wait  now"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestStripCompleteMarkupKeepsABracketLedPhrase(t *testing.T) {
	text := "x <[1] and y> z"
	if got := stripCompleteMarkup(text); got != text {
		t.Errorf("stripCompleteMarkup(%q) = %q, want it unchanged", text, got)
	}
}

func TestSplitMarkupRunsTakesComparisonsAsContent(t *testing.T) {
	for text, want := range map[string][]string{
		"Is 3 < 5 and 7 > 2?": {"Is 3 < 5 and 7 > 2?"},
		"Is 3<5 and 7>2?":     {"Is 3<5 and 7>2?"},
		"Hello <500.0> world": {"Hello ", "<500.0>", " world"},
	} {
		if got := splitMarkupRuns(text); !reflect.DeepEqual(got, want) {
			t.Errorf("splitMarkupRuns(%q) = %q, want %q", text, got, want)
		}
	}
}

// Every helper that decides what a tag is agrees on the same text.

const comparisons = "Is 3 < 5 and 7 > 2?"

func TestMarkupEnd(t *testing.T) {
	for _, tc := range []struct {
		text     string
		pos      int
		fragment bool
		want     int
	}{
		{"a <break/> b", 2, false, 10},
		{"a <#0.5#> b", 2, false, 9},
		{comparisons, 5, false, -1},
		{"3<5 and 7>2", 1, false, -1},
		{"I love you <3", 11, false, -1},
		{"a", 0, false, -1},
		// A fragment runs an open tag to its end.
		{"Hi <brea", 3, true, 8},
		{"Hi <", 3, true, 4},
		{"Hi < 5", 3, true, -1},
		// A masked run is crossed as one tag.
		{"a" + strings.Repeat(string(llmMarkupMask), 3) + "b", 1, false, 4},
	} {
		if got := markupEnd([]rune(tc.text), tc.pos, tc.fragment); got != tc.want {
			t.Errorf("markupEnd(%q, %d, %v) = %d, want %d", tc.text, tc.pos, tc.fragment, got, tc.want)
		}
	}
}

func TestComparisonsAreContentEverywhere(t *testing.T) {
	if got := stripMarkup(comparisons); got != comparisons {
		t.Errorf("stripMarkup = %q", got)
	}
	if got := stripCompleteMarkup(comparisons); got != comparisons {
		t.Errorf("stripCompleteMarkup = %q", got)
	}
	if got := alnumOnly(comparisons); got != "is35and72" {
		t.Errorf("alnumOnly = %q", got)
	}
	// "Is 3" is four characters, three letters and digits: no cursor reaches
	// into the comparison.
	runes := []rune(comparisons)
	if got := advanceByChars(runes, 0, 4); got != 4 {
		t.Errorf("advanceByChars(0, 4) = %d, want 4", got)
	}
	if got := advanceByAlnums(runes, 0, 3); got != 4 {
		t.Errorf("advanceByAlnums(0, 3) = %d, want 4", got)
	}
	if got := advanceByAlnums(runes, 4, 1); got != 8 {
		t.Errorf("advanceByAlnums(4, 1) = %d, want 8", got)
	}
}

func TestAnUnclosedTagIsNotTakenAsPunctuation(t *testing.T) {
	if got := advanceByAlnums([]rune("Hi<break"), 0, 2); got != 2 {
		t.Errorf("advanceByAlnums(Hi<break) = %d, want 2", got)
	}
	if got := advanceByAlnums([]rune("3<5 and"), 0, 1); got != 2 {
		t.Errorf("advanceByAlnums(3<5 and) = %d, want 2", got)
	}
}

func TestAMiniMaxPauseTagIsMarkupEverywhere(t *testing.T) {
	const text = "Sure <#0.5#> one"
	if got := stripMarkup(text); got != "Sure  one" {
		t.Errorf("stripMarkup = %q", got)
	}
	if got := stripCompleteMarkup(text); got != "Sure  one" {
		t.Errorf("stripCompleteMarkup = %q", got)
	}
	if got := alnumOnly(text); got != "sureone" {
		t.Errorf("alnumOnly = %q", got)
	}
	runes := []rune(text)
	if got := advanceByChars(runes, 5, 1); got != 13 {
		t.Errorf("advanceByChars(5, 1) = %d, want 13", got)
	}
	if got := advanceByAlnums(runes, 0, 5); got != len(runes)-2 {
		t.Errorf("advanceByAlnums(0, 5) = %d, want %d", got, len(runes)-2)
	}
}

// A '<' or '>' used as a comparison is text, and every cursor walks it as text:
// nothing reaches past the words reported so far.

// signStep is what the tracker shows after a word: the frame's word, the LLM
// text and the user-facing text so far.
type signStep struct{ word, llm, userFacing string }

func walkSigns(t *testing.T, text string, words []string) (*WordCompletionTracker, []signStep) {
	t.Helper()
	tracker := NewWordCompletionTracker(text, "", text)
	steps := make([]signStep, 0, len(words))
	for _, word := range words {
		tracker.AddWord(word)
		frameWord, _ := tracker.FrameWord(true)
		llm, _ := tracker.AccumulatedRawText()
		steps = append(steps, signStep{frameWord, llm, tracker.AccumulatedUserFacingText()})
	}
	return tracker, steps
}

func TestComparisonSignsReportedAsWords(t *testing.T) {
	tracker, steps := walkSigns(t, comparisons, []string{"Is", "3", "<", "5", "and", "7", ">", "2?"})
	want := []signStep{
		{"Is", "Is", "Is"},
		{"3", "Is 3", "Is 3"},
		{"<", "Is 3 <", "Is 3 <"},
		{"5", "Is 3 < 5", "Is 3 < 5"},
		{"and", "Is 3 < 5 and", "Is 3 < 5 and"},
		{"7", "Is 3 < 5 and 7", "Is 3 < 5 and 7"},
		{">", "Is 3 < 5 and 7 >", "Is 3 < 5 and 7 >"},
		{"2?", "Is 3 < 5 and 7 > 2?", "Is 3 < 5 and 7 > 2?"},
	}
	if !reflect.DeepEqual(steps, want) {
		t.Errorf("steps = %q,\nwant %q", steps, want)
	}
	if !tracker.IsComplete() {
		t.Error("the tracker is not complete")
	}
}

func TestComparisonSignsNotReported(t *testing.T) {
	tracker, steps := walkSigns(t, comparisons, []string{"Is", "3", "5", "and", "7", "2?"})
	var words, llm []string
	for _, s := range steps {
		words = append(words, s.word)
		llm = append(llm, s.llm)
	}
	wantLLM := []string{"Is", "Is 3", "Is 3 < 5", "Is 3 < 5 and", "Is 3 < 5 and 7", "Is 3 < 5 and 7 > 2?"}
	if !reflect.DeepEqual(llm, wantLLM) {
		t.Errorf("LLM text = %q, want %q", llm, wantLLM)
	}
	if wantWords := []string{"Is", "3", "5", "and", "7", "2?"}; !reflect.DeepEqual(words, wantWords) {
		t.Errorf("words = %q, want %q", words, wantWords)
	}
	if !tracker.IsComplete() {
		t.Error("the tracker is not complete")
	}
}

func TestUnspacedComparisonSigns(t *testing.T) {
	tracker, steps := walkSigns(t, "Is 3<5 and 7>2?", []string{"Is", "3<5", "and", "7>2?"})
	want := []signStep{
		{"Is", "Is", "Is"},
		{"3<5", "Is 3<5", "Is 3<5"},
		{"and", "Is 3<5 and", "Is 3<5 and"},
		{"7>2?", "Is 3<5 and 7>2?", "Is 3<5 and 7>2?"},
	}
	if !reflect.DeepEqual(steps, want) {
		t.Errorf("steps = %q,\nwant %q", steps, want)
	}
	if !tracker.IsComplete() {
		t.Error("the tracker is not complete")
	}
}

func TestAMiniMaxPauseTagIsNotShown(t *testing.T) {
	tracker, steps := walkSigns(t, "Sure <#0.5#> one moment", []string{"Sure", "one", "moment"})
	var words []string
	for _, s := range steps {
		words = append(words, s.word)
	}
	if want := []string{"Sure", "one", "moment"}; !reflect.DeepEqual(words, want) {
		t.Errorf("words = %q, want %q", words, want)
	}
	last := steps[len(steps)-1]
	if last.llm != "Sure <#0.5#> one moment" {
		t.Errorf("LLM text = %q", last.llm)
	}
	if strings.Contains(last.userFacing, "#") {
		t.Errorf("user-facing text %q shows the tag", last.userFacing)
	}
	if !tracker.IsComplete() {
		t.Error("the tracker is not complete")
	}
}
