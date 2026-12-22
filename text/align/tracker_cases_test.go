package align

import (
	"strings"
	"testing"
)

// plainTracker is a tracker with only the text sent to the synthesizer.
func plainTracker(text string) *WordCompletionTracker {
	return NewWordCompletionTracker(text, "", "")
}

// addWords adds each word in turn.
func addWords(tr *WordCompletionTracker, words ...string) {
	for _, w := range words {
		tr.AddWord(w)
	}
}

func checkFrameWord(t *testing.T, tr *WordCompletionTracker, want string) {
	t.Helper()
	if got, ok := tr.FrameWord(true); !ok || got != want {
		t.Fatalf("frame word = %q (set=%v), want %q", got, ok, want)
	}
}

func checkRawText(t *testing.T, tr *WordCompletionTracker, want string) {
	t.Helper()
	if got, ok := tr.RawText(true); !ok || got != want {
		t.Fatalf("attributed text = %q (set=%v), want %q", got, ok, want)
	}
}

func checkNoRawText(t *testing.T, tr *WordCompletionTracker) {
	t.Helper()
	if got, ok := tr.RawText(true); ok {
		t.Fatalf("attributed text = %q, want none", got)
	}
}

func checkOverflow(t *testing.T, tr *WordCompletionTracker, want string) {
	t.Helper()
	if got, ok := tr.OverflowWord(); !ok || got != want {
		t.Fatalf("overflow = %q (set=%v), want %q", got, ok, want)
	}
}

func checkNoOverflow(t *testing.T, tr *WordCompletionTracker) {
	t.Helper()
	if got, ok := tr.OverflowWord(); ok {
		t.Fatalf("overflow = %q, want none", got)
	}
}

func checkBelongs(t *testing.T, tr *WordCompletionTracker, word string, want bool) {
	t.Helper()
	if got := tr.WordBelongsHere(word); got != want {
		t.Fatalf("WordBelongsHere(%q) = %v, want %v", word, got, want)
	}
}

func checkAdd(t *testing.T, tr *WordCompletionTracker, word string, want bool) {
	t.Helper()
	if got := tr.AddWord(word); got != want {
		t.Fatalf("AddWord(%q) = %v, want %v", word, got, want)
	}
}

// Text is matched on its letters and digits: punctuation, case, spacing and
// markup on either side make no difference.
func TestTrackerNormalization(t *testing.T) {
	t.Run("punctuation in the text is ignored", func(t *testing.T) {
		tr := plainTracker("Hello, world!")
		checkBelongs(t, tr, "Hello", true)
		tr.AddWord("Hello")
		checkFrameWord(t, tr, "Hello")
		checkBelongs(t, tr, "world", true)
		tr.AddWord("world")
		checkFrameWord(t, tr, "world")
		if !tr.IsComplete() {
			t.Fatal("the frame did not complete")
		}
	})

	t.Run("punctuation on the words is ignored", func(t *testing.T) {
		tr := plainTracker("Hello world")
		addWords(tr, "Hello,", "world!")
		if !tr.IsComplete() {
			t.Fatal("the frame did not complete")
		}
	})

	t.Run("case is ignored", func(t *testing.T) {
		tr := plainTracker("HELLO WORLD")
		addWords(tr, "hello", "world")
		if !tr.IsComplete() {
			t.Fatal("the frame did not complete")
		}
	})

	t.Run("spaces count for nothing", func(t *testing.T) {
		tr := plainTracker("a b c")
		addWords(tr, "a", "b")
		if tr.IsComplete() {
			t.Fatal("the frame completed with a word still to come")
		}
		tr.AddWord("c")
		if !tr.IsComplete() {
			t.Fatal("the frame did not complete")
		}
	})

	t.Run("digits count like letters", func(t *testing.T) {
		tr := plainTracker("Room 42")
		tr.AddWord("Room")
		if tr.IsComplete() {
			t.Fatal("the frame completed before the number")
		}
		tr.AddWord("42")
		if !tr.IsComplete() {
			t.Fatal("the frame did not complete")
		}
	})

	t.Run("punctuation and digits mixed", func(t *testing.T) {
		tr := plainTracker("It costs $9.99!")
		addWords(tr, "It", "costs")
		if tr.IsComplete() {
			t.Fatal("the frame completed before the price")
		}
		tr.AddWord("$9.99!")
		if !tr.IsComplete() {
			t.Fatal("the frame did not complete")
		}
	})

	t.Run("a text of nothing but punctuation is complete already", func(t *testing.T) {
		if !plainTracker("...").IsComplete() {
			t.Fatal("a frame with nothing to speak is not complete")
		}
	})

	t.Run("an emoji-only frame still takes the emoji's word", func(t *testing.T) {
		tr := plainTracker("😊")
		if !tr.IsComplete() {
			t.Fatal("an emoji-only frame is not complete")
		}
		checkAdd(t, tr, "😊", true)
		if !tr.IsComplete() {
			t.Fatal("the frame is no longer complete")
		}
	})

	t.Run("a word of nothing but punctuation", func(t *testing.T) {
		// Absent from the text, it closes the frame out and is handed on.
		tr := plainTracker("hello")
		tr.AddWord("---")
		if !tr.IsComplete() {
			t.Fatal("the frame was not closed out")
		}
		checkOverflow(t, tr, "---")

		// Present in the text, it is taken and counts for nothing.
		tr2 := plainTracker("hello...")
		tr2.AddWord("...")
		if tr2.IsComplete() {
			t.Fatal("the frame completed on punctuation alone")
		}
		tr2.AddWord("hello")
		if !tr2.IsComplete() {
			t.Fatal("the frame did not complete")
		}
	})

	t.Run("markup in a word is ignored", func(t *testing.T) {
		checkAdd(t, plainTracker("1234-5678"), "<spell>1234-5678</spell>", true)
	})

	t.Run("a tag's name is not counted", func(t *testing.T) {
		tr := plainTracker("ab")
		tr.AddWord("<spell>a</spell>")
		if tr.IsComplete() {
			t.Fatal("the tag's name counted towards the frame")
		}
		tr.AddWord("b")
		if !tr.IsComplete() {
			t.Fatal("the frame did not complete")
		}
	})

	t.Run("markup in the text is ignored", func(t *testing.T) {
		checkAdd(t, plainTracker("<speak>hello</speak>"), "hello", true)
	})
}

// A whole response as a synthesizer reports it: punctuation stuck to the word
// beside it, and the emoji it cannot speak never reported.
func TestTrackerRealisticSentences(t *testing.T) {
	const sentence = "You're welcome! If you have any more questions or need further examples, " +
		"feel free to ask. Have a great day! 😊"
	words := []string{
		"You're", "welcome!", "If", "you", "have", "any", "more", "questions", "or",
		"need", "further", "examples,", "feel", "free", "to", "ask.", "Have", "a",
		"great", "day!",
	}
	last := len(words) - 1

	t.Run("it completes after every word", func(t *testing.T) {
		tr := plainTracker(sentence)
		var done bool
		for _, w := range words {
			done = tr.AddWord(w)
		}
		if !done {
			t.Fatal("the frame did not complete on its last word")
		}
	})

	t.Run("it is not complete before the last word", func(t *testing.T) {
		tr := plainTracker(sentence)
		for _, w := range words[:last] {
			if tr.IsComplete() {
				t.Fatalf("the frame was complete before %q", w)
			}
		}
	})

	t.Run("only the last word completes it", func(t *testing.T) {
		tr := plainTracker(sentence)
		for _, w := range words[:last] {
			checkAdd(t, tr, w, false)
		}
		checkAdd(t, tr, words[last], true)
	})

	t.Run("the trailing emoji does not hold it open", func(t *testing.T) {
		tr := plainTracker(sentence)
		addWords(tr, words...)
		if !tr.IsComplete() {
			t.Fatal("the frame did not complete")
		}
	})

	t.Run("two words per event", func(t *testing.T) {
		tr := plainTracker(sentence)
		for i := 0; i+1 < len(words); i += 2 {
			tr.AddWord(words[i] + " " + words[i+1])
		}
		if len(words)%2 == 1 {
			tr.AddWord(words[last])
		}
		if !tr.IsComplete() {
			t.Fatal("the frame did not complete")
		}
	})

	t.Run("a reset lets it be spoken again", func(t *testing.T) {
		tr := plainTracker(sentence)
		addWords(tr, words...)
		if !tr.IsComplete() {
			t.Fatal("the frame did not complete")
		}
		tr.Reset()
		if tr.IsComplete() {
			t.Fatal("the frame is still complete after a reset")
		}
		addWords(tr, words...)
		if !tr.IsComplete() {
			t.Fatal("the frame did not complete again")
		}
	})

	t.Run("midway it is not complete", func(t *testing.T) {
		tr := plainTracker(sentence)
		for i, w := range words[:last] {
			tr.AddWord(w)
			if (i == 4 || i == 9 || i == 14) && tr.IsComplete() {
				t.Fatalf("the frame was complete after %d words", i+1)
			}
		}
	})

	t.Run("a short sentence word by word", func(t *testing.T) {
		short := []string{"Of", "course!", "Here's", "a", "simple", "Python", "example."}
		tr := plainTracker("Of course! Here's a simple Python example.")
		for _, w := range short[:len(short)-1] {
			checkAdd(t, tr, w, false)
		}
		checkAdd(t, tr, short[len(short)-1], true)
	})

	t.Run("a sentence with a number", func(t *testing.T) {
		ws := []string{"There", "are", "3", "options", "available", "for", "you."}
		tr := plainTracker("There are 3 options available for you.")
		for _, w := range ws[:len(ws)-1] {
			checkAdd(t, tr, w, false)
		}
		checkAdd(t, tr, ws[len(ws)-1], true)
	})

	t.Run("the last word carries its colon", func(t *testing.T) {
		const text = "Here is a sample credit card number and a simple Python code:"
		ws := strings.Fields(text)
		tr := NewWordCompletionTracker(text, "", text)
		for _, w := range ws[:len(ws)-1] {
			checkAdd(t, tr, w, false)
		}
		checkAdd(t, tr, ws[len(ws)-1], true)
		if !tr.IsComplete() {
			t.Fatal("the frame is not complete")
		}
		checkRawText(t, tr, "code:")
	})

	t.Run("a word with a macron", func(t *testing.T) {
		const text = "The indigenous Māori people are a significant part of the population and culture."
		ws := strings.Fields(text)
		tr := NewWordCompletionTracker(text, "", text)
		for _, w := range ws[:len(ws)-1] {
			checkAdd(t, tr, w, false)
		}
		checkAdd(t, tr, ws[len(ws)-1], true)
		if !tr.IsComplete() {
			t.Fatal("the frame is not complete")
		}
		checkFrameWord(t, tr, "culture.")
		checkRawText(t, tr, "culture.")
	})

	t.Run("markdown and tags, word by word", func(t *testing.T) {
		const text = "Here are some key facts: **Geography:** - It consists mainly of two large islands: " +
			"the North Island and the South Island, as well as many smaller islands."
		ws := strings.Fields(text)
		tr := NewWordCompletionTracker(text, "", "<geography>"+text+"</geography>")
		for i, w := range ws {
			done := tr.AddWord(w)
			checkFrameWord(t, tr, w)
			wantRaw := w
			switch i {
			case 0:
				wantRaw = "<geography>" + w
			case len(ws) - 1:
				wantRaw = w + "</geography>"
			}
			checkRawText(t, tr, wantRaw)
			if done != (i == len(ws)-1) {
				t.Fatalf("after %q (word %d) complete = %v", w, i+1, done)
			}
		}

		for _, w := range []string{"**Geography:**", "facts:", "islands:", "Island,", "islands."} {
			tr := NewWordCompletionTracker(w, "", "<test>"+w+"</test>")
			checkAdd(t, tr, w, true)
			checkFrameWord(t, tr, w)
			checkRawText(t, tr, "<test>"+w+"</test>")
		}
	})
}

// Whether a word plausibly continues what the frame has left to say.
func TestTrackerWordBelongsHere(t *testing.T) {
	t.Run("a word the rest of the frame starts with belongs", func(t *testing.T) {
		checkBelongs(t, plainTracker("4111 1111 1111 1111"), "4111", true)
	})

	t.Run("a word from another frame does not", func(t *testing.T) {
		checkBelongs(t, plainTracker("number is"), "4111", false)
	})

	t.Run("punctuation the rest of the frame has belongs", func(t *testing.T) {
		tr := plainTracker("hello, world")
		tr.AddWord("hello")
		checkBelongs(t, tr, ",", true)
	})

	t.Run("punctuation the frame does not have does not", func(t *testing.T) {
		tr := plainTracker("hello")
		checkBelongs(t, tr, "...", false)
		checkBelongs(t, tr, ",", false)
	})

	t.Run("an empty word belongs", func(t *testing.T) {
		checkBelongs(t, plainTracker("hello"), "", true)
	})

	t.Run("an emoji the frame has belongs", func(t *testing.T) {
		tr := plainTracker("Hello 😊")
		tr.AddWord("Hello")
		checkBelongs(t, tr, "😊", true)
	})

	t.Run("an emoji the frame does not have does not", func(t *testing.T) {
		tr := plainTracker("Hello world")
		tr.AddWord("Hello")
		checkBelongs(t, tr, "😊", false)
	})

	t.Run("part of the next word belongs", func(t *testing.T) {
		checkBelongs(t, plainTracker("hello world"), "hel", true)
	})

	t.Run("nothing belongs to a finished frame", func(t *testing.T) {
		tr := plainTracker("hi")
		tr.AddWord("hi")
		checkBelongs(t, tr, "extra", false)
	})

	t.Run("what belongs moves on with the words", func(t *testing.T) {
		tr := plainTracker("hello world")
		tr.AddWord("hello")
		checkBelongs(t, tr, "world", true)
		checkBelongs(t, tr, "hello", false)
	})
}

// A token straddling two frames, without an original text.
func TestTrackerOverflowPorted(t *testing.T) {
	t.Run("the overflow keeps what follows the split", func(t *testing.T) {
		tr := plainTracker("1111")
		checkAdd(t, tr, "1111And", true)
		checkFrameWord(t, tr, "1111")
		checkOverflow(t, tr, "And")
	})

	t.Run("a card number running into the next frame", func(t *testing.T) {
		first := plainTracker("4111 1111 1111 1111")
		second := plainTracker("And your")
		addWords(first, "4111", "1111", "1111")
		checkAdd(t, first, "1111And", true)
		checkFrameWord(t, first, "1111")
		checkOverflow(t, first, "And")

		over, _ := first.OverflowWord()
		checkAdd(t, second, over, false)
		checkFrameWord(t, second, "And")
		checkAdd(t, second, "your", true)
	})
}

// Each word maps back to its span of the original text.
func TestTrackerLLMText(t *testing.T) {
	t.Run("without an original text nothing is attributed", func(t *testing.T) {
		tr := plainTracker("hello world")
		tr.AddWord("hello")
		checkNoRawText(t, tr)
	})

	t.Run("an original text with no tags", func(t *testing.T) {
		tr := NewWordCompletionTracker("hello world", "", "hello world")
		tr.AddWord("hello")
		checkRawText(t, tr, "hello")
		if tr.IsComplete() {
			t.Fatal("the frame completed early")
		}
		tr.AddWord("world")
		checkRawText(t, tr, "world")
		if !tr.IsComplete() {
			t.Fatal("the frame did not complete")
		}
	})

	t.Run("the closing tag goes with the last word", func(t *testing.T) {
		tr := NewWordCompletionTracker("hello", "", "<card>hello</card>")
		tr.AddWord("hello")
		checkRawText(t, tr, "<card>hello</card>")
		if !tr.IsComplete() {
			t.Fatal("the frame did not complete")
		}
	})

	t.Run("a word mid frame leaves the closing tag", func(t *testing.T) {
		tr := NewWordCompletionTracker("hello world", "", "<card>hello world</card>")
		tr.AddWord("hello")
		checkRawText(t, tr, "<card>hello")
		if tr.IsComplete() {
			t.Fatal("the frame completed early")
		}
		tr.AddWord("world")
		checkRawText(t, tr, "world</card>")
		if !tr.IsComplete() {
			t.Fatal("the frame did not complete")
		}
	})

	t.Run("closing out attributes all that is left", func(t *testing.T) {
		tr := NewWordCompletionTracker("4111 1111 1111 1111", "", "<card>4111 1111 1111 1111</card>")
		tr.AddWord("4111")
		tr.AddWord("WRONG")
		checkRawText(t, tr, "1111 1111 1111</card>")
		if !tr.IsComplete() {
			t.Fatal("the frame was not closed out")
		}
	})

	t.Run("synthesis markup on the text sent", func(t *testing.T) {
		tr := NewWordCompletionTracker("<spell>4111 1111</spell>", "", "<card>4111 1111</card>")
		tr.AddWord("4111")
		checkRawText(t, tr, "<card>4111")
		tr.AddWord("1111")
		checkRawText(t, tr, "1111</card>")
		if !tr.IsComplete() {
			t.Fatal("the frame did not complete")
		}
	})
}

// What has been spoken so far, as sent and as written.
func TestTrackerAccumulatedText(t *testing.T) {
	t.Run("before anything is spoken, nothing is", func(t *testing.T) {
		if got := plainTracker("hello world").AccumulatedTTSText(); got != "" {
			t.Fatalf("spoken = %q, want nothing", got)
		}
	})

	t.Run("partway through, the words spoken", func(t *testing.T) {
		tr := plainTracker("hello world")
		tr.AddWord("hello")
		if got := tr.AccumulatedTTSText(); got != "hello" {
			t.Fatalf("spoken = %q, want %q", got, "hello")
		}
	})

	t.Run("once complete, all of it", func(t *testing.T) {
		tr := plainTracker("hello world")
		addWords(tr, "hello", "world")
		if got := tr.AccumulatedTTSText(); got != "hello world" {
			t.Fatalf("spoken = %q, want all of it", got)
		}
	})

	t.Run("trailing punctuation is spoken with its word", func(t *testing.T) {
		tr := plainTracker("Hello, world!")
		tr.AddWord("Hello,")
		if got := tr.AccumulatedTTSText(); got != "Hello," {
			t.Fatalf("spoken = %q, want %q", got, "Hello,")
		}
	})

	t.Run("spoken and left make the whole", func(t *testing.T) {
		const text = "hello world"
		tr := plainTracker(text)
		tr.AddWord("hello")
		if got := tr.AccumulatedTTSText() + " " + tr.RemainingTTSText(true); got != text {
			t.Fatalf("spoken and left = %q, want %q", got, text)
		}
	})

	t.Run("closing out does not move what was spoken", func(t *testing.T) {
		tr := plainTracker("number is")
		addWords(tr, "number", "4111")
		if got := tr.AccumulatedTTSText(); got != "number" {
			t.Fatalf("spoken = %q, want %q", got, "number")
		}
	})

	t.Run("a reset takes it back to nothing", func(t *testing.T) {
		tr := plainTracker("hello world")
		addWords(tr, "hello", "world")
		if got := tr.AccumulatedTTSText(); got != "hello world" {
			t.Fatalf("spoken = %q, want all of it", got)
		}
		tr.Reset()
		if got := tr.AccumulatedTTSText(); got != "" {
			t.Fatalf("spoken = %q after a reset, want nothing", got)
		}
	})

	t.Run("without an original text there is none", func(t *testing.T) {
		tr := plainTracker("hello world")
		if _, ok := tr.AccumulatedRawText(); ok {
			t.Fatal("a frame with no original text reported some")
		}
		tr.AddWord("hello")
		if _, ok := tr.AccumulatedRawText(); ok {
			t.Fatal("a frame with no original text reported some after a word")
		}
	})

	checkWritten := func(t *testing.T, tr *WordCompletionTracker, want string) {
		t.Helper()
		if got, ok := tr.AccumulatedRawText(); !ok || got != want {
			t.Fatalf("written so far = %q (set=%v), want %q", got, ok, want)
		}
	}

	t.Run("before anything is spoken, none of the original", func(t *testing.T) {
		checkWritten(t, NewWordCompletionTracker("4111 1111", "", "<card>4111 1111</card>"), "")
	})

	t.Run("partway through, the opening tag and the first word", func(t *testing.T) {
		tr := NewWordCompletionTracker("4111 1111", "", "<card>4111 1111</card>")
		tr.AddWord("4111")
		checkWritten(t, tr, "<card>4111")
	})

	t.Run("once complete, the closing tag too", func(t *testing.T) {
		tr := NewWordCompletionTracker("4111 1111", "", "<card>4111 1111</card>")
		addWords(tr, "4111", "1111")
		checkWritten(t, tr, "<card>4111 1111</card>")
	})

	t.Run("spoken and left make the whole original", func(t *testing.T) {
		const llm = "<card>4111 1111</card>"
		tr := NewWordCompletionTracker("4111 1111", "", llm)
		tr.AddWord("4111")
		acc, _ := tr.AccumulatedRawText()
		rem, _ := tr.RemainingRawText(true)
		if got := strings.TrimRight(acc, " ") + " " + rem; got != llm {
			t.Fatalf("spoken and left = %q, want %q", got, llm)
		}
	})

	t.Run("closing out takes all of the original", func(t *testing.T) {
		const llm = "<card>4111 1111 1111 1111</card>"
		tr := NewWordCompletionTracker("4111 1111 1111 1111", "", llm)
		addWords(tr, "4111", "WRONG")
		checkWritten(t, tr, llm)
	})

	t.Run("a reset takes the original back to nothing", func(t *testing.T) {
		tr := NewWordCompletionTracker("hello world", "", "<card>hello world</card>")
		addWords(tr, "hello", "world")
		checkWritten(t, tr, "<card>hello world</card>")
		tr.Reset()
		checkWritten(t, tr, "")
	})
}

// Chinese reported as whole groups of characters merged into one token.
func TestTrackerChinese(t *testing.T) {
	t.Run("one merged group", func(t *testing.T) {
		checkAdd(t, plainTracker("你好，我是"), "你好，我是", true)
	})

	t.Run("two groups for one frame", func(t *testing.T) {
		tr := plainTracker("你好，我是你的智能")
		checkAdd(t, tr, "你好，我是", false)
		checkAdd(t, tr, "你的智能", true)
	})

	t.Run("the cursor lands between the groups", func(t *testing.T) {
		tr := plainTracker("你好，我是你的智能")
		tr.AddWord("你好，我是")
		if got := tr.RemainingTTSText(true); got != "你的智能" {
			t.Fatalf("what is left = %q, want %q", got, "你的智能")
		}
	})
}

// A transform that changes what is spoken ("$5," read as "five dollars,").
const (
	billingUserFacing = "Your balance is $5, due on 3/15. Call us at 555-1234."
	billingTTS        = "Your balance is five dollars, due on 3/15. Call us at 555-1234."
)

//nolint:gochecknoglobals // read-only test data
var billingWords = []string{
	"Your", "balance", "is", "five", "dollars,", "due", "on", "3/15.", "Call", "us", "at", "555-1234.",
}

func TestTrackerWithTransforms(t *testing.T) {
	billing := func(llm string) *WordCompletionTracker {
		return NewWordCompletionTracker(billingTTS, billingUserFacing, llm)
	}
	shownLen := func(tr *WordCompletionTracker) int { return len([]rune(tr.AccumulatedUserFacingText())) }

	t.Run("a segment map is built when the texts differ", func(t *testing.T) {
		if billing("").segmentMap == nil {
			t.Fatal("no segment map")
		}
	})

	t.Run("a segment map is always built", func(t *testing.T) {
		if plainTracker("hello world").segmentMap == nil {
			t.Fatal("no segment map")
		}
	})

	t.Run("without a transform the caption follows each word", func(t *testing.T) {
		tr := plainTracker("hello world")
		tr.AddWord("hello")
		if got := tr.AccumulatedUserFacingText(); got != "hello" || tr.Suppress() {
			t.Fatalf("shown = %q, suppressed = %v, want the word shown", got, tr.Suppress())
		}
	})

	t.Run("words before the transform are not suppressed", func(t *testing.T) {
		tr := billing("")
		addWords(tr, "Your", "balance", "is")
		if tr.Suppress() {
			t.Fatal("suppressed")
		}
	})

	t.Run("a word inside the transform is suppressed", func(t *testing.T) {
		tr := billing("")
		addWords(tr, "Your", "balance", "is", "five")
		if !tr.Suppress() {
			t.Fatal("not suppressed")
		}
	})

	t.Run("the word completing the transform is not suppressed", func(t *testing.T) {
		tr := billing("")
		addWords(tr, "Your", "balance", "is", "five", "dollars,")
		if tr.Suppress() {
			t.Fatal("suppressed")
		}
	})

	t.Run("words after the transform are not suppressed", func(t *testing.T) {
		tr := billing("")
		addWords(tr, "Your", "balance", "is", "five", "dollars,", "due")
		if tr.Suppress() {
			t.Fatal("suppressed")
		}
	})

	t.Run("a reset is not suppressed", func(t *testing.T) {
		tr := billing("")
		addWords(tr, "Your", "balance", "is", "five")
		tr.Reset()
		if tr.Suppress() {
			t.Fatal("suppressed after a reset")
		}
	})

	t.Run("the caption holds inside the transform", func(t *testing.T) {
		tr := billing("")
		addWords(tr, "Your", "balance", "is")
		before := shownLen(tr)
		tr.AddWord("five")
		if got := shownLen(tr); got != before {
			t.Fatalf("caption moved from %d to %d inside the transform", before, got)
		}
	})

	t.Run("the caption jumps when the transform completes", func(t *testing.T) {
		tr := billing("")
		addWords(tr, "Your", "balance", "is", "five")
		before := shownLen(tr)
		tr.AddWord("dollars,")
		want := len([]rune(billingUserFacing[:strings.Index(billingUserFacing, "$5,")+len("$5,")]))
		if got := shownLen(tr); got != want || got <= before {
			t.Fatalf("caption at %d (from %d), want %d", got, before, want)
		}
	})

	t.Run("what is shown after the transform", func(t *testing.T) {
		tr := billing("")
		addWords(tr, "Your", "balance", "is", "five", "dollars,")
		if got := tr.AccumulatedUserFacingText(); got != "Your balance is $5," {
			t.Fatalf("shown = %q", got)
		}
	})

	t.Run("what is left after the transform", func(t *testing.T) {
		tr := billing("")
		addWords(tr, "Your", "balance", "is", "five", "dollars,")
		rem := tr.RemainingUserFacingText(true)
		if !strings.HasPrefix(rem, "due on 3/15.") || !strings.Contains(rem, "555-1234.") {
			t.Fatalf("left = %q", rem)
		}
	})

	t.Run("shown and left make the whole", func(t *testing.T) {
		tr := billing("")
		addWords(tr, "Your", "balance", "is", "five", "dollars,")
		if got := tr.AccumulatedUserFacingText() + tr.RemainingUserFacingText(false); got != billingUserFacing {
			t.Fatalf("shown and left = %q", got)
		}
	})

	t.Run("no word but the last completes it", func(t *testing.T) {
		tr := billing("")
		for _, w := range billingWords[:len(billingWords)-1] {
			checkAdd(t, tr, w, false)
		}
	})

	t.Run("the last word completes it", func(t *testing.T) {
		tr := billing("")
		addWords(tr, billingWords[:len(billingWords)-1]...)
		checkAdd(t, tr, billingWords[len(billingWords)-1], true)
	})

	t.Run("once complete, all of it is shown", func(t *testing.T) {
		tr := billing("")
		addWords(tr, billingWords...)
		if got := tr.AccumulatedUserFacingText(); got != billingUserFacing {
			t.Fatalf("shown = %q", got)
		}
	})

	t.Run("a word inside the transform is attributed nothing", func(t *testing.T) {
		tr := billing(billingUserFacing)
		addWords(tr, "Your", "balance", "is", "five")
		checkNoRawText(t, tr)
	})

	t.Run("the word completing the transform is attributed the original", func(t *testing.T) {
		tr := billing(billingUserFacing)
		addWords(tr, "Your", "balance", "is", "five", "dollars,")
		checkRawText(t, tr, "$5,")
	})

	t.Run("an unchanged word is attributed itself", func(t *testing.T) {
		tr := billing(billingUserFacing)
		tr.AddWord("Your")
		if got, ok := tr.RawText(true); !ok || !strings.Contains(got, "Your") {
			t.Fatalf("attributed %q (set=%v)", got, ok)
		}
	})

	t.Run("a word after the transform is attributed itself", func(t *testing.T) {
		tr := billing(billingUserFacing)
		addWords(tr, "Your", "balance", "is", "five", "dollars,", "due")
		if got, ok := tr.RawText(true); !ok || !strings.Contains(got, "due") {
			t.Fatalf("attributed %q (set=%v)", got, ok)
		}
	})
}

// Single transforms that end the frame or change a word's length.
func TestTrackerTransformsOfOneWord(t *testing.T) {
	t.Run("a transform ending the utterance is attributed the original", func(t *testing.T) {
		tr := NewWordCompletionTracker("Price is five dollars", "Price is $5", "Price is $5")
		addWords(tr, "Price", "is", "five")
		checkAdd(t, tr, "dollars", true)
		checkRawText(t, tr, "$5")
	})

	t.Run("a change of case and length takes the transform path", func(t *testing.T) {
		const sentence = "We run HIIT classes on Tuesday."
		tr := NewWordCompletionTracker("We run hit classes on Tuesday.", sentence, sentence)
		addWords(tr, "We", "run", "hit")
		if got, _ := tr.RawText(true); !strings.Contains(got, "HIIT") {
			t.Fatalf("attributed %q, want it to hold HIIT", got)
		}
		addWords(tr, "classes", "on", "Tuesday.")
		if !tr.IsComplete() {
			t.Fatal("the frame did not complete")
		}
	})

	t.Run("an accented word keeps its accent in the attribution", func(t *testing.T) {
		const sentence = "Bienvenue au café parisien."
		tr := NewWordCompletionTracker(sentence, sentence, sentence)
		addWords(tr, "Bienvenue", "au", "cafe")
		checkRawText(t, tr, "café")
	})
}

// French sets "?" off with a space and it is reported as its own token, so the
// frame is not finished until it lands and must not sweep the mark up early.
func TestPunctuationTheTextSetsOffStillWaitsForItsToken(t *testing.T) {
	const text = "Comment ça va ?"
	tr := NewWordCompletionTracker(text, text, text)
	for _, w := range []string{"Comment", "ça", "va"} {
		checkAdd(t, tr, w, false)
	}
	if got := tr.AccumulatedUserFacingText(); strings.Contains(got, "?") {
		t.Fatalf("shown = %q before the mark was reported", got)
	}
	checkAdd(t, tr, "?", true)
	if got := tr.AccumulatedUserFacingText(); got != text {
		t.Fatalf("shown = %q, want %q", got, text)
	}
}

// A closed-out frame keeps the original's delimiters on its remainder, though
// the text sent carries synthesis tags instead.
func TestForceCompleteAttributesTaggedRemainder(t *testing.T) {
	tr := NewWordCompletionTracker(
		"<spell>4111 1111 1111 1111</spell>", "4111 1111 1111 1111", "<card>4111 1111 1111 1111</card>")
	tr.AddWord("4111")
	checkAdd(t, tr, "WRONG", true)
	checkRawText(t, tr, "1111 1111 1111</card>")
}

// A garbled token followed by one that matches a little further on. The garbled
// one belongs nowhere, and the word that resyncs carries the text skipped.
func TestTrackerResync(t *testing.T) {
	const sentence = "This is how it is supposed to work"
	threeIn := func(llm string) *WordCompletionTracker {
		tr := NewWordCompletionTracker(sentence, "", llm)
		addWords(tr, "This", "is", "how")
		return tr
	}

	t.Run("a garbled token belongs nowhere", func(t *testing.T) {
		checkBelongs(t, threeIn(""), "ity", false)
	})

	t.Run("a rejected token leaves the cursor alone", func(t *testing.T) {
		tr := threeIn("")
		tr.WordBelongsHere("ity")
		if got := tr.RemainingTTSText(true); got != "it is supposed to work" {
			t.Fatalf("left = %q", got)
		}
		if got := tr.AccumulatedUserFacingText(); got != "This is how" {
			t.Fatalf("shown = %q", got)
		}
	})

	t.Run("the word that resyncs belongs", func(t *testing.T) {
		checkBelongs(t, threeIn(""), "ís", true)
	})

	t.Run("it carries the text it skipped", func(t *testing.T) {
		tr := threeIn("")
		tr.AddWord("ís")
		checkFrameWord(t, tr, "it is")
	})

	t.Run("it is attributed the original it skipped", func(t *testing.T) {
		tr := threeIn(sentence)
		tr.AddWord("ís")
		checkRawText(t, tr, "it is")
	})

	t.Run("the caption covers the text skipped", func(t *testing.T) {
		tr := threeIn("")
		tr.AddWord("ís")
		if got := tr.AccumulatedUserFacingText(); got != "This is how it is" {
			t.Fatalf("shown = %q", got)
		}
		if got := tr.RemainingUserFacingText(true); got != "supposed to work" {
			t.Fatalf("left = %q", got)
		}
	})

	t.Run("the frame completes normally after it", func(t *testing.T) {
		tr := threeIn("")
		tr.AddWord("ís")
		for _, w := range []string{"supposed", "to"} {
			checkBelongs(t, tr, w, true)
			checkAdd(t, tr, w, false)
		}
		checkAdd(t, tr, "work", true)
		if got := tr.RemainingTTSText(true); got != "" {
			t.Fatalf("left = %q, want nothing", got)
		}
	})

	t.Run("only a whole word can resync", func(t *testing.T) {
		tr := threeIn("")
		checkBelongs(t, tr, "supp", false)
		checkBelongs(t, tr, "supposed", true)
	})

	t.Run("a word further on sweeps all before it", func(t *testing.T) {
		tr := threeIn("")
		tr.AddWord("supposed")
		checkFrameWord(t, tr, "it is supposed")
	})

	t.Run("a foreign word is never placed", func(t *testing.T) {
		checkBelongs(t, threeIn(""), "banana", false)
	})

	t.Run("the reach is bounded", func(t *testing.T) {
		tr := plainTracker(sentence)
		tr.AddWord("This")
		checkBelongs(t, tr, "work", false)
	})

	t.Run("a word at the cursor sweeps nothing", func(t *testing.T) {
		tr := threeIn("")
		tr.AddWord("it")
		checkFrameWord(t, tr, "it")
	})
}

// Symbols inside the span a resync sweeps up ride along with the word that
// resyncs.
func TestTrackerResyncWithSymbols(t *testing.T) {
	t.Run("brackets around the skipped word are swept up", func(t *testing.T) {
		const text = "This is how (it) is supposed to work"
		tr := NewWordCompletionTracker(text, "", text)
		addWords(tr, "This", "is", "how")
		checkBelongs(t, tr, "ity", false)
		tr.AddWord("ís")
		checkFrameWord(t, tr, "(it) is")
		checkRawText(t, tr, "(it) is")
	})

	t.Run("an arrow between the skipped word and the match is swept up", func(t *testing.T) {
		const text = "This is how it → is supposed to work"
		tr := NewWordCompletionTracker(text, "", text)
		addWords(tr, "This", "is", "how")
		tr.AddWord("ís")
		checkFrameWord(t, tr, "it → is")
		if got := tr.AccumulatedUserFacingText(); got != "This is how it → is" {
			t.Fatalf("shown = %q", got)
		}
	})

	t.Run("a symbol token still takes the symbol path", func(t *testing.T) {
		const text = "This is how it → is supposed to work"
		tr := NewWordCompletionTracker(text, "", text)
		addWords(tr, "This", "is", "how", "it")
		checkBelongs(t, tr, "-", true)
	})
}

// Resyncing in a frame that also carries synthesis and original markup.
func TestTrackerResyncWithTags(t *testing.T) {
	const (
		tts        = "Call <spell>4111</spell> when it is ready"
		llm        = "Call <card>4111</card> when it is ready"
		userFacing = "Call 4111 when it is ready"
	)
	twoIn := func() *WordCompletionTracker {
		tr := NewWordCompletionTracker(tts, userFacing, llm)
		addWords(tr, "Call", "4111")
		return tr
	}

	t.Run("a garbled token after the tag belongs nowhere", func(t *testing.T) {
		checkBelongs(t, twoIn(), "whenx", false)
	})

	t.Run("the resync sweeps the skipped words", func(t *testing.T) {
		tr := twoIn()
		tr.AddWord("ís")
		checkFrameWord(t, tr, "when it is")
	})

	t.Run("the resync carries the skipped words into the context", func(t *testing.T) {
		tr := twoIn()
		tr.AddWord("ís")
		checkRawText(t, tr, "when it is")
	})

	t.Run("the caption skips the tag it never shows", func(t *testing.T) {
		tr := twoIn()
		tr.AddWord("ís")
		if got := tr.AccumulatedUserFacingText(); got != "Call 4111 when it is" {
			t.Fatalf("shown = %q", got)
		}
	})

	t.Run("the frame completes normally after it", func(t *testing.T) {
		tr := twoIn()
		tr.AddWord("ís")
		checkAdd(t, tr, "ready", true)
	})

	t.Run("the lookahead does not reach past a transformed span", func(t *testing.T) {
		tr := NewWordCompletionTracker(tts, userFacing, llm)
		tr.AddWord("Call")
		checkBelongs(t, tr, "ís", false)
	})
}

// Resyncing inside a rewritten span, which lands all at once.
func TestTrackerResyncInsideTransform(t *testing.T) {
	const (
		tts      = "Your balance is five dollars, due on 3/15."
		original = "Your balance is $5, due on 3/15."
	)
	threeIn := func() *WordCompletionTracker {
		tr := NewWordCompletionTracker(tts, original, original)
		addWords(tr, "Your", "balance", "is")
		return tr
	}

	t.Run("a garbled word inside the span belongs nowhere", func(t *testing.T) {
		checkBelongs(t, threeIn(), "fivex", false)
	})

	t.Run("the resync emits the spoken form it stepped over", func(t *testing.T) {
		tr := threeIn()
		tr.AddWord("dollars,")
		checkFrameWord(t, tr, "five dollars,")
	})

	t.Run("the resync completing the span is attributed the original", func(t *testing.T) {
		tr := threeIn()
		tr.AddWord("dollars,")
		checkRawText(t, tr, "$5,")
		if got := tr.AccumulatedUserFacingText(); got != "Your balance is $5," {
			t.Fatalf("shown = %q", got)
		}
	})

	t.Run("the frame completes normally after it", func(t *testing.T) {
		tr := threeIn()
		tr.AddWord("dollars,")
		checkAdd(t, tr, "due", false)
		checkAdd(t, tr, "on", false)
		checkAdd(t, tr, "3/15.", true)
	})
}

// A word the original text has nothing left to attribute to says so, or the
// context would record text the model never wrote, or record it twice.
func TestWordsWithNoLLMSpanOfTheirOwn(t *testing.T) {
	t.Run("a mark an earlier word carried is suppressed", func(t *testing.T) {
		const text = "Yeah, I can help"
		tr := NewWordCompletionTracker(text, text, text)
		tr.AddWord("Yeah")
		if tr.Suppress() {
			t.Fatal("the first word was suppressed")
		}
		tr.AddWord(",")
		checkNoRawText(t, tr)
		if !tr.Suppress() {
			t.Fatal("the comma that went with the word before it was not suppressed")
		}
		tr.AddWord("I")
		if tr.Suppress() {
			t.Fatal("the word after the comma was suppressed")
		}
	})

	t.Run("text the original never had is suppressed", func(t *testing.T) {
		tr := NewWordCompletionTracker("Hello 😊", "Hello 😊", "Hello")
		tr.AddWord("Hello")
		if tr.Suppress() {
			t.Fatal("the first word was suppressed")
		}
		tr.AddWord("😊")
		checkNoRawText(t, tr)
		if !tr.Suppress() {
			t.Fatal("the emoji the original never had was not suppressed")
		}
	})

	t.Run("without an original text nothing is suppressed", func(t *testing.T) {
		tr := plainTracker("Hello world")
		for _, w := range []string{"Hello", "world"} {
			tr.AddWord(w)
			if tr.Suppress() {
				t.Fatalf("%q was suppressed", w)
			}
		}
	})
}

// A punctuation mark reported as its own word keeps the two remainders in step,
// and a mark not yet reported stays in what is left.
func TestPunctuationReportedOnItsOwn(t *testing.T) {
	both := func(t *testing.T, tr *WordCompletionTracker, want string) {
		t.Helper()
		if got := tr.RemainingTTSText(true); got != want {
			t.Fatalf("left to send = %q, want %q", got, want)
		}
		if got, _ := tr.RemainingRawText(true); got != want {
			t.Fatalf("left of the original = %q, want %q", got, want)
		}
	}
	same := func(text string) *WordCompletionTracker { return NewWordCompletionTracker(text, text, text) }

	t.Run("a mark alone", func(t *testing.T) {
		tr := same("Yeah, I can help")
		addWords(tr, "Yeah", ",", "I")
		both(t, tr, "can help")
	})

	t.Run("a mark between two words", func(t *testing.T) {
		tr := same("1-2 and more text")
		addWords(tr, "1", "-", "2")
		both(t, tr, "and more text")
	})

	t.Run("a mark not yet reported stays in what is left", func(t *testing.T) {
		tr := same("It is done. Next sentence here.")
		addWords(tr, "It", "is", "done")
		both(t, tr, ". Next sentence here.")
	})

	t.Run("a mark spoken with its word is not owed back", func(t *testing.T) {
		tr := same("It is done. Next sentence here.")
		addWords(tr, "It", "is", "done.")
		if got, _ := tr.AccumulatedRawText(); got != "It is done." {
			t.Fatalf("written so far = %q", got)
		}
		if got, _ := tr.RemainingRawText(true); got != "Next sentence here." {
			t.Fatalf("left of the original = %q", got)
		}
	})

	t.Run("marks of a script without spaces, each on its own", func(t *testing.T) {
		tr := same("確認いたします…ゼロ、きゅう、ゼロ")
		addWords(tr, "確", "認", "い", "た", "し", "ま", "す", "…", "ゼ", "ロ", "、", "きゅ", "う")
		both(t, tr, "、ゼロ")
		if got, _ := tr.AccumulatedRawText(); got != "確認いたします…ゼロ、きゅう" {
			t.Fatalf("written so far = %q", got)
		}
	})

	t.Run("a frame ended one character short of a mark", func(t *testing.T) {
		tr := same("確認いたします…ゼロ、いち")
		addWords(tr, "確", "認", "い", "た", "し", "ま", "す")
		both(t, tr, "…ゼロ、いち")
	})
}
