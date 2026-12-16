package text_test

import (
	"testing"
	"unicode/utf8"

	"github.com/gojargo/jargo/text"
)

// These tests follow tests/test_utils_string.py. Offsets there count
// characters; MatchEndOfSentence returns bytes, so endChars converts.

// endChars is the end of the first sentence in s as a character offset.
func endChars(s, language string) int {
	return utf8.RuneCountInString(s[:text.MatchEndOfSentence(s, language)])
}

func TestEndOfSentence(t *testing.T) {
	for _, c := range []struct {
		text string
		want int
	}{
		{"This is a sentence.", 19},
		{"This is a sentence!", 19},
		{"This is a sentence?", 19},
		{"This is a sentence;", 19},
		{"This is a sentence...", 21},
		{"This is a sentence. This is another one", 19},
		{"This is for Mr. and Mrs. Jones.", 31},
		{"Meet the new Mr. and Mrs.", 25},
		{"U.S.A. and N.A.S.A.", 19},
		{"USA and NASA.", 13},
		{"My number is 123-456-7890.", 26},
		{"For information, call 411.", 26},
		{"My emails are foo@pipecat.ai and bar@pipecat.ai.", 48},
		{"My email is foo.bar@pipecat.ai.", 31},
		{"My email is spell(foo.bar@pipecat.ai).", 38},
		{"My email is <spell>foo.bar@pipecat.ai</spell>.", 46},
		{"The number pi is 3.14159.", 25},
		{"Valid scientific notation 1.23e4.", 33},
		{"Valid scientific notation 0.e4.", 31},
		{"It still early, it's 3:00 a.m.", 30},
		{"This is not a sentence", 0},
		{"This is not a sentence,", 0},
		{"This is not a sentence, ", 0},
		{"Ok, Mr. Smith let's ", 0},
		{"Dr. Walker, I presume ", 0},
		{"Prof. Walker, I presume ", 0},
		{"zweitens, und 3", 0},
		{"Heute ist Dienstag, der 3", 0}, // 3. Juli 2024
		{"America, or the U.S", 0},       // U.S.A.
		{"My emails are foo@pipecat.ai and bar@pipecat.ai", 0},
		{"The number pi is 3.14159", 0},
	} {
		if got := endChars(c.text, ""); got != c.want {
			t.Errorf("MatchEndOfSentence(%q) = %d characters, want %d", c.text, got, c.want)
		}
	}
}

// Sentence detection across language families and scripts.
func TestEndOfSentenceMultilingual(t *testing.T) {
	ends := map[string][]string{
		// Arabic script (Arabic, Urdu, Persian).
		"Arabic/Urdu": {"مرحبا؟", "السلام عليكم؛", "یہ اردو ہے۔"},
		"Chinese":     {"你好。", "你好！", "吃了吗？", "安全第一；"},
		"Hindi":       {"हैलो।", "हैलो！", "आप खाये हैं？", "सुरक्षा पहले।"},
		// East Asian (Japanese, Korean).
		"Japanese": {"こんにちは。", "元気ですか？", "ありがとう！"},
		"Korean":   {"안녕하세요。", "어떻게 지내세요？"},
		// Southeast Asian scripts: Thai with Devanagari-style punctuation.
		"Thai":    {"สวัสดี।"},
		"Myanmar": {"မင်္ဂလာပါ၊", "ကျေးဇူးတင်ပါတယ်။"},
		// Other Indic scripts (same punctuation as Hindi, different scripts).
		"Bengali": {"নমস্কার।", "আপনি কেমন আছেন？"},
		"Tamil":   {"வணக்கம்।", "நீங்கள் எப்படி இருக்கிறீர்கள்？"},
		// Armenian: the full stop ends the sentence, and the question and
		// exclamation marks sit over a vowel inside a word.
		"Armenian": {"Բարև։", "Ինչպե՞ս եք։", "Ի՜նչ գեղեցիկ է։"},
		// Ethiopic (Amharic).
		"Amharic": {"ሰላም።", "እንዴት ነዎት፧"},
		// Languages using Latin punctuation.
		"Latin script": {"Hola.", "Bonjour!", "Guten Tag?", "Привет.", "Γεια σας.", "שלום.", "გამარჯობა."},
	}
	for script, sentences := range ends {
		for _, s := range sentences {
			if text.MatchEndOfSentence(s, "") == 0 {
				t.Errorf("Failed for %s: %q", script, s)
			}
		}
	}
	// Commas do not end a sentence.
	for _, s := range []string{"مرحبا،", "你好，", "हैलो，"} {
		if got := text.MatchEndOfSentence(s, ""); got != 0 {
			t.Errorf("MatchEndOfSentence(%q) = %d, want 0", s, got)
		}
	}
}

// A mark written inside a word does not end a sentence there.
func TestEndOfSentenceIgnoresMarksInsideWords(t *testing.T) {
	// Armenian question and exclamation marks sit over the stressed vowel.
	for _, language := range []string{"", "hy"} {
		for _, c := range []struct {
			text string
			want int
		}{
			{"Ո՞վ", 0},
			{"Ինչո՞", 0},
			{"Ի՜նչ", 0},
			{"Ո՞վ է նա։ Նա", 9},
			{"Ի՜նչ գեղեցիկ է։ Նա", 15},
		} {
			if got := endChars(c.text, language); got != c.want {
				t.Errorf("language %q: MatchEndOfSentence(%q) = %d characters, want %d", language, c.text, got, c.want)
			}
		}
	}
	// The Lao cancellation mark silences the consonant it sits on.
	for _, language := range []string{"", "lo"} {
		if got := text.MatchEndOfSentence("ໃຊ້ໄຟລ໌ນີ້", language); got != 0 {
			t.Errorf("language %q: MatchEndOfSentence(Lao) = %d, want 0", language, got)
		}
	}
}

// CJK text with a lookahead character: the rules return the whole text as one
// sentence, and the unambiguous punctuation is found by the fallback scan.
func TestEndOfSentenceCJKWithLookahead(t *testing.T) {
	for _, c := range []struct {
		text string
		want int
	}{
		// Japanese.
		{"こんにちは。元", 6},
		{"元気ですか？は", 6},
		{"ありがとう！次", 6},
		// Chinese.
		{"你好世界。下", 5},
		{"你好吗？我", 4},
		// Korean.
		{"안녕하세요。다", 6},
		// Several sentences: the first is returned.
		{"こんにちは。元気ですか？は", 6},
		// Indic script.
		{"हैलो।अ", 5},
		// Arabic.
		{"مرحبا؟ك", 6},
	} {
		if got := endChars(c.text, ""); got != c.want {
			t.Errorf("MatchEndOfSentence(%q) = %d characters, want %d", c.text, got, c.want)
		}
	}
}

// The CJK fallback does not change how Latin text is handled.
func TestEndOfSentenceLatinNotAffectedByFallback(t *testing.T) {
	// The Latin "." is not in the unambiguous set.
	for _, s := range []string{"Mr. S", "Ok, Mr. Smith let's ", "The number pi is 3.14159", "America, or the U.S"} {
		if got := text.MatchEndOfSentence(s, ""); got != 0 {
			t.Errorf("MatchEndOfSentence(%q) = %d, want 0", s, got)
		}
	}
	for _, c := range []struct {
		text string
		want int
	}{
		{"This is a sentence. This is another one", 19},
		{"For information, call 411.", 26},
	} {
		if got := endChars(c.text, ""); got != c.want {
			t.Errorf("MatchEndOfSentence(%q) = %d characters, want %d", c.text, got, c.want)
		}
	}
}

func TestEndOfSentenceNumberedListMarker(t *testing.T) {
	for _, c := range []struct {
		text string
		want int
	}{
		// A line-start list marker is not a sentence on its own.
		{"1. T", 0},
		{"  12. The", 0},
		{"Options:\n1. Take", 0},
		{"1. Take a walk.\n2. Read", 15},
		{"Pick one.\n1. Walk", 9},
		// Numbers that end a sentence still split.
		{"The answer is 1. Next", 16},
		{"1990.\nThat was the year", 5},
		// The marker stays masked when an unfinished quote triggers a recheck.
		{`1. She said, "Dr. Smith`, 0},
	} {
		if got := endChars(c.text, ""); got != c.want {
			t.Errorf("MatchEndOfSentence(%q) = %d characters, want %d", c.text, got, c.want)
		}
	}
	// Languages whose rules never start a sentence at a digit still split
	// between items.
	for _, language := range []string{"de", "da", "fi", "cs", "sk", "ca"} {
		if got := endChars("1. Zug nehmen.\n2. Auto", language); got != 14 {
			t.Errorf("language %q: got %d characters, want 14", language, got)
		}
	}
}

func TestEndOfSentenceNumberedListMultilingual(t *testing.T) {
	// language, first item, start of the next item.
	for _, c := range []struct{ language, first, rest string }{
		{"en", "Options:\n1. Take the train.", "\n2. Drive"},
		{"fr", "Voici les options :\n1. Prendre le train.", "\n2. Prendre"},
		{"de", "Optionen:\n1. Den Zug nehmen.", "\n2. Mit"},
		{"es", "Opciones:\n1. Tomar el tren.", "\n2. Ir"},
		{"it", "Opzioni:\n1. Prendi il treno.", "\n2. Vai"},
		{"pt", "Opções:\n1. Pegar o trem.", "\n2. Ir"},
		{"ru", "Варианты:\n1. Поехать на поезде.", "\n2. Поехать"},
		{"hi", "विकल्प:\n1. ट्रेन लें।", "\n2. कार"},
		{"hi", "विकल्प:\n१. ट्रेन लें।", "\n२. कार"},
		{"ar", "الخيارات:\n1. ركوب القطار.", "\n2. قيادة"},
		{"ar", "الخيارات:\n١. ركوب القطار.", "\n٢. قيادة"},
		{"ja", "選択肢：\n1. 電車に乗る。", "\n2. 車で"},
		{"zh", "选项：\n1. 坐火车。", "\n2. 开车"},
	} {
		if got := text.MatchEndOfSentence(c.first+c.rest, c.language); got != len(c.first) {
			t.Errorf("language %q: MatchEndOfSentence(%q) = %d, want %d", c.language, c.first+c.rest, got, len(c.first))
		}
	}
}

func TestEndOfSentenceEmphasisCloser(t *testing.T) {
	for _, c := range []struct {
		text, language string
		want           int
	}{
		{"**Great question!** Let", "", 19},
		{"**_Wow!_** That", "", 10},
		{"*Wow **really**!* Next", "", 17},
		{"**Note: _this matters!_** Next", "", 25},
		{"**Bold *and italic!*** Next", "", 22},
		{"_Set my_var to 2*3!_ Next", "", 20},
		{"I loved *Oklahoma!*. It", "", 20},
		{"**नमस्ते!**। आप", "hi", 12},
		// Markers that close no span opened in the sentence stay.
		{"*Prices\nvary* by store.* Terms", "", 23},
		{"Our **best** plan is free.* Terms", "", 26},
		{"* Free shipping on orders.* Some", "", 26},
	} {
		if got := endChars(c.text, c.language); got != c.want {
			t.Errorf("MatchEndOfSentence(%q) = %d characters, want %d", c.text, got, c.want)
		}
	}
}

// Streaming LLM tokens: single tokens are not complete sentences, and
// accumulating them eventually forms one.
func TestEndOfSentenceStreamingTokens(t *testing.T) {
	for _, s := range []string{"Hello", "world", "The", "quick", "Hello world"} {
		if got := text.MatchEndOfSentence(s, ""); got != 0 {
			t.Errorf("MatchEndOfSentence(%q) = %d, want 0", s, got)
		}
	}
	if got := endChars("Hello world.", ""); got != 12 {
		t.Errorf("With punctuation = complete: got %d, want 12", got)
	}

	tokens := []string{"The", " quick", " brown", " fox", " jumps", "."}
	accumulated := ""
	for i, token := range tokens {
		accumulated += token
		got := text.MatchEndOfSentence(accumulated, "")
		if i < len(tokens)-1 {
			if got != 0 {
				t.Errorf("Should be incomplete at token %d: %q", i, accumulated)
			}
		} else if got != len(accumulated) {
			t.Errorf("Should be complete: %q", accumulated)
		}
	}

	if got := endChars("First sentence. Second incomplete", ""); got != 15 {
		t.Errorf("Should return end of first sentence: got %d, want 15", got)
	}
}

// tagsResult is a ParseStartEndTags result in the shape the upstream tests
// compare: the open tag or nil, and the resume offset.
type tagsResult struct {
	open  *text.StartEndTags
	index int
}

func checkTags(t *testing.T, s string, tags []text.StartEndTags, index int, want tagsResult) {
	t.Helper()
	open, next := text.ParseStartEndTags(s, tags, nil, index)
	if next != want.index || (open == nil) != (want.open == nil) || (open != nil && *open != *want.open) {
		t.Errorf("ParseStartEndTags(%q, %v, nil, %d) = %v, %d; want %v, %d",
			s, tags, index, open, next, want.open, want.index)
	}
}

func TestStartEndTagsEmpty(t *testing.T) {
	checkTags(t, "", nil, 0, tagsResult{nil, 0})
	checkTags(t, "Hello from Pipecat!", nil, 0, tagsResult{nil, 0})
}

func TestStartEndTagsSimple(t *testing.T) {
	a := text.StartEndTags{Start: "<a>", End: "</a>"}
	checkTags(t, "Hello from <a>Pipecat</a>!", []text.StartEndTags{a}, 0, tagsResult{nil, 25})
	checkTags(t, "Hello from <a>Pipecat", []text.StartEndTags{a}, 0, tagsResult{&a, 14})
	checkTags(t, "Hello from <a>Pipecat", []text.StartEndTags{a}, 6, tagsResult{&a, 14})

	spell := text.StartEndTags{Start: "spell(", End: ")"}
	checkTags(t, "Hello from spell(Pipecat)!", []text.StartEndTags{spell}, 0, tagsResult{nil, 25})
	checkTags(t, "Hello from spell(Pipecat", []text.StartEndTags{spell}, 0, tagsResult{&spell, 17})
}

func TestStartEndTagsMultiple(t *testing.T) {
	a := text.StartEndTags{Start: "<a>", End: "</a>"}
	checkTags(t, "Hello from <a>Pipecat</a>! Hello <a>World</a>!", []text.StartEndTags{a}, 0, tagsResult{nil, 45})
	checkTags(t, "Hello from <a>Pipecat</a>! Hello <a>World", []text.StartEndTags{a}, 0, tagsResult{&a, 36})
}

func TestStartEndTagsSeveralPairs(t *testing.T) {
	spell := text.StartEndTags{Start: "spell(", End: ")"}
	tags := []text.StartEndTags{{Start: "<a>", End: "</a>"}, spell}
	// A tag of any pair opens, not only the first pair's.
	checkTags(t, "Hello spell(Pip", tags, 0, tagsResult{&spell, 12})
	checkTags(t, "<a>Hi</a> and spell(Pipecat) now", tags, 0, tagsResult{nil, 28})
}

func TestStartEndTagsAPairWithOneDelimiter(t *testing.T) {
	bold := text.StartEndTags{Start: "**", End: "**"}
	tags := []text.StartEndTags{bold}
	checkTags(t, "It's **back", tags, 0, tagsResult{&bold, 7})
	checkTags(t, "It's **back up** now", tags, 0, tagsResult{nil, 16})
}

func checkPartial(t *testing.T, s string, candidates []string, want int) {
	t.Helper()
	if got := text.LongestTrailingPartialMatch(s, candidates); got != want {
		t.Errorf("LongestTrailingPartialMatch(%q, %q) = %d, want %d", s, candidates, got, want)
	}
}

func TestLongestTrailingPartialMatchEmptyAndNoMatch(t *testing.T) {
	checkPartial(t, "", []string{"<a>"}, 0)
	checkPartial(t, "Hello", nil, 0)
	checkPartial(t, "Hello", []string{"<a>"}, 0)
}

func TestLongestTrailingPartialMatchSingleCandidate(t *testing.T) {
	checkPartial(t, "Hello <", []string{"<think>"}, 1)
	checkPartial(t, "Hello <thin", []string{"<think>"}, 5)
	// A complete candidate is not a partial match (proper prefixes only).
	checkPartial(t, "Hello <think>", []string{"<think>"}, 0)
}

func TestLongestTrailingPartialMatchTextShorterThanCandidate(t *testing.T) {
	checkPartial(t, "<th", []string{"<think>"}, 3)
}

func TestLongestTrailingPartialMatchMultipleCandidatesLongestWins(t *testing.T) {
	// "<te" matches "<test>" (3) over the shared "<t" prefix of "<think>" (2).
	checkPartial(t, "Hi <te", []string{"<think>", "<test>"}, 3)
	checkPartial(t, "Hi <th", []string{"<think>", "<test>"}, 3)
	// The shared prefix alone matches both; the length is the same either way.
	checkPartial(t, "Hi <t", []string{"<think>", "<test>"}, 2)
	// Candidate order does not change the result.
	checkPartial(t, "Hi <te", []string{"<test>", "<think>"}, 3)
}

func TestLongestTrailingPartialMatchSingleCharCandidateHasNoProperPrefix(t *testing.T) {
	checkPartial(t, "Hello <", []string{"<"}, 0)
}
