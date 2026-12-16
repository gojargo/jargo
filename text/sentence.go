package text

import (
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/gojargo/jargo/internal/pytext"
	"github.com/gojargo/jargo/internal/sentencex"
)

// sentenceEndingPunctuation is every mark that can end a sentence, across the
// scripts a voice agent is likely to speak.
//
//nolint:gochecknoglobals // read-only lookup table
var sentenceEndingPunctuation = map[rune]bool{
	// Latin script (most European languages, Filipino).
	'.': true, '!': true, '?': true, ';': true, '…': true,
	// East Asian (Chinese, Japanese, Korean).
	'。': true, '？': true, '！': true, '；': true, '．': true, '｡': true,
	// Indic scripts.
	'।': true, '॥': true,
	// Arabic script (Arabic, Persian, Urdu, Pashto).
	'؟': true, '؛': true, '۔': true, '؏': true,
	// Myanmar.
	'၊': true, '။': true,
	// Khmer.
	'។': true, '៕': true,
	// Tibetan.
	'།': true, '༎': true,
	// Armenian (the full stop; its question and exclamation marks are written
	// over a vowel inside the word, so they end nothing).
	'։': true,
	// Ethiopic (Amharic).
	'።': true, '፧': true, '፨': true,
}

// latinSentenceEndingPunctuation is the punctuation the sentence rules
// disambiguate, since a period also appears in abbreviations and decimals.
//
//nolint:gochecknoglobals // read-only lookup table
var latinSentenceEndingPunctuation = map[rune]bool{
	'.': true, '!': true, '?': true, ';': true, '…': true,
}

// IsSentenceEnding reports whether r can end a sentence.
func IsSentenceEnding(r rune) bool { return sentenceEndingPunctuation[r] }

// IsUnambiguousSentenceEnding reports whether r is sentence-ending
// punctuation outside the Latin set (".", "!", "?", ";", "…"): it ends a
// sentence without needing the rules' judgement, which is what makes it usable
// for a script they do not cover.
func IsUnambiguousSentenceEnding(r rune) bool {
	return sentenceEndingPunctuation[r] && !latinSentenceEndingPunctuation[r]
}

// ReplaceMatch replaces every from with to inside the section of text that
// match spans, a start and end byte offset as regexp's FindStringIndex returns
// them, and leaves the rest of text as it is.
func ReplaceMatch(text string, match []int, from, to string) string {
	start, end := match[0], match[1]
	return text[:start] + strings.ReplaceAll(text[start:end], from, to) + text[end:]
}

// ResolveSentenceTokenizerLanguage normalizes a language code for the sentence
// rules' fallback map: lowercased, reduced to its base code ("pt-BR" and "pt_BR"
// become "pt"). Empty and "auto" use English. A code the rules do not know is
// resolved by the rules themselves.
func ResolveSentenceTokenizerLanguage(language string) string {
	normalized := strings.ToLower(pytext.Strip(language))
	normalized, _, _ = strings.Cut(strings.ReplaceAll(normalized, "_", "-"), "-")
	if normalized == "" || normalized == "auto" {
		return "en"
	}
	return normalized
}

// sentTokenize splits text into sentences, keeping the source offsets up to the
// whitespace between them: the whitespace separating two sentences belongs to
// the one that follows, so trailing whitespace stays in a buffer until that
// sentence is emitted.
func sentTokenize(language, text string) []string {
	var (
		sentences []string
		pending   string
	)
	for _, span := range sentencex.Segment(language, text) {
		pending += span
		if pytext.Strip(span) != "" {
			sentence := strings.TrimRightFunc(pending, pytext.IsSpace)
			sentences = append(sentences, sentence)
			pending = pending[len(sentence):]
		}
	}
	return sentences
}

// openingQuotes are the quote marks a quoted word can open with.
const openingQuotes = "\"'“‘«‹„‟「『"

// quotedWordEnd finds a quoted word ending in a period at the end of text: one
// or more opening quotes not preceded by a word character, then word characters
// or periods, then a final period. It reports the byte span of the quotes.
func quotedWordEnd(text string) (start, end int, ok bool) {
	if !strings.HasSuffix(text, ".") {
		return 0, 0, false
	}
	// Walk back over the word, which is word characters and periods, then over
	// the quotes before it.
	i := len(text) - 1
	for i > 0 {
		r, size := utf8.DecodeLastRuneInString(text[:i])
		if r != '.' && !isWordRune(r) {
			break
		}
		i -= size
	}
	if i == len(text)-1 {
		return 0, 0, false // no word character before the final period
	}
	end = i
	for i > 0 {
		r, size := utf8.DecodeLastRuneInString(text[:i])
		if !strings.ContainsRune(openingQuotes, r) {
			break
		}
		i -= size
	}
	if i == end {
		return 0, 0, false
	}
	if i > 0 {
		if r, _ := utf8.DecodeLastRuneInString(text[:i]); isWordRune(r) {
			// The first quote follows a word character, so the match starts at
			// the next quote, which follows a quote; with only one, there is
			// none.
			_, size := utf8.DecodeRuneInString(text[i:])
			if i += size; i == end {
				return 0, 0, false
			}
		}
	}
	return i, end, true
}

// isWordRune reports whether r is a word character: a letter, a number or an
// underscore.
func isWordRune(r rune) bool { return r == '_' || unicode.IsLetter(r) || unicode.IsNumber(r) }

// listMarker matches a numbered-list marker such as "1." at the start of a line,
// with the space or tab after it, which is left alone when the marker is
// blanked.
//
//nolint:gochecknoglobals // compiled once, read-only
var listMarker = regexp.MustCompile(`(?m)^[ \t]*\p{Nd}+\.[ \t]`)

// blankListMarkers replaces each numbered-list marker in text with spaces of
// the same byte width.
func blankListMarkers(text string) string {
	return listMarker.ReplaceAllStringFunc(text, func(m string) string {
		return strings.Repeat(" ", len(m)-1) + m[len(m)-1:]
	})
}

// matchEndOfSentence is what the aggregators find a boundary with. It is a
// variable so a test can count and steer the checks the lookahead makes.
//
//nolint:gochecknoglobals // swapped by tests
var matchEndOfSentence = MatchEndOfSentence

// MatchEndOfSentence returns the byte offset just past the end of the first
// complete sentence in text, in the given language, or 0 when text does not
// yet hold one. An empty language uses English.
//
// The rules' answer is verified before it is trusted: asked about a fragment
// they return it as one sentence, and LLM output arrives a token at a time, so
// a lone sentence counts only when the text ends on sentence-ending
// punctuation.
func MatchEndOfSentence(text, language string) int {
	text = strings.TrimRightFunc(text, pytext.IsSpace)
	if text == "" {
		return 0
	}
	code := ResolveSentenceTokenizerLanguage(language)
	// The rules split after a list marker ("1. The" becomes "1.", "The"). The
	// marker is blanked with spaces of the same byte width, so it stays with its
	// item and the offsets still refer to the text. The digits are blanked too,
	// because some languages' rules (German, Finnish, Czech) never start a
	// sentence at a digit, which would merge each item into the one before it.
	tokenizerText := blankListMarkers(text)
	sentences := sentTokenize(code, tokenizerText)
	if len(sentences) == 0 {
		return 0
	}
	first := sentences[0]

	// With an unfinished quote such as 'She said, "Dr. S', the rules can split
	// after '"Dr.'. A proposed split after a quoted word ending in a period is
	// checked again, letting the rules decide whether that word is an
	// abbreviation.
	if len(sentences) > 1 {
		if start, end, ok := quotedWordEnd(first); ok {
			// Only the opening quotes are replaced, with spaces of the same byte
			// width, so the rules see the abbreviation without the quote and the
			// offsets still refer to the text, which keeps its quotes.
			tokenizerText = tokenizerText[:start] + strings.Repeat(" ", end-start) + tokenizerText[end:]
			sentences = sentTokenize(code, tokenizerText)
			first = sentences[0]
		}
	}

	// A single span can be an incomplete fragment; require terminal punctuation.
	if len(sentences) == 1 && first == tokenizerText {
		if last, ok := lastRune(text); ok && sentenceEndingPunctuation[last] {
			return len(text)
		}
		// Punctuation that needs no disambiguation delimits a sentence in a
		// script the rules do not cover.
		for i, r := range text {
			if IsUnambiguousSentenceEnding(r) {
				return i + utf8.RuneLen(r)
			}
		}
		return 0
	}

	if len(sentences) > 1 {
		end := len(first)
		// The rules give a span's closing markers to the next sentence
		// ("**Hi!", "** Next"). They are kept here when they close a span this
		// sentence left open.
		if markersEnd, closerEnd, ok := emphasisCloser(text, end); ok {
			if len(OpenEmphasisRuns(text[:markersEnd])) < len(OpenEmphasisRuns(text[:end])) {
				end = closerEnd
			}
		}
		return end
	}
	return 0
}

// emphasisCloser matches, at byte offset i, closing emphasis markers and any
// sentence punctuation after them, before whitespace, as in "*Hi!*. Next". It
// returns where the markers end and where the match ends. Strikethrough is
// left out: a struck sentence kept whole transforms to nothing, which the TTS
// leaves out of the context.
func emphasisCloser(text string, i int) (markersEnd, end int, ok bool) {
	j := i
	for j < len(text) && (text[j] == '*' || text[j] == '_') {
		j++
	}
	if j == i {
		return 0, 0, false
	}
	k := j
	for k < len(text) {
		r, size := utf8.DecodeRuneInString(text[k:])
		if !sentenceEndingPunctuation[r] {
			break
		}
		k += size
	}
	if r, _ := utf8.DecodeRuneInString(text[k:]); k >= len(text) || !pytext.IsSpace(r) {
		return 0, 0, false
	}
	return j, k, true
}

// OpenEmphasisRuns finds the Markdown emphasis runs (of "*" or of "_") that
// text opens and leaves open, outermost first: ["**", "_"] for "**Note: _this".
//
// A run touching the text after it, with no letter or digit before it, opens
// ("*Hi"). A run touching the text before it, with no letter or digit after
// it, closes the innermost open runs it matches ("Hi*"). Bullets ("* item"),
// "2*3" and "my_var" neither open nor close.
func OpenEmphasisRuns(text string) []string {
	var runs []string
	for i := 0; i < len(text); {
		if text[i] != '*' && text[i] != '_' {
			i++
			continue
		}
		j := i
		for j < len(text) && text[j] == text[i] {
			j++
		}
		run := text[i:j]
		before, _ := utf8.DecodeLastRuneInString(text[:i])
		hasBefore := i > 0
		after, _ := utf8.DecodeRuneInString(text[j:])
		hasAfter := j < len(text)
		if touchesText(before, hasBefore) && !isAlnumRune(after, hasAfter) {
			for len(runs) > 0 && strings.HasPrefix(run, runs[len(runs)-1]) {
				run = run[len(runs[len(runs)-1]):]
				runs = runs[:len(runs)-1]
			}
		}
		if run != "" && touchesText(after, hasAfter) && !isAlnumRune(before, hasBefore) {
			runs = append(runs, run)
		}
		i = j
	}
	return runs
}

// touchesText reports whether a rune beside an emphasis run is there and is
// not whitespace.
func touchesText(r rune, ok bool) bool { return ok && !pytext.IsSpace(r) }

// isAlnumRune reports whether a rune beside an emphasis run is there and is a
// letter or digit.
func isAlnumRune(r rune, ok bool) bool { return ok && pytext.IsAlnum(r) }

// lastRune returns the final rune of text.
func lastRune(text string) (rune, bool) {
	if text == "" {
		return 0, false
	}
	r, _ := utf8.DecodeLastRuneInString(text)
	return r, true
}
