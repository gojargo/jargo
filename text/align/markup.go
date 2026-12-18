package align

import (
	"strings"
	"unicode"
)

// What counts as a tag is decided in one place, markupEnd, by the text after
// the '<': a tag opens with a letter, '/', '!' or '?' (<break/>, </spell>,
// <!-- -->), or is a single word with no spaces, such as Rime's <500.0>,
// MiniMax's <#0.5#> or Gradium's <[happy]>. Any other '<' is content, so
// comparisons like "3 < 5 and 7 > 2" or "a <= b" are left alone.
//
// Two views of markup are built on that rule, and they differ on a single
// point: a '<' that could open a tag but has no '>' yet.
//
//   - stripMarkup treats it as an open tag and swallows the rest of the string.
//     That is correct for a fragment that may have been cut mid-tag, such as a
//     single token from a word-timestamp stream.
//   - stripCompleteMarkup treats it as content. That is correct for a complete
//     text, where an unclosed '<' is real ("<3").
//
// Every markup decision in the word-timestamp path routes through these, so
// the callers cannot disagree about which characters are a tag.

// llmMarkupMask fills a span the caller has marked as markup, for text no one
// reads. A run of it counts as a tag in markupEnd, and so is crossed for free
// by advanceByChars and advanceByAlnums.
const llmMarkupMask = '\x00'

// markupEnd returns the rune position just past the tag that starts at pos in
// runes, or -1 when no tag starts there. It is the single definition of a tag
// in the word-timestamp path (see above); a run of llmMarkupMask also counts as
// one.
//
// fragment says whether runes may end mid-tag. If so, a '<' that could still
// open a tag but has no '>' runs to the end of runes.
func markupEnd(runes []rune, pos int, fragment bool) int {
	if pos >= len(runes) {
		return -1
	}
	if runes[pos] == llmMarkupMask {
		end := pos
		for end < len(runes) && runes[end] == llmMarkupMask {
			end++
		}
		return end
	}
	return tagEnd(runes, pos, fragment)
}

// tagEnd is markupEnd for a tag written with '<', which is all a complete text
// holds.
func tagEnd(runes []rune, pos int, fragment bool) int {
	if pos >= len(runes) || runes[pos] != '<' {
		return -1
	}
	if pos+1 == len(runes) {
		// A '<' at the end of a fragment could still open a tag.
		if fragment {
			return len(runes)
		}
		return -1
	}
	opens, oneWord := tagOpening(runes[pos+1])
	if !opens {
		return -1
	}
	for i := pos + 2; i < len(runes); i++ {
		switch {
		case runes[i] == '>':
			return i + 1
		case oneWord && unicode.IsSpace(runes[i]):
			return -1
		}
	}
	if fragment {
		return len(runes)
	}
	return -1
}

// tagOpening reports whether a tag can open with first, the rune after its
// '<', and whether it is then a single word. A tag opens with a letter, '/',
// '!' or '?'; any other tag is a single word not opening with '<', '=' or '>',
// which a space ends as no tag.
func tagOpening(first rune) (opens, oneWord bool) {
	switch {
	case first < unicode.MaxASCII && unicode.IsLetter(first), first == '/', first == '!', first == '?':
		return true, false
	case !unicode.IsSpace(first) && first != '<' && first != '=' && first != '>':
		return true, true
	default:
		return false, false
	}
}

// hasMarkup reports whether text holds a tag, or a '<' that could still open
// one.
func hasMarkup(text string) bool {
	runes := []rune(text)
	for i := range runes {
		if markupEnd(runes, i, true) != -1 {
			return true
		}
	}
	return false
}

// completeTagSpans returns the [start, end) rune spans of every complete tag in
// runes, as tagEnd defines them.
func completeTagSpans(runes []rune) [][2]int {
	var spans [][2]int
	for i := 0; i < len(runes); {
		if end := tagEnd(runes, i, false); end != -1 {
			spans = append(spans, [2]int{i, end})
			i = end
			continue
		}
		i++
	}
	return spans
}

// stripCompleteMarkup removes well-formed <...> tags from a complete text.
// Unlike stripMarkup, a '<' with no later '>' is left in place as real content
// rather than swallowing the rest of text, since a static text cannot be cut
// mid-tag.
func stripCompleteMarkup(text string) string {
	runes := []rune(text)
	spans := completeTagSpans(runes)
	if spans == nil {
		return text
	}
	var b strings.Builder
	last := 0
	for _, sp := range spans {
		b.WriteString(string(runes[last:sp[0]]))
		last = sp[1]
	}
	b.WriteString(string(runes[last:]))
	return b.String()
}

// LLMMarkup finds the tags only an LLM's text carries, beyond <...> markup, such
// as an expressive conversation's, which word tracking passes over in it. A
// *regexp.Regexp is one.
type LLMMarkup interface {
	// FindAllStringIndex reports where each tag is in s, at most n of them or
	// all when n is negative, as byte offsets.
	FindAllStringIndex(s string, n int) [][]int
}

// markupSpans is where each tag llmMarkup finds is in text, each with the
// spaces and tabs after it, as byte offsets.
func markupSpans(text string, llmMarkup LLMMarkup) [][2]int {
	var out [][2]int
	last := 0
	for _, loc := range llmMarkup.FindAllStringIndex(text, -1) {
		if loc[0] < last || loc[1] <= loc[0] {
			continue
		}
		end := loc[1]
		for end < len(text) && (text[end] == ' ' || text[end] == '\t') {
			end++
		}
		out = append(out, [2]int{loc[0], end})
		last = end
	}
	return out
}

// stripLLMMarkup is text without the tags llmMarkup finds.
func stripLLMMarkup(text string, llmMarkup LLMMarkup) string {
	var b strings.Builder
	last := 0
	for _, loc := range llmMarkup.FindAllStringIndex(text, -1) {
		if loc[0] < last {
			continue
		}
		b.WriteString(text[last:loc[0]])
		last = loc[1]
	}
	b.WriteString(text[last:])
	return b.String()
}

// iterCleanChars returns the rune indices of runes that lie outside markup. It
// is the fragment-tolerant view of markup shared by stripMarkup and
// rawLenForCleanChars, so the two cannot disagree. A tag still open at the end
// of runes swallows the rest of it, matching how a streamed word-timestamp
// token can arrive mid-tag.
func iterCleanChars(runes []rune) []int {
	out := make([]int, 0, len(runes))
	for pos := 0; pos < len(runes); {
		if end := markupEnd(runes, pos, true); end != -1 {
			pos = end
			continue
		}
		out = append(out, pos)
		pos++
	}
	return out
}

// stripMarkup removes markup from a possibly-truncated word-timestamp fragment:
// every tag markupEnd recognizes, keeping the text outside them. A tag still
// open at the end swallows the rest of text.
func stripMarkup(text string) string {
	runes := []rune(text)
	idx := iterCleanChars(runes)
	out := make([]rune, len(idx))
	for i, j := range idx {
		out[i] = runes[j]
	}
	return string(out)
}

// rawLenForCleanChars returns the raw rune offset into text just past its n-th
// markup-stripped rune. It is the inverse of stripMarkup for a prefix: where
// stripMarkup collects every non-markup rune, this finds the raw index one past
// the n-th of them, converting a match measured in markup-stripped space back to
// a raw offset. It returns the rune length of text when text has fewer than n
// non-markup runes.
func rawLenForCleanChars(text string, n int) int {
	if n <= 0 {
		return 0
	}
	runes := []rune(text)
	seen := 0
	for _, i := range iterCleanChars(runes) {
		seen++
		if seen == n {
			return i + 1
		}
	}
	return len(runes)
}

// splitMarkupRuns splits text into alternating runs of tagged and untagged
// words. A word counts as tagged when it overlaps a complete tag; a lone '<' is
// content, not the start of a tag (see stripCompleteMarkup). Consecutive words with the same
// classification form one run, so whitespace inside a tag such as
// <phoneme alphabet="ipa"> never splits the words it spans across runs.
//
//	splitMarkupRuns("I love to count <spell>1234</spell>.")
//	// → ["I love to count ", "<spell>1234</spell>."]
//
// Text with no markup yields a single run, unchanged. It is what lets a tag be
// given a segment of its own rather than turning the sentence around it into one
// all-or-nothing span.
func splitMarkupRuns(text string) []string {
	tagSpans := markupRuneSpans(text)
	if len(tagSpans) == 0 {
		if text == "" {
			return nil
		}
		return []string{text}
	}

	var runs []string
	// runIsTagged is the classification of the run being built; -1 before the
	// first token, so the first token always opens a run.
	runIsTagged := -1
	pos := 0
	for _, token := range tokenizeWS(text) {
		if token == "" {
			continue
		}
		start := pos
		end := pos + len([]rune(token))
		pos = end

		tagged := 0
		for _, sp := range tagSpans {
			if sp[0] < end && start < sp[1] {
				tagged = 1
				break
			}
		}
		if tagged == runIsTagged {
			runs[len(runs)-1] += token
		} else {
			runs = append(runs, token)
			runIsTagged = tagged
		}
	}
	return runs
}

// markupRuneSpans returns the [start, end) rune spans of every complete tag in
// text, the same tags stripCompleteMarkup removes, so a segment split can never
// treat as a tag something the strip would leave in place.
func markupRuneSpans(text string) [][2]int {
	return completeTagSpans([]rune(text))
}

// tokenizeWS splits text on runs of whitespace, keeping the separators, so
// joining the tokens reconstructs text exactly.
func tokenizeWS(text string) []string {
	runes := []rune(text)
	var tokens []string
	start := 0
	i := 0
	for i < len(runes) {
		if unicode.IsSpace(runes[i]) {
			tokens = append(tokens, string(runes[start:i]))
			j := i
			for j < len(runes) && unicode.IsSpace(runes[j]) {
				j++
			}
			tokens = append(tokens, string(runes[i:j]))
			i = j
			start = j
		} else {
			i++
		}
	}
	tokens = append(tokens, string(runes[start:]))
	return tokens
}
