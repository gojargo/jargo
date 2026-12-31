package text

import (
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Saying what a transform matched, when the language is sure of it, with its
// suffix.

// maxDigits is the most digits a match may have. A longer number is past the
// scale words of some languages (from 28 digits in Spanish), so it is left as
// written.
const maxDigits = 24

// suffixPattern matches a mark, then the letters of the suffix. It is nil for
// a language without suffix marks.
func suffixPattern(b *SpokenLanguageBase) *rxPattern {
	if len(b.SuffixMarks) == 0 {
		return nil
	}
	return cachedAs(b, "suffix", func() *rxPattern {
		return rx(`(?:` + alternation(b.SuffixMarks) + `)(` + rxLetter + `+)`)
	})
}

// numberSeparators are the separators that, next to a number, make it part of
// a longer one. A dot does in every language ("1.2.3"), and so does the
// language's decimal separator; both do in a language that mixes separators.
func numberSeparators(b *SpokenLanguageBase) string {
	if b.MixesSeparators {
		return ".,"
	}
	if b.Decimal == "." {
		return "."
	}
	return "." + b.Decimal
}

//nolint:gochecknoglobals // compiled once, immutable
var groupStartRE = rx(`[1-9]\d{0,2}`)

// mayBeThousands reports whether an amount's fraction may be a group of
// thousands ("$1,500"). It may in a language that mixes separators, when
// three digits follow a whole part that could start a grouped number.
func mayBeThousands(b *SpokenLanguageBase, whole, fraction string) bool {
	return b.MixesSeparators && utf8.RuneCountInString(fraction) == 3 && groupStartRE.fullMatch(whole)
}

// namedCurrencyMarks returns the symbols and the codes of the currencies the
// language names.
func namedCurrencyMarks(b *SpokenLanguageBase) (symbols, codes []string) {
	for _, s := range mapKeys(b.CurrencySymbols) {
		if _, named := b.CurrencyNames[b.CurrencySymbols[s]]; named {
			symbols = append(symbols, s)
		}
	}
	for _, c := range mapKeys(b.CurrencyCodes) {
		if _, named := b.CurrencyNames[b.CurrencyCodes[c]]; named {
			codes = append(codes, c)
		}
	}
	return symbols, codes
}

func pricePattern(b *SpokenLanguageBase) *rxPattern {
	return cachedAs(b, "price", func() *rxPattern {
		s, c := namedCurrencyMarks(b)
		symbols, codes := alternation(s), alternation(c)
		return rx(`(?<before>(?:(?<!` + rxWord + `)(?:` + codes + `)|` + symbols + `)` + rxSpace + `?)?` +
			`(?<![\d.,])(?<amount>\d+(?:[.,]\d+)*)(?!\d)` +
			`(?<after>` + rxSpace + `?(?:(?:` + codes + `)(?!` + rxWord + `)|` + symbols + `))?`)
	})
}

// span is where something is written in a text: from start up to end.
type span struct{ start, end int }

// inSpans reports whether pos is inside one of the spans.
func inSpans(spans []span, pos int) bool {
	return slices.ContainsFunc(spans, func(s span) bool { return s.start <= pos && pos < s.end })
}

// unreadPrices finds where text has amounts of money still in digits,
// currency included.
//
// In a language that mixes separators, ExpandCurrency leaves an amount it
// isn't sure of as written, and so do the transforms after it. With
// thousandsOnly, only the amounts that may be thousands ("$1,500") are found.
func unreadPrices(b *SpokenLanguageBase, text []rune, thousandsOnly bool) []span {
	if !b.MixesSeparators {
		return nil
	}
	var found []span
	for _, m := range pricePattern(b).findAll(text) {
		_, before := m.named("before")
		_, after := m.named("after")
		if !before && !after {
			continue
		}
		if thousandsOnly {
			amount, _ := m.named("amount")
			whole, fraction, _ := strings.Cut(amount, b.Decimal)
			if !mayBeThousands(b, whole, fraction) {
				continue
			}
		}
		found = append(found, span{m.start(), m.end()})
	}
	return found
}

// runesHavePrefixAt reports whether text has prefix at pos.
func runesHavePrefixAt(text []rune, pos int, prefix string) bool {
	p := []rune(prefix)
	return pos >= 0 && pos+len(p) <= len(text) && slices.Equal(text[pos:pos+len(p)], p)
}

// isPeriodOrdinal reports whether the number ending at end is written as an
// ordinal with a period mark. It is when the language marks ordinals with a
// period and a lowercase word follows ("3. kerta"); a period before anything
// else may end the sentence.
func isPeriodOrdinal(b *SpokenLanguageBase, text []rune, end int) bool {
	for mark := range b.OrdinalMarks {
		if strings.HasSuffix(mark, ".") && runesHavePrefixAt(text, end, mark) &&
			startsLower(wordAfter(text, end+utf8.RuneCountInString(mark))) {
			return true
		}
	}
	return false
}

// isDigit reports whether r is a digit: a decimal digit of any script, or a
// digit written another way, such as a superscript.
func isDigit(r rune) bool {
	if unicode.Is(unicode.Nd, r) {
		return true
	}
	for _, span := range [][2]rune{
		{0xb2, 0xb3},
		{0xb9, 0xb9},
		{0x2070, 0x2070},
		{0x2074, 0x2079},
		{0x2080, 0x2089},
		{0x2460, 0x2468},
		{0x2474, 0x247c},
		{0x2488, 0x2490},
		{0x24ea, 0x24ea},
		{0x24f5, 0x24fd},
		{0x24ff, 0x24ff},
		{0x2776, 0x277e},
		{0x2780, 0x2788},
		{0x278a, 0x2792},
	} {
		if r >= span[0] && r <= span[1] {
			return true
		}
	}
	return false
}

// isSureAt reports whether the language is sure of what is written in
// text[start:end], which ends before any suffix: what its IsSure answers, or
// false for a number too long to say. suffix is the suffix written after it,
// without its mark, or "".
func isSureAt(
	spoken SpokenLanguage, category TransformCategory, text []rune, start, end int, suffix string, isRange bool,
) bool {
	digits := 0
	for _, r := range text[start:end] {
		if isDigit(r) {
			digits++
		}
	}
	if digits > maxDigits {
		return false
	}
	afterEnd := end
	if suffix != "" {
		afterEnd = end + utf8.RuneCountInString(suffix) + 1
	}
	return spoken.IsSure(category, Context{
		Written: string(text[start:end]),
		Before:  wordBefore(text, start),
		After:   wordAfter(text, afterEnd),
		Suffix:  suffix,
		IsRange: isRange,
	})
}

// sayMatches replaces each match of a pattern the language is sure of with
// what say returns: the words, and the noun they end with, if any, which is
// given to AttachSuffix.
//
// A match the language isn't sure of (see SpokenLanguage.IsSure) is left as
// written for the TTS service to read. In a language with suffix marks, a
// suffix written right after a match ("EU:n") is joined to what was said with
// AttachSuffix, unless say left the match as written.
func sayMatches(
	p *rxPattern,
	say func(m *rxMatch) (string, *Noun),
	text []rune,
	spoken SpokenLanguage,
	category TransformCategory,
	isRange bool,
) []rune {
	suffix := suffixPattern(spoken.Base())
	var b strings.Builder
	pos, said := 0, false
	for _, m := range p.findAll(text) {
		if m.start() < pos {
			// Inside a suffix already joined to the match before.
			continue
		}
		var written *rxMatch
		if suffix != nil {
			written = suffix.matchAt(text, m.end())
		}
		writtenSuffix := ""
		if written != nil {
			writtenSuffix = written.group(1)
		}
		if !isSureAt(spoken, category, text, m.start(), m.end(), writtenSuffix, isRange) {
			continue
		}
		words, noun := say(m)
		end := m.end()
		if written != nil && words != m.str() {
			words = spoken.AttachSuffix(words, writtenSuffix, noun)
			end = written.end()
		}
		b.WriteString(string(text[pos:m.start()]))
		b.WriteString(words)
		pos, said = end, true
	}
	if !said {
		return text
	}
	b.WriteString(string(text[pos:]))
	return []rune(b.String())
}

// sayWords adapts a say that names no noun to sayMatches.
func sayWords(say func(m *rxMatch) string) func(m *rxMatch) (string, *Noun) {
	return func(m *rxMatch) (string, *Noun) { return say(m), nil }
}
