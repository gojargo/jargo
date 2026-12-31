package text

import (
	"slices"
	"strings"
	"unicode/utf8"
)

// Shared handling of how an amount is written, for the number-like
// transforms.

// alternation joins words into an alternation, longest first so prefixes
// don't win. With no words, the alternation never matches.
func alternation(words []string) string { return alternationOf(words, rxEscape) }

// alternationFold is alternation for an expression that ignores case.
func alternationFold(words []string) string { return alternationOf(words, rxFoldEscape) }

func alternationOf(words []string, escape func(string) string) string {
	sorted := slices.Clone(words)
	slices.SortStableFunc(sorted, func(a, b string) int {
		if d := utf8.RuneCountInString(b) - utf8.RuneCountInString(a); d != 0 {
			return d
		}
		return strings.Compare(a, b)
	})
	sorted = slices.Compact(sorted)
	if len(sorted) == 0 {
		return rxNever
	}
	escaped := make([]string, len(sorted))
	for i, w := range sorted {
		escaped[i] = escape(w)
	}
	return strings.Join(escaped, "|")
}

// groupedDigits builds the expression for a whole number written with or
// without grouping, meant to sit inside a capture group. group is the
// thousands separator ("," in "1,000,000"), and lakh also accepts Indian
// lakh and crore grouping ("1,00,000").
func groupedDigits(group string, lakh bool) string {
	g := rxEscape(group)
	plain := `\d{1,3}(?:` + g + `\d{3})*|\d+`
	if lakh {
		return `\d{1,2}(?:` + g + `\d{2})+` + g + `\d{3}|` + plain
	}
	return plain
}

// minusBefore builds the pattern for a minus sign touching an amount, whose
// first character amountStart matches.
//
// The sign must not follow a word character, "." or ",", so a hyphen inside
// "5-10", "555-1234" or "COVID-19" is not a minus. A spaced dash such as "10
// - 5" does not touch the amount, so it is not matched either. The pattern
// matches only the sign, a hyphen or a Unicode minus.
func minusBefore(amountStart string) *rxPattern {
	return rx(`(?<![` + rxW + `.,])[-−](?=` + amountStart + `)`)
}

// sayMinus replaces each sign a pattern matches with the word for it ("minus
// ").
func sayMinus(p *rxPattern, text []rune, minus string) []rune {
	return p.subString(text, minus+" ")
}

// missingZero builds the pattern for the missing leading zero of a decimal
// such as ".5", given what must follow the decimal's digits and the decimal
// separator.
//
// Substituting "0" at each match writes the decimal in full ("0.5"), so a
// transform reads it like any other. The separator must not follow a word
// character or another separator, so the end of a dotted sequence ("1.2.3",
// "v1.5") or an ellipsis ("...5") is not a decimal. The pattern matches the
// empty position in front of the separator.
func missingZero(amountEnd, decimal string) *rxPattern {
	d := rxEscape(decimal)
	return rx(`(?<![` + rxW + d + `])(?=` + d + `\d+` + amountEnd + `)`)
}

//nolint:gochecknoglobals // compiled once, immutable
var (
	wordAfterRE  = rx(rxSpace + `+(` + rxLetter + `+)`)
	wordBeforeRE = rx(`(` + rxLetter + `+)` + rxSpace + `+\z`)
	spacesRE     = rx(rxSpaces)
)

// wordAfter is the word that follows pos after whitespace ("away" in "5-10
// km away"), or "".
func wordAfter(text []rune, pos int) string {
	if m := wordAfterRE.matchAt(text, pos); m != nil {
		return m.group(1)
	}
	return ""
}

// wordBefore is the word that precedes pos before whitespace ("at" in "at
// 9:05"), or "".
func wordBefore(text []rune, pos int) string {
	// A word and its space fit in the last 40 characters, so only those are
	// searched.
	if m := wordBeforeRE.searchWithin(text, max(0, pos-40), pos); m != nil {
		return m.group(1)
	}
	return ""
}

// rxSpaces is the class of the spaces that group a number's thousands ("10
// 000"): a space, a no-break space and a narrow no-break space.
const rxSpaces = "[ \u00a0\u202f]"

// A group has one to three digits: the year in "2023 100%" starts none. A
// lookbehind has a fixed width, so each length is its own.
const (
	rxAfterGroup = `(?<=(?<!\d)\d{1})|(?<=(?<!\d)\d{2})|(?<=(?<!\d)\d{3})`

	rxAfterGroupAndSpace = `(?<=(?<!\d)\d{1}` + rxSpaces + `)|(?<=(?<!\d)\d{2}` + rxSpaces +
		`)|(?<=(?<!\d)\d{3}` + rxSpaces + `)`

	// rxNotAfterSpaceGroup is a lookahead: not three digits after a group of
	// digits and a space, a group of thousands.
	rxNotAfterSpaceGroup = `(?!(?:` + rxAfterGroupAndSpace + `)\d{3}(?!\d))`

	// rxNotBeforeSpaceGroup is a lookahead, right after a number: not
	// followed by a group of thousands after a space.
	rxNotBeforeSpaceGroup = `(?!(?:` + rxAfterGroup + `)` + rxSpaces + `\d{3}(?!\d))`
)

// ungroup is the digits of a whole number, without its thousands separators
// or spaces.
func ungroup(number, group string) string {
	if group != "" {
		number = strings.ReplaceAll(number, group, "")
	}
	return string(spacesRE.subString([]rune(number), ""))
}

// firstRunes returns at most the first n characters of s.
func firstRunes(s string, n int) string {
	for i := range s {
		if n == 0 {
			return s[:i]
		}
		n--
	}
	return s
}

// padRight pads s with pad up to width characters.
func padRight(s string, width int, pad rune) string {
	if n := utf8.RuneCountInString(s); n < width {
		return s + strings.Repeat(string(pad), width-n)
	}
	return s
}

// spaced writes the characters of s apart ("2026" is "2 0 2 6"), so a
// synthesizer reads them one by one.
func spaced(s string) string {
	return strings.Join(strings.Split(s, ""), " ")
}

// mapKeys returns the keys of a map, sorted.
func mapKeys[K ~string, V any](m map[K]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, string(k))
	}
	slices.Sort(keys)
	return keys
}
