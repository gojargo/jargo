package text

import (
	"context"
	"strings"

	"github.com/gojargo/jargo/frames"
)

// Expanding ordinals into spoken form.

//nolint:gochecknoglobals // immutable tables
var (
	romanValues   = map[rune]int{'I': 1, 'V': 5, 'X': 10, 'L': 50, 'C': 100, 'D': 500, 'M': 1000}
	romanNumerals = []struct {
		value   int
		letters string
	}{
		{1000, "M"},
		{900, "CM"},
		{500, "D"},
		{400, "CD"},
		{100, "C"},
		{90, "XC"},
		{50, "L"},
		{40, "XL"},
		{10, "X"},
		{9, "IX"},
		{5, "V"},
		{4, "IV"},
		{1, "I"},
	}
	romanOrdinalRE = rx(`(?<![` + rxW + `.,])([IVXLCDM]{1,7})\.(?!` + rxWord + `)`)
)

// romanValue is the value of a Roman numeral, and whether it is written the
// usual way.
func romanValue(numeral string) (int, bool) {
	letters := []rune(numeral)
	value := 0
	for i, letter := range letters {
		n := romanValues[letter]
		following := 0
		if i+1 < len(letters) {
			following = romanValues[letters[i+1]]
		}
		if n < following {
			value -= n
		} else {
			value += n
		}
	}
	var written strings.Builder
	rest := value
	for _, numeral := range romanNumerals {
		for ; rest >= numeral.value; rest -= numeral.value {
			written.WriteString(numeral.letters)
		}
	}
	return value, written.String() == numeral
}

type ordinalPatterns struct{ digits, roman *rxPattern }

// ordinalPatternsOf builds the patterns for an ordinal in digits and, if the
// language reads them, in Roman numerals.
func ordinalPatternsOf(b *SpokenLanguageBase) *ordinalPatterns {
	return cachedAs(b, "ordinals", func() *ordinalPatterns {
		// The number must stand alone, not end a longer number ("2.500") or
		// a word, and the mark must end the word ("3rd", not "3rds"; "3.",
		// not "3.5").
		p := &ordinalPatterns{
			digits: rx(`(?<![` + rxW + `.,])(\d{1,4})(` + alternation(mapKeys(b.OrdinalMarks)) + `)(?!` + rxWord + `)`),
		}
		if _, period := b.OrdinalMarks["."]; b.RomanOrdinals && period {
			p.roman = romanOrdinalRE
		}
		return p
	})
}

func writeOrdinals(spoken SpokenLanguage, text []rune) []rune {
	b := spoken.Base()
	patterns := ordinalPatternsOf(b)

	say := func(m *rxMatch, n int, mark string) string {
		beforeNoun := spoken.PrecedesNoun(wordAfter(m.text, m.end()))
		return spoken.SayOrdinal(n, b.OrdinalMarks[mark], beforeNoun)
	}

	text = sayMatches(patterns.digits, sayWords(func(m *rxMatch) string {
		return say(m, int(toInt(m.group(1)).Int64()), m.group(2))
	}), text, spoken, CategoryOrdinals, false)
	if patterns.roman != nil {
		text = sayMatches(patterns.roman, sayWords(func(m *rxMatch) string {
			n, ok := romanValue(m.group(1))
			if !ok {
				return m.str()
			}
			return say(m, n, ".")
		}), text, spoken, CategoryOrdinals, false)
	}
	return text
}

// ExpandOrdinals expands ordinals to their spoken form.
//
// An ordinal is a number followed by a mark the language writes it with:
// "3rd" in English, "3.º" or "3.ª" in Spanish, "3." in a language that writes
// ordinals with a period. By default, a mark that ends in a period makes an
// ordinal only before a lowercase word, so a number that ends a sentence is
// left as written; a language can change when a mark makes an ordinal with
// SpokenLanguage.IsSure.
//
// "She finished 3rd" is "She finished third", and "Vive en el 1.º piso" in
// Spanish is "Vive en el primer piso".
//
// English, Spanish, Turkish and any language registered with
// RegisterLanguage that writes ordinals are supported; text in any other
// language is left unchanged, and text whose language is unknown is read as
// English.
func ExpandOrdinals(ctx context.Context, text string, _ frames.TextType) (string, error) {
	return writeInLanguage(ctx, CategoryOrdinals, text, writeOrdinals)
}
