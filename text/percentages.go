package text

import (
	"context"
	"strings"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/pytext"
)

// Expanding percentage expressions into spoken form.

type percentPatterns struct {
	percent, percentFirst, missingZero  *rxPattern
	percentRange, rangeFirst            *rxPattern
	negative, negativeFirst, numberOnly *rxPattern
}

// percentPatternsOf builds the patterns for numbers written with the
// language's separators.
func percentPatternsOf(b *SpokenLanguageBase) *percentPatterns {
	return cachedAs(b, "percentages", func() *percentPatterns {
		d, g := rxEscape(b.Decimal), rxEscape(b.Group)
		grouped := groupedDigits(b.Group, false)
		number := `\d(?:[\d` + g + `]*\d)?(?:` + d + `\d+)?`
		// A percentage written with its sign first. The number must not go
		// on after it, so one with the other language's separators ("%12.5"
		// in Turkish) is left whole.
		first := `%` + rxSpaces + `?(` + grouped + `)(?:` + d + `(\d+))?(?!\d|[` + d + g + `]\d)`
		notGlued := `(?<![` + rxW + `.,%/+])`
		dash := `(?:[-–]|` + rxSpace + `[-–]` + rxSpace + `)`
		return &percentPatterns{
			// A whole number, grouped or not, and an optional fraction. It
			// must start a number, not follow a digit or a digit and a
			// separator, so a number written with the other language's
			// separators ("12,5%" in English) is left whole rather than read
			// from its last digits.
			percent: rx(`(?<!\d)(?<!\d[.,])` + rxNotAfterSpaceGroup + `(` + grouped + `)(?:` + d + `(\d+))?` +
				rxSpace + `*%`),
			// A percentage written with its sign first ("%18", "% 18").
			percentFirst: rx(`(?<![` + rxW + `%])` + first),
			missingZero:  missingZero(rxSpace+`*%`, b.Decimal),
			// A range such as "5-10%" or "5 – 10%", the sign written after
			// either number or both. The first number must not be glued to a
			// word or another dash ("Q3-5%", "1-2-3%"), and the dash is
			// spaced on both sides or neither, so "5% -2%" keeps its minus
			// sign.
			percentRange: rx(`(?<![` + rxW + `.,\-–])(` + number + `)(` + rxSpace + `*%)?` + dash + `(` + number +
				`)(` + rxSpace + `*%)`),
			// A range written with the sign first ("%5-10", "% 5-10",
			// "%5-%10").
			rangeFirst: rx(`(?<![` + rxW + `%])%` + rxSpaces + `?(` + number + `)[-–]%?(` + number + `)(?![\d%]|[` +
				d + g + `]\d)`),
			// A minus sign in front of a percentage, not a hyphen joined to
			// a preceding word or number.
			negative: rx(notGlued + `[-−](?=` + number + rxSpace + `*%)`),
			// The same, in front of a percentage written with its sign first
			// ("-%5").
			negativeFirst: rx(notGlued + `[-−](?=` + first + `)`),
			// A number written with these separators, unlike "2.5" in
			// Turkish.
			numberOnly: rx(grouped + `(?:` + d + `\d+)?`),
		}
	})
}

// ExpandPercentages returns a transform that expands percentage expressions
// to their spoken form.
//
// By default a decimal is read as a quantity, so trailing zeros are dropped
// ("1.0%" becomes "one percent"). With readTrailingZeros set, the fraction is
// read one digit at a time, like ExpandNumbers, so every written digit is
// spoken ("1.10%" becomes "one point one zero percent").
//
// The transform writes English, Spanish, Turkish and any language registered
// with RegisterLanguage, each read with its own separators: "12,5 %" in
// Spanish is "doce coma cinco por ciento", and in Mexican Spanish, which
// writes a decimal point, "12.5 %" is "doce punto cinco por ciento". Text in
// any other language is left unchanged, and text whose language is unknown
// is read as English.
func ExpandPercentages(readTrailingZeros bool) Transform {
	p := percentWriter{readTrailingZeros: readTrailingZeros}
	return func(ctx context.Context, text string, _ frames.TextType) (string, error) {
		return writeInLanguage(ctx, CategoryPercentages, text, p.write)
	}
}

type percentWriter struct{ readTrailingZeros bool }

func (p percentWriter) sure(spoken SpokenLanguage, m *rxMatch) bool {
	return isSureAt(spoken, CategoryPercentages, m.text, m.start(), m.end(), "", true)
}

func (p percentWriter) spell(spoken SpokenLanguage, number string) string {
	b := spoken.Base()
	if b.Group != "" {
		number = strings.ReplaceAll(number, b.Group, "")
	}
	whole, fraction, _ := strings.Cut(number, b.Decimal)
	if !p.readTrailingZeros {
		fraction = strings.TrimRight(fraction, "0")
	}
	return spoken.SpellDecimal(toInt(whole), fraction)
}

// sayRange says a range whole, as the language says it, or leaves it as
// written. A range with a number not written with the language's separators
// is left too.
func (p percentWriter) sayRange(m *rxMatch, spoken SpokenLanguage, low, high string) string {
	number := percentPatternsOf(spoken.Base()).numberOnly
	if !number.fullMatch(low) || !number.fullMatch(high) {
		return m.str()
	}
	word := spoken.RangeWord(wordAfter(m.text, m.end()))
	said, ok := spoken.SayPercentRange(p.spell(spoken, low), p.spell(spoken, high), word)
	if !ok {
		return m.str()
	}
	return said
}

func (p percentWriter) writeRanges(spoken SpokenLanguage, patterns *percentPatterns, text []rune) []rune {
	// A range the language says whole is said first; any other is read as
	// any range is: its dash as the range word, then each percentage on its
	// own.
	text = sayMatches(patterns.percentRange, sayWords(func(m *rxMatch) string {
		return p.sayRange(m, spoken, m.group(1), m.group(3))
	}), text, spoken, CategoryPercentages, true)

	text = patterns.percentRange.sub(text, func(m *rxMatch) string {
		if !p.sure(spoken, m) {
			return m.str()
		}
		word := spoken.RangeWord(wordAfter(m.text, m.end()))
		first := strings.TrimRightFunc(m.group(1)+m.group(2), pytext.IsSpace)
		return first + " " + word + " " + m.group(3) + m.group(4)
	})
	if !spoken.Base().PercentBefore {
		return text
	}
	text = sayMatches(patterns.rangeFirst, sayWords(func(m *rxMatch) string {
		return p.sayRange(m, spoken, m.group(1), m.group(2))
	}), text, spoken, CategoryPercentages, true)
	return patterns.rangeFirst.sub(text, func(m *rxMatch) string {
		if !p.sure(spoken, m) {
			return m.str()
		}
		return "%" + m.group(1) + " " + spoken.RangeWord(wordAfter(m.text, m.end())) + " %" + m.group(2)
	})
}

func (p percentWriter) words(m *rxMatch, spoken SpokenLanguage) string {
	whole := m.group(1)
	if g := spoken.Base().Group; g != "" {
		whole = strings.ReplaceAll(whole, g, "")
	}
	// By default a decimal is read as a quantity, without its trailing
	// zeros.
	fraction := m.group(2)
	if !p.readTrailingZeros {
		fraction = strings.TrimRight(fraction, "0")
	}
	return spoken.SayPercent(toInt(whole), fraction)
}

func (p percentWriter) write(spoken SpokenLanguage, text []rune) []rune {
	b := spoken.Base()
	patterns := percentPatternsOf(b)
	say := sayWords(func(m *rxMatch) string { return p.words(m, spoken) })
	text = patterns.missingZero.subString(text, "0")
	if b.PercentBefore {
		text = sayMinus(patterns.negativeFirst, text, b.Minus)
	}
	text = p.writeRanges(spoken, patterns, text)
	text = sayMinus(patterns.negative, text, b.Minus)
	if b.PercentBefore {
		text = sayMatches(patterns.percentFirst, say, text, spoken, CategoryPercentages, false)
	}
	return sayMatches(patterns.percent, say, text, spoken, CategoryPercentages, false)
}
