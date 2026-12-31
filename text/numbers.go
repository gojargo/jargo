package text

import (
	"context"
	"math/big"
	"strings"

	"github.com/gojargo/jargo/frames"
)

// Expanding numeric expressions into spoken form.

//nolint:gochecknoglobals // compiled once, immutable
var (
	negativeNumberRE = minusBefore(`\d`)

	// numericDateRE is a full numeric date ("15/07/2026", "2026-07-15"),
	// whichever separators the language writes dates with. Its numbers aren't
	// read one by one.
	numericDateRE = rx(rxB + `(?:\d{1,2}([/.-])\d{1,2}\1\d{4}|\d{4}-\d{2}-\d{2})` + rxB)
)

// hasLeadingZero reports whether a whole number is written with a leading
// zero ("004512"), as codes are.
func hasLeadingZero(whole string) bool {
	return len([]rune(whole)) > 1 && strings.HasPrefix(whole, "0")
}

type numberPatterns struct {
	number, numberRange, missingZero, ordinalMark *rxPattern
}

// numberPatternsOf builds the patterns for numbers written the way the
// language writes them.
func numberPatternsOf(b *SpokenLanguageBase) *numberPatterns {
	return cachedAs(b, "numbers", func() *numberPatterns {
		d := rxEscape(b.Decimal)
		grouped := b.groupedDigits()
		// A dotted sequence such as a version ("1.2.3") or an IP address is
		// not a decimal, and neither is a number written with the other
		// convention's separators ("3.5" in Spain). A clock time ("9:05") or
		// ratio ("3:1") is not two numbers. No part of any of them matches.
		joined := rxEscape(numberSeparators(b)) + ":"
		// A number grouped with spaces ("10 000") is left whole rather than
		// read as two.
		number := `(?<!\d[` + joined + `])` + rxNotAfterSpaceGroup + rxB + `(` + grouped + `)(?:` + d +
			`(\d+))?` + rxB + `(?![` + joined + `]\d)` + rxNotBeforeSpaceGroup
		var marks []string
		for mark := range b.OrdinalMarks {
			if !strings.HasSuffix(mark, ".") {
				marks = append(marks, mark)
			}
		}
		return &numberPatterns{
			// An integer or a decimal, with the language's grouping
			// ("1,000,000", and in English also lakh and crore grouping,
			// "1,00,000").
			number: rx(number),
			// Two numbers joined by a dash ("2-3 gün"), unspaced or spaced on
			// both sides. Neither may be glued to a word or another dash
			// ("Q3-5", "1-2-3").
			numberRange: rx(`(?<![` + rxW + `.,\-–])(` + grouped + `)(?:[-–]|` + rxSpace + `[-–]` + rxSpace +
				`)(?=(` + grouped + `)(?![` + rxW + `%\-–]|[` + joined + `]\d))`),
			missingZero: missingZero(rxB+`(?![`+joined+`]\d)`, b.Decimal),
			// A number before an ordinal mark that doesn't end in a period
			// and ends the word ("3.º", not "2.ºB") is left whole for
			// ExpandOrdinals; the mark's period can't end a sentence.
			ordinalMark: rx(`(?:` + alternation(marks) + `)(?!` + rxWord + `)`),
		}
	})
}

// DefaultDigitCutoff is the cutoff ExpandNumbers uses unless told otherwise.
const DefaultDigitCutoff = 2025

// NumbersOption configures ExpandNumbers.
type NumbersOption func(*numbersConfig)

// numbersConfig holds the cutoff above which a number is read digit by
// digit.
type numbersConfig struct {
	cutoff    int
	hasCutoff bool
}

// WithDigitCutoff sets the value above which a number is read digit by digit.
func WithDigitCutoff(n int) NumbersOption {
	return func(c *numbersConfig) { c.cutoff, c.hasCutoff = n, true }
}

// WithoutDigitCutoff disables the cutoff, so every number is spelled as a
// quantity regardless of magnitude.
func WithoutDigitCutoff() NumbersOption {
	return func(c *numbersConfig) { c.hasCutoff = false }
}

// ExpandNumbers returns a transform that expands numbers to their spoken
// form.
//
// Numbers above the digit cutoff (DefaultDigitCutoff unless WithDigitCutoff
// or WithoutDigitCutoff says otherwise) are read digit by digit ("2026" is "2
// 0 2 6"). Numbers at or below it, and numbers written with thousand
// separators ("5,000"), are expanded as quantities ("42" is "forty-two").
//
// The transform writes English, Spanish, Turkish and any language registered
// with RegisterLanguage, each read with its own separators: "1.234,5" in
// Spanish is "mil doscientos treinta y cuatro coma cinco". Text in any other
// language is left unchanged, and text whose language is unknown is read as
// English. A number is spelled on its own, without knowing the gender of the
// noun after it, so Spanish leaves one that would agree with it as written
// ("21 personas"). The transforms that know the noun (currency, units) spell
// their own numbers in agreement.
//
// Decimals are read as the whole part followed by their fractional digits,
// one at a time, so every written digit is spoken ("1.0" is "one point
// zero"). A decimal written without its leading zero reads as if it had one
// (".5" is "zero point five").
//
// Some numbers are left as written for the TTS service: the parts of a
// numeric date ("15/07/2026", which NormalizeDates reads), a number written
// as an ordinal with a period ("3. kerta", which ExpandOrdinals reads), an
// amount of money ExpandCurrency left in a language that mixes separators
// ("$1,500" in Spanish), and a number with a leading zero ("004512"), a code
// rather than a quantity, unless it is above the cutoff and read digit by
// digit.
func ExpandNumbers(opts ...NumbersOption) Transform {
	c := numbersConfig{cutoff: DefaultDigitCutoff, hasCutoff: true}
	for _, opt := range opts {
		opt(&c)
	}
	return func(ctx context.Context, text string, _ frames.TextType) (string, error) {
		return writeInLanguage(ctx, CategoryNumbers, text, c.write)
	}
}

func (c numbersConfig) words(m *rxMatch, spoken SpokenLanguage) string {
	b := spoken.Base()
	wholeStr := m.group(1)
	if b.Group != "" {
		wholeStr = strings.ReplaceAll(wholeStr, b.Group, "")
	}
	frac := m.group(2)
	whole := toInt(wholeStr)
	// Thousand separators mark a quantity ("5,000 people"), never an ID or a
	// year.
	grouped := wholeStr != m.group(1)

	if c.hasCutoff && whole.Cmp(big.NewInt(int64(c.cutoff))) > 0 && !grouped {
		result := spaced(wholeStr)
		if frac != "" {
			result += " " + b.Point + " " + spaced(frac)
		}
		return result
	}

	if hasLeadingZero(wholeStr) {
		return m.str()
	}

	// Reading the fraction one digit at a time keeps trailing zeros audible,
	// which also keeps a decimal agreeing with the plural unit ExpandUnits
	// picks for it ("1.0 kilometers").
	return spoken.SpellDecimal(whole, frac)
}

// numberRange reads the dash of a range the language is sure of as the range
// word; each number is then read on its own.
func numberRange(m *rxMatch, spoken SpokenLanguage) string {
	end := m.groupEnd(2)
	if hasLeadingZero(m.group(1)) || hasLeadingZero(m.group(2)) {
		return m.str()
	}
	if !isSureAt(spoken, CategoryNumbers, m.text, m.start(), end, "", true) {
		return m.str()
	}
	return m.group(1) + " " + spoken.RangeWord(wordAfter(m.text, end)) + " "
}

func (c numbersConfig) write(spoken SpokenLanguage, text []rune) []rune {
	b := spoken.Base()
	patterns := numberPatternsOf(b)
	text = patterns.missingZero.subString(text, "0")
	text = patterns.numberRange.sub(text, func(m *rxMatch) string { return numberRange(m, spoken) })
	text = sayMinus(negativeNumberRE, text, b.Minus)
	var leftWhole []span
	for _, m := range numericDateRE.findAll(text) {
		leftWhole = append(leftWhole, span{m.start(), m.end()})
	}
	leftWhole = append(leftWhole, unreadPrices(b, text, false)...)

	say := func(m *rxMatch) string {
		isOrdinal := !m.has(2) &&
			(isPeriodOrdinal(b, text, m.end()) || patterns.ordinalMark.matchAt(text, m.end()) != nil)
		if inSpans(leftWhole, m.start()) || isOrdinal {
			return m.str()
		}
		return c.words(m, spoken)
	}
	return sayMatches(patterns.number, sayWords(say), text, spoken, CategoryNumbers, false)
}
