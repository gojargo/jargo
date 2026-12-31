package text

import (
	"context"
	"slices"
	"strings"
	"unicode"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/pytext"
)

// Expanding currency amounts into spoken form.

// dollarSign is written for the dollar and the peso. A name after the amount
// says which it is ("$20 dólares" in Mexico, where "$" alone is the peso).
const dollarSign = "$"

func isDollarSignCurrency(c Currency) bool { return c == CurrencyDollar || c == CurrencyPeso }

// oneWordRE is the word between two amounts ("$10 y $20").
//
//nolint:gochecknoglobals // compiled once, immutable
var oneWordRE = rx(rxSpace + `+(` + rxLetter + `+)` + rxSpace + `+`)

type currencyPatterns struct {
	amount, amountNamed, amountRange, sharedSymbolRange, negative *rxPattern
	// The patterns for an amount written before its symbol, nil unless the
	// language writes amounts that way.
	amountAfter, rangeAfter, negativeAfter *rxPattern
	// joined is the range word between two amounts.
	joined *rxPattern
	// names is the currency each name written after an amount is, by the
	// name in lowercase.
	names map[string]Currency
}

// currencyNamesOf maps each name written after an amount to its currency, by
// the name in lowercase. A name is a noun's form ("pesos") or a code without
// a symbol ("USD").
func currencyNamesOf(b *SpokenLanguageBase) map[string]Currency {
	names := map[string]Currency{}
	for _, c := range mapKeys(b.CurrencyNames) {
		unit := b.CurrencyNames[Currency(c)].Unit
		names[pytext.Lower(unit.One)] = Currency(c)
		names[pytext.Lower(unit.Other)] = Currency(c)
	}
	for _, code := range mapKeys(b.CurrencyCodes) {
		c := b.CurrencyCodes[code]
		if _, named := b.CurrencyNames[c]; named && !endsWithSymbol(b, code) {
			names[pytext.Lower(code)] = c
		}
	}
	return names
}

// endsWithSymbol reports whether a code ends with a currency symbol ("US$").
func endsWithSymbol(b *SpokenLanguageBase, code string) bool {
	for symbol := range b.CurrencySymbols {
		if strings.HasSuffix(code, symbol) {
			return true
		}
	}
	return false
}

// nameAfter is the expression for the currency's name written again after an
// amount ("$500 pesos"). A code right before a number belongs to that number
// ("$5 USD 10").
func nameAfter(b *SpokenLanguageBase, names map[string]Currency) string {
	var codes, nouns []string
	isCode := map[string]bool{}
	for _, code := range mapKeys(b.CurrencyCodes) {
		if _, ok := names[pytext.Lower(code)]; ok {
			codes = append(codes, code)
			isCode[pytext.Lower(code)] = true
		}
	}
	for _, name := range mapKeys(names) {
		if !isCode[name] {
			nouns = append(nouns, name)
		}
	}
	linker := ""
	if b.CurrencyLinker != "" {
		linker = `(?:` + rxFoldEscape(b.CurrencyLinker) + rxSpaces + `+)?`
	}
	name := alternationFold(nouns) + `|(?-i:` + alternation(codes) + `)(?!` + rxSpace + `*\d)`
	return `(?<named>` + rxSpaces + `+` + linker + `(?<name>` + name + `)(?!` + rxWord + `))?`
}

// notASuffix is the guard before a symbol or code: it isn't written after an
// amount.
//
// In a language that writes the symbol after the amount, the symbol in "12 €
// 3 meses" belongs to the 12. One after a space is a prefix only when it
// touches the next number ("Plan 1 $20").
func notASuffix(b *SpokenLanguageBase) string {
	if !b.SymbolAfter {
		return ""
	}
	// A symbol that ends a code is read with the code's letters before it
	// ("US$").
	starts := []string{""}
	for _, code := range mapKeys(b.CurrencyCodes) {
		if endsWithSymbol(b, code) {
			letters := []rune(code)
			starts = append(starts, rxEscape(string(letters[:len(letters)-1])))
		}
	}
	starts = slices.Compact(starts)
	ends := []string{`\d`}
	for _, w := range mapKeys(b.ScaleWords) {
		ends = append(ends, rxB+rxFoldEscape(w))
	}
	var touching strings.Builder
	var spaced []string
	for _, start := range starts {
		touching.WriteString(`(?<!\d` + start + `)`)
	}
	for _, end := range ends {
		for _, start := range starts {
			spaced = append(spaced, `(?<=`+end+rxSpace+start+`)`)
		}
	}
	written := alternation(append(mapKeys(b.CurrencySymbols), mapKeys(b.CurrencyCodes)...))
	return touching.String() + `(?!(?:` + strings.Join(spaced, "|") + `)(?:` + written + `)` + rxSpace + `)`
}

// currencyPatternsOf builds the patterns for amounts written the way the
// language writes them.
func currencyPatternsOf(b *SpokenLanguageBase) *currencyPatterns {
	return cachedAs(b, "currency", func() *currencyPatterns { return newCurrencyPatterns(b) })
}

func newCurrencyPatterns(b *SpokenLanguageBase) *currencyPatterns {
	d, g := rxEscape(b.Decimal), rxEscape(b.Group)
	joined := rxEscape(numberSeparators(b))
	s, c := namedCurrencyMarks(b)
	symbols, codes := alternation(s), alternation(c)
	scaleWord := `(?:` + alternationFold(mapKeys(b.ScaleWords)) + `)`
	abbreviations := alternationFold(mapKeys(b.ScaleAbbreviations))
	names := currencyNamesOf(b)
	named := nameAfter(b, names)
	// The whole part, grouped as the language groups numbers, or with spaces
	// where it groups amounts that way ("1 234,50 €").
	whole := b.groupedDigits()
	if b.SpaceGroupedAmounts {
		whole = `\d{1,3}(?:` + rxSpaces + `\d{3})+|` + whole
	}
	// The decimal separator, or the alternate one where it can't be a
	// thousands separator, with one or two digits after it ("2.50 €").
	point := d
	if b.AlternateDecimal != "" {
		point = `(?:` + d + `|` + rxEscape(b.AlternateDecimal) + `(?=\d{1,2}(?!\d)))`
	}

	// A currency is written as a symbol ("$5") or as a code ("Rs 5", "Rs.
	// 5"). A code must start at a word boundary so it is not read inside a
	// word ("cars 500"); a symbol needs no such guard because a code may sit
	// right in front of it ("US$5"). The codes are matched case-sensitively
	// so "RS232 port" or "Audi RS3" is not read as rupees, and the trailing
	// dot of "Rs." is allowed.
	start := notASuffix(b) + `(?:` + symbols + `|(?<!` + rxWord + `)(?-i:` + codes + `)\.?)`

	// An amount may be followed by scale words ("$2.5 billion", "₹1.5 lakh
	// crore") or an abbreviation ("$2.5bn"), which multiply the whole amount,
	// so the fraction is part of the number rather than a subunit. The amount
	// must end at a word boundary, so an unrecognized suffix ("$1.5x") is
	// left alone instead of being read as cents. The whole amount accepts the
	// language's grouping ("$1,000,000", and in English also lakh and crore
	// grouping, "₹1,00,000"), and may be left out before a fraction ("$.99");
	// the lookbehind after the fraction keeps a bare symbol from matching.
	scale := rxSpace + `+(` + scaleWord + `(?:` + rxSpace + `+` + scaleWord + `)*)` + rxB
	abbreviation := `|(` + abbreviations + `)` + rxB
	amount := `(` + start + `)` + rxSpace + `*(` + whole + `|(?=` + d + `\d))(?!\d)` +
		`(?:` + point + `(\d+))?(?<=\d)(?![` + joined + `]\d)` + rxNotBeforeSpaceGroup +
		`(?:` + scale + abbreviation + `)?(?!` + rxWord + `)`

	dash := `(?:[-–]|` + rxSpace + `[-–]` + rxSpace + `)`

	// A range may write the symbol only once, and a scale only on its last
	// amount ("$10-20", "$20-30 million"). Only an unspaced dash counts here,
	// since "$50 - 2 nights" is not a range, and the second number must not
	// be part of a percentage, a word or a longer dashed number ("$10-20%",
	// "$50-3-day pass"). The scale is atomic, so a word joined to it ("$3-4
	// million-a-year") rejects the range instead of leaving the scale out.
	secondScale := rxSpace + `+` + scaleWord + `(?:` + rxSpace + `+` + scaleWord + `)*` + rxB +
		`|(?:` + abbreviations + `)` + rxB

	p := &currencyPatterns{
		amount:      rxFold(amount),
		amountNamed: rxFold(amount + named),
		// An amount followed by a dash (unspaced, or with a space on both
		// sides) and another amount is a range. A dash before the second
		// amount's symbol with a space only on its left ("$10 -$5") is a
		// minus sign instead.
		amountRange: rxFold(`(` + amount + `)` + dash + `(?=` + start + rxSpace + `*\d)`),
		sharedSymbolRange: rxFold(`(` + amount + `)[-–](\d[\d` + g + `]*(?:` + d + `\d+)?)` +
			`(?>(` + secondScale + `)?)` +
			`(?![` + rxW + `%]|[.,/:]\d|[-–]` + rxWord + `|` + rxSpace + `*%)`),
		negative: minusBefore(start + rxSpace + `*` + d + `?\d`),
		joined:   rx(rxSpace + `+` + rxEscape(b.To) + rxSpace + `+`),
		names:    names,
	}
	if !b.SymbolAfter {
		return p
	}

	// An amount written before its symbol or code ("42,50 €", "42,50€", "500
	// US$"), with any scale words between ("2,5 millones €"). It must start a
	// number, so no part of a longer number, a number grouped with spaces
	// ("10 000 €"), a dotted sequence, or a time or ratio after a colon
	// ("14:30 €") is read. A code must end at a word boundary ("500 US$X"
	// isn't dollars).
	after := `(?:` + symbols + `|(?-i:` + codes + `)(?!` + rxWord + `))`
	number := `\d[\d` + g + `]*(?:` + d + `\d+)?`
	p.amountAfter = rx(`(?<![` + rxW + `.,:])` + rxNotAfterSpaceGroup + `(` + whole + `|(?=` + d + `\d))(?!\d)` +
		`(?:` + point + `(\d+))?(?<=\d)(?![.,]\d)` + rxNotBeforeSpaceGroup +
		`(?:` + rxSpace + `+(?i:(` + scaleWord + `(?:` + rxSpace + `+` + scaleWord + `)*)))?` + rxSpace + `?(` + after +
		`)(?i:` + named + `)`)
	// A range of them writes the symbol after the second amount ("10-20 €")
	// or after both ("10 €-20 €"): the dash becomes the language's range
	// word. The second amount and its symbol are captured, so the first
	// number can agree with the currency and the word after the range is
	// found.
	p.rangeAfter = rx(`(?<![` + rxW + `.,\-–])(` + number + `)(` + rxSpace + `?` + after + `)?` + dash +
		`(?=(` + number + rxSpace + `?(` + after + `)))`)
	p.negativeAfter = minusBefore(number + rxSpace + `?` + after)
	return p
}

// currencyOf is the currency a symbol or code is written for ("$", "Rs.").
func currencyOf(b *SpokenLanguageBase, written string) Currency {
	for _, w := range []string{written, strings.TrimRight(written, ".")} {
		// A code stands for its currency, with or without its dot: "Rs. 500"
		// is rupees.
		if c, ok := b.CurrencyCodes[w]; ok {
			return c
		}
		if c, ok := b.CurrencySymbols[w]; ok {
			return c
		}
	}
	return ""
}

// currencyNamed is the currency a name gives an amount written with a symbol
// or code, and whether it gives one.
//
// It gives one when it repeats the amount's own currency, or says which
// currency a "$" is. A singular counts only after one: "a $5 pound of coffee"
// names no currency.
func currencyNamed(b *SpokenLanguageBase, names map[string]Currency, written, whole, name string) (Currency, bool) {
	named, ok := names[pytext.Lower(name)]
	if name == "" || !ok {
		return "", false
	}
	noun := b.CurrencyNames[named].Unit
	lower := pytext.Lower(name)
	isSingular := lower == pytext.Lower(noun.One) && lower != pytext.Lower(noun.Other)
	if isSingular && ungroup(whole, b.Group) != "1" {
		return "", false
	}
	own := currencyOf(b, written)
	whichDollar := written == dollarSign && isDollarSignCurrency(own) && isDollarSignCurrency(named)
	if named == own || whichDollar {
		return named, true
	}
	return "", false
}

// sayAmount says an amount of a currency, and the noun it ends with.
func sayAmount(spoken SpokenLanguage, which Currency, wholeStr, frac, scale string) (string, *Noun) {
	b := spoken.Base()
	currency := b.CurrencyNames[which]
	// An amount without a leading zero ("$.99") has no whole part.
	whole := toInt(ungroup(wholeStr, b.Group))
	var said string
	if scale == "" {
		said = spoken.SayAmount(whole, frac, currency)
	} else {
		// Ignoring case also matches look-alike letters, which are read as
		// written.
		words := pytext.Fields(pytext.Lower(scale))
		for i, word := range words {
			if w, ok := b.ScaleAbbreviations[word]; ok {
				words[i] = w
			} else if w, ok := b.ScaleWords[word]; ok {
				words[i] = w
			}
		}
		said = spoken.SayScaledAmount(whole, strings.TrimRight(frac, "0"), words, currency)
	}
	return said, lastNoun(said, currency)
}

// lastNoun is the noun an amount ends with: its subunit when cents are said,
// else its unit.
func lastNoun(said string, currency *CurrencyName) *Noun {
	if subunit := currency.Subunit; subunit != nil {
		for _, category := range pluralCategories() {
			if strings.HasSuffix(said, subunit.Form(category)) {
				return subunit
			}
		}
	}
	return currency.Unit
}

// rangeStart says the first number of a range written with its symbol after
// the second.
//
// A whole number agrees with the currency where the language makes it ("una
// a dos libras"); any other number, such as "2.50" in Spanish, is left for
// the TTS service, or ExpandNumbers, to read.
func rangeStart(spoken SpokenLanguage, number, written string) string {
	b := spoken.Base()
	if !cachedAs(b, "currency whole", func() *rxPattern { return rx(b.groupedDigits()) }).fullMatch(number) {
		return number
	}
	whole := ungroup(number, b.Group)
	noun := b.CurrencyNames[currencyOf(b, written)].Unit
	if said, ok := spoken.SpellRangeStart(toInt(whole), noun); ok {
		return said
	}
	return number
}

// repeatSymbol writes a range with one symbol ("$10-20") in full ("$10 to
// $20").
func repeatSymbol(m *rxMatch, spoken SpokenLanguage) string {
	b := spoken.Base()
	if !isSureAt(spoken, CategoryCurrency, m.text, m.start(), m.end(), "", true) {
		return m.str()
	}
	first, symbol, whole, fraction := m.group(1), m.group(2), m.group(3), m.group(4)
	second, secondScale := m.group(7), m.group(8)
	switch {
	case !m.has(5) && !m.has(6):
		// A range goes up: in "$99-12 month plan" the second number is not a
		// price.
		lowWhole, lowFraction := ungroup(whole, b.Group), fraction
		if lowWhole == "" {
			lowWhole = "0"
		}
		if lowFraction == "" {
			lowFraction = "0"
		}
		low, _ := pytext.ParseFloat(lowWhole + "." + lowFraction)
		high, ok := pytext.ParseFloat(strings.ReplaceAll(ungroup(second, b.Group), b.Decimal, "."))
		if !ok || high <= low {
			return m.str()
		}
		first += secondScale
	case secondScale == "":
		return m.str()
	}
	word := spoken.RangeWord(wordAfter(m.text, m.end()))
	return first + " " + word + " " + symbol + second + secondScale
}

// keepCodeApart keeps a currency code written directly before the symbol
// apart from what was said. "US$5" otherwise becomes "USfive dollars": the
// substitution replaces the symbol, so the code and the spoken amount end up
// glued together.
func keepCodeApart(m *rxMatch, said string) string {
	if m.start() > 0 && unicode.IsLetter(m.text[m.start()-1]) {
		return " " + said
	}
	return said
}

type currencyWriter struct {
	spoken   SpokenLanguage
	b        *SpokenLanguageBase
	patterns *currencyPatterns
}

func (w currencyWriter) sayNamed(m *rxMatch, written, whole, fraction, scale string) (string, *Noun) {
	name, _ := m.named("name")
	currency, ok := currencyNamed(w.b, w.patterns.names, written, whole, name)
	if name != "" && !ok {
		// A word that names another currency, or something else, is kept.
		said, _ := sayAmount(w.spoken, currencyOf(w.b, written), whole, fraction, scale)
		named, _ := m.named("named")
		return said + named, nil
	}
	if !ok {
		if currency, ok = w.rangeCurrency(m, written); !ok {
			currency = currencyOf(w.b, written)
		}
	}
	return sayAmount(w.spoken, currency, whole, fraction, scale)
}

// rangeCurrency is the currency the first amount of a range takes from the
// name after the second ("$10 a $20 dólares").
func (w currencyWriter) rangeCurrency(m *rxMatch, written string) (Currency, bool) {
	joined := w.patterns.joined.matchAt(m.text, m.end())
	if joined == nil {
		return "", false
	}
	second := w.patterns.amountNamed.matchAt(m.text, joined.end())
	if second == nil || second.group(1) != written {
		return "", false
	}
	name, _ := second.named("name")
	return currencyNamed(w.b, w.patterns.names, written, second.group(2), name)
}

// isUnclearDollar reports whether a "$" stands beside one that a name makes
// another currency: it may be either ("entre $10 y $20 dólares" in Mexico,
// where "$" alone is the peso).
func (w currencyWriter) isUnclearDollar(m *rxMatch) bool {
	if _, named := m.named("name"); named || m.group(1) != dollarSign {
		return false
	}
	joined := oneWordRE.matchAt(m.text, m.end())
	if joined == nil || joined.group(1) == w.b.To {
		return false
	}
	second := w.patterns.amountNamed.matchAt(m.text, joined.end())
	if second == nil || second.group(1) != dollarSign {
		return false
	}
	name, _ := second.named("name")
	named, ok := currencyNamed(w.b, w.patterns.names, dollarSign, second.group(2), name)
	return ok && named != currencyOf(w.b, dollarSign)
}

func (w currencyWriter) say(m *rxMatch) (string, *Noun) {
	scale := m.group(4)
	if scale == "" {
		scale = m.group(5)
	}
	if scale == "" && m.has(3) && mayBeThousands(w.b, m.group(2), m.group(3)) {
		return m.str(), nil
	}
	if w.isUnclearDollar(m) {
		return m.str(), nil
	}
	said, noun := w.sayNamed(m, m.group(1), m.group(2), m.group(3), scale)
	return keepCodeApart(m, said), noun
}

func (w currencyWriter) sayAfter(m *rxMatch) (string, *Noun) {
	whole, fraction, scale, written := m.group(1), m.group(2), m.group(3), m.group(4)
	if scale == "" && m.has(2) && mayBeThousands(w.b, whole, fraction) {
		return m.str(), nil
	}
	return w.sayNamed(m, written, whole, fraction, scale)
}

func (w currencyWriter) rangeWord(m *rxMatch) string {
	// The word after the range follows the second amount, which starts at
	// the end of the match.
	end := m.end()
	if second := w.patterns.amount.matchAt(m.text, m.end()); second != nil {
		end = second.end()
	}
	if !isSureAt(w.spoken, CategoryCurrency, m.text, m.start(), end, "", true) {
		return m.str()
	}
	return m.group(1) + " " + w.spoken.RangeWord(wordAfter(m.text, end)) + " "
}

func (w currencyWriter) rangeAfter(m *rxMatch) string {
	end := m.groupEnd(3)
	if !isSureAt(w.spoken, CategoryCurrency, m.text, m.start(), end, "", true) {
		return m.str()
	}
	word := w.spoken.RangeWord(wordAfter(m.text, end))
	if m.has(2) {
		// The first amount has its own symbol, and is said with it below.
		return m.group(1) + m.group(2) + " " + word + " "
	}
	return rangeStart(w.spoken, m.group(1), m.group(4)) + " " + word + " "
}

func writeCurrency(spoken SpokenLanguage, text []rune) []rune {
	b := spoken.Base()
	patterns := currencyPatternsOf(b)
	w := currencyWriter{spoken: spoken, b: b, patterns: patterns}

	text = patterns.sharedSymbolRange.sub(text, func(m *rxMatch) string { return repeatSymbol(m, spoken) })
	text = patterns.amountRange.sub(text, w.rangeWord)
	text = sayMinus(patterns.negative, text, b.Minus)
	text = sayMatches(patterns.amountNamed, w.say, text, spoken, CategoryCurrency, false)
	if patterns.amountAfter != nil {
		text = patterns.rangeAfter.sub(text, w.rangeAfter)
		text = sayMinus(patterns.negativeAfter, text, b.Minus)
		text = sayMatches(patterns.amountAfter, w.sayAfter, text, spoken, CategoryCurrency, false)
	}
	return text
}

// ExpandCurrency expands currency amounts to their spoken form: "Your
// balance is $42.50" is "Your balance is forty-two dollars and fifty cents",
// and "Cuesta 42,50 €" in Spanish is "Cuesta cuarenta y dos euros con
// cincuenta céntimos".
//
// English, Spanish, Turkish and any language registered with
// RegisterLanguage are supported, each read with its own separators; text in
// any other language is left unchanged, and text whose language is unknown
// is read as English.
func ExpandCurrency(ctx context.Context, text string, _ frames.TextType) (string, error) {
	return writeInLanguage(ctx, CategoryCurrency, text, writeCurrency)
}
