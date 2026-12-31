package text

import (
	"context"
	"maps"
	"slices"
	"strings"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/pytext"
)

// Expanding unit abbreviations into their spoken form.

//nolint:gochecknoglobals // immutable tables and patterns compiled once
var (
	// sharedUnitAbbreviations is the unit each abbreviation is written for,
	// lowercase.
	sharedUnitAbbreviations = map[string]Unit{
		"km":   UnitKilometer,
		"kms":  UnitKilometer,
		"m":    UnitMeter,
		"cm":   UnitCentimeter,
		"mm":   UnitMillimeter,
		"mi":   UnitMile,
		"ft":   UnitFoot,
		"in":   UnitInch,
		"yd":   UnitYard,
		"kg":   UnitKilogram,
		"kgs":  UnitKilogram,
		"g":    UnitGram,
		"mg":   UnitMilligram,
		"lb":   UnitPound,
		"lbs":  UnitPound,
		"oz":   UnitOunce,
		"l":    UnitLiter,
		"ml":   UnitMilliliter,
		"mph":  UnitMilesPerHour,
		"kph":  UnitKilometersPerHour,
		"kmh":  UnitKilometersPerHour,
		"kb":   UnitKilobyte,
		"mb":   UnitMegabyte,
		"gb":   UnitGigabyte,
		"tb":   UnitTerabyte,
		"hz":   UnitHertz,
		"khz":  UnitKilohertz,
		"mhz":  UnitMegahertz,
		"ghz":  UnitGigahertz,
		"hr":   UnitHour,
		"hrs":  UnitHour,
		"min":  UnitMinute,
		"mins": UnitMinute,
		"sec":  UnitSecond,
		"secs": UnitSecond,
		"ms":   UnitMillisecond,
		"v":    UnitVolt,
		"kw":   UnitKilowatt,
		"kwh":  UnitKilowattHour,
		"cm²":  UnitSquareCentimeter,
		"m²":   UnitSquareMeter,
		"km²":  UnitSquareKilometer,
		"m³":   UnitCubicMeter,
	}

	// ratePerUnits are the time units that, written after a slash, make the unit
	// before it a rate: "km/h", "m/s", "MB/s". Lowercase.
	ratePerUnits = map[string]Unit{
		"h":      UnitHour,
		"hr":     UnitHour,
		"hour":   UnitHour,
		"s":      UnitSecond,
		"sec":    UnitSecond,
		"second": UnitSecond,
		"min":    UnitMinute,
		"minute": UnitMinute,
	}

	// ambiguousUnitForms are the units written with a letter or word that is
	// also a common word, with how each is written: only expanded right after
	// a digit, as written, so "5m" but not "1 m people" (where "m" is a word)
	// or "1 in 5" (a preposition). Liters are also written "L", and volts
	// only "V". A language where one isn't a word lets it follow a space too
	// (SpokenLanguageBase.SpacedUnits).
	ambiguousUnitForms = map[string][]string{"in": {"in"}, "m": {"m"}, "g": {"g"}, "l": {"l", "L"}, "v": {"V"}}

	// continuesRE is the text before a quantity's number that makes the
	// number part of something longer: a letter or digit ("Q3", "2023100"), a
	// separator ("1.500", "05/10/2023", ".5"), or one to three digits and a
	// space, which groups thousands in Spanish ("10 000"). A minus sign or a
	// range's dash is a word by the time units are read.
	continuesRE = rx(`(?:[` + rxW + `.,/:\-–−]|(?<!\d)\d{1,3}` + rxSpaces + `)\z`)

	// groupedBeforeRE is what puts three digits last in a number grouped in
	// thousands ("1,001", "10 001").
	groupedBeforeRE = rx(`(?:\d[.,]|(?<!\d)\d{1,3}` + rxSpaces + `)\z`)
)

// rxNotAcronymUnit skips the time units in capitals, where they collide with
// acronyms ("the Q3 HR report").
const rxNotAcronymUnit = `(?!(?-i:HRS?|MINS?|SECS?)` + rxB + `)`

// degreeTail builds the expression for a degree sign and its optional scale
// letter.
func degreeTail(scale string) string {
	return `°(?:` + rxSpace + `*` + scale + `(?![a-zA-Z])|(?![a-zA-Z\d]))`
}

// continues reports whether the number at pos is part of something longer.
func continues(text []rune, pos int) bool {
	// The pattern spans at most four characters, so only those are searched.
	return continuesRE.searchWithin(text, max(0, pos-4), pos) != nil
}

// isLastGroup reports whether whole, written at pos, is the last group of a
// longer number.
func isLastGroup(text []rune, pos int, whole string) bool {
	return len([]rune(whole)) == 3 && groupedBeforeRE.searchWithin(text, max(0, pos-4), pos) != nil
}

type unitPatterns struct {
	rate, unit, ambiguousUnit, degree, missingZero, unitRange, negative, duration *rxPattern
	// units is the unit each abbreviation is written for, and rates each one
	// that ends a rate.
	units, rates map[string]Unit
}

// writtenUnits returns the unit each abbreviation is written for, and each
// one that ends a rate. The language's own abbreviations join the shared
// ones, and its abbreviations for an hour, minute or second also end a rate
// ("m/seg").
func writtenUnits(b *SpokenLanguageBase) (units, rates map[string]Unit) {
	units, rates = map[string]Unit{}, map[string]Unit{}
	maps.Copy(units, sharedUnitAbbreviations)
	maps.Copy(rates, ratePerUnits)
	for a, u := range b.UnitAbbreviations {
		units[a] = u
		if slices.Contains(rateUnits(), u) {
			rates[a] = u
		}
	}
	return units, rates
}

// unitPatternsOf builds the patterns for the quantities the language names,
// written the way it writes them.
func unitPatternsOf(b *SpokenLanguageBase) *unitPatterns {
	return cachedAs(b, "units", func() *unitPatterns { return newUnitPatterns(b) })
}

func newUnitPatterns(b *SpokenLanguageBase) *unitPatterns {
	d, g := rxEscape(b.Decimal), rxEscape(b.Group)
	units, rates := writtenUnits(b)
	isNamed := func(u Unit) bool { _, ok := b.UnitNames[u]; return ok }
	var named, per, unambiguous, ambiguous, spacedUnits []string
	for _, a := range mapKeys(units) {
		if !isNamed(units[a]) {
			continue
		}
		named = append(named, a)
		written, isAmbiguous := ambiguousUnitForms[a]
		if !isAmbiguous {
			unambiguous = append(unambiguous, a)
			continue
		}
		ambiguous = append(ambiguous, written...)
		// The ones the language also writes after a space ("5 V").
		if slices.Contains(b.SpacedUnits, units[a]) {
			spacedUnits = append(spacedUnits, written...)
		}
	}
	for _, a := range mapKeys(rates) {
		if isNamed(rates[a]) {
			per = append(per, a)
		}
	}
	allUnits, perUnits := alternation(named), alternation(per)
	allUnitsFold, perUnitsFold := alternationFold(named), alternationFold(per)
	unambiguousUnits, ambiguousUnits := alternation(unambiguous), alternation(ambiguous)
	spaced := alternation(spacedUnits)
	// Degrees are read only by a language that names them.
	degree, degreeWithScale := rxNever, rxNever
	if isNamed(UnitDegree) {
		degree, degreeWithScale = degreeTail("[CFcf]"), degreeTail("([CFcf])")
	}
	// A number as it is written before a unit, and as part of a range. It
	// starts at its first digit, so a long run of digits is tried only once.
	number := `(?<!\d)\d+(?:` + d + `\d+)?`
	grouped := `\d[\d` + g + `]*(?:` + d + `\d+)?`
	sp := rxSpace + `*`

	// What follows the number of a quantity that ExpandUnits will rewrite: a
	// degree, a rate, an unambiguous unit, or an ambiguous unit written tight
	// against the number, or after a space where the language allows it.
	attached := `(?:` + sp + degree +
		`|` + sp + `(?:` + allUnits + `)` + sp + `/` + sp + `(?:` + perUnits + `)` + rxB +
		`|` + sp + `(?:` + unambiguousUnits + `)` + rxB +
		`|(?:` + sp + `(?:` + spaced + `)|(?:` + ambiguousUnits + `))` + rxB + `)`
	quantity := grouped + attached

	// written is the language's and the shared abbreviations for a unit,
	// none in capitals.
	written := func(unit Unit) string {
		var abbreviations []string
		for _, a := range mapKeys(units) {
			if units[a] == unit && a != "m" {
				abbreviations = append(abbreviations, a)
			}
		}
		return rxNotAcronymUnit + `(?i:` + alternationFold(abbreviations) + `)`
	}

	// A duration: "1h 30m", "1hr 30m 10s", "45m 30s". Its minutes and seconds
	// are below 60, so "100m 12s" and "1 hour 500m" keep their meters.
	hour := `(?:h|(?i:hour[sſ]?)|` + written(UnitHour) + `)`
	minute := `(?:m|` + written(UnitMinute) + `)`
	second := `(?:s|` + written(UnitSecond) + `)`
	below60 := `[0-5]?\d`
	duration := `(?<![` + rxW + `.,])(?:(\d+(?:[.,]\d+)*)` + sp + hour + rxSpaces + `*)?` +
		`(` + below60 + `)` + sp + minute +
		`(?:` + rxSpaces + `*(` + below60 + `(?:[.,]\d+)?)` + sp + second + `)?` + rxB +
		// Seconds spelled out mark a duration and stay as written.
		`(?<spelled>(?=` + rxSpaces + `*` + below60 + `(?:[.,]\d+)?` + sp + `(?i:[sſ]econd[sſ]?)` + rxB + `))?`

	dash := `(?:[-–]|` + rxSpace + `[-–]` + rxSpace + `)`
	return &unitPatterns{
		units:    units,
		rates:    rates,
		duration: rx(duration),
		// A rate expands whole, so it is matched before single units. The
		// slash marks any unit as one, so even an ambiguous unit may follow a
		// space ("9.8 m/s"). Optional spaces around the slash cover the
		// common written form "km / h".
		rate: rxFold(`(` + number + `)` + sp + rxNotAcronymUnit + `(` + allUnitsFold + `)` + sp + `/` + sp +
			`(` + perUnitsFold + `)` + rxB),
		// Unambiguous units allow optional whitespace between the number and
		// the unit.
		unit: rxFold(`(` + number + `)` + sp + rxNotAcronymUnit + `(` + alternationFold(unambiguous) + `)` + rxB),
		// Ambiguous units require the unit to follow the digit with no
		// space, unless the language allows one, and match case-sensitively:
		// "5M" (million) and "5G" (the network) are not meters or grams.
		ambiguousUnit: rx(`(` + number + `)(?:` + rxSpace + `+(?=(?:` + spaced + `)` + rxB + `))?(` + ambiguousUnits + `)` +
			rxB),
		// Degrees: "25°C", "25°c", "72 °F", "a 90° turn". The degree sign is
		// not a word, so a TTS engine may skip it or read the scale letter on
		// its own ("twenty-five C").
		degree:      rx(`(` + number + `)` + sp + degreeWithScale),
		missingZero: missingZero(attached, b.Decimal),
		// A range such as "5-10km" or "20 – 25°C": the dash becomes the
		// language's range word. The first number must not be glued to a word
		// or another dash ("Q3-5km", "1-2-3km"), and the dash is spaced on
		// both sides or neither, so "5km -2km" keeps its minus sign. An
		// optional leading minus on either end is spoken as "minus",
		// including a Unicode minus, which is also excluded from the
		// lookbehind so "−5–10°C" is not treated as a positive range that
		// leaves the sign behind.
		unitRange: rx(`(?<![` + rxW + `.,\-–−])(?:([-−])` + sp + `)?(` + grouped + attached + `?)` +
			dash + `(?:([-−])` + sp + `)?(?=(` + quantity + `))`),
		// A minus sign in front of a unit quantity, not a hyphen joined to a
		// preceding word or number. Like the percentage transform, also
		// exclude + and / so a tolerance such as "+/-0.5°C" is left alone.
		negative: rx(`(?<![` + rxW + `.,/+])[-−](?=` + quantity + `)`),
	}
}

type unitWriter struct {
	spoken   SpokenLanguage
	b        *SpokenLanguageBase
	patterns *unitPatterns
}

func (w unitWriter) quantity(m *rxMatch, noun *Noun) (string, *Noun) {
	// Only a bare one takes the singular; a decimal such as "1.0" reads as
	// plural in speech. The language may spell the number ("una milla", "two
	// point five kilometers"), unless it ends a longer number ("1.500 km") or
	// another expression ("05/10/2023 kg").
	number := m.group(1)
	whole, fraction, _ := strings.Cut(number, w.b.Decimal)
	start := m.groupStart(1)
	// The "001" of "1,001" counts as a thousand and one, not as one.
	count := toInt(whole)
	if isLastGroup(m.text, start, whole) {
		count.Add(count, toInt("1000"))
	}
	name := noun.Form(w.spoken.PluralCategory(count, fraction))
	if !continues(m.text, start) {
		if spelled, ok := w.spoken.SpellQuantity(toInt(whole), fraction, noun); ok {
			number = spelled
		}
	}
	return w.spoken.WithNoun(number, name), noun
}

// unitAt is the unit of the quantity written at pos, if one is.
func (w unitWriter) unitAt(text []rune, pos int) *Noun {
	if w.patterns.degree.matchAt(text, pos) != nil {
		return w.b.UnitNames[UnitDegree]
	}
	for _, p := range []*rxPattern{w.patterns.rate, w.patterns.unit, w.patterns.ambiguousUnit} {
		if m := p.matchAt(text, pos); m != nil {
			return w.b.UnitNames[w.patterns.units[pytext.Lower(m.group(2))]]
		}
	}
	return nil
}

func (w unitWriter) replace(m *rxMatch) (string, *Noun) {
	return w.quantity(m, w.b.UnitNames[w.patterns.units[pytext.Lower(m.group(2))]])
}

func (w unitWriter) replaceDegrees(m *rxMatch) (string, *Noun) {
	degrees, noun := w.quantity(m, w.b.UnitNames[UnitDegree])
	// What was said ends with the scale's name ("Celsius"), not a named
	// noun.
	if scale := w.b.TemperatureScales[TemperatureScale(strings.ToUpper(m.group(2)))]; scale != "" {
		return degrees + " " + scale, nil
	}
	return degrees, noun
}

func (w unitWriter) replaceRate(m *rxMatch) (string, *Noun) {
	perUnit := w.b.UnitNames[w.patterns.rates[pytext.Lower(m.group(3))]]
	quantity, _ := w.replace(m)
	words := slices.DeleteFunc([]string{quantity, w.b.Per, perUnit.Form(PluralOne)}, func(s string) bool {
		return s == ""
	})
	return strings.Join(words, " "), perUnit
}

func (w unitWriter) replaceRange(m *rxMatch) string {
	end := m.groupEnd(4)
	if !isSureAt(w.spoken, CategoryUnits, m.text, m.start(), end, "", true) {
		return m.str()
	}
	firstMinus, secondMinus := "", ""
	if m.has(1) {
		firstMinus = w.b.Minus + " "
	}
	if m.has(3) {
		secondMinus = w.b.Minus + " "
	}
	// The first number agrees with the unit written after the second.
	first := strings.TrimRightFunc(m.group(2), pytext.IsSpace)
	noun := w.unitAt(m.text, m.end())
	if n, digits := pytext.Int(first); noun != nil && digits && !continues(m.text, m.start()) {
		if spelled, ok := w.spoken.SpellRangeStart(n, noun); ok {
			first = spelled
		}
	}
	word := w.spoken.RangeWord(wordAfter(m.text, end))
	return firstMinus + first + " " + word + " " + secondMinus
}

func (w unitWriter) replaceDuration(m *rxMatch) string {
	hours, minutes, seconds := m.group(1), m.group(2), m.group(3)
	_, spelled := m.named("spelled")
	if (hours == "" && seconds == "" && !spelled) || w.patterns.rate.matchAt(m.text, m.groupStart(2)) != nil {
		// "45m" on its own is meters, and so is the "m" of a rate ("1h
		// 5m/s").
		return m.str()
	}
	if !isSureAt(w.spoken, CategoryUnits, m.text, m.start(), m.end(), "", false) {
		return m.str()
	}
	// The patterns below read these abbreviations, which only stand for
	// time.
	var parts []string
	for _, part := range [][2]string{{hours, "hr"}, {minutes, "min"}, {seconds, "sec"}} {
		if part[0] != "" {
			parts = append(parts, part[0]+" "+part[1])
		}
	}
	return strings.Join(parts, " ")
}

func writeUnits(spoken SpokenLanguage, text []rune) []rune {
	b := spoken.Base()
	patterns := unitPatternsOf(b)
	w := unitWriter{spoken: spoken, b: b, patterns: patterns}

	// Durations are read only by a language that names hours, minutes and
	// seconds.
	namesTime := !slices.ContainsFunc(rateUnits(), func(u Unit) bool { _, ok := b.UnitNames[u]; return !ok })
	if namesTime {
		text = patterns.duration.sub(text, w.replaceDuration)
	}
	text = patterns.missingZero.subString(text, "0")
	text = patterns.unitRange.sub(text, w.replaceRange)
	text = sayMinus(patterns.negative, text, b.Minus)
	text = sayMatches(patterns.degree, w.replaceDegrees, text, spoken, CategoryUnits, false)
	text = sayMatches(patterns.rate, w.replaceRate, text, spoken, CategoryUnits, false)
	text = sayMatches(patterns.unit, w.replace, text, spoken, CategoryUnits, false)
	return sayMatches(patterns.ambiguousUnit, w.replace, text, spoken, CategoryUnits, false)
}

// ExpandUnits expands unit abbreviations to their full spoken form: "Run 5km
// at 100kph" is "Run 5 kilometers at 100 kilometers per hour".
//
// A quantity of exactly one takes the singular form of the unit ("Only 1km
// left" is "Only 1 kilometer left"). The number is kept as written unless
// the language spells it: Spanish spells a whole number in agreement with
// the unit ("1 mi" is "una milla", "200 mi" is "doscientas millas") and keeps
// a decimal ("2,5 km" is "2,5 kilómetros").
//
// "m" is minutes in a duration ("1h 30m" is "1 hour 30 minutes", "5m 30s")
// and meters anywhere else.
//
// English, Spanish, Turkish and any language registered with
// RegisterLanguage are supported, each read with its own decimal separator;
// text in any other language is left unchanged, and text whose language is
// unknown is read as English.
func ExpandUnits(ctx context.Context, text string, _ frames.TextType) (string, error) {
	return writeInLanguage(ctx, CategoryUnits, text, writeUnits)
}
