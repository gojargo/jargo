package text

import (
	"math/big"
	"slices"
	"strings"
	"time"

	"github.com/gojargo/jargo/internal/pytext"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/text/numwords"
)

// Spanish, for the transforms that write words.
//
// Spain and part of Latin America write a decimal comma ("1.234,5"); Mexico,
// Central America, the Caribbean, Peru and the United States write a decimal
// point ("1,234.5"). "$" is the dollar in Spain and the United States, and
// the peso where the peso is the currency.

//nolint:gochecknoglobals // immutable tables of the language
var (
	// spanishDecimalPointRegions write a decimal point. Regions not listed
	// write a decimal comma, as Spain does.
	spanishDecimalPointRegions = []language.Language{
		language.Spanish419, language.SpanishCU, language.SpanishDO, language.SpanishGT,
		language.SpanishHN, language.SpanishMX, language.SpanishNI, language.SpanishPA,
		language.SpanishPE, language.SpanishPR, language.SpanishSV, language.SpanishUS,
	}

	// spanishPesoRegions are where "$" is the peso rather than the dollar,
	// and "US$" is the dollar.
	spanishPesoRegions = []language.Language{
		language.SpanishAR, language.SpanishCL, language.SpanishCO, language.SpanishCU,
		language.SpanishDO, language.SpanishMX, language.SpanishUY,
	}

	// spanishMonthFirstRegions write a numeric date month first ("05/10/2023"
	// is May 10), as CLDR has them.
	spanishMonthFirstRegions = []language.Language{language.SpanishPA, language.SpanishPR}

	// spanishLatinAmerica says the first of the month "primero"; Spain says
	// "uno".
	spanishLatinAmerica = []language.Language{
		language.Spanish419, language.SpanishAR, language.SpanishBO, language.SpanishCL,
		language.SpanishCO, language.SpanishCR, language.SpanishCU, language.SpanishDO,
		language.SpanishEC, language.SpanishGT, language.SpanishHN, language.SpanishMX,
		language.SpanishNI, language.SpanishPA, language.SpanishPE, language.SpanishPR,
		language.SpanishPY, language.SpanishSV, language.SpanishUS, language.SpanishUY,
		language.SpanishVE,
	}

	// A number that ends in one of spanishLargeScales takes "de" before its
	// noun ("un millón de euros"), and is masculine whatever the noun
	// ("doscientos millones de libras").
	spanishLargeScales = []string{"millón", "millones", "billón", "billones"}

	// spanishSingularScales is the singular of each plural scale, said after
	// an amount of one ("$1 millones" is "un millón de dólares").
	spanishSingularScales = map[string]string{"millones": "millón", "billones": "billón"}

	// spanishScalesWithoutOne are said without a number when the amount is
	// one ("$1 mil" is "mil dólares").
	spanishScalesWithoutOne = []string{"mil"}

	spanishSpacedMiRE = rxFold(`\d` + rxSpace + `+m[iı]\z`)

	// spanishNotOrdinalNouns are the words that often follow a number or an
	// ordinal without being its noun ("1.º de mayo", "quedó 3.º y ganó"),
	// before which it keeps its full form.
	spanishNotOrdinalNouns = []string{
		"a", "al", "ante", "con", "contra", "de", "del", "desde", "en", "entre", "hasta",
		"para", "por", "sin", "sobre", "tras", "e", "ni", "o", "u", "y", "pero", "aunque",
		"como", "cuando", "donde", "porque", "que", "si", "el", "la", "los", "las", "se",
		"es", "era", "fue", "está", "ahora", "antes", "aún", "ayer", "después", "hoy", "luego",
		"mañana", "más", "muy", "no", "también", "todavía", "ya",
	}

	spanishMonths = []string{
		"enero", "febrero", "marzo", "abril", "mayo", "junio", "julio", "agosto", "septiembre",
		"octubre", "noviembre", "diciembre",
	}

	// The words beside "9:30" that make it a clock time ("a las 9:30", "9:30
	// pm"). Without one it may be a verse, a score or a length ("Juan 3:16").
	spanishArticlesOfHours = []string{"la", "las"}
	spanishBeforeTime      = []string{"a", "de", "desde", "hasta", "sobre"}
	// "a" and "p" start "a. m." and "p. m.", and "a" joins two times ("9:00 a
	// 17:30").
	spanishAfterTime = []string{"am", "pm", "a", "p"}
	// spanishAfterLength makes it a length, unless an article says otherwise
	// ("a las 9:30 horas").
	spanishAfterLength = []string{"horas", "minutos", "segundos"}

	spanishScale = `(?= (?:mil|millones|billones)` + rxB + `)`
	// Before "mil" and the large scales a number shortens ("veintiún mil",
	// "treinta y un millones").
	spanishTwentyOneBeforeScaleRE = rx(`veintiuno` + spanishScale)
	spanishOneBeforeScaleRE       = rx(`uno` + spanishScale)
	spanishMillionsRE             = rx(`\A(.*` + rxB + `(?:millón|millones|billón|billones))(.*)\z`)
	spanishTwentyOneRE            = rx(`veintiuno` + rxB)
	spanishOneRE                  = rx(`uno` + rxB)
	spanishFinalORE               = rx(`o` + rxB)
	spanishFirstThirdRE           = rx(rxB + `(prim|terc)ero\z`)
)

func masculine(one, other string) *Noun {
	return &Noun{One: one, Other: other, Gender: GenderMasculine}
}

func feminine(one, other string) *Noun { return &Noun{One: one, Other: other, Gender: GenderFeminine} }

// Spanish is Spanish, which writes every category but abbreviations, by
// region.
type Spanish struct {
	SpokenLanguageBase

	// firstDay is how the first of the month is said.
	firstDay string
}

// NewSpanish returns Spanish for one of its regions: language.Spanish or one
// of its regional variants.
func NewSpanish(region language.Language) *Spanish {
	s := &Spanish{}
	s.Init(s, language.Spanish, region)
	s.Categories = slices.DeleteFunc(AllCategories(), func(c TransformCategory) bool {
		return c == CategoryAbbreviations
	})

	// A bot may write "$1,500" or "$1.500" whatever the region.
	s.MixesSeparators = true
	s.Minus, s.To = "menos", "a"

	s.Percent = "por ciento"

	s.CurrencyCodes = map[string]Currency{
		"US$": CurrencyDollar,
		"MX$": CurrencyPeso,
		"USD": CurrencyDollar,
		"MXN": CurrencyPeso,
	}
	s.CurrencyNames = map[Currency]*CurrencyName{
		CurrencyDollar: {masculine("dólar", "dólares"), masculine("centavo", "centavos")},
		CurrencyPeso:   {masculine("peso", "pesos"), masculine("centavo", "centavos")},
		CurrencyEuro:   {masculine("euro", "euros"), masculine("céntimo", "céntimos")},
		CurrencyPound:  {feminine("libra", "libras"), masculine("penique", "peniques")},
		CurrencyYen:    {masculine("yen", "yenes"), nil},
		CurrencyRupee:  {feminine("rupia", "rupias"), masculine("paisa", "paisas")},
	}
	s.ScaleWords = map[string]string{
		"mil":      "mil",
		"millón":   "millón",
		"millon":   "millón",
		"millones": "millones",
		"billón":   "billón",
		"billon":   "billón",
		"billones": "billones",
	}
	s.CurrencyLinker = "de"
	s.CentsJoiner = "con"
	s.SymbolAfter = true
	// Spanish style groups thousands with a space as well: "1 234,50 €".
	s.SpaceGroupedAmounts = true

	//nolint:dupl // every language names the same units
	s.UnitNames = map[Unit]*Noun{
		UnitKilometer:         masculine("kilómetro", "kilómetros"),
		UnitMeter:             masculine("metro", "metros"),
		UnitCentimeter:        masculine("centímetro", "centímetros"),
		UnitMillimeter:        masculine("milímetro", "milímetros"),
		UnitMile:              feminine("milla", "millas"),
		UnitFoot:              masculine("pie", "pies"),
		UnitInch:              feminine("pulgada", "pulgadas"),
		UnitYard:              feminine("yarda", "yardas"),
		UnitKilogram:          masculine("kilogramo", "kilogramos"),
		UnitGram:              masculine("gramo", "gramos"),
		UnitMilligram:         masculine("miligramo", "miligramos"),
		UnitPound:             feminine("libra", "libras"),
		UnitOunce:             feminine("onza", "onzas"),
		UnitLiter:             masculine("litro", "litros"),
		UnitMilliliter:        masculine("mililitro", "mililitros"),
		UnitMilesPerHour:      feminine("milla por hora", "millas por hora"),
		UnitKilometersPerHour: masculine("kilómetro por hora", "kilómetros por hora"),
		UnitKilobyte:          masculine("kilobyte", "kilobytes"),
		UnitMegabyte:          masculine("megabyte", "megabytes"),
		UnitGigabyte:          masculine("gigabyte", "gigabytes"),
		UnitTerabyte:          masculine("terabyte", "terabytes"),
		UnitHertz:             masculine("hercio", "hercios"),
		UnitKilohertz:         masculine("kilohercio", "kilohercios"),
		UnitMegahertz:         masculine("megahercio", "megahercios"),
		UnitGigahertz:         masculine("gigahercio", "gigahercios"),
		UnitHour:              feminine("hora", "horas"),
		UnitMinute:            masculine("minuto", "minutos"),
		UnitSecond:            masculine("segundo", "segundos"),
		UnitDegree:            masculine("grado", "grados"),
	}
	// Spanish writes a space before these too ("200 g", "1,75 m").
	s.SpacedUnits = []Unit{UnitMeter, UnitGram, UnitLiter}
	s.Per = "por"
	s.TemperatureScales = map[TemperatureScale]string{Celsius: "Celsius", Fahrenheit: "Fahrenheit"}

	s.EmailWords = &EmailWords{At: "arroba", Dot: "punto", Underscore: "guion bajo", Dash: "guion", Plus: "más"}

	s.OrdinalMarks = map[string]Gender{
		"º":   GenderMasculine,
		".º":  GenderMasculine,
		"er":  GenderMasculine,
		".er": GenderMasculine,
		"ª":   GenderFeminine,
		".ª":  GenderFeminine,
	}

	if slices.Contains(spanishDecimalPointRegions, region) {
		s.Decimal, s.Group, s.Point = ".", ",", "punto"
	} else {
		s.Decimal, s.Group, s.Point = ",", ".", "coma"
	}
	if slices.Contains(spanishPesoRegions, region) {
		s.CurrencySymbols["$"] = CurrencyPeso
	}
	s.DayFirst = !slices.Contains(spanishMonthFirstRegions, region)
	s.firstDay = "uno"
	if slices.Contains(spanishLatinAmerica, region) {
		s.firstDay = "primero"
	}
	return s
}

// IsSure reports whether Spanish is sure enough to say what was found.
//
// It isn't for "mi" after a space and before a noun, where it is "my" rather
// than miles ("En 2020 mi padre"), or for a number before a noun whose gender
// it would have to agree with ("21 personas", "200 personas"), or for a time
// without a cue such as "las" or "pm" ("Juan 3:16") unless it is a range.
func (s *Spanish) IsSure(category TransformCategory, found Context) bool {
	switch {
	case category == CategoryTimes:
		before, after := pytext.Lower(found.Before), pytext.Lower(found.After)
		isTime := found.IsRange || slices.Contains(spanishBeforeTime, before) ||
			slices.Contains(spanishAfterTime, after)
		return slices.Contains(spanishArticlesOfHours, before) ||
			(isTime && !slices.Contains(spanishAfterLength, after))
	case category == CategoryNumbers && !found.IsRange:
		return !s.self.PrecedesNoun(found.After) || !s.agrees(found.Written, found.After)
	case category == CategoryUnits && spanishSpacedMiRE.search([]rune(found.Written), 0) != nil:
		return !s.self.PrecedesNoun(found.After)
	}
	return s.SpokenLanguageBase.IsSure(category, found)
}

// agrees reports whether a number, as written, may be said differently
// before a noun.
//
// "21" and "200" may, before a noun whose gender isn't known. "200" isn't
// before "euros", which is masculine.
func (s *Spanish) agrees(written, noun string) bool {
	whole, ok := pytext.Int(strings.ReplaceAll(written, s.Group, ""))
	if !ok {
		// A decimal doesn't agree.
		return false
	}
	said := s.self.Cardinal(whole)
	var genders []Gender
	for _, currency := range s.CurrencyNames {
		if u := currency.Unit; noun == u.One || noun == u.Other {
			genders = append(genders, u.Gender)
		}
	}
	if len(genders) == 0 {
		genders = []Gender{GenderMasculine, GenderFeminine}
	}
	return slices.ContainsFunc(genders, func(g Gender) bool { return s.self.Count(whole, g) != said })
}

// Cardinal spells a whole number ("veintiún mil").
func (s *Spanish) Cardinal(n *big.Int) string {
	// The full forms "veintiuno mil" and "treinta y uno millones" shorten
	// before "mil" and the large scales.
	words := []rune(s.SpokenLanguageBase.Cardinal(n))
	words = spanishTwentyOneBeforeScaleRE.subString(words, "veintiún")
	return string(spanishOneBeforeScaleRE.subString(words, "un"))
}

// Count spells a number as it is said before a noun ("un euro", "veintiuna
// libras").
func (s *Spanish) Count(n *big.Int, gender Gender) string {
	words := s.self.Cardinal(n)
	// Only the part after the millions agrees with the noun; the millions
	// are masculine ("doscientos millones de libras", "un millón doscientas
	// mil libras").
	head, tail := "", words
	if m := spanishMillionsRE.search([]rune(words), 0); m != nil {
		head, tail = m.group(1), m.group(2)
	}
	if gender == GenderFeminine {
		tail = strings.ReplaceAll(string(spanishOneRE.subString([]rune(tail), "una")), "ientos", "ientas")
	} else {
		tail = string(spanishOneRE.subString(spanishTwentyOneRE.subString([]rune(tail), "veintiún"), "un"))
	}
	return head + tail
}

// WithNoun puts a number before its noun, with "de" after a large scale ("un
// millón de euros").
func (s *Spanish) WithNoun(number, noun string) string {
	if slices.Contains(spanishLargeScales, number[strings.LastIndex(number, " ")+1:]) {
		return number + " de " + noun
	}
	return number + " " + noun
}

// SpellQuantity spells a whole number in agreement with its unit ("una
// milla", "doscientas millas"). A decimal is kept for the TTS service to
// read.
func (s *Spanish) SpellQuantity(whole *big.Int, fraction string, noun *Noun) (string, bool) {
	if fraction != "" {
		return "", false
	}
	return s.self.Count(whole, noun.Gender), true
}

// SpellRangeStart spells a range's first number in agreement with the noun
// after the second. A masculine number keeps its full form, since its noun
// doesn't follow it ("uno a dos kilómetros", "una a dos millas").
func (s *Spanish) SpellRangeStart(n *big.Int, noun *Noun) (string, bool) {
	if noun.Gender == GenderFeminine {
		return s.self.Count(n, noun.Gender), true
	}
	return s.self.Cardinal(n), true
}

// SayScaledAmount says an amount written with scale words ("dos coma cinco
// millones de dólares").
func (s *Spanish) SayScaledAmount(whole *big.Int, fraction string, scale []string, currency *CurrencyName) string {
	if isOne(whole) && fraction == "" {
		// A range writes its scale once and shares it ("$1-2 millones"), so
		// an amount of one may carry a plural scale.
		scale = slices.Clone(scale)
		if singular, ok := spanishSingularScales[scale[0]]; ok {
			scale[0] = singular
		}
		if slices.Contains(spanishScalesWithoutOne, scale[0]) {
			return s.self.WithNoun(strings.Join(scale, " "), currency.Unit.Form(PluralOther))
		}
	}
	if slices.Contains(spanishLargeScales, scale[len(scale)-1]) {
		// A large scale comes between the number and the noun, so the number
		// agrees with the scale ("doscientos millones de libras").
		unit := *currency.Unit
		unit.Gender = GenderMasculine
		currency = &CurrencyName{Unit: &unit, Subunit: currency.Subunit}
	}
	return s.SpokenLanguageBase.SayScaledAmount(whole, fraction, scale, currency)
}

// SayDate says a date ("diez de mayo de dos mil veintitrés").
func (s *Spanish) SayDate(date time.Time) string {
	day := s.firstDay
	if date.Day() != 1 {
		day = s.self.Cardinal(big.NewInt(int64(date.Day())))
	}
	return day + " de " + spanishMonths[date.Month()-1] + " de " + s.self.Cardinal(big.NewInt(int64(date.Year())))
}

// SayTime says a clock time ("catorce y treinta", "una en punto").
func (s *Spanish) SayTime(hour, minute int) string {
	// Hours are feminine, after "las horas": "la una", "las veintiuna".
	hours := s.self.Count(big.NewInt(int64(hour)), GenderFeminine)
	if minute == 0 {
		return hours + " en punto"
	}
	return hours + " y " + s.self.Cardinal(big.NewInt(int64(minute)))
}

// PrecedesNoun reports whether the word after an ordinal is its noun ("1.º
// piso", not "1.º de mayo").
func (s *Spanish) PrecedesNoun(following string) bool {
	return following != "" && !slices.Contains(spanishNotOrdinalNouns, pytext.Lower(following))
}

// SayOrdinal says an ordinal in agreement with its mark ("tercera", "primer
// piso").
func (s *Spanish) SayOrdinal(n int, gender Gender, beforeNoun bool) string {
	words, err := numwords.Ordinal(language.Spanish, big.NewInt(int64(n)))
	if err != nil {
		panic(err) //nolint:forbidigo // a number the language cannot spell fails the transform
	}
	// The ordinals of eleven and twelve are single words.
	words = strings.ReplaceAll(words, "décimoprimero", "undécimo")
	words = strings.ReplaceAll(words, "décimosegundo", "duodécimo")
	if gender == GenderFeminine {
		// Every word agrees: "vigésima primera".
		return string(spanishFinalORE.subString([]rune(words), "a"))
	}
	if beforeNoun {
		// Shortened before a masculine noun: "primer piso", "tercer puesto".
		return string(spanishFirstThirdRE.sub([]rune(words), func(m *rxMatch) string { return m.group(1) + "er" }))
	}
	return words
}
