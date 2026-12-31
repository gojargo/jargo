package text

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/gojargo/jargo/internal/pytext"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/text/numwords"
)

// What a language provides to the transforms that write words.
//
// The transforms find what to rewrite in the text (an amount, a quantity, a
// date) and ask the language how to say it. SpokenLanguageBase says it the way
// most languages do; a language sets the words and conventions it writes with,
// and overrides a method only where its grammar differs. A language that reads
// a category with its own code or library overrides Rewrite instead.

// TransformCategory is what a language can write words for, one per
// transform. Each value is the name of the transform that writes the category.
type TransformCategory string

// The categories.
const (
	CategoryNumbers       TransformCategory = "ExpandNumbers"
	CategoryPercentages   TransformCategory = "ExpandPercentages"
	CategoryCurrency      TransformCategory = "ExpandCurrency"
	CategoryUnits         TransformCategory = "ExpandUnits"
	CategoryEmail         TransformCategory = "EmailToSpeech"
	CategoryDates         TransformCategory = "NormalizeDates"
	CategoryTimes         TransformCategory = "NormalizeTimes"
	CategoryOrdinals      TransformCategory = "ExpandOrdinals"
	CategoryAbbreviations TransformCategory = "ExpandAbbreviations"
)

// AllCategories returns every category.
func AllCategories() []TransformCategory {
	return []TransformCategory{
		CategoryNumbers, CategoryPercentages, CategoryCurrency, CategoryUnits, CategoryEmail,
		CategoryDates, CategoryTimes, CategoryOrdinals, CategoryAbbreviations,
	}
}

// label is the category's name in a problem ("numbers needs Decimal").
func (c TransformCategory) label() string {
	switch c {
	case CategoryNumbers:
		return "numbers"
	case CategoryPercentages:
		return "percentages"
	case CategoryCurrency:
		return "currency"
	case CategoryUnits:
		return "units"
	case CategoryEmail:
		return "email"
	case CategoryDates:
		return "dates"
	case CategoryTimes:
		return "times"
	case CategoryOrdinals:
		return "ordinals"
	case CategoryAbbreviations:
		return "abbreviations"
	}
	return string(c)
}

// Gender is the grammatical gender of a noun, where a number agrees with it.
// The zero value is no gender.
type Gender string

// The genders.
const (
	GenderMasculine Gender = "masculine"
	GenderFeminine  Gender = "feminine"
)

// PluralCategory is a plural category, as CLDR names them. A language puts
// each number in one of these, and a noun has a form for each category the
// language uses.
type PluralCategory string

// The plural categories.
const (
	PluralZero  PluralCategory = "zero"
	PluralOne   PluralCategory = "one"
	PluralTwo   PluralCategory = "two"
	PluralFew   PluralCategory = "few"
	PluralMany  PluralCategory = "many"
	PluralOther PluralCategory = "other"
)

// pluralCategories lists every plural category.
func pluralCategories() []PluralCategory {
	return []PluralCategory{PluralZero, PluralOne, PluralTwo, PluralFew, PluralMany, PluralOther}
}

// Currency is a currency the currency transform reads, by its spoken name.
// Countries that share a currency's name share its value: the Mexican and the
// Argentine peso are both CurrencyPeso.
type Currency string

// The currencies.
const (
	CurrencyDollar Currency = "dollar"
	CurrencyPeso   Currency = "peso"
	CurrencyEuro   Currency = "euro"
	CurrencyPound  Currency = "pound"
	CurrencyYen    Currency = "yen"
	CurrencyRupee  Currency = "rupee"
	CurrencyLira   Currency = "lira"
)

// Unit is a unit the units transform reads.
type Unit string

// The units.
const (
	UnitKilometer         Unit = "kilometer"
	UnitMeter             Unit = "meter"
	UnitCentimeter        Unit = "centimeter"
	UnitMillimeter        Unit = "millimeter"
	UnitMile              Unit = "mile"
	UnitFoot              Unit = "foot"
	UnitInch              Unit = "inch"
	UnitYard              Unit = "yard"
	UnitKilogram          Unit = "kilogram"
	UnitGram              Unit = "gram"
	UnitMilligram         Unit = "milligram"
	UnitPound             Unit = "pound"
	UnitOunce             Unit = "ounce"
	UnitLiter             Unit = "liter"
	UnitMilliliter        Unit = "milliliter"
	UnitMilesPerHour      Unit = "miles_per_hour"
	UnitKilometersPerHour Unit = "kilometers_per_hour"
	UnitKilobyte          Unit = "kilobyte"
	UnitMegabyte          Unit = "megabyte"
	UnitGigabyte          Unit = "gigabyte"
	UnitTerabyte          Unit = "terabyte"
	UnitHertz             Unit = "hertz"
	UnitKilohertz         Unit = "kilohertz"
	UnitMegahertz         Unit = "megahertz"
	UnitGigahertz         Unit = "gigahertz"
	UnitHour              Unit = "hour"
	UnitMinute            Unit = "minute"
	UnitSecond            Unit = "second"
	UnitMillisecond       Unit = "millisecond"
	UnitDegree            Unit = "degree"
	UnitVolt              Unit = "volt"
	UnitKilowatt          Unit = "kilowatt"
	UnitKilowattHour      Unit = "kilowatt_hour"
	UnitSquareCentimeter  Unit = "square_centimeter"
	UnitSquareMeter       Unit = "square_meter"
	UnitSquareKilometer   Unit = "square_kilometer"
	UnitCubicMeter        Unit = "cubic_meter"
)

// rateUnits are the units that can end a rate ("km/h").
func rateUnits() []Unit { return []Unit{UnitHour, UnitMinute, UnitSecond} }

// TemperatureScale is a temperature scale, by the letter written after a
// degree sign.
type TemperatureScale string

// The temperature scales.
const (
	Celsius    TemperatureScale = "C"
	Fahrenheit TemperatureScale = "F"
)

// Noun is a noun's forms, one per plural category the language uses.
type Noun struct {
	// One is the form for PluralOne ("dollar").
	One string
	// Other is the form for PluralOther ("dollars"), and for any category
	// without a form of its own.
	Other string
	// Gender is the noun's gender, where a number agrees with it.
	Gender Gender
	// Zero, Two, Few and Many are the forms for those categories.
	Zero, Two, Few, Many string
	// Head is the noun without its possessive, in a language where a compound
	// carries one ("Türk lira" for "Türk lirası"), for AttachSuffix to join
	// some suffixes to. Empty for any other noun.
	Head string
}

// NewNoun returns a noun with its singular and plural forms.
func NewNoun(one, other string) *Noun { return &Noun{One: one, Other: other} }

// Form is the noun's form for a plural category.
func (n *Noun) Form(category PluralCategory) string {
	form := ""
	switch category {
	case PluralZero:
		form = n.Zero
	case PluralOne:
		form = n.One
	case PluralTwo:
		form = n.Two
	case PluralFew:
		form = n.Few
	case PluralMany:
		form = n.Many
	case PluralOther:
	}
	if form == "" {
		return n.Other
	}
	return form
}

// CurrencyName is how a language names a currency and its subunit.
type CurrencyName struct {
	// Unit is the currency ("dollar").
	Unit *Noun
	// Subunit is the subunit ("cent"), or nil when the currency has none
	// spoken.
	Subunit *Noun
}

// EmailWords is how a language says the symbols of an email address.
type EmailWords struct {
	// At, Dot, Underscore, Dash and Plus are the words for "@", ".", "_", "-"
	// and "+".
	At, Dot, Underscore, Dash, Plus string
	// Domains is how a part of the domain is said, by the part as written in
	// lowercase ("com": "kom"). A part not listed is left as written.
	Domains map[string]string
}

// Abbreviation is how an abbreviation is said.
type Abbreviation struct {
	// Words is how it is said ("impuesto sobre el valor añadido").
	Words string
	// Noun, when set, is said in its One form in place of Words, and is what
	// AttachSuffix is given.
	Noun *Noun
}

// Context is something a transform found to read, with what surrounds it.
type Context struct {
	// Written is what was found, as written ("9:05", "5m", "3rd").
	Written string
	// Before is the word right before it, or "".
	Before string
	// After is the word right after it (and after its suffix), or "".
	After string
	// Suffix is the suffix written right after it, without its mark ("n" in
	// "EU:n"), or "".
	Suffix string
	// IsRange is whether it is a range ("2-3").
	IsRange bool
}

// CurrencySymbols returns the currency each symbol is read as, unless a
// language reads it otherwise.
func CurrencySymbols() map[string]Currency {
	return map[string]Currency{
		"$": CurrencyDollar,
		"€": CurrencyEuro,
		"£": CurrencyPound,
		"¥": CurrencyYen,
		"₹": CurrencyRupee,
		"₺": CurrencyLira,
	}
}

// SpokenLanguage is a language the transforms that write words can write.
//
// A language embeds SpokenLanguageBase, which implements every method the way
// most languages need it, sets the attributes its categories read, and
// overrides the methods where its grammar differs. It is registered with
// RegisterLanguage. The transforms create one instance per region, so a
// constructor can set attributes that differ by region.
//
// The interface gains a method when a transform needs a new answer from a
// language, and SpokenLanguageBase gains its default with it, so only a type
// that embeds SpokenLanguageBase is a SpokenLanguage.
//
//	type Italian struct{ text.SpokenLanguageBase }
//
//	func NewItalian(region language.Language) text.SpokenLanguage {
//		l := &Italian{}
//		l.Init(l, language.Italian, region)
//		l.Categories = []text.TransformCategory{text.CategoryPercentages}
//		l.Decimal, l.Group = ",", "."
//		l.Point, l.Minus, l.To = "virgola", "meno", "a"
//		l.Percent = "per cento"
//		return l
//	}
//
//	err := text.RegisterLanguage(language.Italian, NewItalian)
type SpokenLanguage interface {
	// Base returns the language's attributes.
	Base() *SpokenLanguageBase
	// Problems lists what the language lacks to write the categories it
	// claims, in this region: one line per missing piece ("units needs a name
	// in UnitNames"), none when nothing is missing.
	Problems() []string
	// Rewrite rewrites a category of text with the language's own code or
	// library, in place of the transform. It reports false to let the
	// transform rewrite the text, as the base does.
	Rewrite(ctx context.Context, category TransformCategory, text string) (string, bool, error)
	// IsSure reports whether the language is sure enough of what was found
	// to say it.
	//
	// Every transform but EmailToSpeech asks before saying what it found, a
	// range included (a minus sign before it is said either way); what the
	// language isn't sure of is left as written for the TTS service to read,
	// and the numbers in a date or an ordinal left that way aren't read on
	// their own. Answer false only where a reading is likely wrong, since the
	// text is then left unread for every bot of the language: a cue a word
	// away ("version" before "2.10"), a written form with another common
	// meaning ("5m" for million), or a rule the language's style guides give.
	//
	// By default the language is sure of everything but two things. An
	// ordinal whose mark ends in a period, which also ends sentences, is an
	// ordinal only before a lowercase word ("3. kerta", not "... number 2.
	// Then"). A range of plain numbers ("2-3") is read as a range only where
	// the language says so, since a dash between numbers is often not one
	// ("pages 2-3", "1-2-3").
	IsSure(category TransformCategory, found Context) bool
	// Cardinal spells a whole number, zero or more ("forty-two"). The base
	// spells it with the numwords package.
	Cardinal(n *big.Int) string
	// Count spells a whole number said before a noun of a gender. The base
	// spells it as Cardinal does; a language where a number agrees with its
	// noun overrides it ("una libra").
	Count(n *big.Int, gender Gender) string
	// PluralCategory is the plural category of a number, given its whole
	// part and the digits written after its decimal separator. By default a
	// bare one is PluralOne, and any other number, a decimal such as "1.0"
	// included, is PluralOther.
	PluralCategory(n *big.Int, fraction string) PluralCategory
	// SpellDecimal spells a whole part and the digits of a fraction, one at
	// a time: 2 and "05" are "two point zero five". Trailing zeros of the
	// fraction are read; strip them first to leave them out.
	SpellDecimal(whole *big.Int, fraction string) string
	// WithNoun puts a number, spelled or as written, before its noun, with
	// any word the language says between them.
	WithNoun(number, noun string) string
	// SpellQuantity spells a number written before a unit, or reports false
	// to keep its digits, as the base does for the TTS service to read. A
	// language where a number agrees with its noun spells it in agreement
	// ("doscientas millas"), and one that spells every number before a unit
	// spells decimals too.
	SpellQuantity(whole *big.Int, fraction string, noun *Noun) (string, bool)
	// SpellRangeStart spells the first number of a range whose noun follows
	// the second, or reports false to keep its digits, as the base does. The
	// number doesn't come right before its noun ("una a dos millas"), so it
	// may be said differently from SpellQuantity.
	SpellRangeStart(n *big.Int, noun *Noun) (string, bool)
	// RangeWord is the word a range's dash is read as ("5-10 km" is "5 to 10
	// km"), given the word right after the range, or "". The base answers To;
	// a language whose word depends on the word after the range overrides it.
	RangeWord(following string) string
	// SayPercent says a percentage ("twelve point five percent"), given its
	// whole part and the fraction digits to read.
	SayPercent(whole *big.Int, fraction string) string
	// SayPercentRange says a range of percentages ("5-10%", "%5-10") whole,
	// given both numbers spelled and the range's word, or reports false, as
	// the base does. The range is then read as any range is: its dash as the
	// word, and each percentage on its own. A language that says the percent
	// word once, before the numbers, overrides it.
	SayPercentRange(low, high, word string) (string, bool)
	// SayAmount says an amount of a currency ("forty-two dollars and fifty
	// cents"), given its whole units and the digits written after the decimal
	// separator.
	SayAmount(whole *big.Int, fraction string, currency *CurrencyName) string
	// SayScaledAmount says an amount written with scale words ("$2.5
	// billion"), given the spoken scale words in order. The fraction, without
	// trailing zeros, belongs to the scaled number, and the currency is
	// plural: "two point five billion dollars".
	SayScaledAmount(whole *big.Int, fraction string, scale []string, currency *CurrencyName) string
	// SayDate says a date ("May 10th, twenty twenty-three"). A language that
	// writes dates implements it.
	SayDate(date time.Time) string
	// SayTime says a clock time ("nine oh five"), with the hour from 0 to 23
	// and the minute from 0 to 59. A language that writes times implements
	// it.
	SayTime(hour, minute int) string
	// PrecedesNoun reports whether an ordinal is said before its noun, given
	// the word after it, or "". Any word counts as one by default; a language
	// that shortens an ordinal before its noun overrides it to leave out the
	// words that aren't nouns ("1.º de mayo").
	PrecedesNoun(following string) bool
	// SayOrdinal says an ordinal ("third"), given the gender its mark shows
	// and whether its noun follows it, as in "3rd place", where some
	// languages shorten it ("tercer puesto"). The base spells it with the
	// numwords package.
	SayOrdinal(n int, gender Gender, beforeNoun bool) string
	// AttachSuffix joins a suffix written after a number or an abbreviation
	// to what was said, given the suffix without its mark and the noun the
	// words end with (a unit, a currency or its subunit, or an abbreviation's
	// noun), nil when they end with a number. It is only called for a
	// language with SuffixMarks. A language whose suffixes change with the
	// word they follow overrides it.
	AttachSuffix(words, suffix string, noun *Noun) string
}

// SpokenLanguageBase holds a language's attributes and says everything the
// way most languages do. Every SpokenLanguage embeds it and calls Init.
//
// What a category needs, which RegisterLanguage checks in every region (see
// Problems):
//
//   - Numbers, percentages, currency and units: Decimal, Point, Minus and To,
//     and number words from Cardinal. Group is the thousands separator.
//   - Percentages: Percent.
//   - Currency: a name in CurrencyNames. CentsJoiner and ScaleWords are
//     optional.
//   - Units: a name in UnitNames. Per and TemperatureScales are optional.
//   - Email: EmailWords.
//   - Dates: SayDate. DayFirst and DateSeparators are optional.
//   - Times: To and SayTime. TimeSeparators is optional.
//   - Ordinals: a mark in OrdinalMarks, and SayOrdinal.
//   - Abbreviations: an entry in Abbreviations.
//
// A language that writes suffixes after a number or an abbreviation ("EU:n")
// sets SuffixMarks and overrides AttachSuffix; every transform then hands it
// what it said along with the suffix.
type SpokenLanguageBase struct {
	self SpokenLanguage

	// Language is the language, or the region, the type writes.
	Language language.Language
	// Region is the region of the text, for a method that says something by
	// region: Language itself, or one of its regional variants.
	Region language.Language
	// Categories are the categories the language writes. Text in any other
	// is left unchanged.
	Categories []TransformCategory

	// Decimal is the decimal separator written in a number ("." or ",").
	Decimal string
	// Group is the thousands separator written in a number.
	Group string
	// MixesSeparators is whether text in the language often writes numbers
	// with the other convention's separators, as Spanish does across its
	// regions. A number written that way ("3,5" where the decimal is a point)
	// is then left whole, and so is an amount of money that may be thousands
	// ("$1,500" where it is a comma).
	MixesSeparators bool
	// LakhGrouping is whether a number may also be grouped in lakhs and
	// crores ("1,00,000").
	LakhGrouping bool
	// Point is the word read between a number's whole part and its fraction.
	Point string
	// Minus is the word for a minus sign.
	Minus string
	// To is the word a range's dash is read as, unless RangeWord chooses
	// another.
	To string

	// Percent is the word for the percent sign.
	Percent string
	// PercentBefore is whether a percentage may also be written with its
	// sign first ("%18").
	PercentBefore bool

	// CurrencySymbols is the currency each symbol is read as. Init sets it
	// to CurrencySymbols().
	CurrencySymbols map[string]Currency
	// CurrencyCodes is the currency each code is read as ("Rs", "US$"). A
	// code starts at a word boundary, is matched case-sensitively and may end
	// with a dot ("Rs. 500").
	CurrencyCodes map[string]Currency
	// CurrencyNames is how the language names each currency it reads. A
	// symbol or code of a currency without a name is left unchanged.
	CurrencyNames map[Currency]*CurrencyName
	// ScaleWords are the scale words written after an amount ("$2.5
	// billion"), lowercase, with how each is said.
	ScaleWords map[string]string
	// ScaleAbbreviations are the scale abbreviations written directly after
	// an amount ("$2.5bn"), lowercase, with how each is said.
	ScaleAbbreviations map[string]string
	// CurrencyLinker is the word that may join an amount to its currency's
	// name in the text ("de" in "$5 millones de pesos"), or "" for none.
	CurrencyLinker string
	// CentsJoiner is the word between an amount's units and its subunits
	// ("and"), or "" for none.
	CentsJoiner string
	// SymbolAfter is whether an amount may also be written before its symbol
	// or code ("42,50 €", "500 US$").
	SymbolAfter bool
	// SpaceGroupedAmounts is whether an amount of money may also group its
	// thousands with spaces ("1 234,50 €").
	SpaceGroupedAmounts bool
	// AlternateDecimal is another decimal separator an amount of money may
	// be written with, where it can't be a thousands separator: one or two
	// digits follow it ("2.50 €" in a language that writes "2,50 €"). Empty
	// for none.
	AlternateDecimal string

	// UnitNames is how the language names each unit it reads. A unit without
	// a name is left unchanged.
	UnitNames map[Unit]*Noun
	// UnitAbbreviations are the abbreviations the language writes for units,
	// beyond the ones every language shares ("km", "kg", "°C"), lowercase,
	// such as "seg" for seconds. An abbreviation for an hour, minute or
	// second also ends a rate ("m/seg").
	UnitAbbreviations map[string]Unit
	// SpacedUnits are the units among meters, grams, liters, volts and
	// inches that may be written after a space ("5 V"). Their abbreviations
	// are also common words in some languages, so without this they are read
	// only right after the number ("5V").
	SpacedUnits []Unit
	// Per is the word that joins a rate's units ("per"), or "" for none.
	Per string
	// TemperatureScales is how each temperature scale is said after
	// "degrees".
	TemperatureScales map[TemperatureScale]string

	// EmailWords is how the language says the symbols of an email address.
	EmailWords *EmailWords

	// DayFirst is whether a numeric date puts the day before the month
	// ("05/10/2023" is 5 October).
	DayFirst bool
	// DateSeparators are the characters that separate a numeric date's parts
	// ("05/10/2023"). Init sets it to "/-".
	DateSeparators string

	// TimeSeparators are the characters that separate a clock time's hours
	// from its minutes ("9:05"). Init sets it to ":".
	TimeSeparators string

	// OrdinalMarks is each mark written right after an ordinal's digits
	// ("rd", "º"), with the gender it marks, if any. By default, a mark that
	// ends in a period ("3.") makes an ordinal only before a lowercase word
	// ("3. kerta"), since the period may also end a sentence; IsSure can
	// change that.
	OrdinalMarks map[string]Gender
	// RomanOrdinals is whether a Roman numeral with a period mark is an
	// ordinal too ("XIV.").
	RomanOrdinals bool

	// Abbreviations is each abbreviation, as written, with how it is said
	// ("IVA": "impuesto sobre el valor añadido"). Matched case-sensitively,
	// as a whole word.
	Abbreviations map[string]Abbreviation

	// SuffixMarks are the marks that join a suffix to a number or an
	// abbreviation (":" in "EU:n"). Empty when the language writes no such
	// suffixes.
	SuffixMarks []string

	// built holds what the transforms derive from the attributes, such as
	// their patterns, by a key of their own.
	built sync.Map
}

// Init sets the language up for one of its regions: lang is the language (or
// the region) the type writes, and region the region of the text, lang itself
// or one of its regional variants (language.SpanishMX for language.Spanish).
// self is the language that embeds the base, so a method of the base calls
// the language's own overrides.
func (b *SpokenLanguageBase) Init(self SpokenLanguage, lang, region language.Language) {
	b.self = self
	b.Language = lang
	b.Region = region
	b.CurrencySymbols = CurrencySymbols()
	b.DateSeparators = "/-"
	b.TimeSeparators = ":"
}

// Base returns the language's attributes.
func (b *SpokenLanguageBase) Base() *SpokenLanguageBase { return b }

// writes reports whether the language writes a category.
func (b *SpokenLanguageBase) writes(category TransformCategory) bool {
	return slices.Contains(b.Categories, category)
}

// cachedAs returns what build made for key the first time it was asked for.
func cachedAs[T any](b *SpokenLanguageBase, key string, build func() T) T {
	v, ok := b.built.Load(key)
	if !ok {
		v, _ = b.built.LoadOrStore(key, build())
	}
	built, _ := v.(T)
	return built
}

// typeName is the name of the language's type, for a message.
func (b *SpokenLanguageBase) typeName() string {
	t := reflect.TypeOf(b.self)
	for t != nil && t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t == nil {
		return "SpokenLanguageBase"
	}
	return t.Name()
}

// notImplementedError is what a method of the base that a language must
// implement panics with.
type notImplementedError struct{ message string }

func (e *notImplementedError) Error() string { return e.message }

// notImplemented panics with what the language lacks. Problems reports it
// when the language is registered, and a transform returns it as its error.
func (b *SpokenLanguageBase) notImplemented(lacks string) {
	panic(&notImplementedError{b.typeName() + " " + lacks}) //nolint:forbidigo // caught by Problems and the transforms
}

// needed lists the attributes a category needs set, beyond the names and
// methods Problems checks itself, by their name.
func (b *SpokenLanguageBase) needed(category TransformCategory) [][2]string {
	numberWords := [][2]string{
		{"Decimal", b.Decimal}, {"Point", b.Point}, {"Minus", b.Minus}, {"To", b.To},
	}
	switch category {
	case CategoryNumbers, CategoryCurrency, CategoryUnits:
		return numberWords
	case CategoryPercentages:
		return append(numberWords, [2]string{"Percent", b.Percent})
	case CategoryTimes:
		return [][2]string{{"To", b.To}}
	case CategoryEmail, CategoryDates, CategoryOrdinals, CategoryAbbreviations:
	}
	return nil
}

// Problems lists what the language lacks to write the categories it claims,
// in this region.
func (b *SpokenLanguageBase) Problems() []string {
	var found []string
	categories := slices.Sorted(slices.Values(b.Categories))
	for _, category := range categories {
		name := category.label()
		for _, need := range b.needed(category) {
			if need[1] == "" {
				found = append(found, name+" needs "+need[0])
			}
		}
		found = append(found, b.categoryProblems(category)...)
	}
	for _, category := range categories {
		found = append(found, b.failure(category.label(), "IsSure", func(s SpokenLanguage) {
			s.IsSure(category, Context{Written: "1"})
		})...)
	}
	readsRanges := []TransformCategory{CategoryPercentages, CategoryCurrency, CategoryUnits, CategoryTimes}
	if slices.ContainsFunc(readsRanges, b.writes) {
		found = append(found, b.failure("ranges", "RangeWord", func(s SpokenLanguage) { s.RangeWord("") })...)
	}
	spellsNumbers := []TransformCategory{CategoryNumbers, CategoryPercentages, CategoryCurrency}
	if slices.ContainsFunc(spellsNumbers, b.writes) {
		found = append(found, b.failure("numbers", "Cardinal", func(s SpokenLanguage) { s.Cardinal(big.NewInt(21)) })...)
	}
	return found
}

// categoryProblems lists what a category lacks beyond its attributes: a name
// to say, or a method the language must implement.
func (b *SpokenLanguageBase) categoryProblems(category TransformCategory) []string {
	var found []string
	name := category.label()
	switch category {
	case CategoryEmail:
		if b.EmailWords == nil {
			found = append(found, name+" needs EmailWords")
		}
	case CategoryCurrency:
		if len(b.CurrencyNames) == 0 {
			found = append(found, name+" needs a name in CurrencyNames")
		}
	case CategoryUnits:
		if len(b.UnitNames) == 0 {
			found = append(found, name+" needs a name in UnitNames")
		}
	case CategoryOrdinals:
		if len(b.OrdinalMarks) == 0 {
			found = append(found, name+" needs a mark in OrdinalMarks")
		}
		found = append(found, b.failure(name, "SayOrdinal", func(s SpokenLanguage) { s.SayOrdinal(3, "", true) })...)
	case CategoryAbbreviations:
		if len(b.Abbreviations) == 0 {
			found = append(found, name+" needs an entry in Abbreviations")
		}
	case CategoryDates:
		found = append(found, b.failure(name, "SayDate", func(s SpokenLanguage) {
			s.SayDate(time.Date(2023, time.May, 1, 0, 0, 0, 0, time.UTC))
		})...)
	case CategoryTimes:
		found = append(found, b.failure(name, "SayTime", func(s SpokenLanguage) { s.SayTime(14, 5) })...)
	case CategoryNumbers, CategoryPercentages:
	}
	return found
}

// failure is the problem a trial call of a method shows, if it panics.
func (b *SpokenLanguageBase) failure(category, method string, trial func(SpokenLanguage)) (found []string) {
	defer func() {
		r := recover()
		if r == nil {
			return
		}
		var missing *notImplementedError
		if err, ok := r.(error); ok && errors.As(err, &missing) {
			found = []string{category + " needs " + method + ", which isn't implemented"}
			return
		}
		found = []string{fmt.Sprintf("%s needs a working %s: %v", category, method, r)}
	}()
	trial(b.self)
	return nil
}

// groupedDigits is the expression for a whole number, grouped or not.
func (b *SpokenLanguageBase) groupedDigits() string {
	return groupedDigits(b.Group, b.LakhGrouping)
}

// Rewrite lets the transform rewrite the text.
func (b *SpokenLanguageBase) Rewrite(context.Context, TransformCategory, string) (string, bool, error) {
	return "", false, nil
}

// IsSure answers for the two things a language is not sure of by default: an
// ordinal whose mark ends in a period, unless a lowercase word follows it, and
// a range of plain numbers.
func (b *SpokenLanguageBase) IsSure(category TransformCategory, found Context) bool {
	if category == CategoryOrdinals && strings.HasSuffix(found.Written, ".") {
		return startsLower(found.After)
	}
	if category == CategoryNumbers && found.IsRange {
		return false
	}
	return true
}

// startsLower reports whether a word starts with a lowercase letter.
func startsLower(word string) bool {
	for _, r := range word {
		return unicode.IsLower(r)
	}
	return false
}

// Cardinal spells a whole number with the numwords package.
func (b *SpokenLanguageBase) Cardinal(n *big.Int) string {
	words, err := numwords.Cardinal(b.Language, n)
	if errors.Is(err, numwords.ErrUnsupportedLanguage) {
		b.notImplemented("has no number words for " + string(b.Language))
	}
	if err != nil {
		panic(err) //nolint:forbidigo // a number the language cannot spell fails the transform
	}
	return words
}

// Count spells a whole number as Cardinal does.
func (b *SpokenLanguageBase) Count(n *big.Int, _ Gender) string { return b.self.Cardinal(n) }

// PluralCategory is PluralOne for a bare one and PluralOther for any other
// number.
func (b *SpokenLanguageBase) PluralCategory(n *big.Int, fraction string) PluralCategory {
	if isOne(n) && fraction == "" {
		return PluralOne
	}
	return PluralOther
}

// isOne reports whether n is 1.
func isOne(n *big.Int) bool { return n.IsInt64() && n.Int64() == 1 }

// SpellDecimal spells a whole part and the digits of a fraction, one at a
// time.
func (b *SpokenLanguageBase) SpellDecimal(whole *big.Int, fraction string) string {
	words := b.self.Cardinal(whole)
	if fraction == "" {
		return words
	}
	digits := make([]string, 0, len(fraction))
	for _, d := range fraction {
		digits = append(digits, b.self.Cardinal(big.NewInt(int64(pytext.DecimalValue(d)))))
	}
	return words + " " + b.Point + " " + strings.Join(digits, " ")
}

// WithNoun puts a number before its noun.
func (b *SpokenLanguageBase) WithNoun(number, noun string) string { return number + " " + noun }

// SpellQuantity keeps the digits of a number written before a unit.
func (b *SpokenLanguageBase) SpellQuantity(*big.Int, string, *Noun) (string, bool) { return "", false }

// SpellRangeStart keeps the digits of the first number of a range.
func (b *SpokenLanguageBase) SpellRangeStart(*big.Int, *Noun) (string, bool) { return "", false }

// RangeWord is To.
func (b *SpokenLanguageBase) RangeWord(string) string { return b.To }

// SayPercent says the number, then Percent.
func (b *SpokenLanguageBase) SayPercent(whole *big.Int, fraction string) string {
	return b.self.SpellDecimal(whole, fraction) + " " + b.Percent
}

// SayPercentRange lets the transform read the range.
func (b *SpokenLanguageBase) SayPercentRange(string, string, string) (string, bool) { return "", false }

// SayAmount says the whole units, then the subunits the first two fraction
// digits make ("forty-two dollars and fifty cents").
func (b *SpokenLanguageBase) SayAmount(whole *big.Int, fraction string, currency *CurrencyName) string {
	s := b.self
	unit := currency.Unit
	result := s.WithNoun(s.Count(whole, unit.Gender), unit.Form(s.PluralCategory(whole, "")))
	subunit := currency.Subunit
	if fraction == "" || subunit == nil {
		return result
	}
	cents := toInt(padRight(firstRunes(fraction, 2), 2, '0'))
	if cents.Sign() > 0 {
		words := []string{result, b.CentsJoiner, s.Count(cents, subunit.Gender), subunit.Form(s.PluralCategory(cents, ""))}
		return strings.Join(slices.DeleteFunc(words, func(w string) bool { return w == "" }), " ")
	}
	if strings.Trim(fraction, "0") != "" {
		// No whole cents but a non-zero fraction ("$0.0085"): "zero dollars"
		// would misstate the price, so read the amount as a decimal.
		decimal := s.SpellDecimal(whole, strings.TrimRight(fraction, "0"))
		return s.WithNoun(decimal, unit.Form(PluralOther))
	}
	return result
}

// SayScaledAmount says the number, its scale words and the currency in the
// plural.
func (b *SpokenLanguageBase) SayScaledAmount(
	whole *big.Int, fraction string, scale []string, currency *CurrencyName,
) string {
	s := b.self
	unit := currency.Unit
	number := s.Count(whole, unit.Gender)
	if fraction != "" {
		number = s.SpellDecimal(whole, fraction)
	}
	return s.WithNoun(number+" "+strings.Join(scale, " "), unit.Form(PluralOther))
}

// SayDate panics: a language that writes dates implements it.
func (b *SpokenLanguageBase) SayDate(time.Time) string {
	b.notImplemented("doesn't say dates")
	return ""
}

// SayTime panics: a language that writes times implements it.
func (b *SpokenLanguageBase) SayTime(int, int) string {
	b.notImplemented("doesn't say times")
	return ""
}

// PrecedesNoun reports whether a word follows the ordinal.
func (b *SpokenLanguageBase) PrecedesNoun(following string) bool { return following != "" }

// SayOrdinal spells an ordinal with the numwords package.
func (b *SpokenLanguageBase) SayOrdinal(n int, _ Gender, _ bool) string {
	words, err := numwords.Ordinal(b.Language, big.NewInt(int64(n)))
	if errors.Is(err, numwords.ErrUnsupportedLanguage) {
		b.notImplemented("has no ordinal words for " + string(b.Language))
	}
	if err != nil {
		panic(err) //nolint:forbidigo // a number the language cannot spell fails the transform
	}
	return words
}

// AttachSuffix joins the suffix to the last word.
func (b *SpokenLanguageBase) AttachSuffix(words, suffix string, _ *Noun) string {
	return words + suffix
}

// toInt reads a run of decimal digits, in any script, as a number.
func toInt(digits string) *big.Int {
	n, ok := pytext.Int(digits)
	if !ok {
		return new(big.Int)
	}
	return n
}
