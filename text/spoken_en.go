package text

import (
	"math/big"
	"slices"
	"strconv"
	"time"

	"github.com/gojargo/jargo/internal/pytext"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/text/numwords"
)

// English, for the transforms that write words.

//nolint:gochecknoglobals // immutable tables of the language
var (
	// The month names are spelled out here rather than taken from the
	// process's locale, which would mix languages with the English year and
	// ordinal suffix.
	englishMonths = []string{
		"January", "February", "March", "April", "May", "June", "July", "August", "September",
		"October", "November", "December",
	}

	// englishDayFirstRegions write a numeric date day first ("05/10/2023" is
	// 5 October), as CLDR has them. The others write the month first, as the
	// United States does.
	englishDayFirstRegions = []language.Language{
		language.EnglishAU, language.EnglishGB, language.EnglishGH, language.EnglishHK,
		language.EnglishIE, language.EnglishIN, language.EnglishKE, language.EnglishNG,
		language.EnglishNZ, language.EnglishSG, language.EnglishTZ,
	}

	// englishNotAUnitBefore are the words after "5m" that make it million
	// ("5m users"), and after "5g" that make it the network generation.
	// Before any other word they are meters and grams.
	englishNotAUnitBefore = map[string][]string{
		"m": {"users", "people", "customers", "subscribers", "followers", "downloads", "views"},
		"g": {"network", "networks", "coverage", "connection", "signal", "phone", "phones"},
	}
	englishMetersOrGramsRE = rx(`\d([mg])\z`)

	// englishBeforeTime are the words before "9:30" that make it a clock
	// time. Without one it may be a verse, a score or a length ("John 3:16",
	// "ran it in 9:58").
	englishBeforeTime = []string{
		"at", "by", "from", "to", "until", "till", "since", "before", "after", "around", "about",
	}
	// englishAfterTime are the words after it that do. "a" and "p" start
	// "a.m." and "p.m.".
	englishAfterTime = []string{"am", "pm", "a", "p", "to", "until", "till"}
	// englishAfterNotTime are the words after it that make it something else
	// whatever comes before.
	englishAfterNotTime = []string{"ratio", "aspect", "long", "hours", "minutes", "seconds"}
)

// English is English, which writes every category but abbreviations.
type English struct{ SpokenLanguageBase }

// NewEnglish returns English for one of its regions: language.English or one
// of its regional variants.
func NewEnglish(region language.Language) *English {
	e := &English{}
	e.Init(e, language.English, region)
	e.Categories = slices.DeleteFunc(AllCategories(), func(c TransformCategory) bool {
		return c == CategoryAbbreviations
	})

	e.Decimal, e.Group = ".", ","
	e.LakhGrouping = true
	e.Point, e.Minus, e.To = "point", "minus", "to"

	e.Percent = "percent"

	// Codes read as the currency they stand for, so "Rs 500" is rupees. "INR"
	// is left out: it is also the International Normalized Ratio ("Patient
	// INR 3.1 on warfarin"), and an unexpanded "INR 500" still reads fine as
	// letters.
	e.CurrencyCodes = map[string]Currency{"Rs": CurrencyRupee}
	e.CurrencyNames = map[Currency]*CurrencyName{
		CurrencyDollar: {NewNoun("dollar", "dollars"), NewNoun("cent", "cents")},
		CurrencyEuro:   {NewNoun("euro", "euros"), NewNoun("cent", "cents")},
		CurrencyPound:  {NewNoun("pound", "pounds"), NewNoun("penny", "pence")},
		CurrencyYen:    {NewNoun("yen", "yen"), nil},
		CurrencyRupee:  {NewNoun("rupee", "rupees"), NewNoun("paisa", "paise")},
	}
	// Indian scales are always singular in speech, so "₹5 lakhs" reads "five
	// lakh rupees".
	e.ScaleWords = map[string]string{
		"thousand": "thousand",
		"million":  "million",
		"billion":  "billion",
		"trillion": "trillion",
		"lakh":     "lakh",
		"lakhs":    "lakh",
		"lac":      "lakh",
		"lacs":     "lakh",
		"crore":    "crore",
		"crores":   "crore",
	}
	e.ScaleAbbreviations = map[string]string{
		"k":  "thousand",
		"m":  "million",
		"mn": "million",
		"b":  "billion",
		"bn": "billion",
		"t":  "trillion",
		"tn": "trillion",
		"cr": "crore",
	}
	e.CentsJoiner = "and"

	//nolint:dupl // every language names the same units
	e.UnitNames = map[Unit]*Noun{
		UnitKilometer:         NewNoun("kilometer", "kilometers"),
		UnitMeter:             NewNoun("meter", "meters"),
		UnitCentimeter:        NewNoun("centimeter", "centimeters"),
		UnitMillimeter:        NewNoun("millimeter", "millimeters"),
		UnitMile:              NewNoun("mile", "miles"),
		UnitFoot:              NewNoun("foot", "feet"),
		UnitInch:              NewNoun("inch", "inches"),
		UnitYard:              NewNoun("yard", "yards"),
		UnitKilogram:          NewNoun("kilogram", "kilograms"),
		UnitGram:              NewNoun("gram", "grams"),
		UnitMilligram:         NewNoun("milligram", "milligrams"),
		UnitPound:             NewNoun("pound", "pounds"),
		UnitOunce:             NewNoun("ounce", "ounces"),
		UnitLiter:             NewNoun("liter", "liters"),
		UnitMilliliter:        NewNoun("milliliter", "milliliters"),
		UnitMilesPerHour:      NewNoun("mile per hour", "miles per hour"),
		UnitKilometersPerHour: NewNoun("kilometer per hour", "kilometers per hour"),
		UnitKilobyte:          NewNoun("kilobyte", "kilobytes"),
		UnitMegabyte:          NewNoun("megabyte", "megabytes"),
		UnitGigabyte:          NewNoun("gigabyte", "gigabytes"),
		UnitTerabyte:          NewNoun("terabyte", "terabytes"),
		UnitHertz:             NewNoun("hertz", "hertz"),
		UnitKilohertz:         NewNoun("kilohertz", "kilohertz"),
		UnitMegahertz:         NewNoun("megahertz", "megahertz"),
		UnitGigahertz:         NewNoun("gigahertz", "gigahertz"),
		UnitHour:              NewNoun("hour", "hours"),
		UnitMinute:            NewNoun("minute", "minutes"),
		UnitSecond:            NewNoun("second", "seconds"),
		UnitDegree:            NewNoun("degree", "degrees"),
	}
	e.Per = "per"
	e.TemperatureScales = map[TemperatureScale]string{Celsius: "Celsius", Fahrenheit: "Fahrenheit"}

	e.EmailWords = &EmailWords{At: "at", Dot: "dot", Underscore: "underscore", Dash: "dash", Plus: "plus"}

	e.DayFirst = slices.Contains(englishDayFirstRegions, region)

	e.OrdinalMarks = map[string]Gender{"st": "", "nd": "", "rd": "", "th": ""}
	return e
}

// IsSure reports whether English is sure enough to say what was found.
//
// It isn't for a number after "version" ("version 2.10"), a time without a
// cue such as "at" or "pm" ("John 3:16") unless it is a range, or "5m" and
// "5g" before a word that makes them million or the network generation ("5m
// users", "5g networks").
func (e *English) IsSure(category TransformCategory, found Context) bool {
	before, after := pytext.Lower(found.Before), pytext.Lower(found.After)
	switch category {
	case CategoryNumbers:
		if slices.Contains([]string{"version", "v", "ver"}, before) {
			return false
		}
	case CategoryTimes:
		isTime := found.IsRange || slices.Contains(englishBeforeTime, before) ||
			slices.Contains(englishAfterTime, after)
		return isTime && !slices.Contains(englishAfterNotTime, after)
	case CategoryUnits:
		unit := englishMetersOrGramsRE.search([]rune(found.Written), 0)
		return unit == nil || !slices.Contains(englishNotAUnitBefore[unit.group(1)], after)
	case CategoryPercentages, CategoryCurrency, CategoryEmail, CategoryDates, CategoryOrdinals,
		CategoryAbbreviations:
	}
	return e.SpokenLanguageBase.IsSure(category, found)
}

// SayDate says a date ("May 10th, twenty twenty-three").
func (e *English) SayDate(date time.Time) string {
	// Read the year the way a date is said aloud ("nineteen ninety-nine"),
	// not as a cardinal quantity ("one thousand, nine hundred and
	// ninety-nine").
	year, _ := numwords.Year(language.English, big.NewInt(int64(date.Year())))
	day := date.Day()
	suffix := "th"
	if r := day % 100; r < 11 || r > 13 {
		switch day % 10 {
		case 1:
			suffix = "st"
		case 2:
			suffix = "nd"
		case 3:
			suffix = "rd"
		}
	}
	return englishMonths[date.Month()-1] + " " + strconv.Itoa(day) + suffix + ", " + year
}

// SayTime says a clock time ("nine oh five", "nine o'clock", "fourteen
// hundred", "midnight").
func (e *English) SayTime(hour, minute int) string {
	if hour == 0 && minute == 0 {
		return "midnight"
	}
	hours := e.self.Cardinal(big.NewInt(int64(hour)))
	if minute == 0 {
		// A 24-hour time on the hour is "fourteen hundred".
		if hour > 12 {
			return hours + " hundred"
		}
		return hours + " o'clock"
	}
	oh := ""
	if minute < 10 {
		oh = "oh "
	}
	return hours + " " + oh + e.self.Cardinal(big.NewInt(int64(minute)))
}
