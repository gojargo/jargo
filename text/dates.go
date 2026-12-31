package text

import (
	"context"
	"time"

	"github.com/gojargo/jargo/frames"
)

// Expanding date expressions into spoken form.

// isoDateRE is an ISO date: 2023-05-10.
//
//nolint:gochecknoglobals // compiled once, immutable
var isoDateRE = rx(rxB + `(\d{4})-(\d{2})-(\d{2})` + rxB)

// numericDatePattern is a numeric date such as 05/10/2023, written with the
// language's separators. Month or day first by language; not matched by ISO
// because ISO has the 4-digit year first.
func numericDatePattern(b *SpokenLanguageBase) *rxPattern {
	return cachedAs(b, "dates", func() *rxPattern {
		sep := "[" + rxEscape(b.DateSeparators) + "]"
		return rx(rxB + `(\d{1,2})` + sep + `(\d{1,2})` + sep + `(\d{4})` + rxB)
	})
}

// sayDate says the date three numbers make, or reports false when they make
// none. The calendar runs from year 1 to year 9999.
func sayDate(spoken SpokenLanguage, year, month, day string) (string, bool) {
	y, m, d := toInt(year), toInt(month), toInt(day)
	if !y.IsInt64() || !m.IsInt64() || !d.IsInt64() {
		return "", false
	}
	yy, mm, dd := int(y.Int64()), int(m.Int64()), int(d.Int64())
	if yy < 1 || yy > 9999 || mm < 1 || mm > 12 || dd < 1 || dd > 31 {
		return "", false
	}
	date := time.Date(yy, time.Month(mm), dd, 0, 0, 0, 0, time.UTC)
	if date.Year() != yy || int(date.Month()) != mm || date.Day() != dd {
		return "", false
	}
	said := spoken.SayDate(date)
	return said, said != ""
}

func writeDates(spoken SpokenLanguage, text []rune) []rune {
	b := spoken.Base()
	iso := func(m *rxMatch) string {
		if said, ok := sayDate(spoken, m.group(1), m.group(2), m.group(3)); ok {
			return said
		}
		return m.str()
	}
	numeric := func(m *rxMatch) string {
		day, month := m.group(2), m.group(1)
		if b.DayFirst {
			day, month = month, day
		}
		if said, ok := sayDate(spoken, m.group(3), month, day); ok {
			return said
		}
		return m.str()
	}
	text = sayMatches(isoDateRE, sayWords(iso), text, spoken, CategoryDates, false)
	return sayMatches(numericDatePattern(b), sayWords(numeric), text, spoken, CategoryDates, false)
}

// NormalizeDates expands date expressions to their spoken form.
//
// It handles the ISO format (YYYY-MM-DD) and numeric dates ("05/10/2023" or
// "05-10-2023"), read in the order the language and region write them: month
// first in American English (MM/DD/YYYY), day first in Spanish and British
// English (DD/MM/YYYY). "Meeting on 2023-05-10" is "Meeting on May 10th,
// twenty twenty-three", and "La reunión es el 10/05/2023" in Spanish is "La
// reunión es el diez de mayo de dos mil veintitrés".
//
// English, Spanish, Turkish and any language registered with
// RegisterLanguage are supported; text in any other language is left
// unchanged, and text whose language is unknown is read as English.
func NormalizeDates(ctx context.Context, text string, _ frames.TextType) (string, error) {
	return writeInLanguage(ctx, CategoryDates, text, writeDates)
}
