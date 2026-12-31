package text

import (
	"context"

	"github.com/gojargo/jargo/frames"
)

// Expanding clock times into spoken form.

// amPmRE is "am" or "pm" after a time, however it is written ("9:00 am",
// "9:00 a.m.").
//
//nolint:gochecknoglobals // compiled once, immutable
var amPmRE = rxFold(rxSpace + `+[ap](?:m` + rxB + `|\.` + rxSpace + `?m` + rxB + `)`)

// isHourWithAmPm reports whether a match ends with a time on the hour before
// "am" or "pm". It is left as written: the words a language says on the hour,
// such as "o'clock", don't go with "am".
func isHourWithAmPm(m *rxMatch, minute string) bool {
	return minute == "00" && amPmRE.matchAt(m.text, m.end()) != nil
}

type timePatterns struct{ time, timeRange *rxPattern }

// timePatternsOf builds the patterns for a clock time ("9:05", "14:30"), and
// a range of two, written with the language's separators.
//
// Hours and minutes stand alone: no part of a longer number, a date
// ("05.03.2026") or a ratio with more parts ("1:2:3") is read. A range's dash
// is unspaced or spaced on both sides ("13:00-17:00", "13:00 - 17:00").
func timePatternsOf(b *SpokenLanguageBase) *timePatterns {
	return cachedAs(b, "times", func() *timePatterns {
		time := `(\d{1,2})[` + rxEscape(b.TimeSeparators) + `](\d{2})`
		before, after := `(?<![`+rxW+`.,:])`, `(?![`+rxW+`:]|[.,]\d)`
		return &timePatterns{
			time:      rx(before + time + after),
			timeRange: rx(before + time + `(?:[-–]|` + rxSpace + `[-–]` + rxSpace + `)` + time + after),
		}
	})
}

func writeTimes(spoken SpokenLanguage, text []rune) []rune {
	patterns := timePatternsOf(spoken.Base())

	said := func(hour, minute string) (string, bool) {
		h, m := toInt(hour), toInt(minute)
		if h.Int64() > 23 || m.Int64() > 59 {
			return "", false
		}
		words := spoken.SayTime(int(h.Int64()), int(m.Int64()))
		return words, words != ""
	}

	sayRange := func(m *rxMatch) string {
		if isHourWithAmPm(m, m.group(4)) {
			return m.str()
		}
		// A range with a time that isn't one is left for each time to be
		// read alone.
		first, ok1 := said(m.group(1), m.group(2))
		second, ok2 := said(m.group(3), m.group(4))
		if !ok1 || !ok2 {
			return m.str()
		}
		return first + " " + spoken.RangeWord(wordAfter(m.text, m.end())) + " " + second
	}

	text = sayMatches(patterns.timeRange, sayWords(sayRange), text, spoken, CategoryTimes, true)
	var rangesLeft []span
	for _, m := range patterns.timeRange.findAll(text) {
		if isHourWithAmPm(m, m.group(4)) {
			rangesLeft = append(rangesLeft, span{m.start(), m.end()})
		}
	}

	say := func(m *rxMatch) string {
		if inSpans(rangesLeft, m.start()) || isHourWithAmPm(m, m.group(2)) {
			return m.str()
		}
		if words, ok := said(m.group(1), m.group(2)); ok {
			return words
		}
		return m.str()
	}
	return sayMatches(patterns.time, sayWords(say), text, spoken, CategoryTimes, false)
}

// NormalizeTimes expands clock times to their spoken form.
//
// A time is hours and two-digit minutes, from 0:00 to 23:59, joined by a
// separator the language writes (":", or "." in some). Two times joined by a
// dash are a range, its dash read as the language's range word ("9:00-17:00"
// is "nine o'clock to seventeen hundred"). A time on the hour before "am" or
// "pm" ("9:00 am") is left as written, and so is what a language isn't sure
// is a time: each built-in language reads one beside a cue such as "at" or
// "las", and leaves "John 3:16".
//
// "The call is at 9:05" is "The call is at nine oh five", and "La llamada es
// a las 14:30" in Spanish is "La llamada es a las catorce y treinta".
//
// English, Spanish, Turkish and any language registered with
// RegisterLanguage that writes times are supported; text in any other
// language is left unchanged, and text whose language is unknown is read as
// English.
func NormalizeTimes(ctx context.Context, text string, _ frames.TextType) (string, error) {
	return writeInLanguage(ctx, CategoryTimes, text, writeTimes)
}
