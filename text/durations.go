package text

import (
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/gojargo/jargo/internal/pytext"
)

// maxSpokenDigits is the most digits a quantity may have to be read.
const maxSpokenDigits = 24

//nolint:gochecknoglobals,goconst // fixed lists; written forms read best spelled out
var (
	// notAUnitBefore are the words after "5m" that make it million ("5m
	// users"), and after "5g" that make it the network generation. Before any
	// other word they are meters and grams.
	notAUnitBefore = map[byte][]string{
		'm': {"users", "people", "customers", "subscribers", "followers", "downloads", "views"},
		'g': {"network", "networks", "coverage", "connection", "signal", "phone", "phones"},
	}

	// How the parts of a duration are written besides their letter, longest
	// first: the hour spelled out, and the abbreviations of each part.
	hourWords     = []string{"hours", "hour"}
	hourAbbrs     = []string{"hrs", "hr"}
	minuteAbbrs   = []string{"mins", "min"}
	secondAbbrs   = []string{"secs", "sec"}
	secondsWords  = []string{"seconds", "second"}
	durationUnits = [3]string{"hr", "min", "sec"}
)

// unitSureAt reports whether text[start:end] surely is the quantity it reads
// as. It is not with more digits than can be said, or when it ends in "5m" or
// "5g" before a word that makes them million or the network generation.
func unitSureAt(text string, start, end int) bool {
	written := text[start:end]
	digits := 0
	for _, r := range written {
		if unicode.IsDigit(r) {
			digits++
		}
	}
	if digits > maxSpokenDigits {
		return false
	}
	if written == "" {
		return true
	}
	words, ok := notAUnitBefore[written[len(written)-1]]
	if !ok {
		return true
	}
	if r, _ := utf8.DecodeLastRuneInString(written[:len(written)-1]); !pytext.IsDecimal(r) {
		return true
	}
	return !slices.Contains(words, pytext.Lower(wordAfter(text, end)))
}

// wordAfter is the word that follows byte offset i after whitespace ("away" in
// "5-10 km away"), or "" when none does.
func wordAfter(text string, i int) string {
	start := skipPySpaces(text, i)
	if start == i {
		return ""
	}
	end := start
	for end < len(text) {
		r, size := utf8.DecodeRuneInString(text[end:])
		if !pytext.IsWord(r) || pytext.IsDecimal(r) || r == '_' {
			break
		}
		end += size
	}
	return text[start:end]
}

// onlySure leaves what match finds as written when it is not surely a
// quantity.
func onlySure(match unitMatcher) unitMatcher {
	return func(text string, i int) (int, string, bool, error) {
		end, repl, ok, err := match(text, i)
		if ok && !unitSureAt(text, i, end) {
			return end, text[i:end], true, nil
		}
		return end, repl, ok, err
	}
}

// duration is a duration found in a text: where it ends, where its minutes
// start, the number of each part ("" for a part it does not have), and whether
// seconds spelled out follow it.
type duration struct {
	end, minutesStart       int
	hours, minutes, seconds string
	spelled                 bool
}

// sayDuration rewrites a duration at text[i] with abbreviations that only
// stand for time, for the unit matchers to read: "1h 30m" becomes "1 hr 30
// min" and "5m 30s" becomes "5 min 30 sec". After hours or before seconds, "m"
// is minutes; anywhere else it is meters, so "45m" on its own is left alone,
// and so is the "m" of a rate ("1h 5m/s").
func sayDuration(text string, i int) (int, string, bool, error) {
	d, ok := matchDuration(text, i)
	if !ok {
		return 0, "", false, nil
	}
	written := text[i:d.end]
	if d.hours == "" && d.seconds == "" && !d.spelled {
		return d.end, written, true, nil
	}
	// A rate with a unit that cannot be said is a rate all the same.
	if _, _, rate, err := matchRate(text, d.minutesStart); rate || err != nil {
		return d.end, written, true, nil //nolint:nilerr // left as written for the rate matcher to report
	}
	if !unitSureAt(text, i, d.end) {
		return d.end, written, true, nil
	}
	var parts []string
	for n, number := range [3]string{d.hours, d.minutes, d.seconds} {
		if number != "" {
			parts = append(parts, number+" "+durationUnits[n])
		}
	}
	return d.end, strings.Join(parts, " "), true, nil
}

// matchDuration matches a duration at text[i]: "1h 30m", "1hr 30m 10s", "45m
// 30s". Its minutes and seconds are below 60, so "100m 12s" and "1 hour 500m"
// keep their meters. The parts are tried the way a regular expression tries
// them: the longest reading first, giving back what a later part needs.
func matchDuration(text string, i int) (duration, bool) {
	if digitAt(text, i) == 0 {
		return duration{}, false
	}
	if r, _ := utf8.DecodeLastRuneInString(text[:i]); i > 0 && (pytext.IsWord(r) || r == '.' || r == ',') {
		return duration{}, false
	}
	var found duration
	fromMinutes := func(hours string) func(int) bool {
		return func(start int) bool {
			return below60(text, start, func(minutesEnd int) bool {
				ends := func(seconds string) func(int) bool {
					return func(end int) bool {
						if wordRuneAt(text, end) {
							return false
						}
						found = duration{
							end: end, minutesStart: start,
							hours: hours, minutes: text[start:minutesEnd], seconds: seconds,
							spelled: secondsSpelledAt(text, end),
						}
						return true
					}
				}
				return longestRun(text, minutesEnd, 0, pytext.IsSpace, func(unit int) bool {
					return durationUnit(text, unit, "m", nil, minuteAbbrs, func(after int) bool {
						return secondsAt(text, after, secondAbbrs, true, func(from, to, end int) bool {
							return ends(text[from:to])(end)
						}) || ends("")(after)
					})
				})
			})
		}
	}
	withHours := hoursNumber(text, i, func(hoursEnd int) bool {
		return longestRun(text, hoursEnd, 0, pytext.IsSpace, func(unit int) bool {
			return durationUnit(text, unit, "h", hourWords, hourAbbrs, func(after int) bool {
				return longestRun(text, after, 0, isGroupSpace, fromMinutes(text[i:hoursEnd]))
			})
		})
	})
	if withHours || fromMinutes("")(i) {
		return found, true
	}
	return duration{}, false
}

// secondsSpelledAt reports whether seconds spelled out follow byte offset i
// ("30 seconds"). They mark what came before as a duration, and stay as
// written.
func secondsSpelledAt(text string, i int) bool {
	return secondsAt(text, i, secondsWords, false, func(_, _, end int) bool {
		return !wordRuneAt(text, end)
	})
}

// secondsAt tries next on each reading of the seconds of a duration after byte
// offset i: spaces, a number below 60 with an optional fraction, and its unit
// as one of words, or as the letter "s" too when letter is set. next is given
// where the number starts and ends, and where the unit ends.
func secondsAt(text string, i int, words []string, letter bool, next func(from, to, end int) bool) bool {
	return longestRun(text, i, 0, isGroupSpace, func(from int) bool {
		return below60(text, from, func(whole int) bool {
			return fraction(text, whole, func(to int) bool {
				return longestRun(text, to, 0, pytext.IsSpace, func(unit int) bool {
					then := func(end int) bool { return next(from, to, end) }
					if letter {
						return durationUnit(text, unit, "s", nil, words, then)
					}
					return durationUnit(text, unit, "", words, nil, then)
				})
			})
		})
	})
}

// isGroupSpace reports whether r is one of the spaces that group the digits of
// a number.
func isGroupSpace(r rune) bool { return r == ' ' || r == '\u00a0' || r == '\u202f' }

// longestRun tries next after each run of at least least runes that in
// accepts, starting at byte offset i, the longest run first.
func longestRun(text string, i, least int, in func(rune) bool, next func(int) bool) bool {
	ends := []int{i}
	for j := i; j < len(text); {
		r, size := utf8.DecodeRuneInString(text[j:])
		if !in(r) {
			break
		}
		j += size
		ends = append(ends, j)
	}
	for n := len(ends) - 1; n >= least; n-- {
		if next(ends[n]) {
			return true
		}
	}
	return false
}

// hoursNumber tries next after each reading of the number of hours at byte
// offset i: digits, and any groups of digits after a dot or a comma
// ("1,234").
func hoursNumber(text string, i int, next func(int) bool) bool {
	return longestRun(text, i, 1, pytext.IsDecimal, func(end int) bool {
		if end < len(text) && (text[end] == '.' || text[end] == ',') && hoursNumber(text, end+1, next) {
			return true
		}
		return next(end)
	})
}

// fraction tries next after the fraction written at byte offset i, a dot or a
// comma and digits, and then with no fraction.
func fraction(text string, i int, next func(int) bool) bool {
	if i < len(text) && (text[i] == '.' || text[i] == ',') && longestRun(text, i+1, 1, pytext.IsDecimal, next) {
		return true
	}
	return next(i)
}

// below60 tries next after a number below 60 at byte offset i: two digits when
// the first is at most 5, then one digit.
func below60(text string, i int, next func(int) bool) bool {
	size := digitAt(text, i)
	if size == 0 {
		return false
	}
	if text[i] >= '0' && text[i] <= '5' {
		if second := digitAt(text, i+1); second > 0 && next(i+1+second) {
			return true
		}
	}
	return next(i + size)
}

// durationUnit tries next after each way the unit of a part of a duration is
// written at byte offset i: its letter, then a word in any case, then an
// abbreviation in any case but capitals, where it reads as an acronym.
func durationUnit(text string, i int, letter string, words, abbrs []string, next func(int) bool) bool {
	if letter != "" && strings.HasPrefix(text[i:], letter) && next(i+len(letter)) {
		return true
	}
	for _, word := range words {
		if n, ok := pytext.IgnoreCasePrefix(text[i:], word); ok && next(i+n) {
			return true
		}
	}
	if timeUnitCapitalsAt(text, i) {
		return false
	}
	for _, abbr := range abbrs {
		if n, ok := pytext.IgnoreCasePrefix(text[i:], abbr); ok && next(i+n) {
			return true
		}
	}
	return false
}
