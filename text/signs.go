package text

import (
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/gojargo/jargo/internal/pytext"
)

// sayMinus replaces each minus sign (a hyphen or U+2212) that touches an
// amount with the word "minus ". amountStart reports whether an amount starts
// with r.
//
// The sign must not follow a word character, "." or ",", so a hyphen inside
// "5-10", "555-1234" or "COVID-19" is not a minus. A spaced dash such as
// "10 - 5" does not touch the amount, so it is not a minus either.
func sayMinus(text string, amountStart func(r rune) bool) string {
	return replaceSigns(text, func(text string, i int) bool {
		if r, _ := utf8.DecodeLastRuneInString(text[:i]); i > 0 && (isWordRune(r) || r == '.' || r == ',') {
			return false
		}
		r, _ := utf8.DecodeRuneInString(text[i+signLen(text, i):])
		return amountStart(r)
	})
}

// insertMissingZeros writes the missing leading zero of each decimal such as
// ".5", so a transform reads it like any other ("0.5"). amountEnd reports
// whether what follows the decimal's digits, ending at byte offset i, is what
// the transform reads. The dot must not follow a word character or another
// dot, so the end of a dotted sequence ("1.2.3", "v1.5") or an ellipsis
// ("...5") is not a decimal.
func insertMissingZeros(text string, amountEnd func(text string, i int) bool) string {
	var b strings.Builder
	last, inserted := 0, false
	for i := 0; i+1 < len(text); i++ {
		if text[i] != '.' || !isDigit(text[i+1]) {
			continue
		}
		if r, _ := utf8.DecodeLastRuneInString(text[:i]); i > 0 && (isWordRune(r) || r == '.') {
			continue
		}
		if !amountEnd(text, digitRunEnd(text, i+1)) {
			continue
		}
		b.WriteString(text[last:i])
		b.WriteByte('0')
		last, inserted = i, true
	}
	if !inserted {
		return text
	}
	b.WriteString(text[last:])
	return b.String()
}

// replaceSigns replaces with "minus " each minus sign in text that isMinus
// accepts, given the text and the sign's byte offset. Every check reads the
// text as it was given.
func replaceSigns(text string, isMinus func(text string, i int) bool) string {
	var b strings.Builder
	last := 0
	for i := 0; i < len(text); {
		n := signLen(text, i)
		if n == 0 || !isMinus(text, i) {
			_, size := utf8.DecodeRuneInString(text[i:])
			i += size
			continue
		}
		b.WriteString(text[last:i])
		b.WriteString("minus ")
		i += n
		last = i
	}
	if last == 0 {
		return text
	}
	b.WriteString(text[last:])
	return b.String()
}

// signLen is the byte length of the minus sign (a hyphen or U+2212) at text[i],
// or zero when there is none or i is past the end.
func signLen(text string, i int) int {
	if i >= len(text) {
		return 0
	}
	if text[i] == '-' {
		return 1
	}
	if strings.HasPrefix(text[i:], "−") {
		return len("−")
	}
	return 0
}

// isCurrencySymbol reports whether r starts a currency amount.
func isCurrencySymbol(r rune) bool {
	switch r {
	case '€', '£', '¥', '₹', '$':
		return true
	}
	return false
}

// startsNumber reports whether r starts a number.
func startsNumber(r rune) bool {
	return unicode.IsDigit(r)
}

// sayPercentRanges reads the dash of a percentage range as "to": "5-10%" and
// "5 – 10%" become "5 to 10%". The first number must not be glued to a word or
// another dash ("Q3-5%", "1-2-3%"), and the dash is spaced on both sides or
// neither, so "5% -2%" keeps its minus sign.
func sayPercentRanges(text string) string {
	var b strings.Builder
	last := 0
	for i := 0; i < len(text); {
		first, end, ok := matchPercentRange(text, i)
		if !ok {
			_, size := utf8.DecodeRuneInString(text[i:])
			i += size
			continue
		}
		b.WriteString(text[last:i])
		b.WriteString(strings.TrimRightFunc(first, pytext.IsSpace) + " to ")
		i, last = end, end
	}
	if last == 0 {
		return text
	}
	b.WriteString(text[last:])
	return b.String()
}

// matchPercentRange matches the start of a percentage range at text[i]: the
// first number (with any spaces and percent sign after it) and the dash, with
// a percentage following. It returns the first number as written and where
// the dash ends. Of the ways to split the spaces around the dash, the one that
// gives the first number the most is taken.
func matchPercentRange(text string, i int) (first string, end int, ok bool) {
	if r, _ := utf8.DecodeLastRuneInString(text[:i]); i > 0 &&
		(isWordRune(r) || strings.ContainsRune(".,-–", r)) {
		return "", 0, false
	}
	numEnd := scanNumber(text, i)
	if numEnd < 0 {
		return "", 0, false
	}
	ends := []int{numEnd}
	for j := numEnd; j < len(text); {
		r, n := utf8.DecodeRuneInString(text[j:])
		if !pytext.IsSpace(r) {
			break
		}
		j += n
		ends = append(ends, j)
	}
	for _, e := range slices.Backward(ends) {
		candidates := []int{e}
		if e < len(text) && text[e] == '%' {
			candidates = []int{e + 1, e}
		}
		for _, g := range candidates {
			// A dash right after the first number.
			if n := dashLen(text, g); n > 0 && percentAhead(text, g+n) {
				return text[i:g], g + n, true
			}
			// A dash with a space on each side.
			if after, ok := spacedDash(text, g); ok && percentAhead(text, after) {
				return text[i:g], after, true
			}
		}
	}
	return "", 0, false
}

// spacedDash reports whether text[i:] starts with a space, a dash and a space,
// and where they end.
func spacedDash(text string, i int) (int, bool) {
	r, n := utf8.DecodeRuneInString(text[i:])
	if i >= len(text) || !pytext.IsSpace(r) {
		return 0, false
	}
	i += n
	d := dashLen(text, i)
	if d == 0 {
		return 0, false
	}
	i += d
	r, n = utf8.DecodeRuneInString(text[i:])
	if i >= len(text) || !pytext.IsSpace(r) {
		return 0, false
	}
	return i + n, true
}

// dashLen is the byte length of the hyphen or en dash at text[i], or zero when
// there is none.
func dashLen(text string, i int) int {
	if i >= len(text) {
		return 0
	}
	if text[i] == '-' {
		return 1
	}
	if strings.HasPrefix(text[i:], "–") {
		return len("–")
	}
	return 0
}

// percentAhead reports whether a percentage starts at text[i]: a number, any
// spaces, and a percent sign.
func percentAhead(text string, i int) bool {
	j := scanNumber(text, i)
	if j < 0 {
		return false
	}
	for j < len(text) {
		r, n := utf8.DecodeRuneInString(text[j:])
		if !pytext.IsSpace(r) {
			break
		}
		j += n
	}
	return j < len(text) && text[j] == '%'
}

// scanNumber returns where the number starting at text[i] ends: a digit, more
// digits and commas, and an optional decimal part. It returns -1 when no digit
// starts there.
func scanNumber(text string, i int) int {
	if i >= len(text) {
		return -1
	}
	r, n := utf8.DecodeRuneInString(text[i:])
	if !unicode.IsDigit(r) {
		return -1
	}
	j := i + n
	for j < len(text) {
		r, n := utf8.DecodeRuneInString(text[j:])
		if !unicode.IsDigit(r) && r != ',' {
			break
		}
		j += n
	}
	if j < len(text) && text[j] == '.' {
		k := j + 1
		for k < len(text) {
			r, n := utf8.DecodeRuneInString(text[k:])
			if !unicode.IsDigit(r) {
				break
			}
			k += n
		}
		if k > j+1 {
			j = k
		}
	}
	return j
}
