package text

import (
	"strings"
	"unicode"
	"unicode/utf8"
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
// or zero when there is none.
func signLen(text string, i int) int {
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
