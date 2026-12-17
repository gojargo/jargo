// Package pytext follows Python's rules for text where they differ from Go's:
// the string and rounding rules the tone models' inputs were written by, and
// the way Python writes a value out with str(), repr() and json.dumps(), which
// is what a model reads when a prompt quotes one.
package pytext

import (
	"encoding/json"
	"errors"
	"math"
	"math/big"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// The models were trained on text written by Python, and their inputs and
// offsets are worked out by its string rules, which differ from Go's at the
// edges. These follow Python's.

// IsSpace reports whether r is whitespace to Python's str.isspace: Unicode's
// White_Space, and the four separators U+001C to U+001F, which Go leaves out.
func IsSpace(r rune) bool {
	return unicode.IsSpace(r) || (r >= 0x1c && r <= 0x1f)
}

// IsAlnum reports whether r is a letter or a number to Python's str.isalnum.
func IsAlnum(r rune) bool {
	return unicode.IsLetter(r) || unicode.IsNumber(r)
}

// Strip is Python's str.strip with no argument.
func Strip(s string) string {
	return strings.TrimFunc(s, IsSpace)
}

// Fields is Python's str.split with no argument.
func Fields(s string) []string {
	return strings.FieldsFunc(s, IsSpace)
}

// Round is Python's round(x, digits): the decimal nearest x, with a tie, which
// only an exact binary value can be, going to the even digit.
func Round(x float64, digits int) float64 {
	if math.IsNaN(x) || math.IsInf(x, 0) {
		return x
	}
	r, err := strconv.ParseFloat(strconv.FormatFloat(x, 'f', digits, 64), 64)
	if err != nil {
		return x
	}
	return r
}

// SpaceClass is Python's \s in a str pattern, the characters str.isspace
// counts, as a Go regexp character class.
const SpaceClass = `[` + spaceChars + `]`

// NonSpaceClass is Python's \S in a str pattern, as a Go regexp character
// class: any character SpaceClass does not match.
const NonSpaceClass = `[^` + spaceChars + `]`

// spaceChars are the characters of SpaceClass, without the brackets.
const spaceChars = `\t\n\v\f\r\x1c-\x1f \x{85}\x{a0}\x{1680}\x{2000}-\x{200a}\x{2028}\x{2029}\x{202f}\x{205f}\x{3000}`

// DigitClass is Python's \d in a str pattern, a Unicode decimal digit, as a Go
// regexp character class.
const DigitClass = `\p{Nd}`

// IsWord reports whether r is a word character to Python's \w in a str
// pattern: a letter, a number or an underscore.
func IsWord(r rune) bool {
	return r == '_' || unicode.IsLetter(r) || unicode.IsNumber(r)
}

// IsDecimal reports whether r is a decimal digit to Python: \d in a str
// pattern, str.isdecimal, and what int() reads. It is any Unicode decimal
// digit, not only 0 to 9.
func IsDecimal(r rune) bool { return unicode.Is(unicode.Nd, r) }

// DecimalValue is the value of the decimal digit r (IsDecimal), 0 to 9.
// Unicode encodes each script's decimal digits as a contiguous run from 0 to
// 9, so the value is the offset from the run's zero.
func DecimalValue(r rune) int {
	start := r
	for start > 0 && IsDecimal(start-1) {
		start--
	}
	return int(r-start) % 10
}

// ParseInt is Python's int(s) for a string: decimal digits in any script,
// with an optional sign, white space around them, and single underscores
// between digits, whatever its size. It reports false where int() raises
// ValueError. The white space is C's among ASCII characters, so the
// separators U+001C to U+001F are not, and str.isspace's beyond them.
func ParseInt(s string) (*big.Int, bool) {
	s = strings.TrimFunc(s, func(r rune) bool {
		if r < utf8.RuneSelf {
			return strings.ContainsRune(" \t\n\v\f\r", r)
		}
		return IsSpace(r)
	})
	negative := false
	if s != "" && (s[0] == '+' || s[0] == '-') {
		negative = s[0] == '-'
		s = s[1:]
	}
	if s == "" || strings.HasPrefix(s, "_") || strings.HasSuffix(s, "_") || strings.Contains(s, "__") {
		return nil, false
	}
	n, ok := Int(strings.ReplaceAll(s, "_", ""))
	if !ok {
		return nil, false
	}
	if negative {
		n.Neg(n)
	}
	return n, true
}

// Int reads s, a run of decimal digits in any script, as Python's int() does,
// whatever its size. It reports false if s is empty or holds anything else.
func Int(s string) (*big.Int, bool) {
	if s == "" {
		return nil, false
	}
	var ascii strings.Builder
	for _, r := range s {
		if !IsDecimal(r) {
			return nil, false
		}
		ascii.WriteByte(byte('0' + DecimalValue(r)))
	}
	n, ok := new(big.Int).SetString(ascii.String(), 10)
	return n, ok
}

// ParseFloat is Python's float(s) for a string: a decimal number in any
// script's digits, with an optional sign, white space around it and single
// underscores between digits, or inf, infinity or nan in any case with an
// optional sign. A number too large reads as an infinity, as float() reads
// it. It reports false where float() raises ValueError, a hexadecimal number
// included.
func ParseFloat(s string) (float64, bool) {
	s = strings.TrimFunc(ASCIIDigits(s), func(r rune) bool {
		if r < utf8.RuneSelf {
			return strings.ContainsRune(" \t\n\v\f\r", r)
		}
		return IsSpace(r)
	})
	body := strings.TrimLeft(s, "+-")
	if len(s)-len(body) > 1 {
		return 0, false
	}
	switch strings.ToLower(body) {
	case "nan":
		return math.NaN(), true
	case "inf", "infinity":
		if strings.HasPrefix(s, "-") {
			return math.Inf(-1), true
		}
		return math.Inf(1), true
	}
	if strings.ContainsAny(body, "xXpP") || strings.Contains(body, "_") && !underscoresBetweenDigits(body) {
		return 0, false
	}
	f, err := strconv.ParseFloat(strings.ReplaceAll(s, "_", ""), 64)
	if err != nil && !errors.Is(err, strconv.ErrRange) {
		return 0, false
	}
	return f, true
}

// FloatOf is Python's float(v) for a value decoded from JSON: a number as it
// is (NaN and the infinities included), a string as ParseFloat reads it, and
// True and False as 1 and 0. It reports false where float() raises, for None,
// a list or a dict.
func FloatOf(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case json.Number:
		return ParseFloat(x.String())
	case string:
		return ParseFloat(x)
	case bool:
		if x {
			return 1, true
		}
		return 0, true
	default:
		return 0, false
	}
}

// underscoresBetweenDigits reports whether every underscore of s sits between
// two digits, the only place float() takes one.
func underscoresBetweenDigits(s string) bool {
	for i := range len(s) {
		if s[i] != '_' {
			continue
		}
		if i == 0 || i == len(s)-1 || !isASCIIDigit(s[i-1]) || !isASCIIDigit(s[i+1]) {
			return false
		}
	}
	return true
}

func isASCIIDigit(c byte) bool { return c >= '0' && c <= '9' }

// ASCIIDigits writes the decimal digits of s, in any script, as 0 to 9 and
// leaves every other character as it is, so strconv reads what int() and
// float() would.
func ASCIIDigits(s string) string {
	return strings.Map(func(r rune) rune {
		if r > unicode.MaxASCII && IsDecimal(r) {
			return rune('0' + DecimalValue(r))
		}
		return r
	}, s)
}

// Lower is Python's str.lower, but for the final-sigma rule: "İ" lowercases to
// "i" and a combining dot above ("i̇"), where Go writes a plain "i". Python
// writes a capital sigma ending a word as "ς" and Lower writes "σ"; the two
// are the same letter when compared ignoring case.
func Lower(s string) string {
	return strings.ToLower(strings.ReplaceAll(s, "İ", "i\u0307"))
}
