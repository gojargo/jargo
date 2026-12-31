package pytext

import (
	"slices"
	"unicode"
	"unicode/utf8"
)

// extraCases lists, for a lowercase letter, the other lowercase letters Python's
// re module treats as the same letter when ignoring case (i and dotless ı, s and
// long ſ, Greek letters and their symbol forms), beyond equal lowercase forms.
//
//nolint:gochecknoglobals // immutable table
var extraCases = map[rune][]rune{
	0x0069: {0x0131},
	0x0073: {0x017f},
	0x00b5: {0x03bc},
	0x0131: {0x0069},
	0x017f: {0x0073},
	0x0345: {0x03b9, 0x1fbe},
	0x0390: {0x1fd3},
	0x03b0: {0x1fe3},
	0x03b2: {0x03d0},
	0x03b5: {0x03f5},
	0x03b8: {0x03d1},
	0x03b9: {0x0345, 0x1fbe},
	0x03ba: {0x03f0},
	0x03bc: {0x00b5},
	0x03c0: {0x03d6},
	0x03c1: {0x03f1},
	0x03c2: {0x03c3},
	0x03c3: {0x03c2},
	0x03c6: {0x03d5},
	0x03d0: {0x03b2},
	0x03d1: {0x03b8},
	0x03d5: {0x03c6},
	0x03d6: {0x03c0},
	0x03f0: {0x03ba},
	0x03f1: {0x03c1},
	0x03f5: {0x03b5},
	0x0432: {0x1c80},
	0x0434: {0x1c81},
	0x043e: {0x1c82},
	0x0441: {0x1c83},
	0x0442: {0x1c84, 0x1c85},
	0x044a: {0x1c86},
	0x0463: {0x1c87},
	0x1c80: {0x0432},
	0x1c81: {0x0434},
	0x1c82: {0x043e},
	0x1c83: {0x0441},
	0x1c84: {0x0442, 0x1c85},
	0x1c85: {0x0442, 0x1c84},
	0x1c86: {0x044a},
	0x1c87: {0x0463},
	0x1c88: {0xa64b},
	0x1e61: {0x1e9b},
	0x1e9b: {0x1e61},
	0x1fbe: {0x0345, 0x03b9},
	0x1fd3: {0x0390},
	0x1fe3: {0x03b0},
	0xa64b: {0x1c88},
	0xfb05: {0xfb06},
	0xfb06: {0xfb05},
}

// IgnoreCaseLetters returns r in lowercase, followed by the other lowercase
// letters Python's re module treats as the same letter when ignoring case: "s"
// gives "s" and the long "ſ". An expression built from a literal can then match
// what Python matches with it.
func IgnoreCaseLetters(r rune) []rune {
	lower := unicode.ToLower(r)
	return append([]rune{lower}, extraCases[lower]...)
}

// IgnoreCaseEqual reports whether a and b match each other the way Python's re
// module matches a literal when ignoring case: rune by rune, two runes match
// when their lowercase forms are equal or Python counts them as the same
// letter. Go's strings.EqualFold folds differently: it does not match "İ" or
// "ı" with "i".
func IgnoreCaseEqual(a, b string) bool {
	for a != "" && b != "" {
		ra, na := utf8.DecodeRuneInString(a)
		rb, nb := utf8.DecodeRuneInString(b)
		if !runeIgnoreCaseEqual(ra, rb) {
			return false
		}
		a, b = a[na:], b[nb:]
	}
	return a == "" && b == ""
}

func runeIgnoreCaseEqual(a, b rune) bool {
	la, lb := unicode.ToLower(a), unicode.ToLower(b)
	return la == lb || slices.Contains(extraCases[lb], la)
}

// IgnoreCasePrefix reports whether s starts with prefix, compared rune by rune
// as IgnoreCaseEqual does, and the byte length of the part of s that matched.
func IgnoreCasePrefix(s, prefix string) (int, bool) {
	n := 0
	for _, p := range prefix {
		if n >= len(s) {
			return 0, false
		}
		r, size := utf8.DecodeRuneInString(s[n:])
		if !runeIgnoreCaseEqual(r, p) {
			return 0, false
		}
		n += size
	}
	return n, true
}
