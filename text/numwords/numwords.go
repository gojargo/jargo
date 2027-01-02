// Package numwords spells whole numbers in words: "forty-two", "cuarenta y
// dos", "kırk iki".
//
// English, Spanish and French are spelled the way the num2words library
// spells them, so text written by a program that used it reads the same.
// Turkish number words are written apart ("yirmi bir"), the way the language
// is spoken aloud.
package numwords

import (
	"errors"
	"math/big"

	"github.com/gojargo/jargo/language"
)

var (
	// ErrUnsupportedLanguage reports a language the package has no number
	// words for.
	ErrUnsupportedLanguage = errors.New("numwords: language not supported")
	// ErrTooLarge reports a number past the largest scale word of the
	// language: 10^306 in English, 10^27 in Spanish.
	ErrTooLarge = errors.New("numwords: number too large to spell")
	// ErrNegative reports a negative number where the language, or the form
	// asked for, has no way to say one.
	ErrNegative = errors.New("numwords: negative number")
)

// speller spells the numbers of one language.
type speller interface {
	cardinal(n *big.Int) (string, error)
	ordinal(n *big.Int) (string, error)
	year(n *big.Int) (string, error)
}

// spellers maps a language's base code to its speller.
//
//nolint:gochecknoglobals // immutable table of the languages spelled
var spellers = map[string]speller{
	"en": english{},
	"es": spanish{},
	"fr": french{},
	"tr": turkish{},
}

// Supports reports whether numbers can be spelled in lang. A regional variant
// is spelled as its language is: language.SpanishMX as Spanish.
func Supports(lang language.Language) bool {
	_, ok := spellers[lang.BaseCode()]
	return ok
}

func spellerFor(lang language.Language) (speller, error) {
	s, ok := spellers[lang.BaseCode()]
	if !ok {
		return nil, ErrUnsupportedLanguage
	}
	return s, nil
}

// Cardinal spells n as a quantity: 42 is "forty-two" in English, "cuarenta y
// dos" in Spanish and "kırk iki" in Turkish. A negative number is read with
// the language's word for minus in English and Spanish, and is ErrNegative in
// Turkish.
func Cardinal(lang language.Language, n *big.Int) (string, error) {
	s, err := spellerFor(lang)
	if err != nil {
		return "", err
	}
	return s.cardinal(n)
}

// Ordinal spells n as a position: 3 is "third" in English, "tercero" in
// Spanish and "üçüncü" in Turkish. Spanish gives the masculine form, and
// nothing for zero. A negative number is ErrNegative.
func Ordinal(lang language.Language, n *big.Int) (string, error) {
	s, err := spellerFor(lang)
	if err != nil {
		return "", err
	}
	if n.Sign() < 0 {
		return "", ErrNegative
	}
	return s.ordinal(n)
}

// Year spells n the way a year is said. English reads it in two halves
// ("nineteen ninety-nine", "twenty twenty-three"), with "oh" before a single
// digit ("nineteen oh-five") and "hundred" for a round century; a year below
// 100, one beyond 9999, and one such as 2005 are read as a quantity, and a
// negative one ends with "BC". The other languages read a year as a quantity.
func Year(lang language.Language, n *big.Int) (string, error) {
	s, err := spellerFor(lang)
	if err != nil {
		return "", err
	}
	return s.year(n)
}

// term is spelled text and the whole number it stands for.
type term struct {
	text string
	num  *big.Int
}

// card is a value a number is split by, and its word.
type card struct {
	value *big.Int
	word  string
}

// engine spells the numbers of a language that names them by scale: a number
// is split by the largest card it reaches into a count of that card and a
// remainder, each spelled in turn, and the language's merge joins the parts.
type engine struct {
	// cards are the values a number is split by, largest first, down to zero.
	cards []card
	// one is the word for 1, the count of a card that goes once.
	one string
	// max is the first number that cannot be spelled.
	max *big.Int
	// minus is the word before a negative number, with its space.
	minus string
	// merge joins two spelled parts.
	merge func(l, r term) term
}

func (e *engine) cardinal(n *big.Int) (string, error) {
	prefix := ""
	if n.Sign() < 0 {
		n, prefix = new(big.Int).Neg(n), e.minus
	}
	if n.Cmp(e.max) >= 0 {
		return "", ErrTooLarge
	}
	return prefix + e.spell(n).text, nil
}

func (e *engine) spell(v *big.Int) term {
	var c card
	for _, c = range e.cards {
		if v.Cmp(c.value) >= 0 {
			break
		}
	}
	count, rest := big.NewInt(1), new(big.Int)
	if v.Sign() != 0 {
		count, rest = new(big.Int).QuoRem(v, c.value, new(big.Int))
	}
	head := term{e.one, big.NewInt(1)}
	if !isInt(count, 1) {
		head = e.spell(count)
	}
	t := e.merge(head, term{c.word, c.value})
	if rest.Sign() != 0 {
		t = e.merge(t, e.spell(rest))
	}
	return t
}

// isInt reports whether n equals v.
func isInt(n *big.Int, v int64) bool { return n.IsInt64() && n.Int64() == v }

// pow10 is 10 to the power e.
func pow10(e int64) *big.Int { return new(big.Int).Exp(big.NewInt(10), big.NewInt(e), nil) }
