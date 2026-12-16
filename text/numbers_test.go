package text

import (
	"errors"
	"math"
	"math/big"
	"strings"
	"testing"
)

// The expected spellings are the verified num2words(lang="en") outputs.
func TestCardinal(t *testing.T) {
	cases := map[int64]string{
		0:       "zero",
		1:       "one",
		15:      "fifteen",
		20:      "twenty",
		21:      "twenty-one",
		42:      "forty-two",
		70:      "seventy",
		99:      "ninety-nine",
		100:     "one hundred",
		101:     "one hundred and one",
		123:     "one hundred and twenty-three",
		200:     "two hundred",
		999:     "nine hundred and ninety-nine",
		1000:    "one thousand",
		1005:    "one thousand and five",
		1023:    "one thousand and twenty-three",
		1234:    "one thousand, two hundred and thirty-four",
		2000:    "two thousand",
		2023:    "two thousand and twenty-three",
		2100:    "two thousand, one hundred",
		2123:    "two thousand, one hundred and twenty-three",
		1000000: "one million",
		1000023: "one million and twenty-three",
		1234567: "one million, two hundred and thirty-four thousand, five hundred and sixty-seven",
	}
	for n, want := range cases {
		if got := cardinal(n); got != want {
			t.Errorf("cardinal(%d) = %q, want %q", n, got, want)
		}
	}
	if got := cardinal(-42); got != "minus forty-two" {
		t.Errorf("cardinal(-42) = %q, want %q", got, "minus forty-two")
	}
}

// The whole numbers past int64 and the scale words up to centillion follow
// num2words, and 10^306 is the first magnitude it cannot spell.
func TestSpellIntLarge(t *testing.T) {
	cases := map[string]string{
		"1000000000000000000000": "one sextillion",
		"18446744073709551616": "eighteen quintillion, four hundred and forty-six quadrillion, " +
			"seven hundred and forty-four trillion, seventy-three billion, seven hundred and nine million, " +
			"five hundred and fifty-one thousand, six hundred and sixteen",
		"1" + strings.Repeat("0", 100):         "ten duotrigintillion",
		"1" + strings.Repeat("0", 303):         "one centillion",
		"999" + strings.Repeat("0", 302) + "7": "nine hundred and ninety-nine centillion and seven",
	}
	for in, want := range cases {
		n, _ := new(big.Int).SetString(in, 10)
		if got, err := spellInt(n); err != nil || got != want {
			t.Errorf("spellInt(%s) = %q, %v, want %q", in, got, err, want)
		}
	}
	tooLarge, _ := new(big.Int).SetString("1"+strings.Repeat("0", 306), 10)
	if _, err := spellInt(tooLarge); !errors.Is(err, ErrNumberTooLarge) {
		t.Errorf("spellInt(10^306) error = %v, want ErrNumberTooLarge", err)
	}
}

// A float is spelled the way num2words spells a Python float: a whole one
// split with float arithmetic, any other one read from its shortest decimal
// form, digit by digit after the point.
func TestSpellFloat(t *testing.T) {
	cases := map[float64]string{
		50.0:  "fifty",
		42.5:  "forty-two point five",
		0.25:  "zero point two five",
		3.14:  "three point one four",
		42.05: "forty-two point zero five",
		0.07:  "zero point zero seven",
		2.675: "two point six seven five",
		1e-05: "zero point zero zero zero zero one",
		1e23: "ninety-nine sextillion, nine hundred and ninety-nine quintillion, nine hundred and " +
			"ninety-nine quadrillion, nine hundred and ninety-nine trillion, nine hundred and ninety-nine " +
			"billion, nine hundred and ninety-one million, six hundred and eleven thousand, three hundred " +
			"and ninety-two",
		1.123456789012345678: "one point one two three four five six seven eight nine zero one two " +
			"three four five seven",
	}
	for in, want := range cases {
		if got, err := spellFloat(in); err != nil || got != want {
			t.Errorf("spellFloat(%v) = %q, %v, want %q", in, got, err, want)
		}
	}
	for _, in := range []float64{1e306, math.Inf(1), 1e-320} {
		if _, err := spellFloat(in); !errors.Is(err, ErrNumberTooLarge) {
			t.Errorf("spellFloat(%v) error = %v, want ErrNumberTooLarge", in, err)
		}
	}
}
