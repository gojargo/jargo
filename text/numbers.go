package text

import (
	"errors"
	"math"
	"math/big"
	"strconv"
	"strings"
)

// English cardinal-number spelling, matching the num2words "en" output:
// hyphenated tens ("forty-two"), an "and" before a sub-hundred remainder ("one
// hundred and one", "one thousand and five"), and magnitude groups joined by
// ", " ("one million, two hundred and thirty-four thousand, five hundred and
// sixty-seven"). The scale words run up to centillion (10^303), so a number
// from 10^306 up cannot be spelled.
//
// A float is spelled the way num2words spells a Python float. A whole one is
// split with float arithmetic, so a value past 2^53 reads its rounding ("1e23"
// is not "one hundred sextillion"). Any other one reads its whole part, then
// "point" and the digits of its shortest decimal form one at a time.

// ErrNumberTooLarge reports a number a transform cannot spell: its magnitude
// is 10^306 or more, or it is infinite.
var ErrNumberTooLarge = errors.New("text: number too large to spell")

//nolint:gochecknoglobals // immutable spelling tables
var (
	onesWords = []string{
		"zero", "one", "two", "three", "four", "five", "six", "seven", "eight",
		"nine", "ten", "eleven", "twelve", "thirteen", "fourteen", "fifteen",
		"sixteen", "seventeen", "eighteen", "nineteen",
	}
	tensWords = []string{
		"", "", "twenty", "thirty", "forty", "fifty", "sixty", "seventy",
		"eighty", "ninety",
	}

	// scales are the values a number is split by, largest first, with their
	// words: each power of a thousand from centillion down to a thousand, then
	// a hundred, the tens from ninety and the numbers from twenty down to zero.
	scales = buildScales()

	// maxSpelled is the first magnitude that cannot be spelled, a thousand
	// times the largest scale.
	maxSpelled = new(big.Int).Mul(big.NewInt(1000), scales[0].value)
)

// scale is a value a number is split by and its word.
type scale struct {
	value *big.Int
	// float is value rounded to a float64, as Python converts an int.
	float float64
	word  string
}

func buildScales() []scale {
	var out []scale
	add := func(v *big.Int, word string) {
		f, _ := strconv.ParseFloat(v.String(), 64)
		out = append(out, scale{v, f, word})
	}
	for k := 100; k >= 1; k-- {
		add(new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(3*k+3)), nil), illionPrefix(k)+"illion")
	}
	add(big.NewInt(1000), "thousand")
	add(big.NewInt(100), "hundred")
	for t := 9; t >= 3; t-- {
		add(big.NewInt(int64(10*t)), tensWords[t])
	}
	add(big.NewInt(20), "twenty")
	for n := 19; n >= 0; n-- {
		add(big.NewInt(int64(n)), onesWords[n])
	}
	return out
}

// illionPrefix is the Latin prefix of the k-th "-illion", 10^(3k+3) on the
// short scale: "m" for million, "b" for billion, up to "cent" for
// centillion.
func illionPrefix(k int) string {
	small := []string{"", "m", "b", "tr", "quadr", "quint", "sext", "sept", "oct", "non"}
	units := []string{"", "un", "duo", "tre", "quattuor", "quin", "sex", "sept", "octo", "novem"}
	tens := []string{
		"", "dec", "vigint", "trigint", "quadragint", "quinquagint", "sexagint", "septuagint", "octogint",
		"nonagint",
	}
	switch {
	case k < len(small):
		return small[k]
	case k < 10*len(tens):
		return units[k%10] + tens[k/10]
	default:
		return "cent" //nolint:goconst // a word of the table, not a repeated literal
	}
}

// spellInt spells n, at any size below 10^306, and returns ErrNumberTooLarge
// beyond.
func spellInt(n *big.Int) (string, error) {
	prefix := ""
	if n.Sign() < 0 {
		n, prefix = new(big.Int).Neg(n), "minus "
	}
	if n.Cmp(maxSpelled) >= 0 {
		return "", ErrNumberTooLarge
	}
	return prefix + spellValue(value{i: n}).text, nil
}

// cardinal spells n, which is always small enough to spell.
func cardinal(n int64) string {
	s, _ := spellInt(big.NewInt(n))
	return s
}

// spellFloat spells f as num2words spells a Python float. A magnitude of
// 10^306 or more and an infinity return ErrNumberTooLarge, and so does a value
// so small that the power of ten its digits are read with overflows a float.
func spellFloat(f float64) (string, error) {
	if math.IsInf(f, 0) || math.IsNaN(f) {
		return "", ErrNumberTooLarge
	}
	if f == math.Trunc(f) {
		prefix := ""
		if f < 0 {
			f, prefix = -f, "minus "
		}
		if floatCmpInt(f, maxSpelled) >= 0 {
			return "", ErrNumberTooLarge
		}
		return prefix + spellValue(value{f: f, isFloat: true}).text, nil
	}
	whole := math.Trunc(f)
	precision := fractionDigits(f)
	if precision > 308 {
		// 10^precision does not fit in a float.
		return "", ErrNumberTooLarge
	}
	power, _ := strconv.ParseFloat("1e"+strconv.Itoa(precision), 64)
	post := math.Abs(f-whole) * power
	if rounded := math.RoundToEven(post); math.Abs(rounded-post) < 0.01 {
		post = rounded
	} else {
		post = math.Floor(post)
	}
	postInt, _ := new(big.Float).SetFloat64(post).Int(nil)
	digits := postInt.String()
	if len(digits) < precision {
		digits = strings.Repeat("0", precision-len(digits)) + digits
	}
	wholeInt, _ := new(big.Float).SetFloat64(whole).Int(nil)
	wholeWords, err := spellInt(wholeInt)
	if err != nil {
		return "", err
	}
	words := []string{wholeWords, "point"}
	for i := range precision {
		words = append(words, onesWords[digits[i]-'0'])
	}
	return strings.Join(words, " "), nil
}

// fractionDigits is how many digits the shortest decimal form of f, which is
// not whole, has after the decimal point: the place of its last digit.
func fractionDigits(f float64) int {
	s := strconv.FormatFloat(f, 'e', -1, 64)
	mantissa, exp, _ := strings.Cut(s, "e")
	e, _ := strconv.Atoi(exp)
	digits := len(strings.TrimPrefix(strings.Replace(mantissa, ".", "", 1), "-"))
	return digits - 1 - e
}

// value is a non-negative whole number being spelled: an int, exact at any
// size, or a float, split with float arithmetic.
type value struct {
	i       *big.Int
	f       float64
	isFloat bool
}

// atLeast reports whether v >= s, compared exactly.
func (v value) atLeast(s scale) bool {
	if v.isFloat {
		return floatCmpInt(v.f, s.value) >= 0
	}
	return v.i.Cmp(s.value) >= 0
}

func (v value) isZero() bool {
	if v.isFloat {
		return v.f == 0
	}
	return v.i.Sign() == 0
}

func (v value) isOne() bool {
	if v.isFloat {
		return v.f == 1
	}
	return v.i.IsInt64() && v.i.Int64() == 1
}

// divmod divides v by s, as Python's divmod does for an int or a float.
func (v value) divmod(s scale) (value, value) {
	if v.isFloat {
		q, r := floatDivmod(v.f, s.float)
		return value{f: q, isFloat: true}, value{f: r, isFloat: true}
	}
	q, r := new(big.Int).QuoRem(v.i, s.value, new(big.Int))
	return value{i: q}, value{i: r}
}

// floatDivmod is Python's divmod for two floats: the floored quotient, nudged
// up when the division rounded it more than half below, and the remainder.
func floatDivmod(vx, wx float64) (float64, float64) {
	mod := math.Mod(vx, wx)
	div := (vx - mod) / wx
	if mod != 0 {
		if (wx < 0) != (mod < 0) {
			mod += wx
			div--
		}
	} else {
		mod = math.Copysign(0, wx)
	}
	if div == 0 {
		return math.Copysign(0, vx/wx), mod
	}
	floor := math.Floor(div)
	if div-floor > 0.5 {
		floor++
	}
	return floor, mod
}

// floatCmpInt compares the finite float f with n exactly.
func floatCmpInt(f float64, n *big.Int) int {
	return new(big.Float).SetFloat64(f).Cmp(new(big.Float).SetInt(n))
}

// term is spelled text and the whole number it stands for.
type term struct {
	text string
	num  *big.Int
}

// spellValue spells v: it is split by the largest scale it reaches into a
// count of that scale and a remainder, each spelled in turn, and the parts
// are joined.
func spellValue(v value) term {
	var s scale
	for _, s = range scales {
		if v.atLeast(s) {
			break
		}
	}
	count, rest := value{i: big.NewInt(1)}, value{i: new(big.Int)}
	if !v.isZero() {
		count, rest = v.divmod(s)
	}
	head := term{"one", big.NewInt(1)}
	if !count.isOne() {
		head = spellValue(count)
	}
	t := join(head, term{s.word, s.value})
	if !rest.isZero() {
		t = join(t, spellValue(rest))
	}
	return t
}

// join puts two spelled parts together: a count of one before a small number
// drops out ("one" "five" is "five"), tens and units take a hyphen
// ("forty-two"), a sub-hundred remainder after a hundred or more takes "and"
// ("one hundred and five"), a count before a larger scale multiplies it ("two
// hundred"), and any other remainder follows a comma ("one thousand, two
// hundred").
func join(l, r term) term {
	hundred := big.NewInt(100)
	switch {
	case l.num.IsInt64() && l.num.Int64() == 1 && r.num.Cmp(hundred) < 0:
		return r
	case l.num.Cmp(hundred) < 0 && l.num.Cmp(r.num) > 0:
		return term{l.text + "-" + r.text, new(big.Int).Add(l.num, r.num)}
	case l.num.Cmp(hundred) >= 0 && r.num.Cmp(hundred) < 0:
		return term{l.text + " and " + r.text, new(big.Int).Add(l.num, r.num)}
	case r.num.Cmp(l.num) > 0:
		return term{l.text + " " + r.text, new(big.Int).Mul(l.num, r.num)}
	default:
		return term{l.text + ", " + r.text, new(big.Int).Add(l.num, r.num)}
	}
}

// decimalDigits spaces out the characters of a digit string ("2026" → "2 0 2
// 6") so a synthesizer reads them one by one.
func decimalDigits(s string) string {
	return strings.Join(strings.Split(s, ""), " ")
}
