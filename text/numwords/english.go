package numwords

import (
	"math/big"
	"strings"
	"sync"
)

// English follows num2words: hyphenated tens ("forty-two"), an "and" before a
// sub-hundred remainder ("one hundred and one", "one thousand and five"), and
// magnitude groups joined by ", " ("one million, two hundred and thirty-four
// thousand, five hundred and sixty-seven"). The scale words run up to
// centillion (10^303), so a number from 10^306 up cannot be spelled.
type english struct{}

//nolint:gochecknoglobals // immutable spelling tables
var (
	englishOnes = []string{
		"zero", "one", "two", "three", "four", "five", "six", "seven", "eight",
		"nine", "ten", "eleven", "twelve", "thirteen", "fourteen", "fifteen",
		"sixteen", "seventeen", "eighteen", "nineteen",
	}
	englishTens = []string{
		"", "", "twenty", "thirty", "forty", "fifty", "sixty", "seventy",
		"eighty", "ninety",
	}
	// englishOrdinals are the ordinals that are not their cardinal with "th".
	englishOrdinals = map[string]string{
		"one": "first", "two": "second", "three": "third", "four": "fourth",
		"five": "fifth", "six": "sixth", "seven": "seventh", "eight": "eighth",
		"nine": "ninth", "ten": "tenth", "eleven": "eleventh", "twelve": "twelfth",
	}
	englishEngine = sync.OnceValue(newEnglishEngine)
)

func newEnglishEngine() *engine {
	var cards []card
	add := func(v *big.Int, word string) { cards = append(cards, card{v, word}) }
	// Each power of a thousand from centillion down to a thousand, then a
	// hundred, the tens from ninety and the numbers from twenty down to zero.
	for k := 100; k >= 1; k-- {
		add(pow10(int64(3*k+3)), illionPrefix(k)+"illion")
	}
	add(big.NewInt(1000), "thousand")
	add(big.NewInt(100), "hundred")
	for t := 9; t >= 2; t-- {
		add(big.NewInt(int64(10*t)), englishTens[t])
	}
	for n := 19; n >= 0; n-- {
		add(big.NewInt(int64(n)), englishOnes[n])
	}
	return &engine{
		cards: cards,
		one:   "one",
		max:   new(big.Int).Mul(big.NewInt(1000), cards[0].value),
		minus: "minus ",
		merge: englishMerge,
	}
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
		return "cent"
	}
}

// englishMerge puts two spelled parts together: a count of one before a small
// number drops out ("one" "five" is "five"), tens and units take a hyphen
// ("forty-two"), a sub-hundred remainder after a hundred or more takes "and"
// ("one hundred and five"), a count before a larger scale multiplies it ("two
// hundred"), and any other remainder follows a comma ("one thousand, two
// hundred").
func englishMerge(l, r term) term {
	hundred := big.NewInt(100)
	switch {
	case isInt(l.num, 1) && r.num.Cmp(hundred) < 0:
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

func (english) cardinal(n *big.Int) (string, error) { return englishEngine().cardinal(n) }

// ordinal turns the last word of the cardinal into its ordinal: "twenty-one"
// is "twenty-first", "forty" is "fortieth".
func (english) ordinal(n *big.Int) (string, error) {
	words, err := englishEngine().cardinal(n)
	if err != nil {
		return "", err
	}
	cut := strings.LastIndexAny(words, " -") + 1
	last := words[cut:]
	if ord, ok := englishOrdinals[last]; ok {
		return words[:cut] + ord, nil
	}
	if strings.HasSuffix(last, "y") {
		last = last[:len(last)-1] + "ie"
	}
	return words[:cut] + last + "th", nil
}

func (e english) year(n *big.Int) (string, error) {
	suffix := ""
	if n.Sign() < 0 {
		n, suffix = new(big.Int).Neg(n), " BC"
	}
	high, low := new(big.Int).QuoRem(n, big.NewInt(100), new(big.Int))
	lowTen := low.Cmp(big.NewInt(10)) < 0
	highRound := new(big.Int).Rem(high, big.NewInt(10)).Sign() == 0
	if high.Sign() == 0 || (highRound && lowTen) || high.Cmp(big.NewInt(100)) >= 0 {
		words, err := e.cardinal(n)
		return words + suffix, err
	}
	highText, _ := e.cardinal(high)
	lowText, _ := e.cardinal(low)
	switch {
	case low.Sign() == 0:
		lowText = "hundred"
	case lowTen:
		lowText = "oh-" + lowText
	}
	return highText + " " + lowText + suffix, nil
}
