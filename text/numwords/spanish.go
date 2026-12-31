package numwords

import (
	"math/big"
	"strings"
	"sync"
)

// Spanish follows num2words: the long scale ("mil millones", "un billón" for
// 10^12), "y" between tens and units from thirty ("treinta y uno"), and the
// full forms "uno" and "veintiuno", which a caller shortens before a noun.
// The scale words run up to cuatrillón (10^24), so a number from 10^27 up
// cannot be spelled.
type spanish struct{}

//nolint:gochecknoglobals // immutable spelling tables
var (
	spanishLow = []string{
		"cero", "uno", "dos", "tres", "cuatro", "cinco", "seis", "siete", "ocho", "nueve", "diez",
		"once", "doce", "trece", "catorce", "quince", "dieciséis", "diecisiete", "dieciocho",
		"diecinueve", "veinte", "veintiuno", "veintidós", "veintitrés", "veinticuatro",
		"veinticinco", "veintiséis", "veintisiete", "veintiocho", "veintinueve",
	}
	spanishTens = []string{
		"", "", "", "treinta", "cuarenta", "cincuenta", "sesenta", "setenta", "ochenta", "noventa",
	}
	// spanishOrdinals are the ordinal stems, which take the gender's vowel.
	spanishOrdinals = map[int64]string{
		1: "primer", 2: "segund", 3: "tercer", 4: "cuart", 5: "quint", 6: "sext", 7: "séptim",
		8: "octav", 9: "noven", 10: "décim", 20: "vigésim", 30: "trigésim", 40: "quadragésim",
		50: "quincuagésim", 60: "sexagésim", 70: "septuagésim", 80: "octogésim", 90: "nonagésim",
		100: "centésim", 200: "ducentésim", 300: "tricentésim", 400: "cuadrigentésim",
		500: "quingentésim", 600: "sexcentésim", 700: "septigentésim", 800: "octigentésim",
		900: "noningentésim",
	}
	// spanishScaleOrdinals are the ordinal stems of the powers of a thousand,
	// by the power.
	spanishScaleOrdinals = []string{"", "milésim", "millonésim", "billonésim", "trillonésim", "cuadrillonésim"}
	spanishEngine        = sync.OnceValue(newSpanishEngine)
)

func newSpanishEngine() *engine {
	var cards []card
	add := func(v *big.Int, word string) { cards = append(cards, card{v, word}) }
	add(pow10(24), "cuatrillón")
	add(pow10(18), "trillón")
	add(pow10(12), "billón")
	add(pow10(6), "millón")
	add(big.NewInt(1000), "mil")
	add(big.NewInt(100), "cien")
	for t := 9; t >= 3; t-- {
		add(big.NewInt(int64(10*t)), spanishTens[t])
	}
	for n := 29; n >= 0; n-- {
		add(big.NewInt(int64(n)), spanishLow[n])
	}
	return &engine{
		cards: cards,
		one:   "uno",
		max:   new(big.Int).Mul(big.NewInt(1000), cards[0].value),
		minus: "menos ",
		merge: spanishMerge,
	}
}

// spanishMerge puts two spelled parts together: a count of one drops out
// before anything below a million ("mil", not "uno mil") and is "un" before a
// larger scale; "cien" is "ciento" before a remainder; tens and units take
// "y"; a count before a million makes it plural ("dos millones"); and a count
// of hundreds joins its word ("doscientos", "quinientos").
func spanishMerge(l, r term) term {
	million := big.NewInt(1_000_000)
	thousand := big.NewInt(1000)
	hundred := big.NewInt(100)
	ltext, rtext := l.text, r.text
	switch {
	case isInt(l.num, 1):
		if r.num.Cmp(million) < 0 {
			return r
		}
		ltext = "un"
	case isInt(l.num, 100) && new(big.Int).Rem(r.num, thousand).Sign() != 0:
		ltext += "to"
	}
	if r.num.Cmp(l.num) < 0 {
		sum := new(big.Int).Add(l.num, r.num)
		if l.num.Cmp(hundred) < 0 {
			return term{ltext + " y " + rtext, sum}
		}
		return term{ltext + " " + rtext, sum}
	}
	if new(big.Int).Rem(r.num, million).Sign() == 0 && l.num.Cmp(big.NewInt(1)) > 0 {
		rs := []rune(rtext)
		rtext = string(rs[:len(rs)-3]) + "lones"
	}
	if isInt(r.num, 100) {
		switch {
		case isInt(l.num, 5):
			ltext, rtext = "quinien", ""
		case isInt(l.num, 7):
			ltext = "sete"
		case isInt(l.num, 9):
			ltext = "nove"
		}
		rtext += "tos"
	} else {
		rtext = " " + rtext
	}
	return term{ltext + rtext, new(big.Int).Mul(l.num, r.num)}
}

func (spanish) cardinal(n *big.Int) (string, error) { return spanishEngine().cardinal(n) }

func (s spanish) year(n *big.Int) (string, error) { return s.cardinal(n) }

// ordinal gives the masculine ordinal, built from the stems of its hundreds,
// tens and units ("centésimo vigésimo tercero"); from 10^18 up it is the
// cardinal.
func (s spanish) ordinal(n *big.Int) (string, error) {
	if n.Cmp(pow10(18)) >= 0 {
		return s.cardinal(n)
	}
	return strings.TrimSpace(spanishOrdinal(n.Int64())), nil
}

func spanishOrdinal(n int64) string {
	const stem = "o"
	switch {
	case n == 0:
		return ""
	case n <= 10:
		return spanishOrdinals[n] + stem
	case n <= 12:
		return spanishOrdinals[10] + stem + spanishOrdinal(n-10)
	case n <= 100:
		tens := n / 10 * 10
		return spanishOrdinals[tens] + stem + " " + spanishOrdinal(n-tens)
	case n <= 1000:
		if n == 1000 {
			return spanishScaleOrdinals[1] + stem + " "
		}
		hundreds := n / 100 * 100
		return spanishOrdinals[hundreds] + stem + " " + spanishOrdinal(n-hundreds)
	}
	// The largest power of a thousand the number reaches, and the parts
	// before and after its word: 12,345 is 12 and 345.
	power, scale := 0, int64(1)
	for n/scale >= 1000 {
		scale *= 1000
		power++
	}
	high, low := n/scale, n%scale
	count := ""
	if high != 1 {
		count, _ = spanishEngine().cardinal(big.NewInt(high))
	}
	return count + spanishScaleOrdinals[power] + stem + " " + spanishOrdinal(low)
}
