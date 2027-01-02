package numwords

import (
	"math/big"
	"strings"
	"sync"
)

// French spells numbers the way the language writes them: a hyphen between
// tens and units ("vingt-deux"), "et" before a lone un and before onze up to
// soixante ("vingt et un", "soixante et onze"), "quatre-vingts" with its s
// only at the end of a number ("quatre-vingt-un"), "cent" with an s when it
// is multiplied and ends the number ("deux cents") and without one before a
// remainder or mille ("deux cent un", "deux cent mille"), and "mille"
// invariable with no "un" in front of it ("deux mille", not "un mille"), while
// the scales from million up take an s ("deux millions"). The scale words run
// up to quadrilliard (10^27), so a number from 10^30 up cannot be spelled.
//
// Cardinals are the ones the num2words library spells. Ordinals are the
// language's own, which num2words does not write: the plural of cent, vingt
// and the scales turns singular before "ième" ("quatre-vingtième", "deux
// centième", "deux millionième"), and cinq and neuf change spelling
// ("cinquième", "neuvième").
type french struct{}

//nolint:gochecknoglobals // immutable spelling tables
var (
	frenchLow = []string{
		"zéro", "un", "deux", "trois", "quatre", "cinq", "six", "sept", "huit", "neuf",
		"dix", "onze", "douze", "treize", "quatorze", "quinze", "seize", "dix-sept",
		"dix-huit", "dix-neuf",
	}
	// frenchTens runs from vingt to soixante; the seventies, eighties and
	// nineties are counted off sixty and eighty ("soixante-dix",
	// "quatre-vingt-dix"), which the merge does with the cards for 60 and 80.
	frenchTens   = []string{"", "", "vingt", "trente", "quarante", "cinquante", "soixante"}
	frenchEngine = sync.OnceValue(newFrenchEngine)
)

func newFrenchEngine() *engine {
	var cards []card
	add := func(v *big.Int, word string) { cards = append(cards, card{v, word}) }
	add(pow10(27), "quadrilliard")
	add(pow10(24), "quadrillion")
	add(pow10(21), "trilliard")
	add(pow10(18), "trillion")
	add(pow10(15), "billiard")
	add(pow10(12), "billion")
	add(pow10(9), "milliard")
	add(pow10(6), "million")
	add(big.NewInt(1000), "mille")
	add(big.NewInt(100), "cent")
	add(big.NewInt(80), "quatre-vingts")
	for t := 6; t >= 2; t-- {
		add(big.NewInt(int64(10*t)), frenchTens[t])
	}
	for n := 19; n >= 0; n-- {
		add(big.NewInt(int64(n)), frenchLow[n])
	}
	return &engine{
		cards: cards,
		one:   "un",
		max:   new(big.Int).Mul(big.NewInt(1000), cards[0].value),
		minus: "moins ",
		merge: frenchMerge,
	}
}

// frenchMerge puts two spelled parts together. A count of one drops before a
// number below a hundred and before mille ("mille", "vingt et un" from un and
// un), while a million and up keep it ("un million"). A hundred or a scale
// counted more than once takes its plural ("deux cents", "deux millions") but
// mille takes none and drops the count's own s ("deux cent mille",
// "quatre-vingt mille"). Two parts that add up are hyphenated below a hundred
// ("quatre-vingt-un") with "et" before un and, up to soixante, onze ("vingt
// et un", "soixante et onze"), and joined with a space above ("cent un"),
// where a final cent or vingt loses its s before the remainder.
func frenchMerge(l, r term) term {
	switch {
	case isInt(l.num, 1) && r.num.Cmp(big.NewInt(100)) < 0:
		return r
	case isInt(l.num, 1) && isInt(r.num, 1000):
		return term{"mille", big.NewInt(1000)}
	case r.num.Cmp(l.num) > 0:
		return frenchMultiply(l, r)
	}
	return frenchAdd(l, r)
}

// frenchMultiply spells l counted r times.
func frenchMultiply(l, r term) term {
	sum := new(big.Int).Mul(l.num, r.num)
	switch {
	case isInt(r.num, 100):
		if isInt(l.num, 1) {
			return term{"cent", sum}
		}
		return term{l.text + " cents", sum}
	case isInt(r.num, 1000):
		return term{frenchDropPlural(l.text) + " mille", sum}
	case isInt(l.num, 1):
		return term{"un " + r.text, sum}
	default:
		return term{l.text + " " + r.text + "s", sum}
	}
}

// frenchAdd spells l and r side by side.
func frenchAdd(l, r term) term {
	sum := new(big.Int).Add(l.num, r.num)
	if l.num.Cmp(big.NewInt(100)) >= 0 {
		return term{frenchDropPlural(l.text) + " " + r.text, sum}
	}
	switch {
	case isInt(l.num, 60) && isInt(r.num, 11), isInt(r.num, 1) && !isInt(l.num, 80):
		return term{l.text + " et " + r.text, sum}
	default:
		return term{frenchDropPlural(l.text) + "-" + r.text, sum}
	}
}

// frenchDropPlural takes the s off a final cents or vingts that another
// number follows: "deux cents" stands alone, "deux cent un" and "quatre-vingt
// mille" do not keep it. The s of millions and the scales above stays.
func frenchDropPlural(s string) string {
	if strings.HasSuffix(s, "cents") || strings.HasSuffix(s, "vingts") {
		return s[:len(s)-1]
	}
	return s
}

func (french) cardinal(n *big.Int) (string, error) { return frenchEngine().cardinal(n) }

func (french) year(n *big.Int) (string, error) { return frenchEngine().cardinal(n) }

// ordinal spells the position: "premier" for one, and the cardinal with its
// last word turned into an ordinal otherwise ("deuxième", "cinquième",
// "vingt et unième", "quatre-vingtième", "deux centième", "millionième").
// Zero has no ordinal, as in Spanish.
func (french) ordinal(n *big.Int) (string, error) {
	if n.Sign() < 0 {
		return "", ErrNegative
	}
	if n.Sign() == 0 {
		return "", nil
	}
	if isInt(n, 1) {
		return "premier", nil
	}
	words, err := frenchEngine().cardinal(n)
	if err != nil {
		return "", err
	}
	return frenchOrdinalOf(frenchOrdinalWords(words)), nil
}

// frenchScaleWords are the scales from a million up. French leaves the article
// out when one of them stands alone: 1 000 000 is "millionième", not "un
// millionième", while 1 000 001 keeps it ("un million unième").
//
//nolint:gochecknoglobals // immutable spelling table
var frenchScaleWords = []string{"million", "milliard", "billion", "billiard", "trillion", "trilliard", "quadrillion", "quadrilliard"}

// frenchOrdinalWords is the cardinal ready for frenchOrdinalOf: a single scale
// loses its "un", and anything else is spelled as it stands.
func frenchOrdinalWords(words string) string {
	for _, scale := range frenchScaleWords {
		if words == "un "+scale {
			return scale
		}
	}
	return words
}

// frenchOrdinalStems are the last words that turn singular before "ième".
//
//nolint:gochecknoglobals // immutable spelling table
var frenchOrdinalStems = []string{"cents", "vingts", "illions", "illiards"}

// frenchOrdinalOf turns the last word of a cardinal into its ordinal: a
// plural cent, vingt or scale drops its s ("deux centième", "millionième"),
// a word ending in e takes "ième" for the e ("quatrième"), cinq takes a u
// ("cinquième"), neuf turns its f into a v ("neuvième"), and every other word
// takes "ième" as it stands ("deuxième", "vingt et unième").
func frenchOrdinalOf(words string) string {
	for _, stem := range frenchOrdinalStems {
		if strings.HasSuffix(words, stem) {
			words = words[:len(words)-1]
			break
		}
	}
	switch {
	case strings.HasSuffix(words, "cinq"):
		return words + "uième"
	case strings.HasSuffix(words, "neuf"):
		return words[:len(words)-1] + "vième"
	case strings.HasSuffix(words, "e"):
		return words[:len(words)-1] + "ième"
	default:
		return words + "ième"
	}
}
