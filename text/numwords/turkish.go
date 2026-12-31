package numwords

import (
	"math/big"
	"slices"
	"strings"
)

// Turkish writes each number word apart ("bin iki yüz elli"), says "yüz" and
// "bin" without a "bir" before them, and reads a number past the katrilyons
// one digit at a time.
type turkish struct{}

//nolint:gochecknoglobals // immutable spelling tables
var (
	turkishOnes   = []string{"", "bir", "iki", "üç", "dört", "beş", "altı", "yedi", "sekiz", "dokuz"}
	turkishTens   = []string{"", "on", "yirmi", "otuz", "kırk", "elli", "altmış", "yetmiş", "seksen", "doksan"}
	turkishScales = []string{"", "bin", "milyon", "milyar", "trilyon", "katrilyon"}
	// turkishHigh is the high vowel each vowel's harmony takes.
	turkishHigh = map[rune]string{
		'a': "ı", 'ı': "ı", 'o': "u", 'u': "u", 'e': "i", 'i': "i", 'ö': "ü", 'ü': "ü",
	}
)

const turkishZero = "sıfır"

func turkishBelowThousand(n int64) []string {
	hundreds, rest := n/100, n%100
	var words []string
	// "yüz", not "bir yüz".
	if hundreds > 1 {
		words = append(words, turkishOnes[hundreds])
	}
	if hundreds > 0 {
		words = append(words, "yüz")
	}
	for _, w := range []string{turkishTens[rest/10], turkishOnes[rest%10]} {
		if w != "" {
			words = append(words, w)
		}
	}
	return words
}

func (turkish) cardinal(n *big.Int) (string, error) {
	if n.Sign() < 0 {
		return "", ErrNegative
	}
	if n.Sign() == 0 {
		return turkishZero, nil
	}
	if n.Cmp(pow10(int64(3*len(turkishScales)))) >= 0 {
		digits := n.String()
		words := make([]string, len(digits))
		for i, d := range digits {
			words[i] = turkishOnes[d-'0']
			if d == '0' {
				words[i] = turkishZero
			}
		}
		return strings.Join(words, " "), nil
	}
	thousand := big.NewInt(1000)
	rest := new(big.Int).Set(n)
	var groups [][]string
	for _, scale := range turkishScales {
		group := new(big.Int)
		rest.QuoRem(rest, thousand, group)
		if g := group.Int64(); g != 0 {
			// "bin", not "bir bin"; but "bir milyon".
			var words []string
			if scale != "bin" || g != 1 {
				words = turkishBelowThousand(g)
			}
			if scale != "" {
				words = append(words, scale)
			}
			groups = append([][]string{words}, groups...)
		}
		if rest.Sign() == 0 {
			break
		}
	}
	var words []string
	for _, g := range groups {
		words = append(words, g...)
	}
	return strings.Join(words, " "), nil
}

func (t turkish) year(n *big.Int) (string, error) { return t.cardinal(n) }

// ordinal adds "-ncı" after a vowel and "-ıncı" after a consonant, in harmony
// with the number's last vowel ("üçüncü", "altıncı"), and voices the final t
// of "dört" ("dördüncü").
func (t turkish) ordinal(n *big.Int) (string, error) {
	words, err := t.cardinal(n)
	if err != nil {
		return "", err
	}
	rs := []rune(words)
	high := "i"
	for _, r := range slices.Backward(rs) {
		if h, ok := turkishHigh[r]; ok {
			high = h
			break
		}
	}
	if _, vowel := turkishHigh[rs[len(rs)-1]]; vowel {
		return words + "nc" + high, nil
	}
	if strings.HasSuffix(words, "dört") {
		words = strings.TrimSuffix(words, "t") + "d"
	}
	return words + high + "nc" + high, nil
}
