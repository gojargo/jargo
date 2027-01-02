package numwords_test

import (
	"encoding/json"
	"errors"
	"math/big"
	"os"
	"strings"
	"testing"

	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/text/numwords"
)

// spellings holds, by form and then by number, what each number is spelled
// as: English and Spanish as the num2words library spells them, Turkish with
// its words apart.
func spellings(t *testing.T) map[string]map[string]string {
	t.Helper()
	raw, err := os.ReadFile("testdata/spellings.json")
	if err != nil {
		t.Fatal(err)
	}
	var out map[string]map[string]string
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestSpellings(t *testing.T) {
	t.Parallel()
	type spell func(language.Language, *big.Int) (string, error)
	forms := map[string]struct {
		lang  language.Language
		spell spell
	}{
		"en":      {language.English, numwords.Cardinal},
		"es":      {language.Spanish, numwords.Cardinal},
		"fr":      {language.French, numwords.Cardinal},
		"tr":      {language.Turkish, numwords.Cardinal},
		"en_ord":  {language.English, numwords.Ordinal},
		"es_ord":  {language.Spanish, numwords.Ordinal},
		"fr_ord":  {language.French, numwords.Ordinal},
		"tr_ord":  {language.Turkish, numwords.Ordinal},
		"en_year": {language.English, numwords.Year},
		"fr_year": {language.French, numwords.Year},
	}
	all := spellings(t)
	for name, form := range forms {
		cases := all[name]
		if len(cases) == 0 {
			t.Errorf("%s: no cases", name)
		}
		for in, want := range cases {
			n, ok := new(big.Int).SetString(in, 10)
			if !ok {
				t.Fatalf("%s: bad number %q", name, in)
			}
			if got, err := form.spell(form.lang, n); err != nil || got != want {
				t.Errorf("%s(%s) = %q, %v, want %q", name, in, got, err, want)
			}
		}
	}
}

func TestCardinal(t *testing.T) {
	t.Parallel()
	cases := []struct {
		lang language.Language
		n    int64
		want string
	}{
		{language.English, 42, "forty-two"},
		{language.English, 1234, "one thousand, two hundred and thirty-four"},
		{language.English, -42, "minus forty-two"},
		{language.EnglishUS, 101, "one hundred and one"},
		{language.Spanish, 21, "veintiuno"},
		{language.Spanish, 100, "cien"},
		{language.Spanish, 101, "ciento uno"},
		{language.Spanish, 1001, "mil uno"},
		{language.Spanish, 100000, "cien mil"},
		{language.Spanish, 1000000000, "mil millones"},
		{language.SpanishMX, 555, "quinientos cincuenta y cinco"},
		{language.Turkish, 0, "sıfır"},
		{language.Turkish, 21, "yirmi bir"},
		{language.Turkish, 1250, "bin iki yüz elli"},
		{language.Turkish, 1000000, "bir milyon"},
	}
	for _, c := range cases {
		if got, err := numwords.Cardinal(c.lang, big.NewInt(c.n)); err != nil || got != c.want {
			t.Errorf("Cardinal(%s, %d) = %q, %v, want %q", c.lang, c.n, got, err, c.want)
		}
	}
}

func TestOrdinal(t *testing.T) {
	t.Parallel()
	cases := []struct {
		lang language.Language
		n    int64
		want string
	}{
		{language.English, 1, "first"},
		{language.English, 21, "twenty-first"},
		{language.English, 40, "fortieth"},
		{language.English, 112, "one hundred and twelfth"},
		{language.Spanish, 3, "tercero"},
		{language.Spanish, 11, "décimoprimero"},
		{language.Spanish, 23, "vigésimo tercero"},
		{language.Spanish, 0, ""},
		{language.Turkish, 3, "üçüncü"},
		{language.Turkish, 4, "dördüncü"},
		{language.Turkish, 6, "altıncı"},
		{language.Turkish, 21, "yirmi birinci"},
	}
	for _, c := range cases {
		if got, err := numwords.Ordinal(c.lang, big.NewInt(c.n)); err != nil || got != c.want {
			t.Errorf("Ordinal(%s, %d) = %q, %v, want %q", c.lang, c.n, got, err, c.want)
		}
	}
}

func TestYear(t *testing.T) {
	t.Parallel()
	cases := []struct {
		lang language.Language
		n    int64
		want string
	}{
		{language.English, 1999, "nineteen ninety-nine"},
		{language.English, 2023, "twenty twenty-three"},
		{language.English, 1905, "nineteen oh-five"},
		{language.English, 1900, "nineteen hundred"},
		{language.English, 2005, "two thousand and five"},
		{language.Spanish, 2023, "dos mil veintitrés"},
		{language.Turkish, 2023, "iki bin yirmi üç"},
	}
	for _, c := range cases {
		if got, err := numwords.Year(c.lang, big.NewInt(c.n)); err != nil || got != c.want {
			t.Errorf("Year(%s, %d) = %q, %v, want %q", c.lang, c.n, got, err, c.want)
		}
	}
}

// A number past a language's largest scale word cannot be spelled, a language
// without number words is reported as such, and Turkish reads a number past
// its scale words digit by digit.
func TestLimits(t *testing.T) {
	t.Parallel()
	pow := func(e int64) *big.Int { return new(big.Int).Exp(big.NewInt(10), big.NewInt(e), nil) }
	for lang, e := range map[language.Language]int64{language.English: 306, language.Spanish: 27, language.French: 30} {
		if _, err := numwords.Cardinal(lang, pow(e)); !errors.Is(err, numwords.ErrTooLarge) {
			t.Errorf("Cardinal(%s, 10^%d) error = %v, want ErrTooLarge", lang, e, err)
		}
		below := new(big.Int).Sub(pow(e), big.NewInt(1))
		if _, err := numwords.Cardinal(lang, below); err != nil {
			t.Errorf("Cardinal(%s, 10^%d-1) error = %v", lang, e, err)
		}
	}
	got, err := numwords.Cardinal(language.Turkish, pow(18))
	if want := "bir" + strings.Repeat(" sıfır", 18); err != nil || got != want {
		t.Errorf("Cardinal(tr, 10^18) = %q, %v, want %q", got, err, want)
	}
	if _, err := numwords.Cardinal(language.German, big.NewInt(1)); !errors.Is(err, numwords.ErrUnsupportedLanguage) {
		t.Errorf("Cardinal(de) error = %v, want ErrUnsupportedLanguage", err)
	}
	if !numwords.Supports(language.French) || !numwords.Supports(language.SpanishAR) {
		t.Error("Supports: want Spanish regions and French spelled")
	}
	if _, err := numwords.Ordinal(language.English, big.NewInt(-1)); !errors.Is(err, numwords.ErrNegative) {
		t.Errorf("Ordinal(en, -1) error = %v, want ErrNegative", err)
	}
	if _, err := numwords.Cardinal(language.Turkish, big.NewInt(-1)); !errors.Is(err, numwords.ErrNegative) {
		t.Errorf("Cardinal(tr, -1) error = %v, want ErrNegative", err)
	}
}
