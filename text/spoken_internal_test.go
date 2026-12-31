package text

import (
	"testing"

	"github.com/gojargo/jargo/internal/pytext"
	"github.com/gojargo/jargo/language"
)

// A currency is found by its name written after an amount ("$500 pesos"), so
// no two currencies of a built-in language may share one.
func TestNoTwoCurrenciesOfABuiltInLanguageShareAName(t *testing.T) {
	t.Parallel()
	for _, lang := range language.All() {
		spoken := SpokenLanguageFor(lang)
		if spoken == nil {
			continue
		}
		owner := map[string]Currency{}
		for currency, name := range spoken.Base().CurrencyNames {
			for _, form := range []string{name.Unit.One, name.Unit.Other} {
				form = pytext.Lower(form)
				if other, taken := owner[form]; taken && other != currency {
					t.Errorf("%s: %q names both %s and %s", lang, form, other, currency)
				}
				owner[form] = currency
			}
		}
	}
}
