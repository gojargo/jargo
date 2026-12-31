package text

import (
	"context"
	"strings"

	"github.com/gojargo/jargo/frames"
)

// Normalizing acronyms so a synthesizer pronounces each letter.

// acronymRE is two or more consecutive uppercase letters not immediately
// followed by a lowercase letter (to avoid splitting CamelCase words like
// "iPhone" or "McDonalds").
//
//nolint:gochecknoglobals // compiled once, immutable
var acronymRE = rx(rxB + `[A-Z]{2,}(?![a-z])` + rxB)

// NormalizeAcronyms inserts spaces between the letters of uppercase
// acronyms: "Use the API or HTTP endpoint" is "Use the A P I or H T T P
// endpoint".
//
// It keeps every letter and digit, and only adds spaces between them.
//
// A Roman numeral written as an ordinal ("XIX. yüzyıl") is not an acronym in
// a language that writes ordinals that way, and is left as written. So is
// the currency code of an amount left as written ("US$1,500" in Spanish).
// Acronyms are spaced out in every language.
func NormalizeAcronyms(ctx context.Context, text string, _ frames.TextType) (string, error) {
	var b *SpokenLanguageBase
	if found, ok := ToLanguage(string(LanguageFromContext(ctx))); ok {
		if spoken := SpokenLanguageFor(found); spoken != nil {
			b = spoken.Base()
		}
	}
	runes := []rune(text)
	var prices []span
	if b != nil {
		prices = unreadPrices(b, runes, false)
	}
	return string(acronymRE.sub(runes, func(m *rxMatch) string {
		if inSpans(prices, m.start()) {
			return m.str()
		}
		if b != nil && b.RomanOrdinals && isPeriodOrdinal(b, runes, m.end()) &&
			strings.Trim(m.str(), "IVXLCDM") == "" {
			if _, ok := romanValue(m.str()); ok {
				return m.str()
			}
		}
		return spaced(m.str())
	})), nil
}
