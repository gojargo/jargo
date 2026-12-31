package text

import (
	"context"

	"github.com/gojargo/jargo/frames"
)

// Expanding a language's abbreviations into spoken form.

func abbreviationPattern(b *SpokenLanguageBase) *rxPattern {
	return cachedAs(b, "abbreviations", func() *rxPattern {
		// Whole words only, so an abbreviation isn't read inside a longer
		// word.
		return rx(`(?<!` + rxWord + `)(?:` + alternation(mapKeys(b.Abbreviations)) + `)(?!` + rxWord + `)`)
	})
}

func writeAbbreviations(spoken SpokenLanguage, text []rune) []rune {
	b := spoken.Base()
	// The currency of an amount that may be thousands is left with it
	// ("1,500 TL").
	prices := unreadPrices(b, text, true)

	say := func(m *rxMatch) (string, *Noun) {
		if inSpans(prices, m.start()) {
			return m.str(), nil
		}
		said := b.Abbreviations[m.str()]
		if said.Noun != nil {
			return said.Noun.One, said.Noun
		}
		return said.Words, nil
	}
	return sayMatches(abbreviationPattern(b), say, text, spoken, CategoryAbbreviations, false)
}

// ExpandAbbreviations expands the abbreviations a language lists to how they
// are said.
//
// Each language that writes abbreviations lists them in its Abbreviations,
// matched case-sensitively as whole words. Any language registered with
// RegisterLanguage that lists abbreviations is supported, as Turkish does;
// text in any other language is left unchanged.
func ExpandAbbreviations(ctx context.Context, text string, _ frames.TextType) (string, error) {
	return writeInLanguage(ctx, CategoryAbbreviations, text, writeAbbreviations)
}
