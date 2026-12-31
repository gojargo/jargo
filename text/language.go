package text

import (
	"context"
	"strings"
	"sync"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/language"
)

// languageKey is the context key the language of the text is carried under.
type languageKey struct{}

// ApplyTransform runs a transform, giving it the language of the text.
//
// lang is the language as the caller knows it, "" when it is unknown: a
// language code ("es-AR"), as some STT services report it, or a setting of the
// service. An automatic selection ("auto" or empty) is unknown. A transform
// reads it with LanguageFromContext, and one that has no use for it ignores it.
func ApplyTransform(
	ctx context.Context, transform Transform, text string, textType frames.TextType, lang string,
) (string, error) {
	return transform(ContextWithLanguage(ctx, lang), text, textType)
}

// ContextWithLanguage returns a context carrying the language of the text a
// transform is given. ApplyTransform calls it; call it directly to run a
// transform by hand.
func ContextWithLanguage(ctx context.Context, lang string) context.Context {
	if IsAutomaticLanguage(lang) {
		lang = ""
	}
	found := language.Language(lang)
	if known, ok := ToLanguage(lang); ok {
		found = known
	}
	return context.WithValue(ctx, languageKey{}, found)
}

// LanguageFromContext is the language of the text a transform was given, or ""
// when it is unknown. A code that names a language of the catalog is given as
// that language, whatever its case ("es-ar" is language.SpanishAR), and any
// other as it was given.
func LanguageFromContext(ctx context.Context) language.Language {
	lang, _ := ctx.Value(languageKey{}).(language.Language)
	return lang
}

// IsAutomaticLanguage reports whether a language setting names no language:
// empty, or "auto". The provider then picks the language itself.
func IsAutomaticLanguage(lang string) bool {
	switch strings.ToLower(strings.TrimSpace(lang)) {
	case "", "auto":
		return true
	}
	return false
}

// languagesByCode maps each catalog language's code, in lower case, to the
// language.
//
//nolint:gochecknoglobals // built once, from the catalog
var languagesByCode = sync.OnceValue(func() map[string]language.Language {
	all := language.All()
	byCode := make(map[string]language.Language, len(all))
	for _, l := range all {
		byCode[strings.ToLower(l.Code())] = l
	}
	return byCode
})

// ToLanguage reads a language given as a code such as "es-ES". A code is
// matched whatever its case, with "-" or "_" between its parts ("es-ar" and
// "es_AR" are language.SpanishAR). It reports false for a code that names no
// language of the catalog.
func ToLanguage(code string) (language.Language, bool) {
	l, ok := languagesByCode()[strings.ToLower(strings.ReplaceAll(code, "_", "-"))]
	return l, ok
}
