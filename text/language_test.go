package text_test

import (
	"context"
	"strings"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/text"
)

// languageTag appends the language a transform was given to its text.
func languageTag(ctx context.Context, s string, _ frames.TextType) (string, error) {
	return s + " [" + string(text.LanguageFromContext(ctx)) + "]", nil
}

func TestATransformThatIgnoresTheLanguageIsCalledAsBefore(t *testing.T) {
	t.Parallel()
	upper := func(_ context.Context, s string, _ frames.TextType) (string, error) {
		return strings.ToUpper(s), nil
	}
	got, err := text.ApplyTransform(t.Context(), upper, "hi", frames.AnyTextType, "es")
	if err != nil || got != "HI" {
		t.Fatalf("ApplyTransform = %q, %v, want HI", got, err)
	}
}

func TestATransformIsGivenTheLanguageACodeNames(t *testing.T) {
	t.Parallel()
	for code, want := range map[string]string{
		"es":             "hi [es]",
		"es-AR":          "hi [es-AR]",
		"es-ar":          "hi [es-AR]",
		"not-a-language": "hi [not-a-language]",
		"auto":           "hi []",
		"Auto":           "hi []",
		"":               "hi []",
	} {
		got, err := text.ApplyTransform(t.Context(), languageTag, "hi", frames.AnyTextType, code)
		if err != nil || got != want {
			t.Errorf("ApplyTransform with %q = %q, %v, want %q", code, got, err, want)
		}
	}
}

// A transform run outside ApplyTransform is told nothing of the language.
func TestATransformRunByHandReadsNoLanguage(t *testing.T) {
	t.Parallel()
	got, err := languageTag(t.Context(), "hi", frames.AnyTextType)
	if err != nil || got != "hi []" {
		t.Fatalf("languageTag = %q, %v, want no language", got, err)
	}
}

func TestALanguageCodeIsReadAsALanguage(t *testing.T) {
	t.Parallel()
	for code, want := range map[string]language.Language{
		"es-ES": language.SpanishES,
		"es-ar": language.SpanishAR,
		"EN_us": language.EnglishUS,
		"en":    language.English,
	} {
		if got, ok := text.ToLanguage(code); !ok || got != want {
			t.Errorf("ToLanguage(%q) = %q, %v, want %q", code, got, ok, want)
		}
	}
	for _, code := range []string{"not-a-language", ""} {
		if got, ok := text.ToLanguage(code); ok {
			t.Errorf("ToLanguage(%q) = %q, want no language", code, got)
		}
	}
}
