package sentencex

import (
	"slices"
	"strings"
	"testing"
)

const (
	// German keeps "am 3. Oktober" together; the English rules split after
	// "3.".
	germanText = "Wir sehen uns am 3. Oktober wieder."
	// Portuguese knows "Sra."; the English rules split after it.
	portugueseText = "A Sra. Silva chegou."
)

func usesRulesOf(code, reference, text string) bool {
	return slices.Equal(Segment(code, text), Segment(reference, text))
}

func TestRegionSubtagFallsBackToTheBaseLanguage(t *testing.T) {
	for _, code := range []string{"de-DE", "de-de", "de-LU", "de_DE"} {
		if !usesRulesOf(code, "de", germanText) {
			t.Errorf("%s should use German rules", code)
		}
	}
}

func TestCodesAreMatchedCaseInsensitively(t *testing.T) {
	for _, code := range []string{"DE", "De", "de-AT", "pt-BR", "PT-br"} {
		reference, text := "de", germanText
		if strings.HasPrefix(strings.ToLower(code), "pt") {
			reference, text = "pt", portugueseText
		}
		if !usesRulesOf(code, reference, text) {
			t.Errorf("%s should use %s rules", code, reference)
		}
	}
}

func TestSeveralSubtagsAreDroppedOneAtATime(t *testing.T) {
	if !usesRulesOf("de-CH-1996", "de", germanText) {
		t.Error("de-CH-1996 should use German rules")
	}
	if !usesRulesOf("pt-Latn-BR", "pt", portugueseText) {
		t.Error("pt-Latn-BR should use Portuguese rules")
	}
}

func TestSurroundingWhitespaceIsIgnored(t *testing.T) {
	if !usesRulesOf(" de-DE ", "de", germanText) {
		t.Error(`" de-DE " should use German rules`)
	}
}

func TestUnknownCodesStillUseEnglish(t *testing.T) {
	for _, code := range []string{"xx", "xx-YY", "", "-", "-de"} {
		if !usesRulesOf(code, "en", germanText) {
			t.Errorf("%q should use English rules", code)
		}
		if usesRulesOf(code, "de", germanText) {
			t.Errorf("%q should not use German rules", code)
		}
	}
}

func TestTheFallbackTableStillWinsOverTruncation(t *testing.T) {
	// "de-at" and "gsw" are in the table and map to German.
	if !usesRulesOf("de-at", "de", germanText) {
		t.Error("de-at should use German rules")
	}
	if !usesRulesOf("gsw", "de", germanText) {
		t.Error("gsw should use German rules")
	}
}
