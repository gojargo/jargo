package sentencex

import (
	"slices"
	"testing"
)

func TestGetBoundaryExtendSumsRunInBytes(t *testing.T) {
	lang := languages["ja"]()

	tests := []struct {
		word   string
		want   int
		wantOK bool
	}{
		{". X", 2, true},
		{"。次", 3, true},
		{"。。次", 6, true},
		{"\u3000\u3000X", 6, true},
		{"", 0, true},
		{" foo", 0, false},
	}
	for _, tt := range tests {
		got, ok := lang.getBoundaryExtend(tt.word)
		if got != tt.want || ok != tt.wantOK {
			t.Errorf("getBoundaryExtend(%q) = %d, %v; want %d, %v", tt.word, got, ok, tt.want, tt.wantOK)
		}
	}
}

func TestGermanOrdinalIndicatorsDoNotSplit(t *testing.T) {
	de := languages["de"]()
	for _, c := range []struct {
		text string
		want []string
	}{
		{"Fue el 1.º de mayo. Bien.", []string{"Fue el 1.º de mayo. ", "Bien."}},
		{"Es la 2.ª edición del libro.", []string{"Es la 2.ª edición del libro."}},
	} {
		if got := de.segment(c.text); !slices.Equal(got, c.want) {
			t.Errorf("segment(%q) = %q, want %q", c.text, got, c.want)
		}
	}
}

func TestTurkishEllipsisBeforeLowercaseContinues(t *testing.T) {
	tr := languages["tr"]()
	text := "Bekledim... ışıklar yandı. Sonra gittim."
	want := []string{"Bekledim... ışıklar yandı. ", "Sonra gittim."}
	if got := tr.segment(text); !slices.Equal(got, want) {
		t.Errorf("segment(%q) = %q, want %q", text, got, want)
	}
}
