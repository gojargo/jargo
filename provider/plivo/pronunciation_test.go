package plivo

import "testing"

func TestFormatPronunciationIPA(t *testing.T) {
	t.Parallel()
	if got, ok := FormatPronunciation("Plivo", "ˈpliːvoʊ"); !ok || got != "{ˈpliːvoʊ}" {
		t.Errorf("FormatPronunciation = %q, %v", got, ok)
	}
}

func TestFormatPronunciationNotationVariantsFormatTheSame(t *testing.T) {
	t.Parallel()
	a, _ := FormatPronunciation("Achoo", "/əˈʧu/")
	b, _ := FormatPronunciation("Achoo", "ə'tʃu")
	if a != b {
		t.Errorf("%q != %q", a, b)
	}
}

func TestFormatPronunciationPhraseGetsASpanPerWord(t *testing.T) {
	t.Parallel()
	if got, _ := FormatPronunciation("New Delhi", "njuː ˈdɛli"); got != "{njuː} {ˈdɛli}" {
		t.Errorf("FormatPronunciation = %q", got)
	}
}

func TestFormatPronunciationUnusable(t *testing.T) {
	t.Parallel()
	if got, ok := FormatPronunciation("Plivo", ""); ok {
		t.Errorf("FormatPronunciation = %q, want none", got)
	}
}

func TestHTTPServiceFormatsPronunciationsTheSame(t *testing.T) {
	t.Parallel()
	ws, _ := (&synthesizer{}).FormatPronunciation("Plivo", "ˈpliːvoʊ")
	batch, _ := (&httpSynthesizer{}).FormatPronunciation("Plivo", "ˈpliːvoʊ")
	if ws != batch {
		t.Errorf("%q != %q", ws, batch)
	}
}
