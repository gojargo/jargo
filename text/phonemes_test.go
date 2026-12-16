package text_test

import (
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/gojargo/jargo/text"
)

func TestNormalizeIPA(t *testing.T) {
	cases := map[string]struct{ in, want string }{
		"strips slashes and syllable breaks": {" /ˈtʃɪ.kən/ ", "ˈtʃɪkən"},
		"strips brackets":                    {"[ˈtʃɪkən]", "ˈtʃɪkən"},
		"unties tʃ written as a ligature":    {"ˈʧɪkən", "ˈtʃɪkən"},
		"unties tʃ written tied":             {"ˈt͡ʃɪkən", "ˈtʃɪkən"},
		"ties other affricates":              {"ˈpiʦa", "ˈpit͡sa"},
		"moves the tie bar above":            {"t͜s", "t͡s"},
		"replaces ASCII look-alikes":         {"'ælɛgrə", "ˈælɛɡrə"},
		"replaces the length colon":          {"bi:", "biː"},
		// r and ɹ, ɾ and t are different sounds in some languages; notation only.
		"keeps sounds":         {"ˈbɛɾə ˈrɑk", "ˈbɛɾə ˈrɑk"},
		"collapses whitespace": {"ˈɡlaɪ   mɛt", "ˈɡlaɪ mɛt"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if got := text.NormalizeIPA(tc.in); got != tc.want {
				t.Fatalf("NormalizeIPA(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

func TestIPAPhones(t *testing.T) {
	cases := map[string]struct {
		in   string
		want []string
	}{
		"groups multi-character phones":      {"ˈtʃaɪnə", []string{"ˈ", "tʃ", "aɪ", "n", "ə"}},
		"groups a ligature the same":         {"ˈʧaɪnə", []string{"ˈ", "tʃ", "aɪ", "n", "ə"}},
		"leaves an untied cluster apart":     {"kæts", []string{"k", "æ", "t", "s"}},
		"groups a tied cluster":              {"ˈpit͡sa", []string{"ˈ", "p", "i", "ts", "a"}},
		"keeps length and diacritics":        {"biːn̩", []string{"b", "iː", "n̩"}},
		"returns stress where it is written": {"mɛtˈfɔɹmɪn", []string{"m", "ɛ", "t", "ˈ", "f", "ɔ", "ɹ", "m", "ɪ", "n"}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if got := text.IPAPhones(tc.in); !slices.Equal(got, tc.want) {
				t.Fatalf("IPAPhones(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

func TestStressBeforeVowels(t *testing.T) {
	got := strings.Join(text.StressBeforeVowels(text.IPAPhones("ˌsɪpɹoʊˈflɑksəsɪn")), "")
	if got != "sˌɪpɹoʊflˈɑksəsɪn" {
		t.Fatalf("got %q, want sˌɪpɹoʊflˈɑksəsɪn", got)
	}
}

// slashes formats a pronunciation as IPA between slashes, a phrase included.
func slashes(_, ipa string) (string, bool) {
	ipa = text.NormalizeIPA(ipa)
	return "/" + ipa + "/", ipa != ""
}

// oneWord formats a pronunciation as IPA between slashes, a single word only.
func oneWord(_, ipa string) (string, bool) {
	ipa = text.NormalizeIPA(ipa)
	return "/" + ipa + "/", ipa != "" && !strings.Contains(ipa, " ")
}

// tag keeps the word, the way an SSML tag does.
func tag(word, ipa string) (string, bool) { return "<" + ipa + ">" + word + "</>", true }

func TestPronunciationTransformReplacesWholeWordsCaseInsensitively(t *testing.T) {
	tr := text.NewPronunciationTransform(map[string]string{"metformin": "mɛtˈfɔɹmɪn"}, tag, "")
	got := tr.Apply("Take METFORMIN twice. Metformin, then water.")
	want := "Take <mɛtˈfɔɹmɪn>METFORMIN</> twice. <mɛtˈfɔɹmɪn>Metformin</>, then water."
	if got != want {
		t.Fatalf("got %q\nwant %q", got, want)
	}
}

func TestPronunciationTransformLeavesLongerAndHyphenatedWords(t *testing.T) {
	tr := text.NewPronunciationTransform(map[string]string{"Metformin": "mɛtˈfɔɹmɪn"}, slashes, "")
	in := "Metformins and glyburide-metformin and metformin-ER"
	if got := tr.Apply(in); got != in {
		t.Fatalf("got %q, want the text unchanged", got)
	}
}

func TestPronunciationTransformLongestFirst(t *testing.T) {
	tr := text.NewPronunciationTransform(map[string]string{
		"metformin": "mɛtˈfɔɹmɪn", "glyburide metformin": "ˈɡlaɪbjəˌraɪd mɛtˈfɔɹmɪn",
	}, slashes, "")
	got := tr.Apply("Glyburide metformin, or metformin")
	if want := "/ˈɡlaɪbjəˌraɪd mɛtˈfɔɹmɪn/, or /mɛtˈfɔɹmɪn/"; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestPronunciationTransformSpeaksUnusableWordsAsWritten(t *testing.T) {
	tr := text.NewPronunciationTransform(map[string]string{
		"Xarelto": "zəˈɹɛltoʊ", "Glyburide metformin": "ˈɡlaɪ mɛt",
	}, oneWord, "")
	got := tr.Apply("Glyburide metformin or Xarelto")
	if want := "Glyburide metformin or /zəˈɹɛltoʊ/"; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestPronunciationTransformWithNothingUsable(t *testing.T) {
	none := func(string, string) (string, bool) { return "", false }
	tr := text.NewPronunciationTransform(map[string]string{"Metformin": "mɛtˈfɔɹmɪn"}, none, "")
	if got := tr.Apply("Metformin"); got != "Metformin" {
		t.Fatalf("got %q, want the text unchanged", got)
	}
}

// TestStressBeforeComposedAndDecomposedNasalVowels checks a nasal vowel is a
// vowel whether it is written composed or with a combining tilde, so the stress
// lands on it rather than on the next plain vowel.
func TestStressBeforeComposedAndDecomposedNasalVowels(t *testing.T) {
	for _, v := range [][2]string{{"ã", "a"}, {"ẽ", "e"}, {"ĩ", "i"}, {"õ", "o"}, {"ũ", "u"}, {"ỹ", "y"}} {
		for _, notation := range []string{v[0], v[1] + "̃"} {
			for _, stress := range []string{"ˈ", "ˌ"} {
				got := text.StressBeforeVowels(text.IPAPhones(stress + "k" + notation))
				if want := []string{"k", stress, v[0]}; !slices.Equal(got, want) {
					t.Errorf("%q: got %q, want %q", stress+"k"+notation, got, want)
				}
			}
		}
	}
	if got := strings.Join(text.StressBeforeVowels(text.IPAPhones("ˈkãtu")), ""); got != "kˈãtu" {
		t.Errorf("got %q, want the stress on the nasal vowel", got)
	}
}

// A word matched in another case, including letters Python's case-insensitive
// matching pairs with a plain one ("İ", "ı", "ſ", the Kelvin sign), keeps the
// pronunciation it matched.
func TestPronunciationCaseInsensitiveMatchesKeepTheirIPA(t *testing.T) {
	tr := text.NewPronunciationTransform(
		map[string]string{"iris": "aɪrɪs", "sun": "sʌn", "kelvin": "kɛlvɪn"},
		func(word, ipa string) (string, bool) { return "<" + ipa + ">" + word + "</" + ipa + ">", true },
		"",
	)
	for _, word := range []string{"iris", "IRIS", "İris", "ıris", "sun", "ſun", "Kelvin", "\u212aelvin"} {
		ipa := "aɪrɪs"
		switch word {
		case "sun", "ſun":
			ipa = "sʌn"
		case "Kelvin", "\u212aelvin":
			ipa = "kɛlvɪn"
		}
		if got, want := tr.Apply(word), "<"+ipa+">"+word+"</"+ipa+">"; got != want {
			t.Errorf("Apply(%q) = %q, want %q", word, got, want)
		}
	}
}

// Words are stripped and lowercased as Python's str.strip and str.lower do: a
// key with "İ" lowercases to "i̇", so it matches the decomposed spelling and not
// the capital, and the separators U+001C to U+001F are whitespace.
func TestPronunciationWordsFollowPythonStripAndLower(t *testing.T) {
	tag := func(word, ipa string) (string, bool) { return "<" + ipa + ">" + word + "</" + ipa + ">", true }
	tr := text.NewPronunciationTransform(map[string]string{"İstanbul": "x", "\x1cword\x1f": "z"}, tag, "")
	in := "İstanbul and i\u0307stanbul, word"
	want := "İstanbul and <x>i\u0307stanbul</x>, <z>word</z>"
	if got := tr.Apply(in); got != want {
		t.Errorf("Apply(%q) = %q, want %q", in, got, want)
	}
}

// A transform built from a pattern replaces each match with what the
// replacement returns for it, and a nil pattern replaces nothing.
func TestPronunciationTransformFromPattern(t *testing.T) {
	tr := text.NewPronunciationTransformFromPattern(
		regexp.MustCompile(`(?i)\bnew (york|delhi)\b`),
		func(m []string) string { return "<" + strings.ToLower(m[1]) + ">" + m[0] + "</>" },
	)
	if got, want := tr.Apply("New York and new Delhi"), "<york>New York</> and <delhi>new Delhi</>"; got != want {
		t.Errorf("Apply = %q, want %q", got, want)
	}
	if got := text.NewPronunciationTransformFromPattern(nil, nil).Apply("New York"); got != "New York" {
		t.Errorf("Apply with no pattern = %q, want it unchanged", got)
	}
}

func TestStressSkipsNasalConsonantsAndKeepsUncomposedVowels(t *testing.T) {
	if got, want := text.StressBeforeVowels(text.IPAPhones("ˈɲɑ̃")), []string{"ɲ", "ˈ", "ɑ̃"}; !slices.Equal(got, want) {
		t.Errorf("got %q, want %q", got, want)
	}
}
