package sentencex

import (
	"strings"
	"testing"
)

//nolint:gochecknoglobals // test fixtures
var (
	whitespaceLanguages = []string{"en", "de", "sv", "fi", "zh"}
	multibyteWhitespace = []string{"\u0085", " ", " ", " ", " ", "　"}
)

func multibyteWhitespaceInputs() []string {
	var inputs []string
	for _, input := range []string{
		"S\u0085.",
		"x S\u0085.",
		"S \u0085.",
		"S\u0085\u0085.",
		"S\u0085. Next.",
		"Fig. S\u0085. Next.",
	} {
		for _, ws := range multibyteWhitespace {
			inputs = append(inputs, strings.ReplaceAll(input, "\u0085", ws))
		}
	}
	return inputs
}

// A single letter before multibyte whitespace and a period is segmented
// without losing or corrupting text.
func TestSegmentSingleLetterBeforeMultibyteWhitespaceAndPeriod(t *testing.T) {
	for _, language := range whitespaceLanguages {
		for _, text := range multibyteWhitespaceInputs() {
			if got := strings.Join(Segment(language, text), ""); got != text {
				t.Errorf("language %s, input %q: segments join to %q", language, text, got)
			}
		}
	}
}

func TestNameInitialWithTrailingWhitespace(t *testing.T) {
	l := languageFactory("en")
	for _, ws := range append([]string{"", " ", "\t", " \u0085\t"}, multibyteWhitespace...) {
		for _, c := range []struct {
			prefix string
			want   bool
		}{
			{"", false},
			{"x ", false},
			{"Fig. ", true},
			{"George ", true},
		} {
			head := c.prefix + "S" + ws
			if got := l.isNameInitialFor(head, l.getLastWord(head), " Next."); got != c.want {
				t.Errorf("isNameInitial(%q, %q) = %v, want %v", head, " Next.", got, c.want)
			}
			if !l.isNameInitialFor(head, l.getLastWord(head), " R. Tolkien") {
				t.Errorf("isNameInitial(%q, %q) = false, want true", head, " R. Tolkien")
			}
		}
	}
}
