package text

import "testing"

func TestRxProbe(t *testing.T) {
	t.Parallel()
	nb := string(rune(0xa0))
	cases := []struct {
		name, src, in string
		fold          bool
		want          string
	}{
		{"digit is any decimal digit", "\\d+", "a" + string(rune(0x663)) + "b", false, string(rune(0x663))},
		{"superscript is not a digit", "\\d+", "m" + string(rune(0xb2)), false, ""},
		{
			"boundary after superscript", "km" + string(rune(0xb2)) + rxB,
			"5 km" + string(rune(0xb2)) + " big", false, "km" + string(rune(0xb2)),
		},
		{"no boundary inside word", "km" + rxB, "5 kms", false, ""},
		{"lookbehind", "(?<![" + rxW + ".,])-(?=\\d)", "a -5", false, "-"},
		{"lookbehind rejects", "(?<![" + rxW + ".,])-(?=\\d)", "a-5", false, ""},
		{"space class sees nbsp", rxSpace + "+", "a" + nb + "b", false, nb},
		{"scoped case", "(?-i:Rs)\\.? ?\\d+ (lakh)", "rs 5 LAKH Rs 5 LAKH", true, "Rs 5 LAKH"},
		{"atomic", "a(?>(b)?)b", "ab", false, ""},
		{"never", rxNever + "|x", "x", false, "x"},
		{"end anchor", "a\\z", "a\n", false, ""},
		{"fold sharp letters", "thousand", "THOUSAND", true, "THOUSAND"},
		{"fold dotless i", "min", "m" + string(rune(0x131)) + "n", true, ""},
		{"fold long s", "thousand", "thou" + string(rune(0x17f)) + "and", true, ""},
		{"fold dotted I", "min", "M" + string(rune(0x130)) + "N", true, "M" + string(rune(0x130)) + "N"},
	}
	for _, c := range cases {
		p := rx(c.src)
		if c.fold {
			p = rxFold(c.src)
		}
		got := ""
		if m := p.search([]rune(c.in), 0); m != nil {
			got = m.str()
		}
		if got != c.want {
			t.Errorf("%s: %q in %q = %q, want %q", c.name, c.src, c.in, got, c.want)
		}
	}
	// A named group is numbered after the plain ones, and a match that starts
	// at a position still looks behind it.
	p := rx("(?<x>a)(b)")
	m := p.search([]rune("ab"), 0)
	if x, _ := m.named("x"); x != "a" || m.group(1) != "b" {
		t.Errorf("named = %q, group 1 = %q", x, m.group(1))
	}
	if rx("(?<=a)b").matchAt([]rune("ab"), 1) == nil {
		t.Error("matchAt does not look behind its start")
	}
	if rx("b").matchAt([]rune("ab"), 0) != nil {
		t.Error("matchAt matched past its start")
	}
	if got := string(rx("(?=\\.\\d)").subString([]rune("x .5"), "0")); got != "x 0.5" {
		t.Errorf("empty match sub = %q", got)
	}
}
