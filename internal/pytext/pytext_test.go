package pytext_test

import (
	"slices"
	"testing"

	"github.com/gojargo/jargo/internal/ordered"
	"github.com/gojargo/jargo/internal/pytext"
)

func TestStringRulesFollowPython(t *testing.T) {
	// Python: "\x1c a 　b\x1f".strip() == "a 　b"; .split() == ["a", "b"].
	if got := pytext.Strip("\x1c a 　b\x1f"); got != "a 　b" {
		t.Errorf("Strip = %q", got)
	}
	if got := pytext.Fields("\x1c a 　b\x1f"); !slices.Equal(got, []string{"a", "b"}) {
		t.Errorf("Fields = %q", got)
	}
	// Python: "²".isalnum(), "٣".isalnum() and "一".isalnum() are True, "_" is not.
	for r, want := range map[rune]bool{'²': true, '٣': true, '一': true, '_': false, 'é': true} {
		if pytext.IsAlnum(r) != want {
			t.Errorf("IsAlnum(%q) = %v, want %v", r, !want, want)
		}
	}
}

func TestRoundFollowsPython(t *testing.T) {
	// Python: round(0.12345, 4) == 0.1235 (0.12345 is just above the tie),
	// round(2.675, 2) == 2.67 (just below), round(0.125, 2) == 0.12 (an exact
	// tie, to even), round(0.71, 2) == 0.71.
	for _, c := range []struct {
		x      float64
		digits int
		want   float64
	}{
		{0.12345, 4, 0.1235},
		{2.675, 2, 2.67},
		{0.125, 2, 0.12},
		{0.71, 2, 0.71},
		{0.99999, 4, 1},
	} {
		if got := pytext.Round(c.x, c.digits); got != c.want {
			t.Errorf("Round(%v, %d) = %v, want %v", c.x, c.digits, got, c.want)
		}
	}
}

func TestReprFollowsPython(t *testing.T) {
	// Python: repr(x) for each x below.
	for _, c := range []struct {
		v    any
		want string
	}{
		{nil, "None"},
		{true, "True"},
		{2.0, "2.0"},
		{1e6, "1000000.0"},
		{1e16, "1e+16"},
		{1e-7, "1e-07"},
		{0.1, "0.1"},
		{3, "3"},
		{"it's", `"it's"`},
		{`say "hi"`, `'say "hi"'`},
		{"a\nb\\", `'a\nb\\'`},
		{[]any{1, "a", nil}, "[1, 'a', None]"},
		{map[string]any{"b": 1, "a": []any{}}, "{'a': [], 'b': 1}"},
		{
			ordered.Object{{Key: "role", Value: "user"}, {Key: "content", Value: "Hello"}},
			"{'role': 'user', 'content': 'Hello'}",
		},
	} {
		if got := pytext.Repr(c.v); got != c.want {
			t.Errorf("Repr(%#v) = %s, want %s", c.v, got, c.want)
		}
	}
	// Python: str("x") == "x", str(True) == "True".
	if got := pytext.Str("x"); got != "x" {
		t.Errorf("Str(x) = %q", got)
	}
	if got := pytext.Str(true); got != "True" {
		t.Errorf("Str(true) = %q", got)
	}
}

func TestDumpsFollowsPython(t *testing.T) {
	// Python: json.dumps(json.loads(raw), ensure_ascii=False).
	for raw, want := range map[string]string{
		`{"size":"small","n":2}`:  `{"size": "small", "n": 2}`,
		`{"x":[1.0,1e2,"é"]}`:     `{"x": [1.0, 100.0, "é"]}`,
		`{"ok":true,"none":null}`: `{"ok": true, "none": null}`,
		`{"q":"a\"b\n"}`:          `{"q": "a\"b\n"}`,
		`[]`:                      `[]`,
	} {
		got, err := pytext.Dumps([]byte(raw))
		if err != nil || got != want {
			t.Errorf("Dumps(%s) = %s, %v, want %s", raw, got, err, want)
		}
	}
}

func TestIgnoreCaseEqualFollowsPython(t *testing.T) {
	// Python: re.fullmatch(a, b, re.I) for each pair.
	for _, c := range []struct {
		a, b string
		want bool
	}{
		{"iris", "İris", true},
		{"iris", "ıris", true},
		{"sun", "ſun", true},
		{"kelvin", "\u212aelvin", true},
		{"ß", "ẞ", true},
		{"µ", "μ", true},
		{"i", "I", true},
		{"ss", "ß", false},
		{"iris", "iri", false},
	} {
		if got := pytext.IgnoreCaseEqual(c.a, c.b); got != c.want {
			t.Errorf("IgnoreCaseEqual(%q, %q) = %v, want %v", c.a, c.b, got, c.want)
		}
	}
}
