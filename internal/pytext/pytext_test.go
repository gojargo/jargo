package pytext_test

import (
	"regexp"
	"slices"
	"testing"
	"unicode"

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

// SpaceClass and NonSpaceClass split the code points the way str.isspace
// does, and IsWord the way \w does, over every code point.
func TestCharacterClassesMatchTheirPredicates(t *testing.T) {
	space := regexp.MustCompile(`^` + pytext.SpaceClass + `$`)
	nonSpace := regexp.MustCompile(`^` + pytext.NonSpaceClass + `$`)
	for r := rune(0); r <= unicode.MaxRune; r++ {
		if r >= 0xd800 && r <= 0xdfff {
			continue
		}
		s := string(r)
		if space.MatchString(s) != pytext.IsSpace(r) || nonSpace.MatchString(s) == pytext.IsSpace(r) {
			t.Fatalf("U+%04X: SpaceClass %v, NonSpaceClass %v, IsSpace %v",
				r, space.MatchString(s), nonSpace.MatchString(s), pytext.IsSpace(r))
		}
		if pytext.IsWord(r) != (r == '_' || pytext.IsAlnum(r)) {
			t.Fatalf("U+%04X: IsWord %v, want isalnum or underscore", r, pytext.IsWord(r))
		}
	}
}

// Python's int() reads the decimal digits of any script, at any size.
func TestIntAndDecimalDigits(t *testing.T) {
	cases := map[string]string{
		"٣٤":                             "34",
		"१२३":                            "123",
		"𝟗𝟗":                             "99",
		"123456789012345678901234567890": "123456789012345678901234567890",
	}
	for in, want := range cases {
		n, ok := pytext.Int(in)
		if !ok || n.String() != want {
			t.Errorf("Int(%q) = %v, %v, want %s", in, n, ok, want)
		}
	}
	for _, in := range []string{"", "12a", "1.5", "-3", "²"} {
		if _, ok := pytext.Int(in); ok {
			t.Errorf("Int(%q) succeeded, want it to fail", in)
		}
	}
	if got := pytext.ASCIIDigits("٣.٥ and x"); got != "3.5 and x" {
		t.Errorf("ASCIIDigits = %q, want %q", got, "3.5 and x")
	}
}

// Loads decodes as json.loads does, so Str writes the value as Python's str
// does: keys in order with a repeated key's last value, integers as integers,
// other numbers as floats.
func TestLoadsAndStr(t *testing.T) {
	cases := map[string]string{
		`{"a":1,"b":2,"a":3}`:                   "{'a': 3, 'b': 2}",
		`1e400`:                                 "inf",
		`[1, 2.0, "x", null, true, {"k": 1e5}]`: "[1, 2.0, 'x', None, True, {'k': 100000.0}]",
		`-0`:                                    "0",
	}
	for in, want := range cases {
		v, err := pytext.Loads([]byte(in))
		if err != nil || pytext.Str(v) != want {
			t.Errorf("Str(Loads(%s)) = %q, %v, want %q", in, pytext.Str(v), err, want)
		}
	}
	if _, err := pytext.Loads([]byte(`{} {}`)); err == nil {
		t.Error("Loads accepted two values")
	}
}

// Truthy is bool() of a decoded value.
func TestTruthy(t *testing.T) {
	cases := map[string]bool{
		"0": false, "0.0": false, `""`: false, "[]": false, "{}": false, "null": false, "false": false,
		"-0": false, "1": true, `"0"`: true, "[0]": true, `{"a": null}`: true, "0.5": true,
	}
	for in, want := range cases {
		v, err := pytext.Loads([]byte(in))
		if err != nil || pytext.Truthy(v) != want {
			t.Errorf("Truthy(%s) = %v, %v, want %v", in, pytext.Truthy(v), err, want)
		}
	}
}

// ParseInt reads what Python's int() reads from a string, and fails where it
// raises.
func TestParseInt(t *testing.T) {
	cases := map[string]string{
		"12": "12", "\t-0\n": "0", "+5": "5", "1_000": "1000", "0012": "12", " ٣ ": "3",
		"-123456789012345678901234567890": "-123456789012345678901234567890",
	}
	for in, want := range cases {
		n, ok := pytext.ParseInt(in)
		if !ok || n.String() != want {
			t.Errorf("ParseInt(%q) = %v, %v, want %s", in, n, ok, want)
		}
	}
	for _, in := range []string{"", "-", "+_1", "_1", "1_", "1__0", "1 2", "\x1c3", "1.5", "²"} {
		if _, ok := pytext.ParseInt(in); ok {
			t.Errorf("ParseInt(%q) succeeded, want it to fail", in)
		}
	}
}

// DumpsIndentASCII writes what json.dumps(value, indent=2) writes; the cases
// are Python's own output.
func TestDumpsIndentASCIIFollowsPython(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{`{"name": "Zo\u00eb", "n": 1, "f": 1.5, "small": 1e-07, ` +
			`"list": [1, 2, {"a": []}], "empty": {}, "none": null, "t": true}`, `{
  "name": "Zo\u00eb",
  "n": 1,
  "f": 1.5,
  "small": 1e-07,
  "list": [
    1,
    2,
    {
      "a": []
    }
  ],
  "empty": {},
  "none": null,
  "t": true
}`},
		{`[]`, `[]`},
		{`{}`, `{}`},
		{`[{"x": "\ud83d\ude00"}, "\u007f", "tab\t"]`, `[
  {
    "x": "\ud83d\ude00"
  },
  "\u007f",
  "tab\t"
]`},
		{`{"nested": {"deep": {"k": [1.0, 2.25]}}}`, `{
  "nested": {
    "deep": {
      "k": [
        1.0,
        2.25
      ]
    }
  }
}`},
		{`"plain"`, `"plain"`},
		{`3`, `3`},
	} {
		got, err := pytext.DumpsIndentASCII([]byte(tc.in), 2)
		if err != nil {
			t.Fatalf("DumpsIndentASCII(%s): %v", tc.in, err)
		}
		if got != tc.want {
			t.Errorf("DumpsIndentASCII(%s) =\n%s\nwant\n%s", tc.in, got, tc.want)
		}
	}
}

// ParseFloat reads what float() reads; the cases are Python's own results.
func TestParseFloatFollowsPython(t *testing.T) {
	for _, tc := range []struct {
		in   string
		ok   bool
		repr string
	}{
		{"1", true, "1.0"},
		{" 1.5 ", true, "1.5"},
		{"+2", true, "2.0"},
		{"-3.25", true, "-3.25"},
		{"1_000", true, "1000.0"},
		{"1__0", false, ""},
		{"_1", false, ""},
		{"1_", false, ""},
		{"1_.5", false, ""},
		{"1._5", false, ""},
		{"nan", true, "nan"},
		{"NaN", true, "nan"},
		{"-nan", true, "nan"},
		{"+nan", true, "nan"},
		{"inf", true, "inf"},
		{"-Infinity", true, "-inf"},
		{"INF", true, "inf"},
		{"infinit", false, ""}, //nolint:misspell // a truncated "infinity", which float() refuses
		{"0x10", false, ""},
		{"1e5", true, "100000.0"},
		{"1E-3", true, "0.001"},
		{".5", true, "0.5"},
		{"5.", true, "5.0"},
		{"1e400", true, "inf"},
		{"-1e400", true, "-inf"},
		{"", false, ""},
		{" ", false, ""},
		{"abc", false, ""},
		{"1e", false, ""},
		{"++1", false, ""},
		{"+-1", false, ""},
		{"١٢", true, "12.0"},
		{"1.5\n", true, "1.5"},
		{" 1", true, "1.0"},
		{"1 2", false, ""},
		{"1e1_0", true, "10000000000.0"},
		{"0_0.0_1", true, "0.01"},
	} {
		got, ok := pytext.ParseFloat(tc.in)
		if ok != tc.ok {
			t.Errorf("ParseFloat(%q) ok = %v, want %v", tc.in, ok, tc.ok)
			continue
		}
		if !ok {
			continue
		}
		if repr := pytext.Float(got); repr != tc.repr {
			t.Errorf("ParseFloat(%q) = %s, want %s", tc.in, repr, tc.repr)
		}
	}
}
