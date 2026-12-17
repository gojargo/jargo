package pytext

import (
	"errors"
	"testing"
)

// TestB64Decode checks the decoding matches Python's base64.b64decode without
// validation (CPython 3.14), case by case.
func TestB64Decode(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		in   string
		want string
		err  bool
	}{
		{in: "QUJD", want: "ABC"},
		{in: "QUI=", want: "AB"},
		{in: "QQ==", want: "A"},
		{in: "QU\nJD", want: "ABC"},
		{in: "Q U J D", want: "ABC"},
		{in: "QU*JD", want: "ABC"},
		{in: "QQ==QQ==", want: "A\x04\x10"},
		{in: "QUI=Q", want: "AB\x10"},
		{in: "QQ=x=", want: "A\x0c"},
		{in: "QQ=*=", want: "A"},
		{in: "=QUJD", want: "ABC"},
		{in: "QUJD====", want: "ABC"},
		{in: "QU=JD", want: "ABC"},
		{in: "QQ==QUJD", err: true},
		{in: "Q=Q=", err: true},
		{in: "QQ=", err: true},
		{in: "", want: ""},
		{in: "QUI", err: true},
		{in: "Q", err: true},
		{in: "QUJDR", err: true},
		{in: "QUJD\xe9", err: true},
	} {
		got, err := B64Decode(c.in)
		if c.err {
			if err == nil {
				t.Errorf("B64Decode(%q) = %q, want an error", c.in, got)
			}
			continue
		}
		if err != nil || string(got) != c.want {
			t.Errorf("B64Decode(%q) = %q, %v, want %q", c.in, got, err, c.want)
		}
	}
	if _, err := B64Decode("QUI"); !errors.Is(err, ErrIncorrectPadding) {
		t.Errorf("err = %v, want ErrIncorrectPadding", err)
	}
}
