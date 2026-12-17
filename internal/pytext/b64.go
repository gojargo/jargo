package pytext

import (
	"errors"
	"fmt"
)

// The errors B64Decode reports, worded as Python words them.
//
//nolint:gochecknoglobals // sentinel errors
var (
	// ErrIncorrectPadding is base64 whose last group of data characters is
	// not completed by padding.
	ErrIncorrectPadding = errors.New("incorrect padding")
	// ErrNonASCII is base64 text holding a byte outside ASCII.
	ErrNonASCII = errors.New("string argument should contain only ASCII characters")
	// ErrDataLength is base64 with one data character more than a multiple of
	// four, which no input encodes to.
	ErrDataLength = errors.New("invalid base64-encoded string")
)

// b64Alphabet maps a byte of the standard base64 alphabet to its value, and
// every other byte to 0xff.
var b64Alphabet = func() [256]byte { //nolint:gochecknoglobals // a constant table
	var t [256]byte
	for i := range t {
		t[i] = 0xff
	}
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
	for i := range len(alphabet) {
		t[alphabet[i]] = byte(i)
	}
	return t
}()

// B64Decode decodes standard base64 as Python's base64.b64decode does without
// validation (CPython 3.14): a byte outside the alphabet (a line break, a
// space) is skipped, and so is padding anywhere but at the end of the data. A
// last group of data characters left incomplete and not completed by padding is
// an error, as is a byte outside ASCII.
func B64Decode(s string) ([]byte, error) {
	out := make([]byte, 0, (len(s)+3)/4*3)
	var left byte
	quad, pads := 0, 0
	for i := range len(s) {
		c := s[i]
		if c >= 0x80 {
			return nil, ErrNonASCII
		}
		if c == '=' {
			pads++
			continue
		}
		v := b64Alphabet[c]
		if v == 0xff {
			continue
		}
		pads = 0
		switch quad {
		case 0:
			quad, left = 1, v
		case 1:
			quad = 2
			out = append(out, left<<2|v>>4)
			left = v & 0x0f
		case 2:
			quad = 3
			out = append(out, left<<4|v>>2)
			left = v & 0x03
		case 3:
			quad = 0
			out = append(out, left<<6|v)
			left = 0
		}
	}
	if quad == 1 {
		return nil, fmt.Errorf("%w: number of data characters (%d) cannot be 1 more than a multiple of 4",
			ErrDataLength, len(out)/3*4+1)
	}
	if quad != 0 && quad+pads < 4 {
		return nil, ErrIncorrectPadding
	}
	return out, nil
}
