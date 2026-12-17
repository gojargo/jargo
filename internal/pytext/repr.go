package pytext

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/gojargo/jargo/internal/ordered"
)

// Str is Python's str(v) for a JSON-like value: a string as itself, anything
// else as Repr writes it.
func Str(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	return Repr(v)
}

// Repr is Python's repr(v) for a JSON-like value: None, True and False, a float
// as Python writes it (2.0, 1e-07), a string quoted, a list in brackets and a
// dict in braces. An ordered.Object is a dict in its own order; a Go map is a
// dict in key order, having no order of its own. Anything else is written as
// fmt.Sprint writes it.
func Repr(v any) string {
	var b strings.Builder
	writeRepr(&b, v)
	return b.String()
}

func writeRepr(b *strings.Builder, v any) {
	switch x := v.(type) {
	case nil:
		b.WriteString("None")
	case bool:
		if x {
			b.WriteString("True")
		} else {
			b.WriteString("False")
		}
	case string:
		b.WriteString(quote(x))
	case float64:
		b.WriteString(Float(x))
	case float32:
		b.WriteString(Float(float64(x)))
	case json.Number:
		b.WriteString(x.String())
	case ordered.Object:
		b.WriteByte('{')
		for i, f := range x {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString(quote(f.Key))
			b.WriteString(": ")
			writeRepr(b, f.Value)
		}
		b.WriteByte('}')
	default:
		writeReflected(b, v)
	}
}

func writeReflected(b *strings.Builder, v any) {
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Pointer, reflect.Interface:
		if rv.IsNil() {
			b.WriteString("None")
			return
		}
		writeRepr(b, rv.Elem().Interface())
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		b.WriteString(strconv.FormatInt(rv.Int(), 10))
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		b.WriteString(strconv.FormatUint(rv.Uint(), 10))
	case reflect.Slice, reflect.Array:
		if rv.Kind() == reflect.Slice && rv.IsNil() {
			b.WriteString("[]")
			return
		}
		b.WriteByte('[')
		for i := range rv.Len() {
			if i > 0 {
				b.WriteString(", ")
			}
			writeRepr(b, rv.Index(i).Interface())
		}
		b.WriteByte(']')
	case reflect.Map:
		keys := rv.MapKeys()
		slices.SortFunc(keys, func(a, c reflect.Value) int {
			return strings.Compare(fmt.Sprint(a.Interface()), fmt.Sprint(c.Interface()))
		})
		b.WriteByte('{')
		for i, k := range keys {
			if i > 0 {
				b.WriteString(", ")
			}
			writeRepr(b, k.Interface())
			b.WriteString(": ")
			writeRepr(b, rv.MapIndex(k).Interface())
		}
		b.WriteByte('}')
	case reflect.String:
		b.WriteString(quote(rv.String()))
	default:
		fmt.Fprint(b, v)
	}
}

// Float is Python's repr of a float: the shortest digits that read back as f,
// written plainly from 1e-4 up to 1e16 with at least one decimal, and in
// exponent form outside it.
func Float(f float64) string {
	switch {
	case math.IsInf(f, 1):
		return "inf"
	case math.IsInf(f, -1):
		return "-inf"
	case math.IsNaN(f):
		return "nan"
	}
	sci := strconv.FormatFloat(f, 'e', -1, 64)
	mantissa, expText, _ := strings.Cut(sci, "e")
	exp, _ := strconv.Atoi(expText)
	if exp < -4 || exp >= 16 {
		sign := "+"
		if exp < 0 {
			sign, exp = "-", -exp
		}
		return fmt.Sprintf("%se%s%02d", mantissa, sign, exp)
	}
	s := strconv.FormatFloat(f, 'f', -1, 64)
	if !strings.Contains(s, ".") {
		s += ".0"
	}
	return s
}

// quote is Python's repr of a string: in single quotes unless the string holds
// a single quote and no double quote, with backslashes, the quote, and the
// characters Python does not print escaped.
func quote(s string) string {
	q := byte('\'')
	if strings.Contains(s, "'") && !strings.Contains(s, `"`) {
		q = '"'
	}
	var b strings.Builder
	b.WriteByte(q)
	for _, r := range s {
		switch {
		case r == '\\':
			b.WriteString(`\\`)
		case r == rune(q):
			b.WriteByte('\\')
			b.WriteRune(r)
		case r == '\n':
			b.WriteString(`\n`)
		case r == '\r':
			b.WriteString(`\r`)
		case r == '\t':
			b.WriteString(`\t`)
		case r == utf8.RuneError:
			b.WriteString(`�`)
		case r == ' ' || unicode.IsPrint(r):
			b.WriteRune(r)
		case r < 0x100:
			fmt.Fprintf(&b, `\x%02x`, r)
		case r < 0x10000:
			fmt.Fprintf(&b, `\u%04x`, r)
		default:
			fmt.Fprintf(&b, `\U%08x`, r)
		}
	}
	b.WriteByte(q)
	return b.String()
}

// Loads decodes a JSON document as Python's json.loads does: an object as an
// ordered.Object, keeping its keys in order with a repeated key's last value
// in its first place; a number with a fraction or an exponent as a float64
// (infinite when it overflows); any other number as a json.Number holding the
// int as Python writes it; arrays as []any.
func Loads(raw []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	v, err := loadValue(dec)
	if err != nil {
		return nil, err
	}
	if _, err := dec.Token(); err == nil {
		return nil, errExtraValue
	}
	return v, nil
}

func loadValue(dec *json.Decoder) (any, error) {
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	switch t := tok.(type) {
	case json.Delim:
		if t == '[' {
			list := []any{}
			for dec.More() {
				v, err := loadValue(dec)
				if err != nil {
					return nil, err
				}
				list = append(list, v)
			}
			_, err := dec.Token()
			return list, err
		}
		obj := ordered.Object{}
		for dec.More() {
			key, err := dec.Token()
			if err != nil {
				return nil, err
			}
			v, err := loadValue(dec)
			if err != nil {
				return nil, err
			}
			obj.Set(key.(string), v) //nolint:forcetypeassert // an object key is always a string
		}
		_, err := dec.Token()
		return obj, err
	case json.Number:
		if strings.ContainsAny(t.String(), ".eE") {
			f, _ := strconv.ParseFloat(t.String(), 64)
			return f, nil
		}
		// An int as Python writes it: "-0" is 0.
		n, _ := new(big.Int).SetString(t.String(), 10)
		return json.Number(n.String()), nil
	default:
		return t, nil
	}
}

// Truthy is Python's bool(v) for a value Loads decoded: false for None,
// False, zero, and an empty string, list or object.
func Truthy(v any) bool {
	switch x := v.(type) {
	case nil:
		return false
	case bool:
		return x
	case float64:
		return x != 0
	case json.Number:
		return strings.TrimLeft(strings.TrimPrefix(x.String(), "-"), "0") != ""
	case string:
		return x != ""
	case []any:
		return len(x) > 0
	case ordered.Object:
		return len(x) > 0
	default:
		return true
	}
}

// errExtraValue reports a JSON document holding more than one value.
var errExtraValue = errors.New("pytext: more than one JSON value")

// Dumps rewrites a JSON document as Python's json.dumps(json.loads(raw),
// ensure_ascii=False) writes it: keys in their order, ", " and ": " between
// items, a number with a fraction or an exponent as a float.
func Dumps(raw []byte) (string, error) {
	return dumps(raw, false)
}

// DumpsASCII rewrites a JSON document as Python's json.dumps(json.loads(raw))
// writes it by default: as Dumps does, with every character outside printable
// ASCII escaped as well.
func DumpsASCII(raw []byte) (string, error) {
	return dumps(raw, true)
}

// DumpsIndentASCII rewrites a JSON document as Python's
// json.dumps(json.loads(raw), indent=indent) writes it: as DumpsASCII does,
// with each item of a non-empty object or array on a line of its own,
// indented by indent spaces a level, and "," after an item rather than ", ".
func DumpsIndentASCII(raw []byte, indent int) (string, error) {
	return dumpsWith(raw, dumpStyle{ascii: true, indent: strings.Repeat(" ", indent), pretty: true})
}

// dumpStyle is how json.dumps is called: ensure_ascii, and indent when pretty.
type dumpStyle struct {
	ascii  bool
	pretty bool
	indent string
}

func dumps(raw []byte, ascii bool) (string, error) {
	return dumpsWith(raw, dumpStyle{ascii: ascii})
}

func dumpsWith(raw []byte, style dumpStyle) (string, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var b strings.Builder
	if err := dumpValue(&b, dec, style, 0); err != nil {
		return "", err
	}
	if _, err := dec.Token(); err == nil {
		return "", errExtraValue
	}
	return b.String(), nil
}

func dumpValue(b *strings.Builder, dec *json.Decoder, style dumpStyle, level int) error {
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	switch t := tok.(type) {
	case json.Delim:
		return dumpContainer(b, dec, t, style, level)
	case string:
		b.WriteString(dumpString(t, style.ascii))
	case json.Number:
		if strings.ContainsAny(t.String(), ".eE") {
			f, err := t.Float64()
			if err != nil {
				return err
			}
			b.WriteString(Float(f))
		} else {
			b.WriteString(t.String())
		}
	case bool:
		b.WriteString(strconv.FormatBool(t))
	case nil:
		b.WriteString("null")
	}
	return nil
}

// dumpContainer writes the object or array that open starts, at level deep.
// Indented, an empty one is written as "{}" or "[]", as json.dumps writes it.
func dumpContainer(b *strings.Builder, dec *json.Decoder, open json.Delim, style dumpStyle, level int) error {
	closing := json.Delim('}')
	if open == '[' {
		closing = ']'
	}
	b.WriteRune(rune(open))
	newline := func(level int) {
		b.WriteByte('\n')
		b.WriteString(strings.Repeat(style.indent, level))
	}
	i := 0
	for ; dec.More(); i++ {
		switch {
		case style.pretty && i > 0:
			b.WriteByte(',')
			newline(level + 1)
		case style.pretty:
			newline(level + 1)
		case i > 0:
			b.WriteString(", ")
		}
		if open == '{' {
			key, err := dec.Token()
			if err != nil {
				return err
			}
			b.WriteString(dumpString(key.(string), style.ascii)) //nolint:forcetypeassert // an object key is always a string
			b.WriteString(": ")
		}
		if err := dumpValue(b, dec, style, level+1); err != nil {
			return err
		}
	}
	if _, err := dec.Token(); err != nil {
		return err
	}
	if style.pretty && i > 0 {
		newline(level)
	}
	b.WriteRune(rune(closing))
	return nil
}

// dumpString is a JSON string as json.dumps writes it. Without ascii (as with
// ensure_ascii=False) only the quote, the backslash and control characters are
// escaped; with it, every character outside printable ASCII is too, beyond the
// basic plane as a surrogate pair.
func dumpString(s string, ascii bool) string {
	var b strings.Builder
	b.WriteByte('"')
	for _, r := range s {
		if esc, ok := shortEscapes[r]; ok {
			b.WriteString(esc)
			continue
		}
		switch {
		case r < 0x20, ascii && r >= 0x7f && r <= 0xffff:
			fmt.Fprintf(&b, `\u%04x`, r)
		case ascii && r > 0xffff:
			hi, lo := utf16.EncodeRune(r)
			fmt.Fprintf(&b, `\u%04x\u%04x`, hi, lo)
		default:
			b.WriteRune(r)
		}
	}
	b.WriteByte('"')
	return b.String()
}

// shortEscapes are the characters json.dumps writes as a two-character escape.
var shortEscapes = map[rune]string{ //nolint:gochecknoglobals // a constant table
	'"':  `\"`,
	'\\': `\\`,
	'\n': `\n`,
	'\r': `\r`,
	'\t': `\t`,
	'\b': `\b`,
	'\f': `\f`,
}
