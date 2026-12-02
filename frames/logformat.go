package frames

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"github.com/gojargo/jargo/internal/timeutil"
)

// The String methods of the frames render their fields one way across the
// framework, so a frame logged by one component reads the same as when logged
// by another: an unset value as None, a flag as True or False, and a value of
// any type with its strings quoted inside lists and maps, so a list of one
// string is told apart from the string itself.

// none is how a String method renders a field left unset.
const none = "None"

// formatPTS renders a frame's presentation timestamp as H:MM:SS.ffffff, or None
// when it is unset or zero.
func formatPTS(f Frame) string {
	if pts, ok := f.Base().PTS(); ok && pts != 0 {
		return timeutil.NanosecondsToString(pts)
	}
	return none
}

// orNone renders an optional string field, None when it is empty.
func orNone(s string) string {
	if s == "" {
		return none
	}
	return s
}

// speakerString renders a transcription's speaker, None when it has none.
func speakerString(s *TranscriptionSpeaker) string {
	if s == nil {
		return none
	}
	return s.String()
}

// boolString renders a flag.
func boolString(b bool) string {
	if b {
		return "True"
	}
	return "False"
}

// valueString renders a field that may hold a value of any type: a string as
// itself, nil as None, anything else as valueRepr does.
func valueString(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case json.RawMessage:
		return jsonString(x)
	case fmt.Stringer:
		if isNil(x) {
			return none
		}
		return x.String()
	case error:
		if isNil(x) {
			return none
		}
		return x.Error()
	}
	return valueRepr(v)
}

// isNil reports whether v is nil, or a nil pointer, map, slice or func.
func isNil(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Func, reflect.Interface, reflect.Chan:
		return rv.IsNil()
	default:
		return false
	}
}

// valueRepr renders v as it reads inside a list or map: strings quoted, bytes
// as a b'...' literal, lists in brackets, maps in braces with their keys
// sorted.
func valueRepr(v any) string {
	if s, ok := typedRepr(v); ok {
		return s
	}
	return kindRepr(v)
}

// typedRepr renders the types valueRepr knows by name, reporting false for any
// other.
func typedRepr(v any) (string, bool) {
	switch x := v.(type) {
	case nil:
		return none, true
	case bool:
		return boolString(x), true
	case string:
		return stringRepr(x), true
	case []byte:
		return bytesRepr(x), true
	case json.RawMessage:
		return jsonString(x), true
	case json.Number:
		return numberRepr(x), true
	case float32:
		return floatRepr(float64(x)), true
	case float64:
		return floatRepr(x), true
	case fmt.Stringer:
		if isNil(x) {
			return none, true
		}
		return x.String(), true
	case error:
		if isNil(x) {
			return none, true
		}
		return x.Error(), true
	}
	return "", false
}

// kindRepr renders v by its kind: what it points to, its items, or its value.
func kindRepr(v any) string {
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Pointer, reflect.Interface:
		if rv.IsNil() {
			return none
		}
		return valueRepr(rv.Elem().Interface())
	case reflect.Slice, reflect.Array:
		if rv.Kind() == reflect.Slice && rv.IsNil() {
			return none
		}
		items := make([]string, rv.Len())
		for i := range rv.Len() {
			items[i] = valueRepr(rv.Index(i).Interface())
		}
		return "[" + strings.Join(items, ", ") + "]"
	case reflect.Map:
		if rv.IsNil() {
			return none
		}
		items := make([]string, 0, rv.Len())
		for _, k := range rv.MapKeys() {
			items = append(items, valueRepr(k.Interface())+": "+valueRepr(rv.MapIndex(k).Interface()))
		}
		slices.Sort(items)
		return "{" + strings.Join(items, ", ") + "}"
	case reflect.String:
		return stringRepr(rv.String())
	case reflect.Bool:
		return boolString(rv.Bool())
	case reflect.Float32, reflect.Float64:
		return floatRepr(rv.Float())
	default:
		return fmt.Sprint(v)
	}
}

// stringRepr quotes s: in single quotes unless it holds a single quote and no
// double one, with backslashes, the quote and unprintable characters escaped.
func stringRepr(s string) string {
	quote := '\''
	if strings.ContainsRune(s, '\'') && !strings.ContainsRune(s, '"') {
		quote = '"'
	}
	var b strings.Builder
	b.WriteRune(quote)
	for _, r := range s {
		switch {
		case r == quote || r == '\\':
			b.WriteByte('\\')
			b.WriteRune(r)
		case r == '\n':
			b.WriteString(`\n`)
		case r == '\r':
			b.WriteString(`\r`)
		case r == '\t':
			b.WriteString(`\t`)
		case unicode.IsPrint(r):
			b.WriteRune(r)
		case r < 0x100:
			fmt.Fprintf(&b, `\x%02x`, r)
		case r < 0x10000:
			fmt.Fprintf(&b, `\u%04x`, r)
		default:
			fmt.Fprintf(&b, `\U%08x`, r)
		}
	}
	b.WriteRune(quote)
	return b.String()
}

// bytesRepr renders raw bytes as a b” literal: printable ASCII as itself,
// every other byte escaped.
func bytesRepr(p []byte) string {
	quote := byte('\'')
	if bytes.IndexByte(p, '\'') >= 0 && bytes.IndexByte(p, '"') < 0 {
		quote = '"'
	}
	var b strings.Builder
	b.WriteString("b")
	b.WriteByte(quote)
	for _, c := range p {
		switch {
		case c == quote || c == '\\':
			b.WriteByte('\\')
			b.WriteByte(c)
		case c == '\n':
			b.WriteString(`\n`)
		case c == '\r':
			b.WriteString(`\r`)
		case c == '\t':
			b.WriteString(`\t`)
		case c >= 0x20 && c < 0x7f:
			b.WriteByte(c)
		default:
			fmt.Fprintf(&b, `\x%02x`, c)
		}
	}
	b.WriteByte(quote)
	return b.String()
}

// floatRepr renders f with the fewest digits that read back as f, always with
// a decimal point or an exponent so it reads as a float, the exponent used
// below 1e-4 and from 1e16.
func floatRepr(f float64) string {
	switch {
	case math.IsNaN(f):
		return "nan"
	case math.IsInf(f, 1):
		return "inf"
	case math.IsInf(f, -1):
		return "-inf"
	}
	sci := strconv.FormatFloat(f, 'e', -1, 64)
	_, exp, _ := strings.Cut(sci, "e")
	if e, err := strconv.Atoi(exp); err == nil && (e < -4 || e >= 16) {
		return sci
	}
	s := strconv.FormatFloat(f, 'f', -1, 64)
	if !strings.ContainsAny(s, ".") {
		s += ".0"
	}
	return s
}

// numberRepr renders a JSON number: as an integer when it is written as one,
// otherwise as a float.
func numberRepr(n json.Number) string {
	if !strings.ContainsAny(string(n), ".eE") {
		if i, err := n.Int64(); err == nil {
			return strconv.FormatInt(i, 10)
		}
		return string(n)
	}
	if f, err := n.Float64(); err == nil {
		return floatRepr(f)
	}
	return string(n)
}

// jsonString renders a JSON payload as the value it holds, its objects' keys
// in the order they were written, and a top-level string as itself. A payload
// that is not JSON renders as its text.
func jsonString(p []byte) string {
	dec := json.NewDecoder(bytes.NewReader(p))
	dec.UseNumber()
	s, top, err := jsonRepr(dec)
	if err != nil || dec.More() {
		return string(p)
	}
	if str, ok := top.(string); ok {
		return str
	}
	return s
}

// errUnexpectedDelim is a closing delimiter where a value should start, which
// leaves the payload to render as its text.
var errUnexpectedDelim = errors.New("frames: unexpected JSON delimiter")

// jsonRepr reads the next JSON value from dec and renders it as valueRepr
// would, returning the token too when the value is a scalar.
func jsonRepr(dec *json.Decoder) (string, json.Token, error) {
	tok, err := dec.Token()
	if err != nil {
		return "", nil, err
	}
	switch t := tok.(type) {
	case json.Delim:
		switch t {
		case '[':
			var items []string
			for dec.More() {
				item, _, err := jsonRepr(dec)
				if err != nil {
					return "", nil, err
				}
				items = append(items, item)
			}
			if _, err := dec.Token(); err != nil {
				return "", nil, err
			}
			return "[" + strings.Join(items, ", ") + "]", nil, nil
		case '{':
			var items []string
			for dec.More() {
				key, err := dec.Token()
				if err != nil {
					return "", nil, err
				}
				value, _, err := jsonRepr(dec)
				if err != nil {
					return "", nil, err
				}
				items = append(items, valueRepr(key)+": "+value)
			}
			if _, err := dec.Token(); err != nil {
				return "", nil, err
			}
			return "{" + strings.Join(items, ", ") + "}", nil, nil
		default:
			return "", nil, errUnexpectedDelim
		}
	default:
		return valueRepr(tok), tok, nil
	}
}
