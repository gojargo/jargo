// Package jsonmsg reads a JSON message decoded into Go values the way the
// telephony wire formats are read: a field that is absent reads as empty, and
// a field of another kind than the format sends is an error.
package jsonmsg

import (
	"encoding/json"
	"fmt"
)

// Object returns the object m holds under key, or an empty one when m holds
// nothing there. It fails with malformed when key holds anything but an object,
// null included.
func Object(m map[string]any, key string, malformed error) (map[string]any, error) {
	v, present := m[key]
	if !present {
		return map[string]any{}, nil
	}
	o, ok := v.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("%w: %q is a %T, not an object", malformed, key, v)
	}
	return o, nil
}

// Truthy reports whether a decoded JSON value is anything but null, false,
// zero or empty. A number decoded as a json.Number is read by its value.
func Truthy(v any) bool {
	switch x := v.(type) {
	case nil:
		return false
	case bool:
		return x
	case float64:
		return x != 0
	case json.Number:
		f, err := x.Float64()
		return err != nil || f != 0
	case string:
		return x != ""
	case []any:
		return len(x) > 0
	case map[string]any:
		return len(x) > 0
	default:
		return true
	}
}
