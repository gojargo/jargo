package jsonmsg_test

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/gojargo/jargo/internal/jsonmsg"
)

var errMalformed = errors.New("malformed")

func decode(t *testing.T, s string) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal([]byte(s), &m); err != nil {
		t.Fatal(err)
	}
	return m
}

func TestObject(t *testing.T) {
	t.Parallel()
	m := decode(t, `{"media":{"payload":"x"},"null":null,"text":"x","list":[]}`)

	if o, err := jsonmsg.Object(m, "media", errMalformed); err != nil || o["payload"] != "x" {
		t.Errorf("Object(media) = %v, %v; want the object", o, err)
	}
	if o, err := jsonmsg.Object(m, "absent", errMalformed); err != nil || o == nil || len(o) != 0 {
		t.Errorf("Object(absent) = %v, %v; want an empty object", o, err)
	}
	for _, key := range []string{"null", "text", "list"} {
		if _, err := jsonmsg.Object(m, key, errMalformed); !errors.Is(err, errMalformed) {
			t.Errorf("Object(%s) = %v, want the malformed error", key, err)
		}
	}
}

func TestTruthy(t *testing.T) {
	t.Parallel()
	m := decode(t, `{"null":null,"false":false,"zero":0,"empty":"","none":[],"nothing":{},`+
		`"true":true,"one":1,"text":"x","list":[0],"object":{"k":0}}`)
	for _, key := range []string{"null", "false", "zero", "empty", "none", "nothing", "absent"} {
		if jsonmsg.Truthy(m[key]) {
			t.Errorf("Truthy(%s) = true, want false", key)
		}
	}
	for _, key := range []string{"true", "one", "text", "list", "object"} {
		if !jsonmsg.Truthy(m[key]) {
			t.Errorf("Truthy(%s) = false, want true", key)
		}
	}
}

func TestTruthyReadsAJSONNumberByItsValue(t *testing.T) {
	t.Parallel()
	for _, n := range []json.Number{"0", "-0", "0.0", "0e5"} {
		if jsonmsg.Truthy(n) {
			t.Errorf("Truthy(%s) = true, want false", n)
		}
	}
	for _, n := range []json.Number{"1", "-1", "0.5", "1e-3"} {
		if !jsonmsg.Truthy(n) {
			t.Errorf("Truthy(%s) = false, want true", n)
		}
	}
}
