package pytext

import "testing"

// TestDumpsASCII checks the default json.dumps form: keys in their order,
// Python's separators, and every character outside printable ASCII escaped, a
// character beyond the basic plane as a surrogate pair.
func TestDumpsASCII(t *testing.T) {
	t.Parallel()
	in := "{\"type\":\"object\",\"properties\":{\"q\":{\"type\":\"string\",\"description\":" +
		"\"caf\u00e9 <b>& \U0001F600 \x7f\"}},\"required\":[\"q\"]}"
	got, err := DumpsASCII([]byte(in))
	if err != nil {
		t.Fatal(err)
	}
	const want = "{\"type\": \"object\", \"properties\": {\"q\": {\"type\": \"string\", " +
		"\"description\": \"caf\\u00e9 <b>& \\ud83d\\ude00 \\u007f\"}}, \"required\": [\"q\"]}"
	if got != want {
		t.Errorf("DumpsASCII = %s, want %s", got, want)
	}
}
