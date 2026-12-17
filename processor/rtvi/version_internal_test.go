package rtvi

import "testing"

// Each part of a version is read as Python's int() reads it.
func TestProtocolVersionPartsAreReadAsIntegers(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want [3]int
		ok   bool
	}{
		{"2.1.0", [3]int{2, 1, 0}, true},
		{"+2.1.0", [3]int{2, 1, 0}, true},
		{" 2.1.0 ", [3]int{2, 1, 0}, true},
		{"2.1_0.0", [3]int{2, 10, 0}, true},
		{"2.1", [3]int{}, false},
		{"2.x.0", [3]int{}, false},
		{"2..0", [3]int{}, false},
		{"2.1.0.0", [3]int{}, false},
	} {
		got, ok := parseProtocolVersion(tc.in)
		if got != tc.want || ok != tc.ok {
			t.Errorf("parseProtocolVersion(%q) = %v, %v; want %v, %v", tc.in, got, ok, tc.want, tc.ok)
		}
	}
}

// A refusal with an empty reason is still a refusal.
func TestAnEmptyErrorIsAnErrorResponse(t *testing.T) {
	msg := NewClientMessageFrame("cm", "get-weather", nil)
	got, ok := serverMessageFor(NewServerErrorResponseFrame(msg, ""))
	if !ok || got.Type != TypeErrorResponse {
		t.Fatalf("sent %+v, want an error-response", got)
	}
	if d, _ := got.Data.(ErrorResponseData); d.Error != "" {
		t.Errorf("error = %q, want empty", d.Error)
	}
	if got, _ := serverMessageFor(NewServerResponseFrame(msg, nil)); got.Type != TypeServerResponse {
		t.Errorf("an answer was sent as %s, want server-response", got.Type)
	}
}
