package instance_test

import (
	"testing"

	"github.com/gojargo/jargo/internal/instance"
)

// TestCountIsPerType checks each type is counted on its own, from 0.
func TestCountIsPerType(t *testing.T) {
	for i, want := range []uint64{0, 1, 2} {
		if got := instance.Count("CountedA"); got != want {
			t.Errorf("CountedA #%d: got %d, want %d", i, got, want)
		}
	}
	if got := instance.Count("CountedB"); got != 0 {
		t.Errorf("first CountedB: got %d, want 0", got)
	}
}

// TestIDsAreUnique checks ids are never zero nor reused.
func TestIDsAreUnique(t *testing.T) {
	seen := map[uint64]bool{}
	for range 100 {
		id := instance.ID()
		if id == 0 || seen[id] {
			t.Fatalf("id %d is zero or reused", id)
		}
		seen[id] = true
	}
}

func TestName(t *testing.T) {
	if got := instance.Name("TextFrame", 3); got != "TextFrame#3" {
		t.Errorf("got %q, want TextFrame#3", got)
	}
}
