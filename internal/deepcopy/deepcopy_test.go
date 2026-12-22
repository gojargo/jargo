package deepcopy_test

import (
	"reflect"
	"testing"

	"github.com/gojargo/jargo/internal/deepcopy"
)

type block struct {
	Text string
	Next *block
}

type message struct {
	Parts []map[string]string
	Block *block
	Bytes []byte
}

func TestOfSharesNothingWithTheOriginal(t *testing.T) {
	t.Parallel()

	held := func() message {
		return message{
			Parts: []map[string]string{{"text": "old"}},
			Block: &block{Text: "old"},
			Bytes: []byte("old"),
		}
	}
	original := held()
	// Behind an interface, as a value read from JSON or a provider's is.
	c, ok := deepcopy.Of[any](original).(message)
	if !ok || !reflect.DeepEqual(c, original) {
		t.Fatalf("copy = %v, want %v", c, original)
	}

	c.Parts[0]["text"] = "new"
	c.Block.Text = "new"
	c.Bytes[0] = 'X'
	if !reflect.DeepEqual(original, held()) {
		t.Errorf("original = %v, want it unchanged", original)
	}
}

func TestOfEndsOnACycle(t *testing.T) {
	t.Parallel()

	b := &block{Text: "loop"}
	b.Next = b
	c := deepcopy.Of(b)
	if c == b || c.Next != c {
		t.Errorf("copy = %p with next %p, want a copy pointing at itself", c, c.Next)
	}
}

func TestOfANilInterfaceIsNil(t *testing.T) {
	t.Parallel()

	if got := deepcopy.Of[any](nil); got != nil {
		t.Errorf("copy = %v, want nil", got)
	}
}
