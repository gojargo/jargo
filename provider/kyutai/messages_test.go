package kyutai

import (
	"encoding/binary"
	"slices"
	"testing"

	"github.com/vmihailenco/msgpack/v5"
)

// claimedList is a message whose one field, a list, claims length numbers and
// holds a single one.
func claimedList(field string, length uint32) []byte {
	b := []byte{0x81, 0xa0 | byte(len(field))}
	b = append(b, field...)
	b = binary.BigEndian.AppendUint32(append(b, 0xdd), length)
	return append(b, 0xca, 0x3f, 0, 0, 0) // 0.5
}

// TestAListIsNotAllocatedAtItsClaimedLength checks that a short message
// claiming a long list is refused without reserving memory for it.
func TestAListIsNotAllocatedAtItsClaimedLength(t *testing.T) {
	t.Parallel()
	const claimed, most = 1 << 24, 64

	var audio audioMsg
	if err := msgpack.Unmarshal(claimedList("pcm", claimed), &audio); err == nil {
		t.Error("a truncated pcm list was accepted")
	}
	if got := cap(audio.PCM); got > most {
		t.Errorf("room was made for %d samples, want at most %d", got, most)
	}

	var step sttMsg
	if err := msgpack.Unmarshal(claimedList("prs", claimed), &step); err == nil {
		t.Error("a truncated prs list was accepted")
	}
	if got := cap(step.Prs); got > most {
		t.Errorf("room was made for %d predictions, want at most %d", got, most)
	}
}

func TestListsDecode(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		sent any
		want []float64
	}{
		"float32": {[]float32{0, 0.5, -0.5}, []float64{0, 0.5, -0.5}},
		"float64": {[]float64{0.1, 0.9}, []float64{0.1, 0.9}},
		"empty":   {[]float64{}, nil},
		"nil":     {nil, nil},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			b, err := msgpack.Marshal(map[string]any{"prs": c.sent, msgTypeKey: "Step"})
			if err != nil {
				t.Fatalf("Marshal: %v", err)
			}
			var m sttMsg
			if err := msgpack.Unmarshal(b, &m); err != nil {
				t.Fatalf("Unmarshal: %v", err)
			}
			if m.Type != "Step" || !slices.Equal(m.Prs, c.want) {
				t.Errorf("message = %+v, want a Step with %v", m, c.want)
			}
		})
	}
}
