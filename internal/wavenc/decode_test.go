package wavenc_test

import (
	"encoding/binary"
	"errors"
	"testing"

	"github.com/gojargo/jargo/internal/wavenc"
)

// Decode reads back what Encode wrote: the samples, the channel count and the
// sample rate.
func TestDecodeReadsWhatEncodeWrote(t *testing.T) {
	want := []int16{1, -2, 3000, -32768, 32767, 0}
	pcm := make([]byte, 2*len(want))
	for i, v := range want {
		binary.LittleEndian.PutUint16(pcm[2*i:], uint16(v))
	}

	got, channels, rate, err := wavenc.Decode(wavenc.Encode(pcm, 24000, 2))
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if channels != 2 || rate != 24000 {
		t.Errorf("channels, rate = %d, %d, want 2, 24000", channels, rate)
	}
	if len(got) != len(want) {
		t.Fatalf("samples = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("samples = %v, want %v", got, want)
		}
	}
}

func TestDecodeRefusesWhatIsNotWAV(t *testing.T) {
	if _, _, _, err := wavenc.Decode([]byte("ID3 not a wav file")); !errors.Is(err, wavenc.ErrNotWAV) {
		t.Errorf("err = %v, want ErrNotWAV", err)
	}
}
