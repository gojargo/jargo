package turn

import (
	"encoding/binary"
	"math"
	"os"
	"testing"
	"testing/synctest"
)

// splitmixGaussian returns n samples of zero-mean Gaussian noise with the given
// standard deviation, from a splitmix64 stream through the Box-Muller
// transform. It is deterministic, so a reference can be computed over exactly
// these samples.
func splitmixGaussian(seed uint64, n int, scale float64) []float64 {
	state := seed
	next := func() float64 {
		state += 0x9E3779B97F4A7C15
		z := state
		z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9
		z = (z ^ (z >> 27)) * 0x94D049BB133111EB
		z ^= z >> 31
		return float64(z>>11) * (1.0 / (1 << 53))
	}
	out := make([]float64, n)
	for i := 0; i < n; i += 2 {
		u1 := 1 - next()
		u2 := next()
		r := math.Sqrt(-2 * math.Log(u1))
		theta := 2 * math.Pi * u2
		out[i] = r * math.Cos(theta) * scale
		if i+1 < n {
			out[i+1] = r * math.Sin(theta) * scale
		}
	}
	return out
}

// speechlike48k is a deterministic 3 second 48 kHz signal with speech-like
// spectral content: a linear chirp from 200 Hz to 4 kHz, a 1 kHz tone and
// low-level white noise. It exercises the converter's filter across the audio
// band.
func speechlike48k() []float32 {
	const (
		rate = 48000
		secs = 3.0
	)
	n := int(secs * rate)
	noise := splitmixGaussian(42, n, 0.02)
	out := make([]float32, n)
	for i := range out {
		t := float64(i) * (secs / float64(n))
		chirp := 0.4 * math.Sin(2*math.Pi*(200.0*t+(4000.0-200.0)*(t*t)/(2*secs)))
		tone := 0.2 * math.Sin(2*math.Pi*1000.0*t)
		out[i] = float32(chirp + tone + noise[i])
	}
	return out
}

// TestResampleToModelRateCloseToVeryHighQuality checks the 48 kHz to 16 kHz
// conversion against a very high quality reference converter (soxr at its VHQ
// setting) on a band-limited speech-like signal. Both line the output up with
// the input and keep the speech band flat, so they agree on the length, and
// what differs comes from the top of the band, where the filters roll off
// differently, and from 16-bit rounding.
//
// The reference is stored as 16-bit PCM; that rounding (at most 1.5e-5) is far
// below the tolerances.
func TestResampleToModelRateCloseToVeryHighQuality(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		raw, err := os.ReadFile("testdata/speechlike_16k_vhq.pcm")
		if err != nil {
			t.Fatal(err)
		}
		want := make([]float32, len(raw)/2)
		for i := range want {
			want[i] = float32(int16(binary.LittleEndian.Uint16(raw[i*2:]))) / 32768
		}

		got, err := resampleToModelRate(speechlike48k(), 48000)
		if err != nil {
			t.Fatalf("resampleToModelRate: %v", err)
		}
		if len(got) != len(want) {
			t.Fatalf("resampled to %d samples, want the reference's %d", len(got), len(want))
		}

		var sumSq, peak float64
		for i := range got {
			d := math.Abs(float64(got[i]) - float64(want[i]))
			sumSq += d * d
			peak = math.Max(peak, d)
		}
		if rms := math.Sqrt(sumSq / float64(len(got))); rms >= 5e-3 {
			t.Errorf("RMS error against the reference = %v, want below 5e-3", rms)
		}
		if peak >= 5e-2 {
			t.Errorf("peak error against the reference = %v, want below 5e-2", peak)
		}
	})
}
