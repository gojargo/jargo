package onset

import (
	"bytes"
	"encoding/binary"
	"math"
	"testing"
)

// pcm builds little-endian 16-bit mono PCM from normalized samples.
func pcm(samples []float64) []byte {
	out := make([]byte, len(samples)*2)
	for i, s := range samples {
		binary.LittleEndian.PutUint16(out[2*i:], uint16(int16(s*32767)))
	}
	return out
}

// tone appends n samples of a sine at freq/amp to dst.
func tone(dst []float64, n, sampleRate int, freq, amp float64) []float64 {
	for i := range n {
		dst = append(dst, amp*math.Sin(2*math.Pi*freq*float64(i)/float64(sampleRate)))
	}
	return dst
}

func TestDetectLeadingSilence(t *testing.T) {
	const rate = 16000
	silence := 1600 // 100 ms
	var sig []float64
	sig = append(sig, make([]float64, silence)...)
	sig = tone(sig, rate/2, rate, 440, 0.3) // 500 ms of speech-level tone

	got := Detect(pcm(sig), rate, 1)
	if got < 0 {
		t.Fatalf("expected an onset, got none")
	}
	// Onset should land near the silence/tone boundary, within one analysis
	// window's slack on either side.
	if got < silence-160 || got > silence+320 {
		t.Fatalf("onset = %d samples, want ~%d (%.0f ms off)", got, silence,
			float64(got-silence)/rate*1000)
	}
}

func TestDetectAllSilence(t *testing.T) {
	if got := Detect(pcm(make([]float64, 16000)), 16000, 1); got != -1 {
		t.Fatalf("all-silence onset = %d, want -1", got)
	}
}

func TestDetectEmptyAndTooShort(t *testing.T) {
	if got := Detect(nil, 16000, 1); got != -1 {
		t.Fatalf("empty onset = %d, want -1", got)
	}
	// Fewer samples than one analysis window.
	if got := Detect(pcm(make([]float64, 10)), 16000, 1); got != -1 {
		t.Fatalf("too-short onset = %d, want -1", got)
	}
}

func TestDetectImmediateSpeech(t *testing.T) {
	// No leading silence: onset should be at (or very near) zero.
	sig := tone(nil, 16000/2, 16000, 440, 0.3)
	got := Detect(pcm(sig), 16000, 1)
	if got < 0 || got > 160 {
		t.Fatalf("immediate-speech onset = %d, want ~0", got)
	}
}

// silence appends n silent samples to dst.
func silence(dst []float64, n int) []float64 {
	return append(dst, make([]float64, n)...)
}

// blip appends one sample at a realistic noise-floor level, the shape of the
// stray sample a TTS service can leave in its leading padding.
func blip(dst []float64) []float64 {
	return append(dst, 2370.0/32768.0)
}

// TestDetectRejectsAnIsolatedBlip covers the reason detection works on energy
// rather than on how loud any one sample is. A lone sample at the noise floor
// averages out across its window, so it never reads as the response starting.
func TestDetectRejectsAnIsolatedBlip(t *testing.T) {
	const rate = 16000
	var sig []float64
	sig = silence(sig, rate/5) // 200 ms
	sig = blip(sig)
	sig = silence(sig, rate/5)

	if got := Detect(pcm(sig), rate, 1); got != -1 {
		t.Errorf("a single noise-floor sample was heard as the response starting at %d, want none", got)
	}
}

// TestDetectRejectsABriefLoudBurst covers the other half of that rejection. A
// transient can be loud enough to clear the gate and still not be speech, so the
// energy has to hold above it for minVoicedMs before an onset counts.
func TestDetectRejectsABriefLoudBurst(t *testing.T) {
	const rate = 16000
	var sig []float64
	sig = silence(sig, rate/5)
	sig = tone(sig, rate/100, rate, 220, 8000.0/32768.0) // 10 ms, well under the minimum
	sig = silence(sig, rate/5)

	if got := Detect(pcm(sig), rate, 1); got != -1 {
		t.Errorf("a 10 ms burst was heard as the response starting at %d, want none", got)
	}
}

// TestDetectLocksOntoSpeechAfterABlip covers the two together: a blip early in
// the padding must not anchor the measurement, so the onset reported is the
// sustained audio that follows it rather than the noise that came first.
func TestDetectLocksOntoSpeechAfterABlip(t *testing.T) {
	const rate = 16000
	var sig []float64
	sig = silence(sig, rate/10) // 100 ms
	sig = blip(sig)
	sig = silence(sig, rate*15/100) // 150 ms, so the tone starts at ~250 ms
	sig = tone(sig, rate*3/10, rate, 220, 5000.0/32768.0)

	const wantAt = rate * 25 / 100 // 250 ms
	got := Detect(pcm(sig), rate, 1)
	if got < 0 {
		t.Fatal("expected an onset at the sustained tone, got none")
	}
	// 20 ms of slack is allowed here.
	if slack := rate * 2 / 100; got < wantAt-slack || got > wantAt+slack {
		t.Errorf("onset = %d samples (%.0f ms), want ~%d (250 ms): the blip anchored the measurement",
			got, float64(got)/rate*1000, wantAt)
	}
}

// TestDetectStereo covers interleaved input, which is downmixed before anything
// is measured. Reading a stereo buffer as mono would halve every position.
func TestDetectStereo(t *testing.T) {
	const rate = 16000
	var mono []float64
	mono = silence(mono, rate/10) // 100 ms
	mono = tone(mono, rate*3/10, rate, 220, 5000.0/32768.0)

	// Both channels carry the same signal, so the downmix reproduces it.
	stereo := make([]float64, 0, len(mono)*2)
	for _, s := range mono {
		stereo = append(stereo, s, s)
	}

	const wantAt = rate / 10
	got := Detect(pcm(stereo), rate, 2)
	if got < 0 {
		t.Fatal("expected an onset in the stereo buffer, got none")
	}
	if slack := rate * 2 / 100; got < wantAt-slack || got > wantAt+slack {
		t.Errorf("onset = %d samples (%.0f ms), want ~%d (100 ms): the channels were not downmixed",
			got, float64(got)/rate*1000, wantAt)
	}
}

func TestDetectToleratesPartialTrailingSample(t *testing.T) {
	silence := bytes.Repeat([]byte{0x00, 0x00}, 1600)
	speech := bytes.Repeat([]byte{0x00, 0x40, 0x00, 0xc0}, 1600)
	sig := append(append(append([]byte(nil), silence...), speech...), 0x01)

	if got := Detect(sig, 16000, 1); got < 0 {
		t.Fatal("expected an onset despite the partial trailing sample")
	}
}

// TestRoundPosRoundsHalfToEven pins how window and hop lengths are rounded: a
// value exactly halfway between two integers goes to the even one, so 22050 Hz
// gets a 220-sample window for the default 10 ms frame, not 221.
func TestRoundPosRoundsHalfToEven(t *testing.T) {
	for _, tt := range []struct {
		in   float64
		want int
	}{
		{220.5, 220},
		{221.5, 222},
		{22.05, 22},
		{2.5, 2},
		{0.5, 1}, // rounds to 0, then clamped to at least 1
		{0, 1},
	} {
		if got := roundPos(tt.in); got != tt.want {
			t.Errorf("roundPos(%v) = %d, want %d", tt.in, got, tt.want)
		}
	}
}

// TestDetectWindowAt22050HzIsTwoHundredTwentySamples checks the rounding through
// Detect: 220 samples fill exactly one 10 ms window at 22050 Hz, and 219 do not.
// With a 221-sample window the full buffer would still be too short to frame.
func TestDetectWindowAt22050HzIsTwoHundredTwentySamples(t *testing.T) {
	const rate = 22050
	sig := tone(nil, 220, rate, 440, 0.3)

	// One window and a one-window minimum: an onset needs a whole window.
	opts := []Option{WithHopMs(1000.0 / rate), WithMinVoicedMs(1000.0 / rate)}
	if got := Detect(pcm(sig[:219]), rate, 1, opts...); got != -1 {
		t.Fatalf("219 samples gave onset %d, want none (shorter than one window)", got)
	}
	if got := Detect(pcm(sig), rate, 1, opts...); got < 0 {
		t.Fatal("220 samples gave no onset, want one: the window should be 220 samples")
	}
}

// TestDetectMinVoicedMsOption checks the minimum voiced duration is honored: a
// 10 ms burst is rejected by the default 50 ms minimum and accepted with a 5 ms
// one.
func TestDetectMinVoicedMsOption(t *testing.T) {
	const rate = 16000
	var sig []float64
	sig = silence(sig, rate/5)
	sig = tone(sig, rate/100, rate, 220, 8000.0/32768.0)
	sig = silence(sig, rate/5)

	if got := Detect(pcm(sig), rate, 1); got != -1 {
		t.Fatalf("default minimum: onset = %d, want none", got)
	}
	if got := Detect(pcm(sig), rate, 1, WithMinVoicedMs(5)); got < 0 {
		t.Fatal("5 ms minimum: no onset, want the burst")
	}
}

// TestDetectThresholdDBOption checks the energy gate is honored: a tone whose
// RMS sits near -19 dBFS clears the default -40 dBFS gate and not a -10 dBFS one.
func TestDetectThresholdDBOption(t *testing.T) {
	const rate = 16000
	sig := tone(nil, rate/2, rate, 440, 5000.0/32768.0)

	if got := Detect(pcm(sig), rate, 1); got < 0 {
		t.Fatal("default gate: no onset, want one")
	}
	if got := Detect(pcm(sig), rate, 1, WithThresholdDB(-10)); got != -1 {
		t.Fatalf("-10 dBFS gate: onset = %d, want none", got)
	}
}

// TestDetectFrameAndHopOptions checks the window and hop are honored: the onset
// index is a multiple of the hop, and a window longer than the buffer means
// there is not enough audio yet.
func TestDetectFrameAndHopOptions(t *testing.T) {
	const rate = 16000
	var sig []float64
	sig = silence(sig, rate/10)
	sig = tone(sig, rate*3/10, rate, 220, 5000.0/32768.0)

	got := Detect(pcm(sig), rate, 1, WithHopMs(5))
	if got < 0 {
		t.Fatal("5 ms hop: no onset, want one")
	}
	if hop := rate * 5 / 1000; got%hop != 0 {
		t.Errorf("5 ms hop: onset = %d, want a multiple of %d", got, hop)
	}
	if got := Detect(pcm(sig), rate, 1, WithFrameMs(1000)); got != -1 {
		t.Errorf("1 s frame over 400 ms of audio: onset = %d, want none", got)
	}
}
