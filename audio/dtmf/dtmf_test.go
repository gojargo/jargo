package dtmf_test

import (
	"encoding/binary"
	"errors"
	"math"
	"math/cmplx"
	"testing"

	"github.com/gojargo/jargo/audio/dtmf"
	"github.com/gojargo/jargo/frames"
)

const sampleRate = 8000

// The shape of one keypress: the tone sounds for this long, then the rest of
// dtmf.ToneDuration is silence.
const (
	soundedMs = 300
	totalMs   = 500
)

func sounded(pcm []byte, rate int) []byte { return pcm[:rate*soundedMs/1000*2] }
func pause(pcm []byte, rate int) []byte   { return pcm[rate*soundedMs/1000*2:] }

// goertzel reports how much energy the signal carries at freq. It is the
// standard way a receiver detects one DTMF frequency, so measuring the tone the
// way a receiver would is what says it is the right tone. A pure sine of
// amplitude A (as a fraction of full scale) reads about A/2.
func goertzel(pcm []byte, freq float64, rate int) float64 {
	n := len(pcm) / 2
	k := 2 * math.Pi * freq / float64(rate)
	var s0, s1, s2 float64
	coeff := 2 * math.Cos(k)
	for i := range n {
		sample := float64(int16(binary.LittleEndian.Uint16(pcm[i*2:]))) / math.MaxInt16
		s0 = sample + coeff*s1 - s2
		s2, s1 = s1, s0
	}
	return cmplx.Abs(complex(s1-s2*math.Cos(k), -s2*math.Sin(k))) / float64(n)
}

// peak returns the largest absolute sample in a buffer of S16LE PCM.
func peak(pcm []byte) int {
	most := 0
	for i := 0; i+1 < len(pcm); i += 2 {
		v := int(int16(binary.LittleEndian.Uint16(pcm[i:])))
		if v < 0 {
			v = -v
		}
		if v > most {
			most = v
		}
	}
	return most
}

// TestToneCarriesBothFrequencies checks each key sounds the two frequencies that
// name it on the keypad grid, and neither of the two that name its neighbors. A
// receiver identifies the key by that pair, so a tone missing one of them, or
// carrying a third, is a key nobody can read.
func TestToneCarriesBothFrequencies(t *testing.T) {
	cases := map[frames.KeypadEntry][2]float64{
		frames.KeypadOne:   {697, 1209},
		frames.KeypadFive:  {770, 1336},
		frames.KeypadNine:  {852, 1477},
		frames.KeypadZero:  {941, 1336},
		frames.KeypadStar:  {941, 1209},
		frames.KeypadPound: {941, 1477},
	}
	for button, want := range cases {
		pcm, err := dtmf.LoadAudio(button, sampleRate)
		if err != nil {
			t.Fatalf("LoadAudio(%q): %v", button, err)
		}
		tone := sounded(pcm, sampleRate)
		for _, freq := range want {
			if got := goertzel(tone, freq, sampleRate); got < 0.02 {
				t.Errorf("key %q carries %.0f Hz at %.4f, want it sounded", button, freq, got)
			}
		}
		// A frequency from another row or column must not be there.
		for _, absent := range []float64{697, 770, 852, 941, 1209, 1336, 1477, 1633} {
			if absent == want[0] || absent == want[1] {
				continue
			}
			if got := goertzel(tone, absent, sampleRate); got > 0.005 {
				t.Errorf("key %q carries %.0f Hz at %.4f, want it silent", button, absent, got)
			}
		}
	}
}

// TestToneLength checks the tone lasts long enough to be registered. A receiver
// sampling too short a burst does not hear the key at all.
func TestToneLength(t *testing.T) {
	for _, rate := range []int{8000, 16000, 48000} {
		pcm, err := dtmf.LoadAudio(frames.KeypadSeven, rate)
		if err != nil {
			t.Fatalf("LoadAudio: %v", err)
		}
		wantSamples := rate * totalMs / 1000
		if got := len(pcm) / 2; got != wantSamples {
			t.Errorf("rate %d produced %d samples, want %d", rate, got, wantSamples)
		}
	}
}

// TestToneEndsWithAPause checks the keypress closes with silence. A receiver
// tells one keypress from the next by the gap between them, so a tone that runs
// the whole length leaves a sequence of keys sounding like one long key.
func TestToneEndsWithAPause(t *testing.T) {
	for _, rate := range []int{8000, 16000, 48000} {
		pcm, err := dtmf.LoadAudio(frames.KeypadSeven, rate)
		if err != nil {
			t.Fatalf("LoadAudio: %v", err)
		}
		if got := peak(sounded(pcm, rate)); got == 0 {
			t.Errorf("rate %d: the first %dms is silent, so nothing was sounded", rate, soundedMs)
		}
		// Converting the clip to another rate lets the tone ring a few
		// milliseconds into the pause.
		settled := pause(pcm, rate)[rate*10/1000*2:]
		if got := peak(settled); got != 0 {
			t.Errorf("rate %d: the pause after the tone peaks at %d, want silence", rate, got)
		}
	}
}

// TestToneLevel pins the level a keypress is sounded at. A tone rides a call
// alongside speech and the network expects it around -18 dBFS: sounding it near
// full scale invites the compander on a PSTN leg to shave the peaks, and the
// distortion that follows spreads energy onto the frequencies naming other keys.
func TestToneLevel(t *testing.T) {
	// Two tones of 1/16 full scale summed, so a peak of 1/8 of the range.
	const want = math.MaxInt16 / 8
	for _, button := range []frames.KeypadEntry{
		frames.KeypadOne, frames.KeypadFive, frames.KeypadStar, frames.KeypadPound,
	} {
		pcm, err := dtmf.LoadAudio(button, sampleRate)
		if err != nil {
			t.Fatalf("LoadAudio(%q): %v", button, err)
		}
		// The two frequencies do not always crest together within the tone, so
		// the peak can fall a little short of their sum, never past it.
		if got := peak(pcm); got > want || got < want*99/100 {
			t.Errorf("key %q peaks at %d, want about %d", button, got, want)
		}
	}
}

// TestToneDoesNotClip checks the two summed tones stay inside the sample range.
// A tone that clips is distorted, and distortion spreads energy onto
// frequencies the receiver reads as a different key.
func TestToneDoesNotClip(t *testing.T) {
	pcm, err := dtmf.LoadAudio(frames.KeypadFive, sampleRate)
	if err != nil {
		t.Fatalf("LoadAudio: %v", err)
	}
	for i := range len(pcm) / 2 {
		v := int16(binary.LittleEndian.Uint16(pcm[i*2:]))
		if v == math.MaxInt16 || v == math.MinInt16 {
			t.Fatalf("sample %d reached the rail at %d, so the tone clips", i, v)
		}
	}
}

// TestUnknownKey checks a key that is not on a keypad is refused rather than
// sounded as silence, which nobody could tell from a tone that was not heard.
func TestUnknownKey(t *testing.T) {
	if _, err := dtmf.LoadAudio(frames.KeypadEntry("X"), sampleRate); !errors.Is(err, dtmf.ErrUnknownKey) {
		t.Errorf("LoadAudio(X) error = %v, want ErrUnknownKey", err)
	}
	if _, err := dtmf.LoadAudio(frames.KeypadOne, -1); !errors.Is(err, dtmf.ErrSampleRate) {
		t.Errorf("LoadAudio at rate -1 error = %v, want ErrSampleRate", err)
	}
	if dtmf.Key(frames.KeypadEntry("A")) {
		t.Error("Key(A) = true, want false: a telephone keypad has twelve keys")
	}
	if dtmf.Key(frames.KeypadEntry("X")) {
		t.Error("Key(X) = true, want false")
	}
}

// TestNoRateIsTheRateOfTheClips checks a tone asked for at no rate comes at
// 8 kHz, and that the audio handed out is the caller's own.
func TestNoRateIsTheRateOfTheClips(t *testing.T) {
	pcm, err := dtmf.LoadAudio(frames.KeypadOne, 0)
	if err != nil {
		t.Fatalf("LoadAudio: %v", err)
	}
	if want := dtmf.DefaultSampleRate * totalMs / 1000 * 2; len(pcm) != want {
		t.Fatalf("got %d bytes, want %d", len(pcm), want)
	}
	pcm[0] ^= 0xff
	again, err := dtmf.LoadAudio(frames.KeypadOne, dtmf.DefaultSampleRate)
	if err != nil {
		t.Fatalf("LoadAudio: %v", err)
	}
	if again[0] == pcm[0] {
		t.Error("changing the audio handed out changed the audio kept")
	}
}
