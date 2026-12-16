package audio_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/gojargo/jargo/audio"
	"github.com/gojargo/jargo/audio/g711"
	"github.com/gojargo/jargo/audio/resample"
)

// pcm builds a little-endian S16LE buffer from samples.
func pcm(samples ...int16) []byte {
	b := make([]byte, len(samples)*2)
	for i, s := range samples {
		binary.LittleEndian.PutUint16(b[i*2:], uint16(s))
	}
	return b
}

func TestIsSilence(t *testing.T) {
	tests := []struct {
		name string
		in   []byte
		want bool
	}{
		{"all zero samples", pcm(0, 0, 0, 0), true},
		{"at the threshold", pcm(20, -20), true},
		{"just past the threshold", pcm(0, 21), false},
		{"just past it going negative", pcm(0, -21), false},
		{"speech level", pcm(0, 1200, -3000), false},
		{"the most negative sample", pcm(-32768), false},
		{"one loud sample among quiet ones", pcm(1, -2, 5000, 3), false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := audio.IsSilence(tt.in)
			if err != nil {
				t.Fatalf("IsSilence: %v", err)
			}
			if got != tt.want {
				t.Errorf("IsSilence() = %v, want %v", got, tt.want)
			}
		})
	}
}

// TestIsSilenceFullNegativeScaleIsNotSilence checks the most negative sample,
// which has no positive counterpart, counts as loud wherever it sits.
func TestIsSilenceFullNegativeScaleIsNotSilence(t *testing.T) {
	for _, in := range [][]byte{pcm(-32768), pcm(0, -32768, 0), pcm(-20, -32768, 20)} {
		got, err := audio.IsSilence(in)
		if err != nil {
			t.Fatalf("IsSilence(%v): %v", samples(in), err)
		}
		if got {
			t.Errorf("IsSilence(%v) = true, want false", samples(in))
		}
	}
}

// TestIsSilenceThresholdAndOtherSignedSamples checks the threshold is inclusive
// and applies to both signs, up to full scale.
func TestIsSilenceThresholdAndOtherSignedSamples(t *testing.T) {
	for _, tt := range []struct {
		in   []byte
		want bool
	}{
		{pcm(0, 0), true},
		{pcm(-20, 20), true},
		{pcm(-21, 0), false},
		{pcm(0, 21), false},
		{pcm(-32767, 0), false},
		{pcm(0, 32767), false},
	} {
		got, err := audio.IsSilence(tt.in)
		if err != nil {
			t.Fatalf("IsSilence(%v): %v", samples(tt.in), err)
		}
		if got != tt.want {
			t.Errorf("IsSilence(%v) = %v, want %v", samples(tt.in), got, tt.want)
		}
	}
}

// TestIsSilenceRejectsAnEmptyOrPartialBuffer checks a buffer with no sample to
// measure, or a partial one, is an error rather than a verdict.
func TestIsSilenceRejectsAnEmptyOrPartialBuffer(t *testing.T) {
	if _, err := audio.IsSilence(nil); !errors.Is(err, audio.ErrNoSamples) {
		t.Errorf("IsSilence(empty): err = %v, want ErrNoSamples", err)
	}
	if _, err := audio.IsSilence(append(pcm(0, 0), 0xFF)); !errors.Is(err, audio.ErrPartialSample) {
		t.Errorf("IsSilence(odd byte): err = %v, want ErrPartialSample", err)
	}
}

// samples decodes S16LE PCM back to signed samples.
func samples(b []byte) []int16 {
	out := make([]int16, len(b)/2)
	for i := range out {
		out[i] = int16(binary.LittleEndian.Uint16(b[i*2:]))
	}
	return out
}

func equal(got []int16, want ...int16) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range want {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

func TestMixAudio(t *testing.T) {
	tests := []struct {
		name string
		a, b []byte
		want []int16
	}{
		{"same length sums sample by sample", pcm(100, 200), pcm(10, 20), []int16{110, 220}},
		{"the shorter side is padded with silence", pcm(100, 200, 300), pcm(10), []int16{110, 200, 300}},
		{"the other way round", pcm(10), pcm(100, 200, 300), []int16{110, 200, 300}},
		{"positive overflow clips", pcm(32000), pcm(32000), []int16{32767}},
		{"negative overflow clips", pcm(-32000), pcm(-32000), []int16{-32768}},
		{"both empty", nil, nil, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mixed, err := audio.MixAudio(tt.a, tt.b)
			if err != nil {
				t.Fatalf("MixAudio: %v", err)
			}
			if got := samples(mixed); !equal(got, tt.want...) {
				t.Errorf("MixAudio() = %v, want %v", got, tt.want)
			}
		})
	}
}

// TestMixAudioRejectsAPartialSample checks a stream that is not a whole number
// of samples, on either side, is an error rather than losing its last byte.
func TestMixAudioRejectsAPartialSample(t *testing.T) {
	odd := append(pcm(1), 0x01)
	if _, err := audio.MixAudio(odd, pcm(1)); !errors.Is(err, audio.ErrPartialSample) {
		t.Errorf("odd first stream: err = %v, want ErrPartialSample", err)
	}
	if _, err := audio.MixAudio(pcm(1), odd); !errors.Is(err, audio.ErrPartialSample) {
		t.Errorf("odd second stream: err = %v, want ErrPartialSample", err)
	}
}

func TestInterleaveStereo(t *testing.T) {
	tests := []struct {
		name        string
		left, right []byte
		want        []int16
	}{
		{"equal channels weave together", pcm(1, 2), pcm(-1, -2), []int16{1, -1, 2, -2}},
		{"truncated to the shorter channel", pcm(1, 2, 3), pcm(-1), []int16{1, -1}},
		{"the other way round", pcm(1), pcm(-1, -2, -3), []int16{1, -1}},
		{"an empty channel yields nothing", nil, pcm(1, 2), nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stereo, err := audio.InterleaveStereo(tt.left, tt.right)
			if err != nil {
				t.Fatalf("InterleaveStereo: %v", err)
			}
			if got := samples(stereo); !equal(got, tt.want...) {
				t.Errorf("InterleaveStereo() = %v, want %v", got, tt.want)
			}
		})
	}
}

// TestInterleaveStereoRejectsAPartialSample checks a channel that is not a
// whole number of samples is an error rather than losing its last byte.
func TestInterleaveStereoRejectsAPartialSample(t *testing.T) {
	odd := append(pcm(1, 2), 0x01)
	if _, err := audio.InterleaveStereo(odd, pcm(1)); !errors.Is(err, audio.ErrPartialSample) {
		t.Errorf("odd left: err = %v, want ErrPartialSample", err)
	}
	if _, err := audio.InterleaveStereo(pcm(1), odd); !errors.Is(err, audio.ErrPartialSample) {
		t.Errorf("odd right: err = %v, want ErrPartialSample", err)
	}
}

func TestMixChannels(t *testing.T) {
	t.Run("mono is unchanged", func(t *testing.T) {
		mono := pcm(1000, -2000, 3000)
		if got := audio.MixChannels(mono, 1); !bytes.Equal(got, mono) {
			t.Errorf("MixChannels(mono, 1) = %v, want %v", samples(got), samples(mono))
		}
	})
	t.Run("averages each frame", func(t *testing.T) {
		if got := samples(audio.MixChannels(pcm(1000, 3000, -1000, 1000), 2)); !equal(got, 2000, 0) {
			t.Errorf("MixChannels(stereo, 2) = %v, want [2000 0]", got)
		}
		if got := samples(audio.MixChannels(pcm(100, 200, 300, -300, -300, -300), 3)); !equal(got, 200, -300) {
			t.Errorf("MixChannels(three, 3) = %v, want [200 -300]", got)
		}
	})
	t.Run("full scale does not overflow", func(t *testing.T) {
		if got := samples(audio.MixChannels(pcm(32767, 32767, -32768, -32768), 2)); !equal(got, 32767, -32768) {
			t.Errorf("MixChannels(full scale, 2) = %v, want [32767 -32768]", got)
		}
	})
	t.Run("drops partial trailing frame", func(t *testing.T) {
		stereo := append(pcm(1000, 3000, 500), 0x01)
		if got := samples(audio.MixChannels(stereo, 2)); !equal(got, 2000) {
			t.Errorf("MixChannels(stereo, 2) = %v, want [2000]", got)
		}
		if got := audio.MixChannels([]byte{0x01}, 1); len(got) != 0 {
			t.Errorf("MixChannels(one byte, 1) = %v, want empty", got)
		}
	})
}

func TestRepeatChannels(t *testing.T) {
	t.Run("mono is unchanged", func(t *testing.T) {
		mono := pcm(1000, -2000, 3000)
		if got := audio.RepeatChannels(mono, 1); !bytes.Equal(got, mono) {
			t.Errorf("RepeatChannels(mono, 1) = %v, want %v", samples(got), samples(mono))
		}
	})
	t.Run("repeats each sample", func(t *testing.T) {
		mono := pcm(1000, -2000)
		if got := samples(audio.RepeatChannels(mono, 2)); !equal(got, 1000, 1000, -2000, -2000) {
			t.Errorf("RepeatChannels(mono, 2) = %v", got)
		}
		if got := samples(audio.RepeatChannels(mono, 3)); !equal(got, 1000, 1000, 1000, -2000, -2000, -2000) {
			t.Errorf("RepeatChannels(mono, 3) = %v", got)
		}
	})
	t.Run("MixChannels undoes it", func(t *testing.T) {
		mono := pcm(32767, -32768, 7)
		if got := audio.MixChannels(audio.RepeatChannels(mono, 2), 2); !bytes.Equal(got, mono) {
			t.Errorf("MixChannels(RepeatChannels(mono, 2), 2) = %v, want %v", samples(got), samples(mono))
		}
	})
	t.Run("drops trailing odd byte", func(t *testing.T) {
		mono := append(pcm(1000), 0x01)
		if got := samples(audio.RepeatChannels(mono, 2)); !equal(got, 1000, 1000) {
			t.Errorf("RepeatChannels(mono, 2) = %v, want [1000 1000]", got)
		}
		if got := audio.RepeatChannels([]byte{0x01}, 1); len(got) != 0 {
			t.Errorf("RepeatChannels(one byte, 1) = %v, want empty", got)
		}
		if got := audio.RepeatChannels(nil, 2); len(got) != 0 {
			t.Errorf("RepeatChannels(empty, 2) = %v, want empty", got)
		}
	})
}

// readWAV pulls the format fields and the data payload back out of a WAV file,
// so a test can check what a reader would actually see.
func readWAV(t *testing.T, wav []byte) (numChannels, sampleWidth, sampleRate int, data []byte) {
	t.Helper()
	if len(wav) < 44 {
		t.Fatalf("WAV is %d bytes, too short to hold a header", len(wav))
	}
	if string(wav[0:4]) != "RIFF" || string(wav[8:12]) != "WAVE" {
		t.Fatalf("not a RIFF/WAVE file: %q", wav[:12])
	}
	if got := binary.LittleEndian.Uint32(wav[4:]); int(got) != len(wav)-8 {
		t.Errorf("RIFF size = %d, want %d", got, len(wav)-8)
	}
	numChannels = int(binary.LittleEndian.Uint16(wav[22:]))
	sampleRate = int(binary.LittleEndian.Uint32(wav[24:]))
	sampleWidth = int(binary.LittleEndian.Uint16(wav[34:])) / 8
	if string(wav[36:40]) != "data" {
		t.Fatalf("expected a data chunk at offset 36, got %q", wav[36:40])
	}
	dataLen := int(binary.LittleEndian.Uint32(wav[40:]))
	if dataLen != len(wav)-44 {
		t.Errorf("data chunk size = %d, but %d bytes follow it", dataLen, len(wav)-44)
	}
	return numChannels, sampleWidth, sampleRate, wav[44:]
}

func TestPCMToWAV(t *testing.T) {
	t.Run("mono", func(t *testing.T) {
		in := bytes.Repeat([]byte{0x01, 0x00}, 1600) // 0.1s at 16kHz
		ch, width, rate, data := readWAV(t, audio.PCMToWAV(in, 16000, 1))
		if ch != 1 || width != 2 || rate != 16000 {
			t.Errorf("format = %d channels, %d bytes/sample, %d Hz", ch, width, rate)
		}
		if !bytes.Equal(data, in) {
			t.Error("the samples did not survive the round trip")
		}
	})

	t.Run("stereo", func(t *testing.T) {
		in := bytes.Repeat([]byte{0x01, 0x00, 0x02, 0x00}, 2400) // 0.1s at 24kHz
		ch, width, rate, data := readWAV(t, audio.PCMToWAV(in, 24000, 2))
		if ch != 2 || width != 2 || rate != 24000 {
			t.Errorf("format = %d channels, %d bytes/sample, %d Hz", ch, width, rate)
		}
		if !bytes.Equal(data, in) {
			t.Error("the samples did not survive the round trip")
		}
	})

	t.Run("empty", func(t *testing.T) {
		_, _, rate, data := readWAV(t, audio.PCMToWAV(nil, 16000, 1))
		if rate != 16000 {
			t.Errorf("sample rate = %d, want 16000", rate)
		}
		if len(data) != 0 {
			t.Errorf("data = %d bytes, want none", len(data))
		}
	})

	// A frame is only complete when every channel has a sample in it. Keeping a
	// half frame would leave the header and the data chunk disagreeing about the
	// length, and a reader would take the stray sample for the start of the next
	// frame, swapping the channels from there on.
	t.Run("drops a partial trailing frame", func(t *testing.T) {
		in := append(bytes.Repeat([]byte{0x01, 0x00, 0x02, 0x00}, 100), 0x03, 0x00)
		ch, _, _, data := readWAV(t, audio.PCMToWAV(in, 24000, 2))
		if ch != 2 {
			t.Errorf("channels = %d, want 2", ch)
		}
		if !bytes.Equal(data, in[:len(in)-2]) {
			t.Error("the lone trailing sample should have been dropped")
		}
	})
}

func TestScaleAudio(t *testing.T) {
	cases := []struct {
		name   string
		in     []byte
		factor float64
		want   []byte
	}{
		{"unchanged", pcm(1000, -1000), 1.0, pcm(1000, -1000)},
		{"halved", pcm(1000, -1000, 3), 0.5, pcm(500, -500, 1)},
		{"clipped high", pcm(30000), 2.0, pcm(32767)},
		{"clipped low", pcm(-30000), 2.0, pcm(-32768)},
		{"silenced", pcm(1234), 0, pcm(0)},
	}
	for _, c := range cases {
		got, err := audio.ScaleAudio(c.in, c.factor)
		if err != nil {
			t.Fatalf("%s: ScaleAudio: %v", c.name, err)
		}
		if !bytes.Equal(got, c.want) {
			t.Errorf("%s: ScaleAudio = %v, want %v", c.name, got, c.want)
		}
	}
	if _, err := audio.ScaleAudio(append(pcm(1000), 0x01), 1.0); !errors.Is(err, audio.ErrPartialSample) {
		t.Errorf("a trailing odd byte: err = %v, want ErrPartialSample", err)
	}
}

// newResampler builds a stream resampler for one test.
func newResampler(t *testing.T, from, to int) *resample.Resampler {
	t.Helper()
	r, err := resample.NewWithConfig(from, to, 1, resample.Config{})
	if err != nil {
		t.Fatalf("resampler %d to %d: %v", from, to, err)
	}
	t.Cleanup(r.Close)
	return r
}

// process runs pcm through r, failing the test if r rejects it.
func process(t *testing.T, r *resample.Resampler, pcm []byte) []byte {
	t.Helper()
	out, err := r.Process(pcm)
	if err != nil {
		t.Fatalf("Process: %v", err)
	}
	return out
}

// The encoders resample the PCM first and then compand it, since companded
// bytes are not samples to interpolate between. PCM that is not a whole number
// of samples is rejected.
func TestEncodersResampleThenEncode(t *testing.T) {
	samples := make([]int16, 800)
	for i := range samples {
		samples[i] = 1000
	}
	in := pcm(samples...)
	for name, c := range map[string]struct {
		convert func([]byte, *resample.Resampler) ([]byte, error)
		encode  func([]byte) ([]byte, error)
	}{
		"PCMToULaw": {audio.PCMToULaw, g711.EncodeULaw},
		"PCMToALaw": {audio.PCMToALaw, g711.EncodeALaw},
	} {
		got, err := c.convert(in, newResampler(t, 8000, 16000))
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		want, err := c.encode(process(t, newResampler(t, 8000, 16000), in))
		if err != nil {
			t.Fatalf("%s: encode: %v", name, err)
		}
		if len(got) == 0 || !bytes.Equal(got, want) {
			t.Errorf("%s gave %d bytes unlike resampling then encoding (%d)", name, len(got), len(want))
		}
		if _, err := c.convert([]byte{0, 0, 0}, nil); !errors.Is(err, g711.ErrPartialSample) {
			t.Errorf("%s(3 bytes) error = %v, want ErrPartialSample", name, err)
		}
	}
}

// The decoders expand the companded bytes first and then resample the PCM.
func TestDecodersDecodeThenResample(t *testing.T) {
	for name, c := range map[string]struct {
		convert func([]byte, *resample.Resampler) ([]byte, error)
		decode  func([]byte) []byte
		silence byte
	}{
		"ULawToPCM": {audio.ULawToPCM, g711.DecodeULaw, 0xff},
		"ALawToPCM": {audio.ALawToPCM, g711.DecodeALaw, 0xd5},
	} {
		codes := bytes.Repeat([]byte{c.silence}, 800)
		got, err := c.convert(codes, newResampler(t, 8000, 16000))
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		want := process(t, newResampler(t, 8000, 16000), c.decode(codes))
		if len(got) == 0 || !bytes.Equal(got, want) {
			t.Errorf("%s gave %d bytes unlike decoding then resampling (%d)", name, len(got), len(want))
		}
		got, err = c.convert(codes, nil)
		if err != nil {
			t.Fatalf("%s with no resampler: %v", name, err)
		}
		if want := c.decode(codes); !bytes.Equal(got, want) {
			t.Errorf("%s with no resampler gave %d bytes, want the %d decoded", name, len(got), len(want))
		}
	}
}

// ResamplePCM passes audio through with no resampler, and rejects PCM that is
// not a whole number of samples when it has to resample it.
func TestResamplePCM(t *testing.T) {
	in := pcm(1, 2, 3)
	got, err := audio.ResamplePCM(in, nil)
	if err != nil || !bytes.Equal(got, in) {
		t.Errorf("ResamplePCM(no resampler) = %v, %v; want the input", got, err)
	}
	_, err = audio.ResamplePCM(append(in, 0), newResampler(t, 8000, 16000))
	if !errors.Is(err, resample.ErrPartialFrame) {
		t.Errorf("ResamplePCM(odd byte) error = %v, want resample.ErrPartialFrame", err)
	}
}
