package audio

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/gojargo/jargo/audio/g711"
	"github.com/gojargo/jargo/audio/resample"
	"github.com/gojargo/jargo/internal/wavenc"
)

// speakingThreshold is the largest absolute 16-bit sample amplitude a buffer can
// contain and still count as silence. Speech normally reaches amplitudes of
// roughly 500 to 5000 depending on loudness and microphone gain, so the
// threshold sits well below speech and distinguishes it from a silent stream.
const speakingThreshold = 20

// ErrPartialSample is returned by the helpers that read 16-bit signed PCM for a
// buffer whose length is not a whole number of samples.
var ErrPartialSample = errors.New("audio: PCM is not a whole number of 16-bit samples")

// ErrNoSamples is returned by IsSilence for an empty buffer, which has no
// sample to measure.
var ErrNoSamples = errors.New("audio: PCM holds no samples")

// wholeSamples checks that pcm is a whole number of 16-bit samples.
func wholeSamples(pcm []byte) error {
	if len(pcm)%2 != 0 {
		return fmt.Errorf("%w: %d bytes", ErrPartialSample, len(pcm))
	}
	return nil
}

// IsSilence reports whether a chunk of 16-bit signed PCM is silence, by
// comparing the largest absolute sample amplitude against speakingThreshold.
//
// It expects clean speech or true silence: a stream with audible background
// noise keeps the amplitude above the threshold and never reads as silent. A
// buffer that is not a whole number of samples is rejected with
// ErrPartialSample, and an empty one with ErrNoSamples.
func IsSilence(pcm []byte) (bool, error) {
	if err := wholeSamples(pcm); err != nil {
		return false, err
	}
	if len(pcm) == 0 {
		return false, ErrNoSamples
	}
	for i := 0; i+1 < len(pcm); i += 2 {
		// Widen to int before negating: the most negative 16-bit sample has no
		// positive counterpart, so negating it in place would wrap.
		sample := int(int16(binary.LittleEndian.Uint16(pcm[i:])))
		if sample < 0 {
			sample = -sample
		}
		if sample > speakingThreshold {
			return false, nil
		}
	}
	return true, nil
}

// MixAudio sums two streams of 16-bit signed PCM sample by sample, clipping the
// result to the 16-bit range. The streams need not be the same length: the
// shorter one is treated as though it were padded with silence, so the result is
// as long as the longer input. A stream that is not a whole number of samples
// is rejected with ErrPartialSample.
func MixAudio(a, b []byte) ([]byte, error) {
	if err := wholeSamples(a); err != nil {
		return nil, err
	}
	if err := wholeSamples(b); err != nil {
		return nil, err
	}
	n := max(len(a), len(b))
	out := make([]byte, n)
	for i := 0; i+1 < n; i += 2 {
		var s int32
		if i+1 < len(a) {
			s += int32(int16(binary.LittleEndian.Uint16(a[i:])))
		}
		if i+1 < len(b) {
			s += int32(int16(binary.LittleEndian.Uint16(b[i:])))
		}
		binary.LittleEndian.PutUint16(out[i:], uint16(clampInt16(s)))
	}
	return out, nil
}

// MixChannels mixes 16-bit signed PCM with numChannels interleaved channels
// down to mono by averaging them. Each output sample is the average of one
// frame's channel samples, truncated toward zero. A trailing partial frame is
// dropped.
func MixChannels(pcm []byte, numChannels int) []byte {
	if numChannels <= 1 {
		return pcm[:len(pcm)&^1]
	}

	frames := len(pcm) / (2 * numChannels)
	out := make([]byte, frames*2)
	for f := range frames {
		var sum int64
		for c := range numChannels {
			sum += int64(int16(binary.LittleEndian.Uint16(pcm[(f*numChannels+c)*2:])))
		}
		binary.LittleEndian.PutUint16(out[f*2:], uint16(int16(sum/int64(numChannels))))
	}
	return out
}

// RepeatChannels repeats mono 16-bit signed PCM across numChannels
// interleaved channels. Each sample is written once per channel, so every
// output channel carries the same signal. A trailing odd byte is dropped.
func RepeatChannels(pcm []byte, numChannels int) []byte {
	if numChannels <= 1 {
		return pcm[:len(pcm)&^1]
	}

	n := len(pcm) / 2
	out := make([]byte, 0, n*2*numChannels)
	for i := range n {
		for range numChannels {
			out = append(out, pcm[2*i], pcm[2*i+1])
		}
	}
	return out
}

// ScaleAudio scales the volume of a stream of 16-bit signed PCM by multiplying
// its samples by factor: 1.0 leaves the audio unchanged, 0.5 halves it. Each
// sample is scaled in single precision, clipped to the 16-bit range and
// truncated toward zero. PCM that is not a whole number of samples is rejected
// with ErrPartialSample.
func ScaleAudio(pcm []byte, factor float64) ([]byte, error) {
	if err := wholeSamples(pcm); err != nil {
		return nil, err
	}
	n := len(pcm)
	out := make([]byte, n)
	f := float32(factor)
	for i := 0; i+1 < n; i += 2 {
		v := float32(int16(binary.LittleEndian.Uint16(pcm[i:]))) * f
		v = min(max(v, -32768), 32767)
		binary.LittleEndian.PutUint16(out[i:], uint16(int16(v)))
	}
	return out, nil
}

// InterleaveStereo weaves two mono streams of 16-bit signed PCM into one stereo
// stream, left channel first (L, R, L, R and so on). The channels are truncated
// to the shorter of the two, since a frame is only complete when both channels
// have a sample in it. A channel that is not a whole number of samples is
// rejected with ErrPartialSample.
func InterleaveStereo(left, right []byte) ([]byte, error) {
	if err := wholeSamples(left); err != nil {
		return nil, err
	}
	if err := wholeSamples(right); err != nil {
		return nil, err
	}
	n := min(len(left), len(right))
	out := make([]byte, n*2)
	for i := 0; i+1 < n; i += 2 {
		copy(out[i*2:], left[i:i+2])
		copy(out[i*2+2:], right[i:i+2])
	}
	return out, nil
}

// clampInt16 saturates a widened sample to the 16-bit range.
func clampInt16(v int32) int16 {
	switch {
	case v > 32767:
		return 32767
	case v < -32768:
		return -32768
	default:
		return int16(v)
	}
}

// PCMToWAV wraps raw PCM in a WAV container. The samples are expected to be
// signed 16-bit little-endian, which is what pipelines carry, interleaved by
// channel.
//
// Trailing bytes that do not complete a frame are dropped. Keeping them would
// leave the header reporting a frame count that excludes them while the data
// chunk still carries them, so readers would disagree about the length, and a
// stereo stream cut mid-frame would come back with its channels swapped.
func PCMToWAV(pcm []byte, sampleRate, numChannels int) []byte {
	return wavenc.Encode(pcm, sampleRate, numChannels)
}

// ULawToPCM decodes G.711 μ-law to 16-bit PCM and converts it to the rate r
// runs at. A nil r leaves the rate alone.
//
// Decoding comes first: companded bytes are not samples, so resampling them
// would interpolate between values on a logarithmic scale as though they were
// linear. It fails when r rejects the decoded audio (see
// resample.Resampler.Process).
func ULawToPCM(ulaw []byte, r *resample.Resampler) ([]byte, error) {
	return resampleWith(g711.DecodeULaw(ulaw), r)
}

// PCMToULaw converts 16-bit PCM to the rate r runs at and encodes it as G.711
// μ-law. A nil r leaves the rate alone. Resampling comes first, for the reason
// given on ULawToPCM. PCM that is not a whole number of samples is rejected
// with g711.ErrPartialSample.
func PCMToULaw(pcm []byte, r *resample.Resampler) ([]byte, error) {
	resampled, err := resampleWith(pcm, r)
	if err != nil {
		return nil, err
	}
	return g711.EncodeULaw(resampled)
}

// ALawToPCM decodes G.711 A-law to 16-bit PCM and converts it to the rate r
// runs at. A nil r leaves the rate alone. See ULawToPCM.
func ALawToPCM(alaw []byte, r *resample.Resampler) ([]byte, error) {
	return resampleWith(g711.DecodeALaw(alaw), r)
}

// PCMToALaw converts 16-bit PCM to the rate r runs at and encodes it as G.711
// A-law. A nil r leaves the rate alone. See ULawToPCM and PCMToULaw.
func PCMToALaw(pcm []byte, r *resample.Resampler) ([]byte, error) {
	resampled, err := resampleWith(pcm, r)
	if err != nil {
		return nil, err
	}
	return g711.EncodeALaw(resampled)
}

// ResamplePCM converts 16-bit PCM to the rate r runs at, leaving the samples
// otherwise untouched. A nil r returns the audio unchanged. It is the
// companding-free member of the family above, for a stream that is already
// linear PCM and only needs its rate changed. PCM that is not a whole number
// of frames is rejected by r with resample.ErrPartialFrame.
func ResamplePCM(pcm []byte, r *resample.Resampler) ([]byte, error) {
	return resampleWith(pcm, r)
}

// resampleWith runs pcm through r, or returns it unchanged when there is no
// resampler to run it through.
func resampleWith(pcm []byte, r *resample.Resampler) ([]byte, error) {
	if r == nil {
		return pcm, nil
	}
	return r.Process(pcm)
}
