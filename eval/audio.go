package eval

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"

	"github.com/gojargo/jargo/internal/wavenc"
)

// Audio files played as a user's turn.
//
// A turn's audio: names a recording to play instead of synthesizing its text.
// WAV files are read: integer PCM of 8, 16, 24 or 32 bits and IEEE float of 32
// or 64 bits, any number of channels. Other formats (MP3, FLAC, OGG) would need
// a decoder the cgo-free build does not carry, so they are refused with an error
// naming the file.

// errUserAudio is a user audio file that cannot be read.
var errUserAudio = errors.New("eval: could not read user audio")

// wavDataChunk is the ID of the chunk holding a WAV file's samples.
const wavDataChunk = "data"

// LoadUserAudio reads an audio file as the PCM a user turn is sent as: 16-bit
// little-endian mono PCM, and its sample rate.
//
// The file keeps its own sample rate; the bot resamples on its way in. A file
// of several channels is downmixed to their mean. It fails with an error naming
// the path when the file cannot be read as audio, or holds none.
func LoadUserAudio(path string) (pcm []byte, sampleRate int, err error) {
	data, err := os.ReadFile(path) //nolint:gosec // the turn's audio, as the scenario names it
	if err != nil {
		return nil, 0, fmt.Errorf("%w %q: %w", errUserAudio, path, err)
	}
	samples, channels, sampleRate, err := wavenc.Decode(data)
	if err != nil {
		return nil, 0, fmt.Errorf("%w %q: %w", errUserAudio, path, err)
	}
	if len(samples) < channels || channels == 0 {
		return nil, 0, fmt.Errorf("%w %q: the file is empty", errUserAudio, path)
	}
	frameCount := len(samples) / channels
	out := make([]byte, frameCount*2)
	for i := range frameCount {
		var v int16
		if channels == 1 {
			v = samples[i]
		} else {
			// A recording of one speaker carries the same voice on every
			// channel, so the mean is the mono take on it. Summed wide to
			// avoid int16 overflow, and truncated toward zero.
			var sum float64
			for c := range channels {
				sum += float64(samples[i*channels+c])
			}
			v = int16(sum / float64(channels))
		}
		binary.LittleEndian.PutUint16(out[i*2:], uint16(v))
	}
	return out, sampleRate, nil
}
