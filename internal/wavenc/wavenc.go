// Package wavenc wraps PCM in a WAV container and reads the samples back out of
// one, for the packages that cannot import audio (which depends on frames) and
// for those that load sounds from WAV files.
package wavenc

import (
	"bytes"
	"encoding/binary"
)

// headerLen is the length of the canonical PCM WAV header that precedes the
// samples: the RIFF chunk's own header is 8 bytes on top of this.
const headerLen = 36

// Encode wraps raw PCM in a WAV container. The samples are expected to be
// signed 16-bit little-endian, which is what pipelines carry, interleaved by
// channel.
//
// Trailing bytes that do not complete a frame are dropped. Keeping them would
// leave the header reporting a frame count that excludes them while the data
// chunk still carries them, so readers would disagree about the length, and a
// stereo stream cut mid-frame would come back with its channels swapped.
func Encode(pcm []byte, sampleRate, numChannels int) []byte {
	if numChannels < 1 {
		numChannels = 1
	}
	blockAlign := 2 * numChannels
	if rem := len(pcm) % blockAlign; rem != 0 {
		pcm = pcm[:len(pcm)-rem]
	}

	var buf bytes.Buffer
	buf.Grow(headerLen + 8 + len(pcm))
	buf.WriteString("RIFF")
	writeLE(&buf, uint32(headerLen+len(pcm))) //nolint:gosec // payload length fits a session
	buf.WriteString("WAVE")
	buf.WriteString("fmt ")
	writeLE(&buf, uint32(16))                    // PCM fmt chunk size.
	writeLE(&buf, uint16(1))                     // Audio format: PCM.
	writeLE(&buf, uint16(numChannels))           //nolint:gosec // channel count is small
	writeLE(&buf, uint32(sampleRate))            //nolint:gosec // sample rate is bounded
	writeLE(&buf, uint32(sampleRate*blockAlign)) //nolint:gosec // derived from bounded inputs
	writeLE(&buf, uint16(blockAlign))            //nolint:gosec // block align is small
	writeLE(&buf, uint16(16))                    // Bits per sample.
	buf.WriteString("data")
	writeLE(&buf, uint32(len(pcm))) //nolint:gosec // payload length fits a session
	buf.Write(pcm)
	return buf.Bytes()
}

func writeLE(buf *bytes.Buffer, v any) {
	_ = binary.Write(buf, binary.LittleEndian, v)
}
