package tts

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"iter"

	"github.com/gojargo/jargo/frames"
)

// wavHeaderSize is the size of the WAV header StreamAudioFrames strips.
const wavHeaderSize = 44

// StreamAudioOptions says how StreamAudioFrames reads the audio it is given.
type StreamAudioOptions struct {
	// StripWAVHeader strips the WAV header the audio starts with, and takes the
	// source sample rate from it.
	StripWAVHeader bool
	// InSampleRate is the source sample rate of raw PCM. It wins over the rate
	// a WAV header gives. 0 uses the header's, or else the service's rate.
	InSampleRate int
	// ContextID is the audio context the frames belong to.
	ContextID string
}

// StreamAudioFrames yields audio frames from audio bytes read in chunks, for a
// provider whose answer is audio and nothing else. sampleRate is the service's
// rate, for audio whose source rate is not known.
//
// The frames carry 16-bit mono samples, each whole: a sample split across two
// chunks is joined, and an odd byte left at the end is padded. They carry the
// source sample rate, and audio at another rate than the service's is
// resampled as it plays.
func StreamAudioFrames(
	chunks iter.Seq2[[]byte, error], sampleRate int, opts StreamAudioOptions, yield func(frames.Frame) error,
) error {
	sourceRate := opts.InSampleRate
	stripWAVHeader := opts.StripWAVHeader
	emit := func(audio []byte) error {
		f := frames.NewTTSAudioRawFrame(audio, cmp.Or(sourceRate, sampleRate), 1)
		f.ContextID = opts.ContextID
		return yield(f)
	}
	var buffer []byte
	for chunk, err := range chunks {
		if err != nil {
			return err
		}
		if stripWAVHeader && bytes.HasPrefix(chunk, []byte("RIFF")) {
			// The sample rate is bytes 24 to 28 of the header, little-endian.
			if len(chunk) >= wavHeaderSize && sourceRate == 0 {
				sourceRate = int(binary.LittleEndian.Uint32(chunk[24:28]))
			}
			chunk = chunk[min(wavHeaderSize, len(chunk)):]
			stripWAVHeader = false
		}
		buffer = append(buffer, chunk...)
		// Whole samples only; a leftover byte waits for the next chunk.
		if aligned := len(buffer) &^ 1; aligned > 0 {
			audio := bytes.Clone(buffer[:aligned])
			buffer = append(buffer[:0], buffer[aligned:]...)
			if err := emit(audio); err != nil {
				return err
			}
		}
	}
	if len(buffer) > 0 {
		if len(buffer)%2 == 1 {
			buffer = append(buffer, 0)
		}
		return emit(buffer)
	}
	return nil
}
