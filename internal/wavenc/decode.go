package wavenc

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
)

// The ways a WAV file fails to decode.
var (
	// ErrNotWAV is a file in another format than WAV.
	ErrNotWAV = errors.New("not a WAV file (only WAV is supported)")
	// ErrMalformed is a WAV file whose chunks do not hold together.
	ErrMalformed = errors.New("malformed WAV file")
	// ErrEncoding is a WAV file in an encoding Decode does not read.
	ErrEncoding = errors.New("unsupported WAV encoding")
)

// WAV format tags.
const (
	formatPCM        = 1
	formatFloat      = 3
	formatExtensible = 0xFFFE
)

// dataChunk is the ID of the chunk holding a WAV file's samples.
const dataChunk = "data"

// Decode reads a WAV file's interleaved samples as int16, with its channel
// count and sample rate. It reads integer PCM of 8, 16, 24 or 32 bits and IEEE
// float of 32 or 64 bits, in a plain or an extensible fmt chunk, any number of
// channels. Wider integer samples keep their top 16 bits; float samples in
// [-1, 1] are scaled to the 16-bit range, clipping.
func Decode(data []byte) (samples []int16, channels, sampleRate int, err error) {
	if len(data) < 12 || string(data[:4]) != "RIFF" || string(data[8:12]) != "WAVE" {
		return nil, 0, 0, ErrNotWAV
	}
	var (
		format, bits int
		formatSeen   bool
	)
	for off := 12; off+8 <= len(data); {
		id := string(data[off : off+4])
		size := int(binary.LittleEndian.Uint32(data[off+4 : off+8]))
		body := off + 8
		if size < 0 || body+size > len(data) {
			size = len(data) - body
		}
		switch id {
		case "fmt ":
			if size < 16 {
				return nil, 0, 0, fmt.Errorf("%w: short fmt chunk", ErrMalformed)
			}
			format = int(binary.LittleEndian.Uint16(data[body : body+2]))
			channels = int(binary.LittleEndian.Uint16(data[body+2 : body+4]))
			sampleRate = int(binary.LittleEndian.Uint32(data[body+4 : body+8]))
			bits = int(binary.LittleEndian.Uint16(data[body+14 : body+16]))
			if format == formatExtensible && size >= 26 {
				// The subformat GUID starts with the format tag it stands for.
				format = int(binary.LittleEndian.Uint16(data[body+24 : body+26]))
			}
			formatSeen = true
		case dataChunk:
			if !formatSeen {
				return nil, 0, 0, fmt.Errorf("%w: data before fmt", ErrMalformed)
			}
			samples, err := decodeSamples(data[body:body+size], format, bits)
			return samples, channels, sampleRate, err
		}
		off = body + size + size%2
	}
	return nil, 0, 0, fmt.Errorf("%w: no data chunk", ErrMalformed)
}

// decodeSamples converts a WAV data chunk to int16 samples.
func decodeSamples(data []byte, format, bits int) ([]int16, error) {
	decode := sampleDecoder(format, bits)
	if decode == nil {
		return nil, fmt.Errorf("%w (format %d, %d-bit)", ErrEncoding, format, bits)
	}
	width := bits / 8
	out := make([]int16, len(data)/width)
	for i := range out {
		out[i] = decode(data[i*width : (i+1)*width])
	}
	return out, nil
}

// sampleDecoder is how one sample of a WAV encoding reads as int16, or nil for
// an encoding Decode does not read.
func sampleDecoder(format, bits int) func(b []byte) int16 {
	switch {
	case format == formatFloat && bits == 32:
		return func(b []byte) int16 {
			return floatSample(float64(math.Float32frombits(binary.LittleEndian.Uint32(b))))
		}
	case format == formatFloat && bits == 64:
		return func(b []byte) int16 { return floatSample(math.Float64frombits(binary.LittleEndian.Uint64(b))) }
	case format != formatPCM:
		return nil
	case bits == 8:
		// 8-bit PCM is unsigned.
		return func(b []byte) int16 { return int16(int(b[0])-128) << 8 }
	case bits == 16:
		return func(b []byte) int16 { return int16(binary.LittleEndian.Uint16(b)) }
	case bits == 24:
		return func(b []byte) int16 { return int16(uint16(b[1]) | uint16(b[2])<<8) }
	case bits == 32:
		return func(b []byte) int16 { return int16(binary.LittleEndian.Uint32(b) >> 16) }
	}
	return nil
}

// floatSample scales a float sample in [-1, 1] to int16, clipping.
func floatSample(v float64) int16 {
	return int16(math.Round(max(-1, min(1, v)) * math.MaxInt16))
}
