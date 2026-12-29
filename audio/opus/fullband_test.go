package opus_test

import (
	"encoding/binary"
	"math"
	"testing"

	"github.com/gojargo/jargo/audio/opus"
)

// tone is ms milliseconds of a sine wave at hz, as interleaved S16LE PCM.
func tone(hz float64, sampleRate, channels, ms int) []byte {
	samples := sampleRate * ms / 1000
	pcm := make([]byte, 0, samples*channels*2)
	for i := range samples {
		v := int16(8000 * math.Sin(2*math.Pi*hz*float64(i)/float64(sampleRate)))
		for range channels {
			pcm = binary.LittleEndian.AppendUint16(pcm, uint16(v))
		}
	}
	return pcm
}

// power is the mean square of the samples of S16LE PCM.
func power(pcm []byte) float64 {
	var sum float64
	for i := 0; i+1 < len(pcm); i += 2 {
		v := float64(int16(binary.LittleEndian.Uint16(pcm[i:])))
		sum += v * v
	}
	return sum / float64(len(pcm)/2)
}

// Fed 10 ms at a time, the encoder hands out one packet for two pieces, and
// each packet is a fullband stereo frame of 20 ms.
func TestFullbandEncoderFramesTheAudio(t *testing.T) {
	for _, tc := range []struct {
		name               string
		sampleRate, layout int
	}{
		{"16 kHz mono", 16000, 1},
		{"24 kHz mono", 24000, 1},
		{"48 kHz mono", 48000, 1},
		{"48 kHz stereo", 48000, 2},
		{"44.1 kHz stereo", 44100, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			enc, err := opus.NewFullbandEncoder(opus.EncoderConfig{Channels: tc.layout, SampleRate: tc.sampleRate})
			if err != nil {
				t.Fatal(err)
			}
			defer enc.Close()
			dec, err := opus.NewDecoder(2)
			if err != nil {
				t.Fatal(err)
			}

			const pieces = 100 // one second
			pcm := tone(440, tc.sampleRate, tc.layout, 10*pieces)
			pieceBytes := len(pcm) / pieces
			var packets [][]byte
			for i := range pieces {
				out, err := enc.Encode(pcm[i*pieceBytes : (i+1)*pieceBytes])
				if err != nil {
					t.Fatal(err)
				}
				packets = append(packets, out...)
			}
			// The resampler holds a little back, so the last frame may be short.
			if len(packets) < pieces/2-1 || len(packets) > pieces/2 {
				t.Fatalf("%d packets for a second of audio, want %d", len(packets), pieces/2)
			}

			var decoded []byte
			for i, p := range packets {
				// The first byte says how the packet is encoded: CELT only,
				// fullband, 20 ms is configuration 31, and bit 2 is stereo.
				if config, stereo := p[0]>>3, p[0]&4 != 0; config != 31 || !stereo {
					t.Fatalf("packet %d has configuration %d, stereo %t; want 31, stereo", i, config, stereo)
				}
				out, err := dec.Decode(p)
				if err != nil {
					t.Fatalf("packet %d does not decode: %v", i, err)
				}
				if len(out) != opus.FrameBytes(2) {
					t.Fatalf("packet %d decodes to %d bytes, want %d", i, len(out), opus.FrameBytes(2))
				}
				decoded = append(decoded, out...)
			}
			// The tone comes back about as loud as it went in, once the
			// codec has settled.
			settled := decoded[len(decoded)/2:]
			in, out := power(pcm), power(settled)
			if out < in/2 || out > in*2 {
				t.Fatalf("the decoded tone has power %.0f, the input %.0f", out, in)
			}
		})
	}
}

// The packets keep what the audio has above the 8 kHz that wideband stops at.
func TestFullbandEncoderKeepsHighFrequencies(t *testing.T) {
	enc, err := opus.NewFullbandEncoder(opus.EncoderConfig{Channels: 1, SampleRate: 48000})
	if err != nil {
		t.Fatal(err)
	}
	defer enc.Close()
	dec, err := opus.NewDecoder(1)
	if err != nil {
		t.Fatal(err)
	}
	pcm := tone(11000, 48000, 1, 1000)
	packets, err := enc.Encode(pcm)
	if err != nil {
		t.Fatal(err)
	}
	if len(packets) != 50 {
		t.Fatalf("%d packets for a second of audio, want 50", len(packets))
	}
	var decoded []byte
	for _, p := range packets {
		out, err := dec.Decode(p)
		if err != nil {
			t.Fatal(err)
		}
		decoded = append(decoded, out...)
	}
	in, out := power(pcm), power(decoded[len(decoded)/2:])
	if out < in/2 {
		t.Fatalf("an 11 kHz tone comes back with power %.0f, the input has %.0f", out, in)
	}
}

// The bitrate is the one asked for, and 96 kbps when none is.
func TestFullbandEncoderBitrate(t *testing.T) {
	for _, tc := range []struct{ asked, want int }{{0, 96000}, {32000, 32000}} {
		enc, err := opus.NewFullbandEncoder(opus.EncoderConfig{Channels: 1, Bitrate: tc.asked})
		if err != nil {
			t.Fatal(err)
		}
		packets, err := enc.Encode(tone(440, 48000, 1, 2000))
		enc.Close()
		if err != nil {
			t.Fatal(err)
		}
		bytes := 0
		for _, p := range packets {
			bytes += len(p)
		}
		got := bytes * 8 / 2
		if got < tc.want/3 || got > tc.want*5/4 {
			t.Errorf("asked for %d bps: %d bps over two seconds, want about %d", tc.asked, got, tc.want)
		}
	}
}
