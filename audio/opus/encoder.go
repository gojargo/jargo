package opus

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/gojargo/jargo/audio/resample"
	pion "github.com/pion/opus"
)

var (
	errFrameSize  = errors.New("opus: wrong frame size")
	errSampleRate = errors.New("opus: sample rate does not divide into 20 ms frames")
)

// silkInternalRate is SILK's wideband internal sample rate. Encode resamples the
// stream it is fed to it, encodes, and the browser's Opus decoder plays the
// SILK-only packets back at 48 kHz.
const silkInternalRate = 16000

// silkFrame is the number of 16 kHz samples in one 20 ms frame.
const silkFrame = silkInternalRate / 1000 * 20 // 320

// Encoder encodes S16LE PCM into Opus packets using the pure-Go pion SILK
// encoder. SILK is tuned for speech and needs no cgo. The input, 48 kHz unless
// the config names another rate, is downmixed to mono and resampled to 16 kHz
// with the pure-Go resampler, then encoded as wideband SILK.
type Encoder struct {
	enc        *pion.Encoder
	down       *resample.Resampler
	channels   int
	frameBytes int
	buf        []int16 // 16 kHz mono samples awaiting a full frame
	out        []byte
}

// NewEncoder builds a SILK Encoder from cfg.
func NewEncoder(cfg EncoderConfig) (*Encoder, error) {
	rate := cfg.SampleRate
	if rate <= 0 {
		rate = SampleRate
	}
	if rate%framesPerSecond != 0 {
		return nil, fmt.Errorf("%w: %d Hz", errSampleRate, rate)
	}
	bitrate := cfg.Bitrate
	if bitrate <= 0 {
		bitrate = 24000
	}
	enc, err := pion.NewEncoder(pion.WithBitrate(bitrate))
	if err != nil {
		return nil, fmt.Errorf("new silk encoder: %w", err)
	}
	down, err := resample.New(rate, silkInternalRate, 1)
	if err != nil {
		return nil, fmt.Errorf("new silk resampler: %w", err)
	}

	return &Encoder{
		enc: enc, down: down, channels: cfg.Channels,
		frameBytes: FrameBytesAt(rate, cfg.Channels), out: make([]byte, maxPacketBytes),
	}, nil
}

// Encode encodes exactly one 20 ms frame of interleaved S16LE PCM at the
// encoder's rate (FrameBytesAt that rate and its channels) into a single
// SILK-only Opus packet.
func (e *Encoder) Encode(pcm []byte) ([]byte, error) {
	if len(pcm) != e.frameBytes {
		return nil, fmt.Errorf("%w: got %d bytes, want %d", errFrameSize, len(pcm), e.frameBytes)
	}

	// Downmix to mono, resample to 16 kHz (stateful), and reframe to exactly one
	// 320-sample SILK frame. A 20 ms frame in yields 320 samples in steady
	// state; only the first call is short, which the zero-padding below covers.
	mono, err := e.down.Process(monoBytes(pcm, e.channels))
	if err != nil {
		return nil, err
	}
	e.buf = append(e.buf, bytesToI16(mono)...)

	frame := make([]int16, silkFrame)
	switch {
	case len(e.buf) >= 2*silkFrame:
		// Safety valve against latency drift: drop the oldest frame to catch up.
		e.buf = e.buf[len(e.buf)-silkFrame:]
		copy(frame, e.buf)
		e.buf = e.buf[:0]
	case len(e.buf) >= silkFrame:
		copy(frame, e.buf[:silkFrame])
		e.buf = e.buf[silkFrame:]
	default:
		copy(frame, e.buf) // warmup: zero-padded remainder
		e.buf = e.buf[:0]
	}

	n, err := e.enc.EncodeSILK(frame, pion.BandwidthWideband, e.out)
	if err != nil {
		return nil, fmt.Errorf("silk encode: %w", err)
	}
	packet := make([]byte, n)
	copy(packet, e.out[:n])

	return packet, nil
}

// monoBytes downmixes interleaved S16LE PCM to mono S16LE. Mono input is
// returned unchanged.
func monoBytes(pcm []byte, channels int) []byte {
	if channels <= 1 {
		return pcm
	}
	frames := len(pcm) / (channels * 2)
	out := make([]byte, frames*2)
	for i := range frames {
		var sum int
		for c := range channels {
			sum += int(int16(binary.LittleEndian.Uint16(pcm[(i*channels+c)*2:])))
		}
		binary.LittleEndian.PutUint16(out[i*2:], uint16(int16(sum/channels)))
	}

	return out
}

func bytesToI16(b []byte) []int16 {
	s := make([]int16, len(b)/2)
	for i := range s {
		s[i] = int16(binary.LittleEndian.Uint16(b[i*2:]))
	}

	return s
}
