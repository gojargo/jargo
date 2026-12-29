package opus

import (
	"fmt"

	"github.com/gojargo/jargo/audio"
	"github.com/gojargo/jargo/audio/resample"
	pion "github.com/pion/opus"
)

// fullbandChannels is how many channels a FullbandEncoder encodes: stereo,
// whatever it is fed.
const fullbandChannels = 2

// fullbandBitrate is the bitrate a FullbandEncoder aims for when its config
// names none.
const fullbandBitrate = 96000

// FullbandEncoder encodes S16LE PCM into Opus packets that carry the whole
// audio band: 20 ms of stereo at 48 kHz each, at 96 kbps unless the config
// says otherwise. It is what a WebRTC peer sends, and it keeps what a
// synthesized voice has above the 8 kHz that the SILK Encoder stops at.
//
// The PCM is taken at the rate and with the channels of the config, in pieces
// of any length: the encoder brings it to 48 kHz stereo itself and cuts it
// into frames. It is pure Go.
type FullbandEncoder struct {
	enc       *pion.Encoder
	resampler *resample.Resampler
	channels  int
	// pending is 48 kHz stereo PCM awaiting a full frame.
	pending []byte
	out     []byte
}

// NewFullbandEncoder builds a FullbandEncoder from cfg.
func NewFullbandEncoder(cfg EncoderConfig) (*FullbandEncoder, error) {
	rate := cfg.SampleRate
	if rate <= 0 {
		rate = SampleRate
	}
	channels := max(cfg.Channels, 1)
	bitrate := cfg.Bitrate
	if bitrate <= 0 {
		bitrate = fullbandBitrate
	}
	enc, err := pion.NewEncoder(
		pion.WithChannels(fullbandChannels),
		pion.WithBitrate(bitrate),
		pion.WithApplication(pion.ApplicationVoIP),
		pion.WithVBR(true),
		pion.WithConstrainedVBR(false),
		pion.WithComplexity(10),
	)
	if err != nil {
		return nil, fmt.Errorf("new opus encoder: %w", err)
	}
	// The audio is one continuous stream, so the resampler keeps its filter
	// history for as long as the encoder lasts. More than two channels are
	// mixed down to one before it.
	resampler, err := resample.NewWithConfig(rate, SampleRate, min(channels, fullbandChannels),
		resample.Config{ClearAfter: resample.NeverClear})
	if err != nil {
		return nil, fmt.Errorf("new opus resampler: %w", err)
	}
	return &FullbandEncoder{
		enc: enc, resampler: resampler, channels: channels, out: make([]byte, maxPacketBytes),
	}, nil
}

// Encode takes interleaved S16LE PCM at the encoder's rate and returns the
// packets it completes, each 20 ms of audio: none while less than a frame is
// held, which is the case for one call in two when it is fed 10 ms at a time.
func (e *FullbandEncoder) Encode(pcm []byte) ([][]byte, error) {
	if e.channels > fullbandChannels {
		pcm = audio.MixChannels(pcm, e.channels)
	}
	pcm, err := e.resampler.Process(pcm)
	if err != nil {
		return nil, err
	}
	if e.channels != fullbandChannels {
		pcm = audio.RepeatChannels(pcm, fullbandChannels)
	}
	e.pending = append(e.pending, pcm...)

	var packets [][]byte
	frameBytes := FrameBytes(fullbandChannels)
	for len(e.pending) >= frameBytes {
		n, err := e.enc.Encode(e.pending[:frameBytes], e.out)
		e.pending = e.pending[frameBytes:]
		if err != nil {
			return packets, fmt.Errorf("opus encode: %w", err)
		}
		packet := make([]byte, n)
		copy(packet, e.out[:n])
		packets = append(packets, packet)
	}
	if len(e.pending) == 0 {
		e.pending = nil
	}
	return packets, nil
}

// Close frees what the encoder holds.
func (e *FullbandEncoder) Close() {
	e.resampler.Close()
}
