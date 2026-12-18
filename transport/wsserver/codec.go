package wsserver

import (
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/gojargo/jargo/audio"
	"github.com/gojargo/jargo/audio/resample"
	"github.com/gojargo/jargo/processor"
)

// errResamplerRates reports a stream resampler asked to convert between rates
// other than the ones it was built for.
var errResamplerRates = errors.New("wsserver: the inbound resampler cannot be reused with different sample rates")

// Encoding is the companding a provider uses on the wire.
type Encoding int

const (
	// EncodingULaw is G.711 μ-law, the North American and Japanese variant, and
	// what every provider here uses by default.
	EncodingULaw Encoding = iota
	// EncodingALaw is G.711 A-law, used elsewhere.
	EncodingALaw
	// EncodingLinear is uncompanded 16-bit signed little-endian PCM, which a
	// provider streaming raw samples uses. Only the rate is converted.
	EncodingLinear
)

// AudioConfig configures the conversion between the audio on a wire and the
// PCM a pipeline carries: incoming audio is converted from AudioInSampleRate to
// the pipeline's input rate, and outgoing audio from the rate it was produced
// at to AudioOutSampleRate.
//
// A provider's serializer fills a wire rate left at zero with the rate the
// provider streams at, so the zero value is the right one for a telephony
// provider: 8 kHz on the wire, the pipeline's own rate on the inside.
type AudioConfig struct {
	// AudioInSampleRate is the sample rate of the audio received on the wire,
	// which is converted to the pipeline's input rate. Zero takes the rate the
	// provider streams at; for a wire format that carries the rate with the
	// audio, it means the audio is passed through unconverted.
	AudioInSampleRate int
	// AudioOutSampleRate is the sample rate of the audio sent on the wire,
	// which audio is converted to before it is encoded. Zero takes the rate the
	// provider streams at; for a wire format that carries the rate with the
	// audio, it means the audio is passed through unconverted.
	AudioOutSampleRate int
	// WireSampleRate is the rate the provider streams at, both ways. It sets
	// AudioInSampleRate and AudioOutSampleRate, and a rate given for either of
	// them wins over it.
	//
	// Deprecated: Use AudioInSampleRate and AudioOutSampleRate instead.
	WireSampleRate int
	// SampleRate has no effect: incoming audio is converted to the pipeline's
	// input rate.
	//
	// Deprecated: Use pipeline.Params.AudioInSampleRate instead.
	SampleRate int
	// ResamplerClearAfter has no effect: the serializer resets the resampler of
	// its outgoing audio on an interruption.
	//
	// Deprecated: No replacement.
	ResamplerClearAfter time.Duration
}

// Codec converts between the audio on a wire and the PCM a pipeline carries:
// it decodes and encodes the wire's companding, and converts incoming audio to
// the pipeline's input rate and outgoing audio to the wire's rate.
//
// It exists because the wire rate and the pipeline rate are not the same
// question. Telephony is 8 kHz on the wire and always will be, but a pipeline
// that runs at 8 kHz throughout hands 8 kHz to its transcriber and asks its
// voice for 8 kHz back, which is audibly worse than converting once at each
// edge. A Codec is that edge.
//
// Call Setup with the pipeline's configuration before it converts anything:
// that is what tells it the rate incoming audio is converted to. Outgoing audio
// has already been paced by the output transport, and the stream resampler
// keeps that pace.
type Codec struct {
	// audioInRate and audioOutRate are the wire's rates in each direction,
	// zero for a wire that carries the rate with the audio.
	audioInRate  int
	audioOutRate int
	// sampleRate is the pipeline's input rate, which incoming audio is
	// converted to. Set in Setup.
	sampleRate int

	// in is built on the first audio received. inRate is the pipeline rate it
	// converts to: a stream resampler converts between one pair of rates.
	in     *resample.Resampler
	inRate int
	// out is built on the first audio sent, once the rate that audio actually
	// arrives at is known, and built again when it arrives at another one.
	out     *resample.Resampler
	outRate int
}

// NewCodec builds a Codec for cfg. wireRate is the rate the provider streams
// at, which fills whichever of cfg's two wire rates is left at zero; zero
// leaves such a direction unconverted, for a wire format that carries the rate
// with the audio. Setup must be called before it converts anything.
//
// It logs a deprecation warning for each deprecated field cfg sets.
func NewCodec(cfg AudioConfig, wireRate int) *Codec {
	in, out := cfg.AudioInSampleRate, cfg.AudioOutSampleRate
	if cfg.WireSampleRate > 0 {
		slog.Warn("wsserver: AudioConfig.WireSampleRate is deprecated and will be removed. " +
			"Use AudioInSampleRate and AudioOutSampleRate instead.")
		if in <= 0 {
			in = cfg.WireSampleRate
		}
		if out <= 0 {
			out = cfg.WireSampleRate
		}
	}
	if cfg.SampleRate > 0 {
		slog.Warn("wsserver: AudioConfig.SampleRate is deprecated and will be removed. " +
			"Use pipeline.Params.AudioInSampleRate instead.")
	}
	if cfg.ResamplerClearAfter != 0 {
		slog.Warn("wsserver: AudioConfig.ResamplerClearAfter is deprecated and will be removed. " +
			"No replacement.")
	}
	if in <= 0 {
		in = wireRate
	}
	if out <= 0 {
		out = wireRate
	}
	return &Codec{audioInRate: max(in, 0), audioOutRate: max(out, 0)}
}

// Setup takes the pipeline's input rate, which incoming audio is converted to.
// A serializer calls it from its own Setup.
func (c *Codec) Setup(s processor.Setup) {
	c.sampleRate = s.AudioInSampleRate
}

// FillWireRate makes rate the wire rate of each direction that has none, for a
// provider that states the rate on the connection rather than ahead of it. A
// direction given a rate when the Codec was built keeps it. A serializer calls
// it once, before it converts audio in a direction that had no rate.
func (c *Codec) FillWireRate(rate int) {
	if rate <= 0 {
		return
	}
	if c.audioInRate <= 0 {
		c.audioInRate = rate
	}
	if c.audioOutRate <= 0 {
		c.audioOutRate = rate
	}
}

// SetAudioInSampleRate makes rate the sample rate of the audio received on the
// wire, for a provider that negotiates the rate on the connection and can
// negotiate it again. A stream resampler converts between one pair of rates,
// so a changed rate starts a new one. Zero passes the audio through
// unconverted.
func (c *Codec) SetAudioInSampleRate(rate int) {
	rate = max(rate, 0)
	if rate != c.audioInRate {
		c.closeIn()
	}
	c.audioInRate = rate
}

// SetAudioOutSampleRate makes rate the sample rate of the audio sent on the
// wire. See SetAudioInSampleRate.
func (c *Codec) SetAudioOutSampleRate(rate int) {
	rate = max(rate, 0)
	if rate != c.audioOutRate {
		c.closeOut()
	}
	c.audioOutRate = rate
}

// AudioInSampleRate is the sample rate of the audio received on the wire, or
// zero when the wire format carries it.
func (c *Codec) AudioInSampleRate() int { return c.audioInRate }

// AudioOutSampleRate is the sample rate of the audio sent on the wire, or zero
// when the wire format carries it.
func (c *Codec) AudioOutSampleRate() int { return c.audioOutRate }

// SampleRate is the pipeline rate incoming audio is converted to, and the rate
// the frames the Codec produces are tagged with.
func (c *Codec) SampleRate() int { return c.sampleRate }

// Decode converts one chunk of companded wire audio to PCM at the pipeline
// rate. It returns no audio when the conversion has nothing to emit yet, and
// the caller sends no frame for it, exactly as it would for a message carrying
// no audio. It fails when the audio cannot be converted to the pipeline rate,
// and when linear PCM it has to resample is not a whole number of samples.
func (c *Codec) Decode(companded []byte, enc Encoding) ([]byte, error) {
	r, err := c.inputResampler()
	if err != nil {
		return nil, err
	}
	switch enc {
	case EncodingALaw:
		return audio.ALawToPCM(companded, r)
	case EncodingLinear:
		return audio.ResamplePCM(companded, r)
	default:
		return audio.ULawToPCM(companded, r)
	}
}

// Encode converts one chunk of PCM at frameRate to companded wire audio. It
// returns no audio when the conversion has nothing to emit yet; see Decode. It
// fails when the audio cannot be converted to the wire rate, and for PCM that
// is not a whole number of samples.
func (c *Codec) Encode(pcm []byte, frameRate int, enc Encoding) ([]byte, error) {
	r, err := c.outputResampler(frameRate)
	if err != nil {
		return nil, err
	}
	switch enc {
	case EncodingALaw:
		return audio.PCMToALaw(pcm, r)
	case EncodingLinear:
		return audio.ResamplePCM(pcm, r)
	default:
		return audio.PCMToULaw(pcm, r)
	}
}

// ResetOut discards the outgoing audio still in the resampler, for a reply
// that was cut off: its tail must not be heard at the start of what is sent
// next. A serializer calls it on an interruption.
func (c *Codec) ResetOut() {
	if c.out != nil {
		c.out.Clear()
	}
}

// inputResampler returns the resampler converting audio received at the wire
// rate to the pipeline rate, building it on first use. It returns nil when
// there is nothing to convert: the wire carries the rate, or runs at the
// pipeline's.
func (c *Codec) inputResampler() (*resample.Resampler, error) {
	if c.audioInRate <= 0 || c.audioInRate == c.sampleRate {
		return nil, nil //nolint:nilnil // no conversion to make
	}
	if c.in == nil {
		r, err := resample.New(c.audioInRate, c.sampleRate, 1)
		if err != nil {
			return nil, err
		}
		c.in, c.inRate = r, c.sampleRate
	} else if c.inRate != c.sampleRate {
		return nil, fmt.Errorf("%w: expected %d->%d, got %d->%d",
			errResamplerRates, c.audioInRate, c.inRate, c.audioInRate, c.sampleRate)
	}
	return c.in, nil
}

// outputResampler returns the resampler converting audio at frameRate to the
// wire rate, or nil when there is nothing to convert: the wire carries the
// rate, or the audio is already at it. The rate is taken from the audio rather
// than from the pipeline because that is what the samples were actually
// produced at. A stream resampler converts from one rate, so audio arriving at
// another one starts a new resampler.
func (c *Codec) outputResampler(frameRate int) (*resample.Resampler, error) {
	if c.audioOutRate <= 0 {
		return nil, nil //nolint:nilnil // no conversion to make
	}
	if c.outRate != 0 && frameRate != c.outRate {
		c.closeOut()
	}
	c.outRate = frameRate
	if frameRate == c.audioOutRate {
		return nil, nil //nolint:nilnil // no conversion to make
	}
	if c.out == nil {
		r, err := resample.New(frameRate, c.audioOutRate, 1)
		if err != nil {
			return nil, err
		}
		c.out = r
	}
	return c.out, nil
}

// Close releases the resamplers. A serializer that holds a Codec closes it when
// the session ends.
func (c *Codec) Close() {
	c.closeIn()
	c.closeOut()
}

func (c *Codec) closeIn() {
	if c.in != nil {
		c.in.Close()
		c.in = nil
		c.inRate = 0
	}
}

func (c *Codec) closeOut() {
	if c.out != nil {
		c.out.Close()
		c.out = nil
		c.outRate = 0
	}
}
