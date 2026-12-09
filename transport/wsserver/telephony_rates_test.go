package wsserver_test

import (
	"testing"

	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/transport/wsserver"
	"github.com/gojargo/jargo/transport/wsserver/exotel"
	"github.com/gojargo/jargo/transport/wsserver/plivo"
	"github.com/gojargo/jargo/transport/wsserver/telnyx"
	"github.com/gojargo/jargo/transport/wsserver/twilio"
)

// wireRates is a serializer that states the sample rates of its wire.
type wireRates interface {
	AudioInSampleRate() int
	AudioOutSampleRate() int
}

// provider builds one telephony serializer from the audio configuration it is
// given, with the hang-up off so that no credentials are needed.
type provider struct {
	name string
	new  func(wsserver.AudioConfig) wireRates
	rate int
}

// providers is every telephony serializer and the rate its provider streams at.
func providers() []provider {
	off := false
	return []provider{
		{"twilio", func(a wsserver.AudioConfig) wireRates {
			return twilio.New(twilio.Config{AutoHangUp: &off, Audio: a})
		}, 8000},
		{"telnyx", func(a wsserver.AudioConfig) wireRates {
			return telnyx.New(telnyx.Config{AutoHangUp: &off, Audio: a})
		}, 8000},
		{"plivo", func(a wsserver.AudioConfig) wireRates {
			return plivo.New(plivo.Config{AutoHangUp: &off, Audio: a})
		}, 8000},
		{"exotel", func(a wsserver.AudioConfig) wireRates {
			return exotel.New(exotel.Config{Audio: a})
		}, 8000},
	}
}

func TestEachSerializerStatesItsWireRate(t *testing.T) {
	t.Parallel()
	for _, p := range providers() {
		s := p.new(wsserver.AudioConfig{})
		if in, out := s.AudioInSampleRate(), s.AudioOutSampleRate(); in != p.rate || out != p.rate {
			t.Errorf("%s: wire rates = %d in, %d out, want %d", p.name, in, out, p.rate)
		}
	}
}

func TestASerializerWithoutAFixedRateStatesNone(t *testing.T) {
	t.Parallel()
	c := wsserver.NewCodec(wsserver.AudioConfig{}, 0)
	if in, out := c.AudioInSampleRate(), c.AudioOutSampleRate(); in != 0 || out != 0 {
		t.Errorf("wire rates = %d in, %d out, want none", in, out)
	}
}

func TestAudioOnAWireThatCarriesTheRateIsNotConverted(t *testing.T) {
	t.Parallel()
	c := wsserver.NewCodec(wsserver.AudioConfig{}, 0)
	c.Setup(processor.Setup{AudioInSampleRate: 16000})
	pcm := make([]byte, 480)
	for i := range pcm {
		pcm[i] = byte(i)
	}

	in, err := c.Decode(pcm, wsserver.EncodingLinear)
	if err != nil || string(in) != string(pcm) {
		t.Errorf("Decode = %d bytes, %v, want the audio as it came", len(in), err)
	}
	out, err := c.Encode(pcm, 24000, wsserver.EncodingLinear)
	if err != nil || string(out) != string(pcm) {
		t.Errorf("Encode = %d bytes, %v, want the audio as it came", len(out), err)
	}
}

func TestEncodeFailsWhenTheAudioCannotBeConverted(t *testing.T) {
	t.Parallel()
	c := wsserver.NewCodec(wsserver.AudioConfig{}, 8000)
	c.Setup(processor.Setup{AudioInSampleRate: 16000})
	t.Cleanup(c.Close)

	if out, err := c.Encode(make([]byte, 320), 0, wsserver.EncodingULaw); err == nil {
		t.Errorf("Encode at no rate = %d bytes, want an error rather than unconverted audio", len(out))
	}
}
