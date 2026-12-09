package wsserver_test

import (
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/transport/wsserver"
	"github.com/gojargo/jargo/transport/wsserver/exotel"
	"github.com/gojargo/jargo/transport/wsserver/genesys"
	"github.com/gojargo/jargo/transport/wsserver/plivo"
	"github.com/gojargo/jargo/transport/wsserver/telnyx"
	"github.com/gojargo/jargo/transport/wsserver/twilio"
	"github.com/gojargo/jargo/transport/wsserver/vonage"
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
			// With the hang-up off there is nothing for New to refuse.
			s, _ := twilio.New("stream-1", twilio.Config{AutoHangUp: &off, Audio: a})
			return s
		}, 8000},
		{"telnyx", func(a wsserver.AudioConfig) wireRates {
			// With the hang-up off there is nothing for New to refuse.
			s, _ := telnyx.New("stream-1", telnyx.EncodingPCMU, telnyx.EncodingPCMU,
				telnyx.Config{AutoHangUp: &off, Audio: a})
			return s
		}, 8000},
		{"plivo", func(a wsserver.AudioConfig) wireRates {
			s, _ := plivo.New("stream-1", plivo.Config{AutoHangUp: &off, Audio: a})
			return s
		}, 8000},
		{"exotel", func(a wsserver.AudioConfig) wireRates {
			return exotel.New("stream-1", exotel.Config{Audio: a})
		}, 8000},
		{"genesys", func(a wsserver.AudioConfig) wireRates {
			// The default channel layout and format are always accepted.
			s, _ := genesys.New(genesys.Config{Audio: a})
			return s
		}, 8000},
		{"vonage", func(a wsserver.AudioConfig) wireRates {
			return vonage.New(vonage.Config{Audio: a})
		}, 16000},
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

// deprecationsWhile runs build and returns the deprecation warnings it logged.
//
// It swaps the default logger, so a test calling it must not run in parallel.
func deprecationsWhile(t *testing.T, build func()) string {
	t.Helper()
	var logs strings.Builder
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn})))
	defer slog.SetDefault(previous)
	build()
	return logs.String()
}

func TestTheProviderRateSetsBothWireRates(t *testing.T) {
	for _, p := range providers() {
		var s wireRates
		logs := deprecationsWhile(t, func() { s = p.new(wsserver.AudioConfig{WireSampleRate: 16000}) })

		if in, out := s.AudioInSampleRate(), s.AudioOutSampleRate(); in != 16000 || out != 16000 {
			t.Errorf("%s: wire rates = %d in, %d out, want 16000", p.name, in, out)
		}
		if !strings.Contains(logs, "AudioConfig.WireSampleRate is deprecated") {
			t.Errorf("%s: logged %q, want the deprecation warning", p.name, logs)
		}
	}
}

func TestAWireRateGivenAlongsideWins(t *testing.T) {
	off := false
	var s *twilio.Serializer
	deprecationsWhile(t, func() {
		s, _ = twilio.New("stream-1", twilio.Config{AutoHangUp: &off, Audio: wsserver.AudioConfig{
			WireSampleRate: 16000, AudioOutSampleRate: 8000,
		}})
	})

	if in, out := s.AudioInSampleRate(), s.AudioOutSampleRate(); in != 16000 || out != 8000 {
		t.Errorf("wire rates = %d in, %d out, want 16000 in and 8000 out", in, out)
	}
}

func TestSampleRateWarns(t *testing.T) {
	for _, p := range providers() {
		logs := deprecationsWhile(t, func() { p.new(wsserver.AudioConfig{SampleRate: 16000}) })

		if !strings.Contains(logs, "AudioConfig.SampleRate is deprecated") {
			t.Errorf("%s: logged %q, want the deprecation warning", p.name, logs)
		}
	}
}

func TestResamplerClearAfterWarns(t *testing.T) {
	off := false
	builds := map[string]func(wsserver.AudioConfig){
		"codec":  func(a wsserver.AudioConfig) { wsserver.NewCodec(a, 0) },
		"twilio": func(a wsserver.AudioConfig) { _, _ = twilio.New("stream-1", twilio.Config{AutoHangUp: &off, Audio: a}) },
	}
	for name, build := range builds {
		logs := deprecationsWhile(t, func() { build(wsserver.AudioConfig{ResamplerClearAfter: 500 * time.Millisecond}) })

		if !strings.Contains(logs, "ResamplerClearAfter") {
			t.Errorf("%s: logged %q, want the deprecation warning", name, logs)
		}
	}
}

func TestAWireRateLearnedOnTheConnectionFillsOnlyTheDirectionsWithoutOne(t *testing.T) {
	t.Parallel()
	c := wsserver.NewCodec(wsserver.AudioConfig{AudioOutSampleRate: 8000}, 0)

	c.FillWireRate(16000)

	if in, out := c.AudioInSampleRate(), c.AudioOutSampleRate(); in != 16000 || out != 8000 {
		t.Errorf("wire rates = %d in, %d out, want 16000 in and 8000 out", in, out)
	}
}
