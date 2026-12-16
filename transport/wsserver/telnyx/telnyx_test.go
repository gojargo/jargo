package telnyx

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/gojargo/jargo/audio/g711"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/wstest"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/rtvi"
	"github.com/gojargo/jargo/transport/wsserver"
)

// wireRate is what Telnyx streams at, whatever the pipeline runs at.
const wireRate = 8000

func silence() []byte { return make([]byte, 160*2) }

// streamID is the stream the tests' serializers serve.
const streamID = "stream123"

// ready returns a serializer set up for a pipeline running at rate, receiving
// outbound and sending inbound. Every serializer is set up before it converts
// anything, so a test that skips it is testing a state the transport never puts
// it in.
//
// A configuration naming no credentials has the hang-up turned off, since New
// refuses one that is to hang up with nothing to authorize it. These tests are
// about the wire format, not about ending the call.
func ready(t *testing.T, outbound, inbound string, cfg Config, rate int) *Serializer {
	t.Helper()
	if cfg.AutoHangUp == nil && cfg.APIKey == "" {
		off := false
		cfg.AutoHangUp = &off
	}
	s, err := New(streamID, outbound, inbound, cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	setup := processor.Setup{AudioInSampleRate: rate, AudioOutSampleRate: rate}
	if err := s.Setup(setup); err != nil {
		t.Fatalf("Setup: %v", err)
	}
	t.Cleanup(s.Close)
	return s
}

// pcmu returns a serializer receiving and sending PCMU at the wire rate.
func pcmu(t *testing.T) *Serializer {
	t.Helper()
	return ready(t, EncodingPCMU, EncodingPCMU, Config{}, wireRate)
}

func TestDeserializeDecodesWithTheOutboundEncoding(t *testing.T) {
	t.Parallel()
	s := ready(t, EncodingPCMA, EncodingPCMU, Config{}, wireRate)

	alaw := encodeALaw(t, silence())
	payload := base64.StdEncoding.EncodeToString(alaw)
	f, err := wstest.OnlyFrame(s.Deserialize([]byte(`{"event":"media","media":{"payload":"` + payload + `"}}`)))
	if err != nil {
		t.Fatalf("deserialize media: %v", err)
	}
	af, ok := f.(*frames.InputAudioRawFrame)
	if !ok {
		t.Fatalf("media frame type = %T", f)
	}
	if af.SampleRate != wireRate || string(af.Audio) != string(g711.DecodeALaw(alaw)) {
		t.Fatalf("media frame = %d Hz, % x, want the A-law silence decoded", af.SampleRate, af.Audio)
	}
}

// TestDeserializeStartCarriesNoFrameAndChangesNothing checks the "start"
// message is not read for the stream's encoding: the serializer decodes with
// the outbound encoding it was built with.
func TestDeserializeStartCarriesNoFrameAndChangesNothing(t *testing.T) {
	t.Parallel()
	s := pcmu(t)

	start := `{"event":"start","stream_id":"stream-2",` +
		`"start":{"call_control_id":"cc-2","media_format":{"encoding":"PCMA"}}}`
	if f, err := wstest.OnlyFrame(s.Deserialize([]byte(start))); f != nil || err != nil {
		t.Fatalf("deserialize start = %v, %v; want nil, nil", f, err)
	}

	payload := base64.StdEncoding.EncodeToString([]byte{0x80})
	f, err := wstest.OnlyFrame(s.Deserialize([]byte(`{"event":"media","media":{"payload":"` + payload + `"}}`)))
	if err != nil {
		t.Fatalf("deserialize media: %v", err)
	}
	af, ok := f.(*frames.InputAudioRawFrame)
	if want := g711.DecodeULaw([]byte{0x80}); !ok || string(af.Audio) != string(want) {
		t.Fatalf("media frame = %v, want the payload decoded as μ-law", f)
	}
	if s.StreamID() != streamID {
		t.Errorf("StreamID = %q, want %q", s.StreamID(), streamID)
	}
}

func TestUnsupportedEncodingFails(t *testing.T) {
	t.Parallel()
	for _, enc := range []string{"L16", "pcmu", ""} {
		s := ready(t, enc, enc, Config{}, wireRate)

		_, err := s.Serialize(frames.NewTTSAudioRawFrame(silence(), wireRate, 1))
		if !errors.Is(err, ErrUnsupportedEncoding) {
			t.Errorf("%q: Serialize(audio) = %v, want ErrUnsupportedEncoding", enc, err)
		}
		payload := base64.StdEncoding.EncodeToString(make([]byte, 160))
		_, err = wstest.OnlyFrame(s.Deserialize([]byte(`{"event":"media","media":{"payload":"` + payload + `"}}`)))
		if !errors.Is(err, ErrUnsupportedEncoding) {
			t.Errorf("%q: Deserialize(media) = %v, want ErrUnsupportedEncoding", enc, err)
		}
	}
}

func TestMalformedJSONIsIgnoredNotRaised(t *testing.T) {
	t.Parallel()
	f, err := wstest.OnlyFrame(pcmu(t).Deserialize([]byte("not json")))
	if f != nil || err != nil {
		t.Fatalf("Deserialize = %v, %v; want nil, nil", f, err)
	}
}

func TestMediaEventMissingPayloadIsIgnoredNotRaised(t *testing.T) {
	t.Parallel()
	f, err := wstest.OnlyFrame(pcmu(t).Deserialize([]byte(`{"event":"media","media":{}}`)))
	if f != nil || err != nil {
		t.Fatalf("Deserialize = %v, %v; want nil, nil", f, err)
	}
}

func TestMessageMissingEventKeyIsIgnoredNotRaised(t *testing.T) {
	t.Parallel()
	f, err := wstest.OnlyFrame(pcmu(t).Deserialize([]byte(`{"foo":"bar"}`)))
	if f != nil || err != nil {
		t.Fatalf("Deserialize = %v, %v; want nil, nil", f, err)
	}
}

func TestDeserializeFailsOnAPayloadThatIsNotBase64(t *testing.T) {
	t.Parallel()
	_, err := wstest.OnlyFrame(pcmu(t).Deserialize([]byte(`{"event":"media","media":{"payload":"%%%"}}`)))
	if !errors.Is(err, ErrMalformedMessage) {
		t.Fatalf("Deserialize = %v, want ErrMalformedMessage", err)
	}
}

func TestDeserializeFailsOnAMessageOfAnotherShape(t *testing.T) {
	t.Parallel()
	for _, msg := range []string{`[1]`, `"media"`, `{"event":"media","media":"x"}`, `{"event":"dtmf","dtmf":null}`} {
		if f, err := wstest.OnlyFrame(pcmu(t).Deserialize([]byte(msg))); !errors.Is(err, ErrMalformedMessage) {
			t.Errorf("Deserialize(%s) = %v, %v; want ErrMalformedMessage", msg, f, err)
		}
	}
}

func TestSerializeAudioPCMU(t *testing.T) {
	t.Parallel()
	s := pcmu(t)
	msg, err := serialized(s.Serialize(frames.NewTTSAudioRawFrame(silence(), wireRate, 1)))
	if err != nil {
		t.Fatalf("serialize audio: %v", err)
	}
	var out mediaOut
	if err := json.Unmarshal(msg, &out); err != nil {
		t.Fatalf("unmarshal media: %v", err)
	}
	if out.Event != "media" {
		t.Fatalf("event = %q, want media", out.Event)
	}
	raw, err := base64.StdEncoding.DecodeString(out.Media.Payload)
	if err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	if len(raw) != len(silence())/2 {
		t.Fatalf("companded payload len = %d, want %d", len(raw), len(silence())/2)
	}
}

func TestSerializeEncodesWithTheInboundEncoding(t *testing.T) {
	t.Parallel()
	s := ready(t, EncodingPCMU, EncodingPCMA, Config{}, wireRate)
	// A non-silent sample so μ-law and A-law encodings differ.
	pcm := make([]byte, 4)
	pcm[0], pcm[1] = 0x00, 0x40 // 0x4000
	msg, _ := serialized(s.Serialize(frames.NewTTSAudioRawFrame(pcm, wireRate, 1)))
	var out mediaOut
	if err := json.Unmarshal(msg, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	raw, _ := base64.StdEncoding.DecodeString(out.Media.Payload)
	if got, want := raw, encodeALaw(t, pcm); string(got) != string(want) {
		t.Fatalf("payload = % x, want A-law % x", got, want)
	}
}

func TestSerializeInterruptionClear(t *testing.T) {
	t.Parallel()
	s := pcmu(t)
	msg, err := serialized(s.Serialize(frames.NewInterruptionFrame()))
	if err != nil {
		t.Fatalf("serialize interruption: %v", err)
	}
	var out event
	if err := json.Unmarshal(msg, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if out.Event != "clear" {
		t.Fatalf("event = %q, want clear", out.Event)
	}
}

// TestSetupTakesThePipelineRate checks the serializer converts to whatever rate
// the pipeline runs at, rather than forcing the pipeline down to the wire's.
func TestSetupTakesThePipelineRate(t *testing.T) {
	t.Parallel()
	for _, rate := range []int{8000, 16000, 24000} {
		s := ready(t, EncodingPCMU, EncodingPCMU, Config{}, rate)
		if got := s.codec.SampleRate(); got != rate {
			t.Errorf("pipeline rate = %d, want %d", got, rate)
		}
		if got := s.codec.AudioOutSampleRate(); got != wireRate {
			t.Errorf("wire rate = %d, want %d", got, wireRate)
		}
	}
	deprecated := wsserver.AudioConfig{SampleRate: 24000} //nolint:staticcheck // pins the deprecated field
	s := ready(t, EncodingPCMU, EncodingPCMU, Config{Audio: deprecated}, 16000)
	if got := s.codec.SampleRate(); got != 16000 {
		t.Errorf("pipeline rate = %d, want the pipeline's 16000: SampleRate has no effect", got)
	}
}

// TestConvertsBetweenWireAndPipelineRates checks a pipeline above the wire rate
// gets its audio converted at each edge rather than being pinned to 8 kHz, for
// both compandings Telnyx speaks.
func TestConvertsBetweenWireAndPipelineRates(t *testing.T) {
	t.Parallel()
	const (
		pipelineRate = 16000
		samples      = 320 // 20ms at 16kHz
		wireSamples  = 160 // the same 20ms at 8kHz
		// Enough audio that the filter length the resampler keeps in flight is
		// a small fraction of it, so what is measured is the steady-state rate
		// ratio rather than the startup transient.
		chunks = 200
	)
	for _, enc := range []string{EncodingPCMU, EncodingPCMA} {
		t.Run(enc, func(t *testing.T) {
			s := ready(t, enc, enc, Config{}, pipelineRate)

			sent := 0
			for range chunks {
				msg, err := serialized(s.Serialize(frames.NewTTSAudioRawFrame(make([]byte, samples*2), pipelineRate, 1)))
				if err != nil {
					t.Fatalf("serialize: %v", err)
				}
				if msg == nil {
					continue // the resampler is still holding the filter delay back
				}
				var out mediaOut
				if err := json.Unmarshal(msg, &out); err != nil {
					t.Fatalf("unmarshal media: %v", err)
				}
				raw, err := base64.StdEncoding.DecodeString(out.Media.Payload)
				if err != nil {
					t.Fatalf("decode payload: %v", err)
				}
				sent += len(raw)
			}
			if want := chunks * wireSamples; sent < want*9/10 || sent > want*11/10 {
				t.Errorf("outbound produced %d companded bytes, want about %d", sent, want)
			}

			payload := base64.StdEncoding.EncodeToString(make([]byte, wireSamples))
			got := 0
			for range chunks {
				f, err := wstest.OnlyFrame(s.Deserialize([]byte(`{"event":"media","media":{"payload":"` + payload + `"}}`)))
				if err != nil {
					t.Fatalf("deserialize media: %v", err)
				}
				if f == nil {
					continue
				}
				af, ok := f.(*frames.InputAudioRawFrame)
				if !ok {
					t.Fatalf("media frame type = %T, want *frames.InputAudioRawFrame", f)
				}
				if af.SampleRate != pipelineRate {
					t.Fatalf("frame sample rate = %d, want the pipeline's %d", af.SampleRate, pipelineRate)
				}
				got += len(af.Audio) / 2
			}
			if want := chunks * samples; got < want*9/10 || got > want*11/10 {
				t.Errorf("inbound produced %d samples, want about %d", got, want)
			}
		})
	}
}

// errSeveralPayloads is a frame serialized to more payloads than the one a
// test expects.
var errSeveralPayloads = errors.New("serialized to several payloads, want one")

// serialized unwraps a serializer result to the bytes of its one payload, nil
// for none. These tests are about the wire format, not about how the message
// carrying it is framed.
func serialized(payloads []wsserver.Message, err error) ([]byte, error) {
	if err != nil || len(payloads) == 0 {
		return nil, err
	}
	if len(payloads) > 1 {
		return nil, fmt.Errorf("%w: %d", errSeveralPayloads, len(payloads))
	}
	return payloads[0].Data, nil
}

// TestSerializeOutputTransportMessageIsPassedThrough checks a message the
// pipeline addresses to the client reaches the socket as its own JSON, whether
// it was sent normally or urgently.
func TestSerializeOutputTransportMessageIsPassedThrough(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		frame frames.Frame
		want  string
	}{
		{"normal", frames.NewOutputTransportMessageFrame(map[string]any{"foo": "bar"}), "bar"},
		{"urgent", frames.NewOutputTransportMessageUrgentFrame(map[string]any{"foo": "urgent"}), "urgent"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := pcmu(t)
			msg, err := serialized(s.Serialize(tc.frame))
			if err != nil {
				t.Fatalf("Serialize: %v", err)
			}
			var got map[string]any
			if err := json.Unmarshal(msg, &got); err != nil {
				t.Fatalf("Serialize produced %q: %v", msg, err)
			}
			if len(got) != 1 || got["foo"] != tc.want {
				t.Fatalf("Serialize = %q, want the message as sent", msg)
			}
		})
	}
}

// TestSerializeRTVIMessageIsDropped checks an RTVI message is not sent: RTVI is
// the protocol a browser client speaks, and Telnyx expects its own control
// messages on this socket.
func TestSerializeRTVIMessageIsDropped(t *testing.T) {
	t.Parallel()
	s := pcmu(t)
	msg := rtvi.Message{Label: rtvi.MessageLabel, Type: rtvi.TypeBotReady}
	out, err := serialized(s.Serialize(frames.NewOutputTransportMessageUrgentFrame(msg)))
	if err != nil || out != nil {
		t.Fatalf("Serialize(RTVI message) = %q, %v; want nil, nil", out, err)
	}
}

// encodeALaw encodes pcm as A-law, failing the test on an error.
func encodeALaw(t *testing.T, pcm []byte) []byte {
	t.Helper()
	out, err := g711.EncodeALaw(pcm)
	if err != nil {
		t.Fatalf("encode A-law: %v", err)
	}
	return out
}
