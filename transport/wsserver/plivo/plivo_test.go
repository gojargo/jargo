package plivo

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/gojargo/jargo/audio/g711"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/wstest"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/rtvi"
	"github.com/gojargo/jargo/transport/wsserver"
)

// wireRate is what Plivo streams at, whatever the pipeline runs at.
const wireRate = 8000

// silence is 20 ms of 8 kHz mono PCM (160 samples).
func silence() []byte { return make([]byte, 160*2) }

// streamID is the stream the tests' serializers serve.
const streamID = "stream-1"

// ready returns a serializer set up for a pipeline running at rate. Every
// serializer is set up before it converts anything, so a test that skips it is
// testing a state the transport never puts it in.
//
// A configuration naming no credentials has the hang-up turned off, since New
// refuses one that is to hang up with nothing to authorize it. These tests are
// about the wire format, not about ending the call.
func ready(t *testing.T, cfg Config, rate int) *Serializer {
	t.Helper()
	if cfg.AutoHangUp == nil && cfg.AuthID == "" {
		off := false
		cfg.AutoHangUp = &off
	}
	s, err := New(streamID, cfg)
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

func TestDeserializeMedia(t *testing.T) {
	t.Parallel()
	s := ready(t, Config{}, wireRate)

	ulaw := encodeULaw(t, silence())
	payload := base64.StdEncoding.EncodeToString(ulaw)
	media := `{"event":"media","media":{"payload":"` + payload + `"}}`
	f, err := wstest.OnlyFrame(s.Deserialize([]byte(media)))
	if err != nil {
		t.Fatalf("deserialize media: %v", err)
	}
	af, ok := f.(*frames.InputAudioRawFrame)
	if !ok {
		t.Fatalf("media frame type = %T, want *InputAudioRawFrame", f)
	}
	if af.SampleRate != wireRate || af.NumChannels != 1 {
		t.Fatalf("media frame = %d Hz/%d ch, want %d/1", af.SampleRate, af.NumChannels, wireRate)
	}
	if string(af.Audio) != string(g711.DecodeULaw(ulaw)) {
		t.Fatal("audio was not μ-law decoded")
	}
}

// TestDeserializeStartCarriesNoFrameAndChangesNothing checks the "start"
// message is not read for the stream: the serializer addresses the stream it
// was built for.
func TestDeserializeStartCarriesNoFrameAndChangesNothing(t *testing.T) {
	t.Parallel()
	s := ready(t, Config{}, wireRate)

	start := `{"event":"start","start":{"streamId":"stream-2","callId":"call-2"}}`
	if f, err := wstest.OnlyFrame(s.Deserialize([]byte(start))); f != nil || err != nil {
		t.Fatalf("deserialize start = %v, %v; want nil, nil", f, err)
	}
	msg, err := serialized(s.Serialize(frames.NewInterruptionFrame()))
	if err != nil {
		t.Fatalf("serialize interruption: %v", err)
	}
	var out clearAudio
	if err := json.Unmarshal(msg, &out); err != nil || out.StreamID != streamID {
		t.Fatalf("clearAudio = %+v, %v; want it addressed to %s", out, err, streamID)
	}
}

func TestDeserializeDTMF(t *testing.T) {
	t.Parallel()
	s := ready(t, Config{}, wireRate)
	f, err := wstest.OnlyFrame(s.Deserialize([]byte(`{"event":"dtmf","dtmf":{"digit":"5"}}`)))
	if err != nil {
		t.Fatalf("deserialize dtmf: %v", err)
	}
	d, ok := f.(*frames.InputDTMFFrame)
	if !ok {
		t.Fatalf("dtmf frame type = %T, want *InputDTMFFrame", f)
	}
	if d.Button != frames.KeypadFive {
		t.Fatalf("dtmf button = %q, want 5", d.Button)
	}
}

// TestDeserializeDTMFWithoutADigitIsDroppedSilently checks a DTMF event naming
// no digit yields nothing and logs nothing, while one naming a digit that is
// not a keypad key yields nothing and is logged. The test swaps the default
// logger, so it does not run in parallel.
func TestDeserializeDTMFWithoutADigitIsDroppedSilently(t *testing.T) {
	s := ready(t, Config{}, wireRate)
	var logs strings.Builder
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	defer slog.SetDefault(previous)

	noDigit := []string{`{"event":"dtmf","dtmf":{"digit":""}}`, `{"event":"dtmf","dtmf":{}}`, `{"event":"dtmf"}`}
	for _, msg := range noDigit {
		if f, err := wstest.OnlyFrame(s.Deserialize([]byte(msg))); f != nil || err != nil {
			t.Errorf("Deserialize(%s) = %v, %v; want nil, nil", msg, f, err)
		}
	}
	if logs.Len() != 0 {
		t.Errorf("logged %q for a DTMF event without a digit, want nothing", logs.String())
	}

	if f, err := wstest.OnlyFrame(s.Deserialize([]byte(`{"event":"dtmf","dtmf":{"digit":"x"}}`))); f != nil || err != nil {
		t.Errorf("Deserialize(x) = %v, %v; want nil, nil", f, err)
	}
	if !strings.Contains(logs.String(), "level=WARN") || !strings.Contains(logs.String(), "digit=x") {
		t.Errorf("logged %q for an invalid digit, want a warning naming it", logs.String())
	}
}

func TestMalformedJSONIsIgnoredNotRaised(t *testing.T) {
	t.Parallel()
	f, err := wstest.OnlyFrame(ready(t, Config{}, wireRate).Deserialize([]byte("not json")))
	if f != nil || err != nil {
		t.Fatalf("Deserialize = %v, %v; want nil, nil", f, err)
	}
}

func TestMediaEventMissingPayloadIsIgnoredNotRaised(t *testing.T) {
	t.Parallel()
	f, err := wstest.OnlyFrame(ready(t, Config{}, wireRate).Deserialize([]byte(`{"event":"media","media":{}}`)))
	if f != nil || err != nil {
		t.Fatalf("Deserialize = %v, %v; want nil, nil", f, err)
	}
}

func TestMessageMissingEventKeyIsIgnoredNotRaised(t *testing.T) {
	t.Parallel()
	f, err := wstest.OnlyFrame(ready(t, Config{}, wireRate).Deserialize([]byte(`{"foo":"bar"}`)))
	if f != nil || err != nil {
		t.Fatalf("Deserialize = %v, %v; want nil, nil", f, err)
	}
}

func TestDeserializeFailsOnAPayloadThatIsNotBase64(t *testing.T) {
	t.Parallel()
	_, err := wstest.OnlyFrame(
		ready(t, Config{}, wireRate).Deserialize([]byte(`{"event":"media","media":{"payload":"%%%"}}`)),
	)
	if !errors.Is(err, ErrMalformedMessage) {
		t.Fatalf("Deserialize = %v, want ErrMalformedMessage", err)
	}
}

func TestDeserializeFailsOnAMessageOfAnotherShape(t *testing.T) {
	t.Parallel()
	for _, msg := range []string{`[1]`, `"media"`, `{"event":"media","media":"x"}`, `{"event":"dtmf","dtmf":null}`} {
		if f, err := wstest.OnlyFrame(
			ready(t, Config{}, wireRate).Deserialize([]byte(msg)),
		); !errors.Is(err, ErrMalformedMessage) {
			t.Errorf("Deserialize(%s) = %v, %v; want ErrMalformedMessage", msg, f, err)
		}
	}
}

// The two directions can run at different wire rates: here the stream is
// received at 8 kHz and played at 16 kHz, which playAudio announces.
func TestWireRatesPerDirection(t *testing.T) {
	t.Parallel()
	s := ready(t, Config{Audio: wsserver.AudioConfig{AudioInSampleRate: 8000, AudioOutSampleRate: 16000}}, 16000)
	if in, out := s.codec.AudioInSampleRate(), s.codec.AudioOutSampleRate(); in != 8000 || out != 16000 {
		t.Fatalf("wire rates = %d in, %d out, want 8000 and 16000", in, out)
	}
	pcm := make([]byte, 640) // 20 ms at 16 kHz
	msg, err := serialized(s.Serialize(frames.NewTTSAudioRawFrame(pcm, 16000, 1)))
	if err != nil {
		t.Fatalf("serialize audio: %v", err)
	}
	var out playAudio
	if err := json.Unmarshal(msg, &out); err != nil {
		t.Fatalf("unmarshal playAudio: %v", err)
	}
	if out.Media.SampleRate != 16000 {
		t.Errorf("playAudio announces %d Hz, want the outbound wire rate 16000", out.Media.SampleRate)
	}
	if raw, _ := base64.StdEncoding.DecodeString(out.Media.Payload); len(raw) != 320 {
		t.Errorf("payload = %d bytes, want 320: 20 ms at 16 kHz, not converted down", len(raw))
	}
}

func TestSerializeAudio(t *testing.T) {
	t.Parallel()
	s := ready(t, Config{}, wireRate)
	msg, err := serialized(s.Serialize(frames.NewTTSAudioRawFrame(silence(), wireRate, 1)))
	if err != nil {
		t.Fatalf("serialize audio: %v", err)
	}
	var out playAudio
	if err := json.Unmarshal(msg, &out); err != nil {
		t.Fatalf("unmarshal playAudio: %v", err)
	}
	if out.Event != "playAudio" || out.StreamID != streamID {
		t.Fatalf("playAudio = %+v, want event playAudio / %s", out, streamID)
	}
	if out.Media.ContentType != "audio/x-mulaw" || out.Media.SampleRate != wireRate {
		t.Fatalf("media header = %+v", out.Media)
	}
	raw, err := base64.StdEncoding.DecodeString(out.Media.Payload)
	if err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	if len(raw) != len(silence())/2 {
		t.Fatalf("μ-law payload len = %d, want %d", len(raw), len(silence())/2)
	}
}

func TestSerializeInterruption(t *testing.T) {
	t.Parallel()
	s := ready(t, Config{}, wireRate)
	msg, err := serialized(s.Serialize(frames.NewInterruptionFrame()))
	if err != nil {
		t.Fatalf("serialize interruption: %v", err)
	}
	var out clearAudio
	if err := json.Unmarshal(msg, &out); err != nil {
		t.Fatalf("unmarshal clearAudio: %v", err)
	}
	if out.Event != "clearAudio" || out.StreamID != streamID {
		t.Fatalf("clearAudio = %+v", out)
	}
}

// TestSetupTakesThePipelineRate checks the serializer converts to whatever rate
// the pipeline runs at, rather than forcing the pipeline down to the wire's.
func TestSetupTakesThePipelineRate(t *testing.T) {
	t.Parallel()
	for _, rate := range []int{8000, 16000, 24000} {
		s := ready(t, Config{}, rate)
		if got := s.codec.SampleRate(); got != rate {
			t.Errorf("pipeline rate = %d, want %d", got, rate)
		}
		if got := s.codec.AudioOutSampleRate(); got != wireRate {
			t.Errorf("wire rate = %d, want %d", got, wireRate)
		}
	}
	deprecated := wsserver.AudioConfig{SampleRate: 24000} //nolint:staticcheck // pins the deprecated field
	s := ready(t, Config{Audio: deprecated}, 16000)
	if got := s.codec.SampleRate(); got != 16000 {
		t.Errorf("pipeline rate = %d, want the pipeline's 16000: SampleRate has no effect", got)
	}
}

// TestConvertsBetweenWireAndPipelineRates checks a pipeline above the wire rate
// gets its audio converted at each edge rather than being pinned to 8 kHz, and
// that the payload still announces the rate it is actually at.
func TestConvertsBetweenWireAndPipelineRates(t *testing.T) {
	t.Parallel()
	const (
		pipelineRate = 16000
		samples      = 320 // 20ms at 16kHz
		// Enough audio that the filter length the resampler keeps in flight is
		// a small fraction of it, so what is measured is the steady-state rate
		// ratio rather than the startup transient.
		chunks = 200
	)
	s := ready(t, Config{}, pipelineRate)

	sent := 0
	for range chunks {
		msg, err := serialized(s.Serialize(frames.NewTTSAudioRawFrame(make([]byte, samples*2), pipelineRate, 1)))
		if err != nil {
			t.Fatalf("serialize: %v", err)
		}
		if msg == nil {
			continue // the resampler is still holding the filter delay back
		}
		var out playAudio
		if err := json.Unmarshal(msg, &out); err != nil {
			t.Fatalf("unmarshal playAudio: %v", err)
		}
		if out.Media.SampleRate != wireRate {
			t.Fatalf("payload announces %d Hz, want the wire's %d", out.Media.SampleRate, wireRate)
		}
		raw, err := base64.StdEncoding.DecodeString(out.Media.Payload)
		if err != nil {
			t.Fatalf("decode payload: %v", err)
		}
		sent += len(raw)
	}
	if want := chunks * samples * wireRate / pipelineRate; sent < want*9/10 || sent > want*11/10 {
		t.Errorf("outbound produced %d μ-law bytes, want about %d", sent, want)
	}

	// Inbound the other way: 8 kHz on the wire arrives as 16 kHz in the pipeline.
	payload := base64.StdEncoding.EncodeToString(make([]byte, 160))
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
	if want := chunks * 160 * pipelineRate / wireRate; got < want*9/10 || got > want*11/10 {
		t.Errorf("inbound produced %d samples, want about %d", got, want)
	}
}

// TestSerializeApplicationMessage covers the message path: a message the
// pipeline addresses to the client is sent as the provider's own JSON, and an
// RTVI message is not. RTVI is the protocol a browser client speaks, and Plivo
// expects its own control messages on this socket.
func TestSerializeApplicationMessage(t *testing.T) {
	t.Parallel()
	s := ready(t, Config{}, wireRate)

	out, err := serialized(s.Serialize(frames.NewOutputTransportMessageUrgentFrame(
		map[string]any{"event": "provider-control"})))
	if err != nil {
		t.Fatalf("Serialize: %v", err)
	}
	var got map[string]any
	if err := json.Unmarshal(out, &got); err != nil {
		t.Fatalf("Serialize produced %q: %v", out, err)
	}
	if got["event"] != "provider-control" {
		t.Errorf("Serialize = %q, want the provider's own message", out)
	}

	rtviMsg := rtvi.Message{Label: rtvi.MessageLabel, Type: rtvi.TypeBotReady}
	out, err = serialized(s.Serialize(frames.NewOutputTransportMessageUrgentFrame(rtviMsg)))
	if err != nil || out != nil {
		t.Errorf("Serialize(RTVI message) = %q, %v; want nil, nil", out, err)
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

// encodeULaw encodes pcm as μ-law, failing the test on an error.
func encodeULaw(t *testing.T, pcm []byte) []byte {
	t.Helper()
	out, err := g711.EncodeULaw(pcm)
	if err != nil {
		t.Fatalf("encode μ-law: %v", err)
	}
	return out
}
