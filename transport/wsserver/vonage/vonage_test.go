package vonage

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/wstest"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/rtvi"
	"github.com/gojargo/jargo/transport/wsserver"
)

// wireRate is the connector's default stream rate, whatever the pipeline runs
// at.
const wireRate = 16000

func pcm() []byte {
	b := make([]byte, 320*2)
	for i := range b {
		b[i] = byte(i)
	}
	return b
}

// ready returns a serializer set up for a pipeline running at rate. Every
// serializer is set up before it converts anything, so a test that skips it is
// testing a state the transport never puts it in.
func ready(t *testing.T, cfg Config, rate int) *Serializer {
	t.Helper()
	s := New(cfg)
	if err := s.Setup(processor.Setup{AudioInSampleRate: rate, AudioOutSampleRate: rate}); err != nil {
		t.Fatalf("Setup: %v", err)
	}
	t.Cleanup(s.Close)
	return s
}

func text(data string) wsserver.Message   { return wsserver.Message{Data: []byte(data)} }
func binary(data []byte) wsserver.Message { return wsserver.Message{Data: data, Binary: true} }

// logged runs fn with the default logger writing every level to the returned
// builder. It swaps the default logger, so a test calling it does not run in
// parallel.
func logged(t *testing.T, fn func()) string {
	t.Helper()
	var logs strings.Builder
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	defer slog.SetDefault(previous)
	fn()
	return logs.String()
}

func TestWireRatesDefaultTo16kHz(t *testing.T) {
	t.Parallel()
	s := New(Config{})
	if in, out := s.AudioInSampleRate(), s.AudioOutSampleRate(); in != wireRate || out != wireRate {
		t.Errorf("wire rates = %d in, %d out, want %d", in, out, wireRate)
	}
}

func TestWireRatesPerDirection(t *testing.T) {
	t.Parallel()
	s := New(Config{Audio: wsserver.AudioConfig{AudioInSampleRate: 8000, AudioOutSampleRate: 24000}})
	if in, out := s.AudioInSampleRate(), s.AudioOutSampleRate(); in != 8000 || out != 24000 {
		t.Errorf("wire rates = %d in, %d out, want 8000 in and 24000 out", in, out)
	}
}

func TestABinaryMessageIsMonoAudioAtThePipelineRate(t *testing.T) {
	t.Parallel()
	s := ready(t, Config{}, wireRate)

	f, err := wstest.OnlyFrame(s.DeserializeMessage(binary(pcm())))
	if err != nil {
		t.Fatalf("DeserializeMessage: %v", err)
	}
	af, ok := f.(*frames.InputAudioRawFrame)
	if !ok {
		t.Fatalf("frame = %T, want *frames.InputAudioRawFrame", f)
	}
	if af.SampleRate != wireRate || af.NumChannels != 1 {
		t.Errorf("frame = %d Hz, %d channels; want %d Hz mono", af.SampleRate, af.NumChannels, wireRate)
	}
	if !bytes.Equal(af.Audio, pcm()) {
		t.Errorf("audio changed on the way in at the wire rate")
	}
}

func TestAnEmptyBinaryMessageCarriesNoFrame(t *testing.T) {
	t.Parallel()
	s := ready(t, Config{}, wireRate)

	if f, err := wstest.OnlyFrame(s.DeserializeMessage(binary(nil))); f != nil || err != nil {
		t.Errorf("DeserializeMessage(empty) = %v, %v; want nil, nil", f, err)
	}
}

func TestATextMessageIsAnEvent(t *testing.T) {
	t.Parallel()
	s := ready(t, Config{}, wireRate)

	f, err := wstest.OnlyFrame(s.DeserializeMessage(text(`{"event":"websocket:dtmf","digit":"5"}`)))
	if err != nil {
		t.Fatalf("DeserializeMessage: %v", err)
	}
	if d, ok := f.(*frames.InputDTMFFrame); !ok || d.Button != frames.KeypadFive {
		t.Errorf("frame = %T %+v, want the keypress 5", f, f)
	}
}

func TestEventsWithoutAFrameAreLoggedAtDebug(t *testing.T) {
	s := ready(t, Config{}, wireRate)
	for msg, want := range map[string]string{
		`{"event":"websocket:connected","content-type":"audio/l16;rate=16000"}`: `content_type="audio/l16;rate=16000"`,
		`{"event":"websocket:cleared"}`:                                         "audio buffer cleared",
		`{"event":"websocket:notify","payload":{"k":"v"}}`:                      "notify event",
		`{"event":"websocket:something-else"}`:                                  "event=websocket:something-else",
		`{"content-type":"audio/l16;rate=16000"}`:                               "vonage: event",
	} {
		var f frames.Frame
		var err error
		logs := logged(t, func() { f, err = wstest.OnlyFrame(s.DeserializeMessage(text(msg))) })

		if f != nil || err != nil {
			t.Errorf("Deserialize(%s) = %v, %v; want nil, nil", msg, f, err)
		}
		if !strings.Contains(logs, "level=DEBUG") || !strings.Contains(logs, want) {
			t.Errorf("Deserialize(%s) logged %q, want %q at debug", msg, logs, want)
		}
	}
}

func TestDTMFDigitIsReadWhereverTheConnectorPutsIt(t *testing.T) {
	t.Parallel()
	s := ready(t, Config{}, wireRate)
	for msg, want := range map[string]frames.KeypadEntry{
		`{"event":"websocket:dtmf","digit":"#"}`:                      frames.KeypadPound,
		`{"event":"websocket:dtmf","dtmf":{"digit":"*"}}`:             frames.KeypadStar,
		`{"event":"websocket:dtmf","digit":7}`:                        frames.KeypadSeven,
		`{"event":"websocket:dtmf","dtmf":{"digit":0}}`:               frames.KeypadZero,
		`{"event":"websocket:dtmf","digit":0,"dtmf":{"digit":"3"}}`:   frames.KeypadThree,
		`{"event":"websocket:dtmf","digit":"","dtmf":{"digit":"9"}}`:  frames.KeypadNine,
		`{"event":"websocket:dtmf","digit":"1","dtmf":{"digit":"2"}}`: frames.KeypadOne,
	} {
		f, err := wstest.OnlyFrame(s.Deserialize([]byte(msg)))
		if err != nil {
			t.Fatalf("Deserialize(%s): %v", msg, err)
		}
		if d, ok := f.(*frames.InputDTMFFrame); !ok || d.Button != want {
			t.Errorf("Deserialize(%s) = %T %+v, want the keypress %s", msg, f, f, want)
		}
	}
}

func TestADTMFEventWithoutADigitIsLoggedAtWarning(t *testing.T) {
	s := ready(t, Config{}, wireRate)
	for _, msg := range []string{
		`{"event":"websocket:dtmf"}`,
		`{"event":"websocket:dtmf","digit":null,"dtmf":{}}`,
		`{"event":"websocket:dtmf","digit":""}`,
	} {
		var f frames.Frame
		var err error
		logs := logged(t, func() { f, err = wstest.OnlyFrame(s.Deserialize([]byte(msg))) })

		if f != nil || err != nil {
			t.Errorf("Deserialize(%s) = %v, %v; want nil, nil", msg, f, err)
		}
		if !strings.Contains(logs, "level=WARN") || !strings.Contains(logs, "no digit found") {
			t.Errorf("Deserialize(%s) logged %q, want the missing digit at warning", msg, logs)
		}
	}
}

func TestADigitOffTheKeypadIsLoggedAtWarning(t *testing.T) {
	s := ready(t, Config{}, wireRate)
	for _, msg := range []string{
		`{"event":"websocket:dtmf","digit":"A"}`,
		`{"event":"websocket:dtmf","digit":12}`,
		`{"event":"websocket:dtmf","digit":5.0}`,
		`{"event":"websocket:dtmf","digit":true}`,
		`{"event":"websocket:dtmf","dtmf":{"digit":""}}`,
	} {
		var f frames.Frame
		var err error
		logs := logged(t, func() { f, err = wstest.OnlyFrame(s.Deserialize([]byte(msg))) })

		if f != nil || err != nil {
			t.Errorf("Deserialize(%s) = %v, %v; want nil, nil", msg, f, err)
		}
		if !strings.Contains(logs, "level=WARN") || !strings.Contains(logs, "invalid DTMF digit") {
			t.Errorf("Deserialize(%s) logged %q, want the invalid digit at warning", msg, logs)
		}
	}
}

func TestATextMessageThatIsNotJSONIsLoggedAtWarning(t *testing.T) {
	s := ready(t, Config{}, wireRate)
	for _, msg := range []string{`not json`, `{"event":`, `{"event":"websocket:cleared"}}`} {
		var f frames.Frame
		var err error
		logs := logged(t, func() { f, err = wstest.OnlyFrame(s.Deserialize([]byte(msg))) })

		if f != nil || err != nil {
			t.Errorf("Deserialize(%s) = %v, %v; want nil, nil", msg, f, err)
		}
		if !strings.Contains(logs, "level=WARN") || !strings.Contains(logs, "failed to parse JSON message") {
			t.Errorf("Deserialize(%s) logged %q, want the parse failure at warning", msg, logs)
		}
	}
}

func TestDeserializeFailsOnAMessageOfAnotherShape(t *testing.T) {
	t.Parallel()
	s := ready(t, Config{}, wireRate)
	for _, msg := range []string{
		`[]`,
		`"websocket:dtmf"`,
		`null`,
		`{"event":"websocket:dtmf","dtmf":null}`,
		`{"event":"websocket:dtmf","dtmf":"5"}`,
	} {
		if f, err := wstest.OnlyFrame(s.Deserialize([]byte(msg))); !errors.Is(err, ErrMalformedMessage) {
			t.Errorf("Deserialize(%s) = %v, %v; want ErrMalformedMessage", msg, f, err)
		}
	}
}

func TestAudioIsSentAsRawPCMInABinaryMessage(t *testing.T) {
	t.Parallel()
	s := ready(t, Config{}, wireRate)
	for _, f := range []frames.Frame{
		frames.NewOutputAudioRawFrame(pcm(), wireRate, 1),
		frames.NewTTSAudioRawFrame(pcm(), wireRate, 1),
	} {
		payloads, err := s.Serialize(f)
		if err != nil {
			t.Fatalf("Serialize(%T): %v", f, err)
		}
		if len(payloads) != 1 {
			t.Fatalf("Serialize(%T) produced %d payloads, want one", f, len(payloads))
		}
		if m := payloads[0]; !m.Binary || !bytes.Equal(m.Data, pcm()) {
			t.Errorf("Serialize(%T) = binary %t, %d bytes; want the PCM as a binary message", f, m.Binary, len(m.Data))
		}
	}
}

func TestAnInterruptionClearsTheConnectorBuffer(t *testing.T) {
	t.Parallel()
	s := ready(t, Config{}, wireRate)

	payloads, err := s.Serialize(frames.NewInterruptionFrame())
	if err != nil {
		t.Fatalf("Serialize: %v", err)
	}
	if len(payloads) != 1 {
		t.Fatalf("Serialize produced %d payloads, want one", len(payloads))
	}
	m := payloads[0]
	var got map[string]any
	if err := json.Unmarshal(m.Data, &got); err != nil {
		t.Fatalf("Serialize produced %q: %v", m.Data, err)
	}
	if m.Binary || len(got) != 1 || got["action"] != "clear" {
		t.Errorf("Serialize = binary %t, %q; want the text message {\"action\":\"clear\"}", m.Binary, m.Data)
	}
}

func TestAnApplicationMessageIsSentAsJSONText(t *testing.T) {
	t.Parallel()
	s := ready(t, Config{}, wireRate)

	for _, f := range []frames.Frame{
		frames.NewOutputTransportMessageFrame(map[string]any{"action": "notify", "payload": "x"}),
		frames.NewOutputTransportMessageUrgentFrame(map[string]any{"action": "notify", "payload": "x"}),
	} {
		payloads, err := s.Serialize(f)
		if err != nil {
			t.Fatalf("Serialize(%T): %v", f, err)
		}
		if len(payloads) != 1 {
			t.Fatalf("Serialize(%T) produced %d payloads, want one", f, len(payloads))
		}
		m := payloads[0]
		var got map[string]any
		if err := json.Unmarshal(m.Data, &got); err != nil {
			t.Fatalf("Serialize(%T) produced %q: %v", f, m.Data, err)
		}
		if m.Binary || got["action"] != "notify" || got["payload"] != "x" {
			t.Errorf("Serialize(%T) = binary %t, %q; want the message as JSON text", f, m.Binary, m.Data)
		}
	}

	rtviMsg := rtvi.Message{Label: rtvi.MessageLabel, Type: rtvi.TypeBotReady}
	if m, err := s.Serialize(frames.NewOutputTransportMessageUrgentFrame(rtviMsg)); err != nil || len(m) != 0 {
		t.Errorf("Serialize(RTVI message) = %v, %v; want nothing", m, err)
	}
}

func TestTheEndOfThePipelineSendsNothing(t *testing.T) {
	t.Parallel()
	s := ready(t, Config{}, wireRate)
	for _, f := range []frames.Frame{frames.NewEndFrame(), frames.NewCancelFrame()} {
		if m, err := s.Serialize(f); err != nil || len(m) != 0 {
			t.Errorf("Serialize(%T) = %v, %v; want nothing", f, m, err)
		}
	}
}

// TestConvertsBetweenWireAndPipelineRates checks a pipeline at another rate
// than the connector's gets its audio converted at each edge. The connector
// streams linear PCM, so only the rate changes.
func TestConvertsBetweenWireAndPipelineRates(t *testing.T) {
	t.Parallel()
	const (
		pipelineRate = 24000
		samples      = 480 // 20ms at 24kHz
		wireSamples  = 320 // the same 20ms at 16kHz
		// Enough audio that the filter length the resampler keeps in flight is
		// a small fraction of it, so what is measured is the steady-state rate
		// ratio rather than the startup transient.
		chunks = 200
	)
	s := ready(t, Config{}, pipelineRate)

	sent := 0
	for range chunks {
		payloads, err := s.Serialize(frames.NewTTSAudioRawFrame(make([]byte, samples*2), pipelineRate, 1))
		if err != nil {
			t.Fatalf("Serialize: %v", err)
		}
		for _, m := range payloads {
			sent += len(m.Data) / 2
		}
	}
	if want := chunks * wireSamples; sent < want*9/10 || sent > want {
		t.Errorf("outbound produced %d samples, want about %d", sent, want)
	}

	got := 0
	for range chunks {
		f, err := wstest.OnlyFrame(s.DeserializeMessage(binary(make([]byte, wireSamples*2))))
		if err != nil {
			t.Fatalf("DeserializeMessage: %v", err)
		}
		if f == nil {
			continue // the resampler is still holding the filter delay back
		}
		af, ok := f.(*frames.InputAudioRawFrame)
		if !ok {
			t.Fatalf("frame = %T, want *frames.InputAudioRawFrame", f)
		}
		if af.SampleRate != pipelineRate {
			t.Fatalf("frame sample rate = %d, want the pipeline's %d", af.SampleRate, pipelineRate)
		}
		got += len(af.Audio) / 2
	}
	if want := chunks * samples; got < want*9/10 || got > want {
		t.Errorf("inbound produced %d samples, want about %d", got, want)
	}
}
