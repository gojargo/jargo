// Package vonage is the wsserver.Serializer for the Vonage Video API Audio
// Connector (https://developer.vonage.com/en/video/guides/audio-connector).
// The Audio Connector streams 16-bit linear PCM, 16 kHz mono by default, as
// binary WebSocket messages, and its events as JSON text messages; this
// serializer converts the audio to and from jargo audio frames, reads DTMF
// keypresses from the events, and asks the connector to clear its buffered
// audio on barge-in. The connector has no hang-up of its own to call when the
// pipeline ends.
package vonage

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strconv"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/jsonmsg"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/transport/wsserver"
)

// Serializer implements wsserver.Serializer, and wsserver.MessageDeserializer
// to tell the audio, which comes as binary, from the events, which come as text.
var (
	_ wsserver.Serializer          = (*Serializer)(nil)
	_ wsserver.MessageDeserializer = (*Serializer)(nil)
)

// sampleRate is the rate the Audio Connector streams at, both ways, unless the
// configuration names another.
const sampleRate = 16000

// Config configures the Vonage serializer.
type Config struct {
	// Audio configures the conversion between the audio on the wire and the
	// rate the pipeline runs at. The Audio Connector streams at 16 kHz unless
	// it is set up for another rate (8000 and 24000 Hz are common), which
	// AudioInSampleRate and AudioOutSampleRate name.
	Audio wsserver.AudioConfig
}

// ErrMalformedMessage reports a text message that is JSON but not shaped as
// the Audio Connector sends it.
var ErrMalformedMessage = errors.New("vonage: malformed message")

// Serializer implements wsserver.Serializer for the Vonage Audio Connector, for
// one connection.
type Serializer struct {
	wsserver.BaseSerializer

	codec *wsserver.Codec
}

// New builds a Vonage Audio Connector serializer.
func New(cfg Config) *Serializer {
	return &Serializer{codec: wsserver.NewCodec(cfg.Audio, sampleRate)}
}

// Setup learns the pipeline's sample rate, so the connector's PCM can be
// converted to it and back. The connector streams linear PCM rather than
// companded audio, so only the rate changes.
func (s *Serializer) Setup(st processor.Setup) error {
	s.codec.Setup(st)
	return nil
}

// AudioInSampleRate is the sample rate of the audio the connector sends, which
// is converted to the pipeline's input rate.
func (s *Serializer) AudioInSampleRate() int { return s.codec.AudioInSampleRate() }

// AudioOutSampleRate is the sample rate of the audio sent to the connector,
// which audio is converted to before it is sent.
func (s *Serializer) AudioOutSampleRate() int { return s.codec.AudioOutSampleRate() }

// Close releases the resamplers.
func (s *Serializer) Close() { s.codec.Close() }

// Serialize converts an outbound frame to a Vonage message: audio as raw PCM in
// a binary message, and the clear command and application messages as JSON
// text.
func (s *Serializer) Serialize(f frames.Frame) (wsserver.Message, error) {
	switch fr := f.(type) {
	case *frames.InterruptionFrame:
		s.codec.ResetOut()
		// Clear the connector's buffer so playback stops at once.
		return wsserver.TextMessage(json.Marshal(clearOut{Action: "clear"}))
	// Every kind of audio is sent the same way, so match the family rather
	// than each concrete frame.
	case frames.AudioFrame:
		return s.media(fr.AudioData())
	case frames.OutputTransportMessage:
		// An application message the pipeline addressed to the connector, such
		// as a notify command. RTVI is dropped here: it is the protocol a
		// browser client speaks, and the connector has no use for it.
		if s.ShouldIgnoreFrame(f) {
			return wsserver.Message{}, nil
		}
		return wsserver.TextMessage(json.Marshal(fr.TransportMessage()))
	default:
		return wsserver.Message{}, nil
	}
}

// DeserializeMessage converts a Vonage message to a frame: a binary message is
// audio, and a text message is a JSON event. See Deserialize for the events.
func (s *Serializer) DeserializeMessage(m wsserver.Message) (frames.Frame, error) {
	if m.Binary {
		return s.deserializeAudio(m.Data)
	}
	return s.Deserialize(m.Data)
}

// Deserialize converts a Vonage text message, a JSON event, to a frame. Audio
// comes as binary messages, which the transport hands to DeserializeMessage.
//
// A websocket:dtmf event yields the keypress it carries. A message that is not
// JSON is logged and yields no frame, as does a DTMF event with no digit or
// with a digit that is not a keypad key, and every other event. It fails with
// ErrMalformedMessage on a message whose fields are not the shape the connector
// sends.
func (s *Serializer) Deserialize(data []byte) (frames.Frame, error) {
	var parsed any
	decoder := json.NewDecoder(bytes.NewReader(data))
	// A digit sent as a number is read as written, not as a float.
	decoder.UseNumber()
	if err := decoder.Decode(&parsed); err != nil || !errors.Is(decoder.Decode(new(any)), io.EOF) {
		slog.Warn("vonage: failed to parse JSON message", "message", string(data))
		return nil, nil //nolint:nilnil,nilerr // not a message, no frame
	}
	message, ok := parsed.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("%w: not a JSON object: %s", ErrMalformedMessage, data)
	}
	event := message["event"]
	switch event {
	case "websocket:connected":
		slog.Debug("vonage: websocket connected", "content_type", message["content-type"])
		return nil, nil //nolint:nilnil // message carries no frame
	case "websocket:cleared":
		slog.Debug("vonage: audio buffer cleared")
		return nil, nil //nolint:nilnil // message carries no frame
	case "websocket:notify":
		slog.Debug("vonage: notify event", "payload", message["payload"])
		return nil, nil //nolint:nilnil // message carries no frame
	case "websocket:dtmf":
		return deserializeDTMF(message)
	default:
		slog.Debug("vonage: event", "event", event)
		return nil, nil //nolint:nilnil // message carries no frame
	}
}

// deserializeAudio converts a binary message, which is the connector's audio,
// to an audio frame at the pipeline's rate.
func (s *Serializer) deserializeAudio(data []byte) (frames.Frame, error) {
	audio, err := s.codec.Decode(data, wsserver.EncodingLinear)
	if err != nil {
		return nil, err
	}
	if len(audio) == 0 {
		// No audio, or the conversion has nothing to emit yet: no frame.
		return nil, nil //nolint:nilnil // no audio to carry
	}
	return frames.NewInputAudioRawFrame(audio, s.codec.SampleRate(), 1), nil
}

// deserializeDTMF converts a DTMF event to the keypress it carries. The
// connector may send the digit at the top level of the event or under "dtmf",
// as a string or as a number. Only a key on the keypad is a keypress: anything
// else is dropped rather than typed into the conversation.
func deserializeDTMF(message map[string]any) (frames.Frame, error) {
	digit := message["digit"]
	if !jsonmsg.Truthy(digit) {
		dtmf, err := jsonmsg.Object(message, "dtmf", ErrMalformedMessage)
		if err != nil {
			return nil, err
		}
		digit = dtmf["digit"]
	}
	if digit == nil {
		slog.Warn("vonage: DTMF event received but no digit found", "message", message)
		return nil, nil //nolint:nilnil // not a keypress
	}
	text := digitText(digit)
	slog.Debug("vonage: received DTMF digit", "digit", text)
	key := frames.KeypadEntry(text)
	if !key.Valid() {
		slog.Warn("vonage: invalid DTMF digit received", "digit", text)
		return nil, nil //nolint:nilnil // not a keypress
	}
	return frames.NewInputDTMFFrame(key), nil
}

// digitText is the text of a DTMF digit however the connector sent it: a
// string as it is, an integer in decimal, and anything else as written. Only
// a keypad key among them is a keypress.
func digitText(digit any) string {
	switch d := digit.(type) {
	case string:
		return d
	case json.Number:
		if n, err := strconv.ParseInt(string(d), 10, 64); err == nil {
			return strconv.FormatInt(n, 10)
		}
		return string(d)
	case bool:
		if d {
			return "True"
		}
		return "False"
	default:
		return fmt.Sprint(d)
	}
}

// media converts outgoing audio to the wire rate and sends it as raw PCM in a
// binary message, which is how the connector takes it.
func (s *Serializer) media(a *frames.AudioRawData) (wsserver.Message, error) {
	pcm, err := s.codec.Encode(a.Audio, a.SampleRate, wsserver.EncodingLinear)
	if err != nil {
		return wsserver.Message{}, err
	}
	if len(pcm) == 0 {
		// The conversion has nothing to emit yet; no audio, no message.
		return wsserver.Message{}, nil
	}
	return wsserver.BinaryMessage(pcm, nil)
}

// clearOut is the command asking the connector to drop the audio it has
// buffered.
type clearOut struct {
	Action string `json:"action"`
}
