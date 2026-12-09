// Package exotel is the wsserver.Serializer for Exotel Media Streaming (the
// Voicebot applet). Unlike the μ-law telephony providers, Exotel streams raw
// 16-bit signed little-endian PCM (base64-encoded) at 8 kHz mono; this
// serializer base64-codes it to and from jargo audio frames and emits a "clear"
// message on barge-in. Exotel provides no media-stream hang-up API, so ending
// the call is left to the applet flow.
package exotel

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/jsonmsg"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/transport/wsserver"
)

// Serializer implements wsserver.Serializer.
var _ wsserver.Serializer = (*Serializer)(nil)

// sampleRate is the rate Exotel streams at, both ways, unless the
// configuration names another.
const sampleRate = 8000

// eventMedia is the Exotel message event carrying base64 PCM audio.
const eventMedia = "media"

// Config configures the Exotel serializer beyond the stream it serves.
type Config struct {
	// CallSID is the Exotel call the stream belongs to. The serializer does not
	// use it.
	CallSID string
	// Audio configures the conversion between the audio on the wire and the
	// rate the pipeline runs at. Exotel streams at 8 kHz unless its applet is
	// configured for another rate, which AudioInSampleRate and
	// AudioOutSampleRate name.
	Audio wsserver.AudioConfig
}

// ErrMalformedMessage reports a message that is JSON but not shaped as Exotel
// sends it, or whose audio payload is not base64.
var ErrMalformedMessage = errors.New("exotel: malformed message")

// Serializer implements wsserver.Serializer for Exotel, for one stream.
type Serializer struct {
	wsserver.BaseSerializer

	cfg       Config
	codec     *wsserver.Codec
	streamSID string
}

// New builds an Exotel serializer for the media stream streamSID. The stream
// SID is in Exotel's "start" message (start.stream_sid), which the caller reads
// before building the serializer; the serializer does not read it from the
// stream.
func New(streamSID string, cfg Config) *Serializer {
	return &Serializer{cfg: cfg, codec: wsserver.NewCodec(cfg.Audio, sampleRate), streamSID: streamSID}
}

// Setup learns the pipeline's sample rate, so the stream's PCM can be converted
// to it and back. Exotel streams linear PCM rather than companded audio, so only
// the rate changes.
func (s *Serializer) Setup(st processor.Setup) error {
	s.codec.Setup(st)
	return nil
}

// AudioInSampleRate is the sample rate of the audio Exotel sends, which is
// converted to the pipeline's input rate.
func (s *Serializer) AudioInSampleRate() int { return s.codec.AudioInSampleRate() }

// AudioOutSampleRate is the sample rate of the audio sent to Exotel, which audio is
// converted to before it is encoded.
func (s *Serializer) AudioOutSampleRate() int { return s.codec.AudioOutSampleRate() }

// Close releases the resamplers.
func (s *Serializer) Close() { s.codec.Close() }

// Serialize converts an outbound frame to an Exotel message.
func (s *Serializer) Serialize(f frames.Frame) (wsserver.Message, error) {
	switch fr := f.(type) {
	case *frames.InterruptionFrame:
		s.codec.ResetOut()
		return wsserver.TextMessage(json.Marshal(clearOut{Event: "clear", StreamSID: s.streamSID}))
	// Every kind of output audio is sent the same way, so match the family
	// rather than each concrete frame.
	case frames.OutputAudioFrame:
		return s.media(fr.AudioData())
	case frames.OutputTransportMessage:
		// An application message the pipeline addressed to the client. RTVI is
		// dropped here: it is the protocol a browser client speaks, and a
		// provider expecting its own control messages has no use for it.
		if s.ShouldIgnoreFrame(f) {
			return wsserver.Message{}, nil
		}
		return wsserver.TextMessage(json.Marshal(fr.TransportMessage()))
	default:
		return wsserver.Message{}, nil
	}
}

// Deserialize converts an Exotel message to a frame.
//
// A message that is not JSON is logged and yields no frame, as does a media
// event with no payload, a DTMF digit that is not a keypad key (logged), and
// any other event. It fails with ErrMalformedMessage on a message whose fields
// are not the shape Exotel sends, and on a payload that is not base64.
func (s *Serializer) Deserialize(data []byte) (frames.Frame, error) {
	var parsed any
	if err := json.Unmarshal(data, &parsed); err != nil {
		slog.Warn("exotel: failed to parse JSON message", "message", string(data))
		return nil, nil //nolint:nilnil,nilerr // not a message, no frame
	}
	message, ok := parsed.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("%w: not a JSON object: %s", ErrMalformedMessage, data)
	}
	switch message["event"] {
	case eventMedia:
		return s.deserializeMedia(message)
	case "dtmf":
		return deserializeDTMF(message)
	default: // connected, start, mark, stop
		return nil, nil //nolint:nilnil // message carries no frame
	}
}

// deserializeMedia converts a media event to the audio it carries.
func (s *Serializer) deserializeMedia(message map[string]any) (frames.Frame, error) {
	media, err := jsonmsg.Object(message, "media", ErrMalformedMessage)
	if err != nil {
		return nil, err
	}
	payloadBase64 := media["payload"]
	if !jsonmsg.Truthy(payloadBase64) {
		return nil, nil //nolint:nilnil // no audio to carry
	}
	encoded, ok := payloadBase64.(string)
	if !ok {
		return nil, fmt.Errorf("%w: media payload is a %T, not a string", ErrMalformedMessage, payloadBase64)
	}
	payload, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return nil, fmt.Errorf("%w: media payload: %w", ErrMalformedMessage, err)
	}
	audio, err := s.codec.Decode(payload, wsserver.EncodingLinear)
	if err != nil {
		return nil, err
	}
	if len(audio) == 0 {
		// The conversion has nothing to emit yet; no audio, no frame.
		return nil, nil //nolint:nilnil // no audio to carry
	}
	return frames.NewInputAudioRawFrame(audio, s.codec.SampleRate(), 1), nil
}

// deserializeDTMF converts a DTMF event to the keypress it carries. Only a key
// on the keypad is a keypress: anything else the provider sends is dropped
// rather than typed into the conversation.
func deserializeDTMF(message map[string]any) (frames.Frame, error) {
	dtmf, err := jsonmsg.Object(message, "dtmf", ErrMalformedMessage)
	if err != nil {
		return nil, err
	}
	digit := dtmf["digit"]
	text, _ := digit.(string)
	key := frames.KeypadEntry(text)
	if !key.Valid() {
		slog.Info("exotel: invalid DTMF digit", "digit", digit)
		return nil, nil //nolint:nilnil // not a keypress
	}
	return frames.NewInputDTMFFrame(key), nil
}

func (s *Serializer) media(a *frames.AudioRawData) (wsserver.Message, error) {
	pcm, err := s.codec.Encode(a.Audio, a.SampleRate, wsserver.EncodingLinear)
	if err != nil {
		return wsserver.Message{}, err
	}
	if len(pcm) == 0 {
		// The conversion has nothing to emit yet; no audio, no message.
		return wsserver.Message{}, nil
	}
	out := mediaOut{Event: eventMedia, StreamSID: s.streamSID}
	out.Media.Payload = base64.StdEncoding.EncodeToString(pcm)
	return wsserver.TextMessage(json.Marshal(out))
}

// The JSON field names below are Exotel's wire protocol, which spells the stream
// identifier the same way in both directions.

type mediaOut struct {
	Event     string `json:"event"`
	StreamSID string `json:"stream_sid"`
	Media     struct {
		Payload string `json:"payload"`
	} `json:"media"`
}

type clearOut struct {
	Event     string `json:"event"`
	StreamSID string `json:"stream_sid"`
}
