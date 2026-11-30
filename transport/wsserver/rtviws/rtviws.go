// Package rtviws is the wsserver.Serializer that carries the RTVI protocol over
// a plain WebSocket, so an RTVI client can drive a jargo bot without WebRTC.
// Inbound RTVI messages are handed to the pipeline's RTVI processor, raw-audio
// included: the processor decodes a client's microphone audio and pushes it as
// InputAudioRawFrames (VAD, turn detection and STT then see it as a live mic).
// Outbound RTVI server messages are encoded here as their raw JSON.
//
// Bot audio is not yet streamed back over the socket, so a client on this
// transport hears events and text, not synthesized speech. Pair it with a
// pipeline that includes an rtvi.Processor.
package rtviws

import (
	"encoding/base64"
	"encoding/json"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/rtvi"
	"github.com/gojargo/jargo/transport/wsserver"
)

// TypeRawAudio is the RTVI message type carrying a chunk of microphone PCM from
// the client to the bot.
//
// Deprecated: use rtvi.TypeRawAudio.
const TypeRawAudio = rtvi.TypeRawAudio

// RawAudioData is a raw-audio payload under field names the RTVI protocol does
// not use.
//
// Deprecated: use rtvi.RawAudioData, which carries the protocol's field names.
type RawAudioData struct {
	Audio       string `json:"audio"`
	SampleRate  int    `json:"sample_rate"`
	NumChannels int    `json:"num_channels"`
}

// RawAudio builds a raw-audio message carrying pcm (16-bit PCM) at sampleRate.
func RawAudio(pcm []byte, sampleRate, numChannels int) rtvi.Message {
	return rtvi.Message{
		Label: rtvi.MessageLabel,
		Type:  rtvi.TypeRawAudio,
		Data: rtvi.RawAudioData{
			Base64Audio: base64.StdEncoding.EncodeToString(pcm),
			SampleRate:  sampleRate,
			NumChannels: numChannels,
		},
	}
}

// Serializer implements wsserver.Serializer.
var _ wsserver.Serializer = (*Serializer)(nil)

// Serializer bridges RTVI JSON messages and pipeline frames over a WebSocket.
// It holds no per-session state, so a single value may serve any session.
type Serializer struct {
	wsserver.BaseSerializer
}

// New builds an RTVI WebSocket serializer.
func New() *Serializer {
	// RTVI messages are the whole point of this wire, so they are not filtered
	// out of it the way they are off a telephony call.
	return &Serializer{KeepRTVIMessages: true}
}

// Setup is a no-op: the RTVI channel carries no audio, so there is nothing to
// configure from the StartFrame.
func (*Serializer) Setup(processor.Setup) error { return nil }

// Serialize turns an outbound RTVI server message into its JSON. Every other
// frame is dropped, bot audio included: it is not streamed over this channel.
func (s *Serializer) Serialize(f frames.Frame) (wsserver.Message, error) {
	m, ok := f.(frames.OutputTransportMessage)
	if !ok || s.ShouldIgnoreFrame(f) {
		return wsserver.Message{}, nil
	}
	msg := m.TransportMessage()
	if !wsserver.IsRTVIMessage(msg) {
		// Not an RTVI message; this wire carries nothing else.
		return wsserver.Message{}, nil
	}
	return wsserver.TextMessage(json.Marshal(msg))
}

// Deserialize wraps an inbound RTVI message in an InputTransportMessageFrame so
// the pipeline's RTVI processor parses and routes it (the handshake, send-text,
// raw-audio, and so on). Payloads that are not RTVI messages are ignored.
func (*Serializer) Deserialize(data []byte) (frames.Frame, error) {
	in, err := rtvi.ParseIncoming(data)
	if err != nil || in.Label != rtvi.MessageLabel {
		// Malformed or non-RTVI payloads carry no frame and are dropped, per the
		// wsserver.Serializer contract, rather than reported as an error.
		return nil, nil //nolint:nilnil,nilerr // dropping a non-RTVI message is intentional
	}
	// The transport may reuse its read buffer, and the frame outlives this call,
	// so hand the RTVI processor its own copy.
	msg := make([]byte, len(data))
	copy(msg, data)
	return frames.NewInputTransportMessageFrame(msg), nil
}
