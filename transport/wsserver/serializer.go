package wsserver

import (
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor/rtvi"
)

// HangUpTimeout bounds the REST request a telephony serializer sends to end the
// call when the pipeline finishes. The request is made while the frame that ends
// the run is being serialized, so the run does not finish until the call has
// been ended; the bound keeps a provider API that never answers from holding it
// open for good.
const HangUpTimeout = 5 * time.Minute

// HangUpErrorBodyLimit caps how much of a failed hang-up response a serializer
// reads to log alongside the status.
const HangUpErrorBodyLimit = 64 << 10

// Message is one wire message, and how the WebSocket frames it: one a
// Serializer produced, or one the transport received.
//
// Which framing to use is the serializer's to decide rather than the
// transport's, because one wire can carry both: a provider that takes raw PCM
// as binary still takes its control messages as JSON text.
type Message struct {
	// Data is the encoded message.
	Data []byte
	// Binary frames the message as binary rather than text.
	Binary bool
}

// MessageDeserializer is implemented by a Serializer that needs to know how the
// WebSocket framed an inbound message, for a wire that tells its messages apart
// that way: one that sends its audio as binary and its events as JSON text. The
// transport then hands it the whole Message instead of calling Deserialize.
//
// It is optional, and separate from Serializer, so that a serializer whose
// messages say what they are does not have to implement it.
type MessageDeserializer interface {
	// DeserializeMessage converts an inbound wire message to the frames it
	// carries, none for a message that carries no frame. See
	// Serializer.Deserialize.
	DeserializeMessage(m Message) ([]frames.Frame, error)
}

// DeserializeMessage converts an inbound wire message to the frames it carries
// with s: with DeserializeMessage when s implements MessageDeserializer, and
// with Deserialize on the message's data otherwise. A transport calls it for
// every message it receives, and pushes the frames in order.
func DeserializeMessage(s Serializer, m Message) ([]frames.Frame, error) {
	if md, ok := s.(MessageDeserializer); ok {
		return md.DeserializeMessage(m)
	}
	return s.Deserialize(m.Data)
}

// Empty reports that the message carries no data.
func (m Message) Empty() bool { return len(m.Data) == 0 }

// OneFrame builds the frames of a message that carries at most one: none when
// f is nil. It takes an error alongside the frame so that it can wrap a call
// whole:
//
//	return wsserver.OneFrame(s.deserializeMedia(message))
func OneFrame(f frames.Frame, err error) ([]frames.Frame, error) {
	if err != nil || f == nil {
		return nil, err
	}
	return []frames.Frame{f}, nil
}

// TextMessage builds the payloads of a frame sent as one text wire message. It
// takes an error alongside the data so that it can wrap an encoder call whole:
//
//	return wsserver.TextMessage(json.Marshal(answer))
func TextMessage(data []byte, err error) ([]Message, error) {
	if err != nil {
		return nil, err
	}
	return []Message{{Data: data}}, nil
}

// BinaryMessage builds the payloads of a frame sent as one binary wire
// message. See TextMessage.
func BinaryMessage(data []byte, err error) ([]Message, error) {
	if err != nil {
		return nil, err
	}
	return []Message{{Data: data, Binary: true}}, nil
}

// BaseSerializer holds the behavior every Serializer shares. Embed it to get
// it, and pass its fields when the defaults are not what the wire wants.
type BaseSerializer struct {
	// KeepRTVIMessages writes RTVI protocol messages to the wire instead of
	// dropping them.
	//
	// It is off by default, because the usual wire here is a telephony
	// provider's media stream: RTVI means nothing to a provider expecting its
	// own control messages, and a pipeline with an RTVI processor in it would
	// otherwise write the whole protocol onto the call. A serializer for a wire
	// that does carry the protocol, which is what a browser client connects
	// over, turns it on.
	KeepRTVIMessages bool
}

// ShouldIgnoreFrame reports whether f carries an application message this wire
// does not carry. A serializer calls it before encoding a message frame.
func (b *BaseSerializer) ShouldIgnoreFrame(f frames.Frame) bool {
	if b.KeepRTVIMessages {
		return false
	}
	m, ok := f.(frames.OutputTransportMessage)
	return ok && IsRTVIMessage(m.TransportMessage())
}

// IsRTVIMessage reports whether the message is one of the RTVI protocol's, which
// every one of them says of itself in its label.
func IsRTVIMessage(message any) bool {
	switch m := message.(type) {
	case rtvi.Message:
		return m.Label == rtvi.MessageLabel
	case *rtvi.Message:
		return m != nil && m.Label == rtvi.MessageLabel
	case map[string]any:
		// Built by hand rather than by the rtvi package, which a caller speaking
		// the protocol itself would produce.
		label, _ := m["label"].(string)
		return label == rtvi.MessageLabel
	default:
		return false
	}
}
