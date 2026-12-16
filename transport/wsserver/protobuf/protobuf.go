// Package protobuf is the wsserver.Serializer a WebSocket client speaks: frames
// encoded as protobuf and sent in binary WebSocket messages. It is the wire for
// a client that connects over a plain WebSocket rather than WebRTC.
//
// Both directions carry the same five frames. Outbound, the bot's speech goes as
// audio, its text and transcriptions as their own frames, a barge-in as an
// interruption, and every application message as JSON inside a message frame,
// which is how the RTVI protocol travels this wire. Inbound, a client's
// microphone audio becomes an InputAudioRawFrame (VAD, turn detection and STT
// then see it as a live mic) and a message frame becomes an
// InputTransportMessageFrame for the pipeline's RTVI processor to route.
//
// Pair it with a pipeline that includes an rtvi.Processor.
package protobuf

import (
	"encoding/json"
	"log/slog"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/transport/wsserver"
	"github.com/gojargo/jargo/transport/wsserver/protobuf/internal/framepb"
	"google.golang.org/protobuf/proto"
)

// Serializer implements wsserver.Serializer.
var _ wsserver.Serializer = (*Serializer)(nil)

// Serializer converts between pipeline frames and their protobuf encoding. It
// holds no per-session state, so a single value may serve any session.
type Serializer struct {
	wsserver.BaseSerializer
}

// New builds a protobuf serializer.
func New() *Serializer {
	// This wire is the delivery channel for RTVI messages, so they are not
	// filtered off it the way they are off a telephony call.
	return &Serializer{KeepRTVIMessages: true}
}

// Setup is a no-op: the encoding carries the sample rate of every chunk, so
// there is nothing to take from the StartFrame.
func (*Serializer) Setup(processor.Setup) error { return nil }

// Serialize encodes an outbound frame. A frame this format has no message for
// is logged and dropped: the transport hands audio over as an
// OutputAudioRawFrame, so any other frame is one the client has no use for.
func (s *Serializer) Serialize(f frames.Frame) ([]wsserver.Message, error) {
	out := &framepb.Frame{}
	switch fr := f.(type) {
	case *frames.TranscriptionFrame:
		out.Frame = &framepb.Frame_Transcription{Transcription: &framepb.TranscriptionFrame{
			Id:        fr.ID(),
			Name:      fr.Name(),
			Text:      fr.Text,
			UserId:    fr.UserID,
			Timestamp: fr.Timestamp,
		}}
	case *frames.TextFrame:
		out.Frame = &framepb.Frame_Text{Text: &framepb.TextFrame{
			Id:   fr.ID(),
			Name: fr.Name(),
			Text: fr.Text,
		}}
	case *frames.OutputAudioRawFrame:
		out.Frame = &framepb.Frame_Audio{Audio: audioProto(fr)}
	case *frames.InterruptionFrame:
		out.Frame = &framepb.Frame_Interruption{Interruption: &framepb.InterruptionFrame{
			Id:   fr.ID(),
			Name: fr.Name(),
		}}
	case frames.OutputTransportMessage:
		if s.ShouldIgnoreFrame(f) {
			return nil, nil
		}
		// The payload travels as its JSON inside a message frame, which is what
		// makes this the wire the RTVI protocol is carried on.
		data, err := json.Marshal(fr.TransportMessage())
		if err != nil {
			return nil, err
		}
		out.Frame = &framepb.Frame_Message{Message: &framepb.MessageFrame{Data: string(data)}}
	default:
		// The output hands over every frame it writes, so most have nothing to
		// send.
		return nil, nil
	}
	return wsserver.BinaryMessage(proto.Marshal(out))
}

// audioProto encodes one chunk of the bot's audio. The rate and channel count
// travel with it, because they are what the client needs to play it.
func audioProto(f *frames.OutputAudioRawFrame) *framepb.AudioRawFrame {
	out := &framepb.AudioRawFrame{
		Id:          f.ID(),
		Name:        f.Name(),
		Audio:       f.Audio,
		SampleRate:  uint32(f.SampleRate),  //nolint:gosec // a sample rate is never negative
		NumChannels: uint32(f.NumChannels), //nolint:gosec // a channel count is never negative
	}
	if pts, ok := f.PTS(); ok && pts >= 0 {
		out.Pts = new(uint64(pts)) //nolint:gosec // guarded non-negative above
	}
	return out
}

// Deserialize decodes an inbound wire message. A message that does not decode,
// or carries none of the frames this format defines, is logged and yields no
// frame, so the messages after it are still read.
//
// A frame takes the id and the name it carries on the wire, each when it is
// not empty.
func (*Serializer) Deserialize(data []byte) ([]frames.Frame, error) {
	var in framepb.Frame
	if err := proto.Unmarshal(data, &in); err != nil {
		slog.Error("protobuf: unable to deserialize Protobuf frame", "err", err)
		return nil, nil // the message is skipped
	}
	switch f := in.GetFrame().(type) {
	case *framepb.Frame_Text:
		return []frames.Frame{withWireIdentity(frames.NewTextFrame(f.Text.GetText()), f.Text.GetId(), f.Text.GetName())}, nil
	case *framepb.Frame_Audio:
		return []frames.Frame{withWireIdentity(inputAudio(f.Audio), f.Audio.GetId(), f.Audio.GetName())}, nil
	case *framepb.Frame_Transcription:
		t := f.Transcription
		tf := frames.NewTranscriptionFrame(t.GetText(), t.GetUserId(), t.GetTimestamp())
		return []frames.Frame{withWireIdentity(tf, t.GetId(), t.GetName())}, nil
	case *framepb.Frame_Message:
		return wsserver.OneFrame(inputMessage(f.Message), nil)
	case *framepb.Frame_Interruption:
		interruption := frames.NewInterruptionFrame()
		return []frames.Frame{withWireIdentity(interruption, f.Interruption.GetId(), f.Interruption.GetName())}, nil
	default:
		slog.Error("protobuf: unable to deserialize a valid frame")
		return nil, nil // the message is skipped
	}
}

// withWireIdentity gives f the id and the name it carried on the wire, each
// unless it is empty, which is what a sender that sets none leaves in the field.
func withWireIdentity[F frames.Frame](f F, id uint64, name string) F {
	if id != 0 {
		st := f.Base().State()
		st.ID = id
		f.Base().SetState(st)
	}
	if name != "" {
		f.Base().SetName(name)
	}
	return f
}

// inputMessage decodes an application message, which travels as JSON. A
// message whose data is not JSON is logged and yields no frame. One that is
// keeps the bytes it arrived in, for the pipeline's RTVI processor to route.
func inputMessage(m *framepb.MessageFrame) frames.Frame {
	data := []byte(m.GetData())
	var msg any
	if err := json.Unmarshal(data, &msg); err != nil {
		slog.Error("protobuf: error parsing MessageFrame data", "err", err)
		return nil
	}
	f := frames.NewInputTransportMessageFrame(data)
	slog.Debug("protobuf: transport message", "frame", f)
	return f
}

// inputAudio decodes one chunk of the client's microphone audio, with the
// presentation timestamp it carries, if any.
func inputAudio(a *framepb.AudioRawFrame) *frames.InputAudioRawFrame {
	f := frames.NewInputAudioRawFrame(a.GetAudio(), int(a.GetSampleRate()), int(a.GetNumChannels()))
	if a.Pts != nil {
		f.SetPTS(int64(a.GetPts())) //nolint:gosec // a presentation timestamp fits an int64
	}
	return f
}
