package livekit

import "github.com/gojargo/jargo/frames"

// LiveKitOutputTransportMessageFrame is a transport message for the room,
// sent to one participant when ParticipantID is set and to everyone otherwise.
//
//nolint:revive // frame type names are kept as they are known
type LiveKitOutputTransportMessageFrame struct {
	frames.OutputTransportMessageFrame
	// ParticipantID is the identity of the participant to send the message
	// to; "" sends it to the whole room.
	ParticipantID string
}

// NewLiveKitOutputTransportMessageFrame builds a message for participantID,
// or for the whole room when it is "".
func NewLiveKitOutputTransportMessageFrame(message any, participantID string) *LiveKitOutputTransportMessageFrame {
	return &LiveKitOutputTransportMessageFrame{
		BaseDataFrame: frames.NewBaseDataFrame("LiveKitOutputTransportMessageFrame"),
		Message:       message,
		ParticipantID: participantID,
	}
}

// LiveKitOutputTransportMessageUrgentFrame is the urgent form of
// LiveKitOutputTransportMessageFrame, sent ahead of the queued frames.
//
//nolint:revive // frame type names are kept as they are known
type LiveKitOutputTransportMessageUrgentFrame struct {
	frames.OutputTransportMessageUrgentFrame
	// ParticipantID is the identity of the participant to send the message
	// to; "" sends it to the whole room.
	ParticipantID string
}

// NewLiveKitOutputTransportMessageUrgentFrame builds an urgent message for
// participantID, or for the whole room when it is "".
func NewLiveKitOutputTransportMessageUrgentFrame(
	message any, participantID string,
) *LiveKitOutputTransportMessageUrgentFrame {
	return &LiveKitOutputTransportMessageUrgentFrame{
		BaseSystemFrame: frames.NewBaseSystemFrame("LiveKitOutputTransportMessageUrgentFrame"),
		Message:         message,
		ParticipantID:   participantID,
	}
}

// messageDestination is the participant a message is for, "" for the room.
func messageDestination(f frames.OutputTransportMessage) string {
	switch fr := f.(type) {
	case *LiveKitOutputTransportMessageFrame:
		return fr.ParticipantID
	case *LiveKitOutputTransportMessageUrgentFrame:
		return fr.ParticipantID
	}
	return ""
}
