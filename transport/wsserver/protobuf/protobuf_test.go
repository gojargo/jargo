package protobuf_test

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/wstest"
	"github.com/gojargo/jargo/processor/rtvi"
	"github.com/gojargo/jargo/transport/wsserver"
	"github.com/gojargo/jargo/transport/wsserver/protobuf"
	"github.com/gojargo/jargo/transport/wsserver/protobuf/internal/framepb"
	"google.golang.org/protobuf/proto"
)

// roundtrip encodes f and decodes what comes back, which is the only property
// that matters on a wire with a client at the other end.
func roundtrip(t *testing.T, s *protobuf.Serializer, f frames.Frame) frames.Frame {
	t.Helper()
	payloads, err := s.Serialize(f)
	if err != nil {
		t.Fatalf("Serialize(%T): %v", f, err)
	}
	if len(payloads) != 1 {
		t.Fatalf("Serialize(%T) produced %d payloads, want one", f, len(payloads))
	}
	msg := payloads[0]
	if !msg.Binary {
		t.Errorf("Serialize(%T) produced a text message; the encoding is binary", f)
	}
	got, err := wstest.OnlyFrame(s.Deserialize(msg.Data))
	if err != nil {
		t.Fatalf("Deserialize(%T): %v", f, err)
	}
	return got
}

func TestTextFrameRoundtrip(t *testing.T) {
	t.Parallel()
	got := roundtrip(t, protobuf.New(), frames.NewTextFrame("hello world"))

	tf, ok := got.(*frames.TextFrame)
	if !ok {
		t.Fatalf("Deserialize returned %T, want *frames.TextFrame", got)
	}
	if tf.Text != "hello world" {
		t.Errorf("Text = %q, want %q", tf.Text, "hello world")
	}
}

func TestTranscriptionFrameRoundtrip(t *testing.T) {
	t.Parallel()
	in := frames.NewTranscriptionFrame("Hello there!", "123", "2021-01-01")
	got := roundtrip(t, protobuf.New(), in)

	tf, ok := got.(*frames.TranscriptionFrame)
	if !ok {
		t.Fatalf("Deserialize returned %T, want *frames.TranscriptionFrame", got)
	}
	if tf.Text != in.Text || tf.UserID != in.UserID || tf.Timestamp != in.Timestamp {
		t.Errorf("got (%q, %q, %q), want (%q, %q, %q)",
			tf.Text, tf.UserID, tf.Timestamp, in.Text, in.UserID, in.Timestamp)
	}
}

// TestAudioFrameRoundtrip is the one that carries the conversation: the bot's
// speech out, and the client's microphone back in as the mic audio the pipeline
// runs on.
func TestAudioFrameRoundtrip(t *testing.T) {
	t.Parallel()
	in := frames.NewOutputAudioRawFrame([]byte("1234567890"), 16000, 1)
	got := roundtrip(t, protobuf.New(), in)

	af, ok := got.(*frames.InputAudioRawFrame)
	if !ok {
		t.Fatalf("Deserialize returned %T, want *frames.InputAudioRawFrame", got)
	}
	a := af.AudioData()
	if !bytes.Equal(a.Audio, in.Audio) {
		t.Errorf("Audio = %q, want %q", a.Audio, in.Audio)
	}
	if a.SampleRate != in.SampleRate || a.NumChannels != in.NumChannels {
		t.Errorf("got %d Hz / %d channels, want %d / %d",
			a.SampleRate, a.NumChannels, in.SampleRate, in.NumChannels)
	}
}

func TestInterruptionFrameRoundtrip(t *testing.T) {
	t.Parallel()
	got := roundtrip(t, protobuf.New(), frames.NewInterruptionFrame())

	if _, ok := got.(*frames.InterruptionFrame); !ok {
		t.Fatalf("Deserialize returned %T, want *frames.InterruptionFrame", got)
	}
}

// TestRTVIMessageRoundtrip is what makes this the wire a client drives the bot
// over: the RTVI protocol travels inside the message frame, in both directions.
func TestRTVIMessageRoundtrip(t *testing.T) {
	t.Parallel()
	msg := rtvi.Message{Label: rtvi.MessageLabel, Type: rtvi.TypeBotReady}
	got := roundtrip(t, protobuf.New(), frames.NewOutputTransportMessageUrgentFrame(msg))

	mf, ok := got.(*frames.InputTransportMessageFrame)
	if !ok {
		t.Fatalf("Deserialize returned %T, want *frames.InputTransportMessageFrame", got)
	}
	var decoded struct {
		Label string `json:"label"`
		Type  string `json:"type"`
	}
	if err := json.Unmarshal(mf.Message, &decoded); err != nil {
		t.Fatalf("the message did not survive as JSON: %v", err)
	}
	if decoded.Label != rtvi.MessageLabel || decoded.Type != rtvi.TypeBotReady {
		t.Errorf("got %+v, want the bot-ready message", decoded)
	}
}

func TestAudioTimestampSerialization(t *testing.T) {
	t.Parallel()
	for _, pts := range []*int64{nil, new(int64(0)), new(int64(123456789))} {
		f := frames.NewOutputAudioRawFrame([]byte{0, 0}, 16000, 1)
		if pts != nil {
			f.SetPTS(*pts)
		}

		payloads, err := protobuf.New().Serialize(f)
		if err != nil {
			t.Fatalf("Serialize: %v", err)
		}
		if len(payloads) != 1 {
			t.Fatalf("Serialize produced %d payloads, want one", len(payloads))
		}
		var wire framepb.Frame
		if err := proto.Unmarshal(payloads[0].Data, &wire); err != nil {
			t.Fatalf("Unmarshal: %v", err)
		}

		got := wire.GetAudio().Pts
		if (got != nil) != (pts != nil) {
			t.Errorf("pts %v: wire has pts = %v, want %v", pts, got != nil, pts != nil)
			continue
		}
		if pts != nil && int64(*got) != *pts { //nolint:gosec // the values are small
			t.Errorf("wire pts = %d, want %d", *got, *pts)
		}
	}
}

func TestAudioTimestampDeserialization(t *testing.T) {
	t.Parallel()
	for _, pts := range []*uint64{nil, new(uint64(0)), new(uint64(123456789))} {
		got := decode(t, &framepb.Frame{Frame: &framepb.Frame_Audio{Audio: &framepb.AudioRawFrame{
			Audio: []byte{0, 0}, SampleRate: 16000, NumChannels: 1, Pts: pts,
		}}})

		gotPTS, ok := got.Base().PTS()
		if ok != (pts != nil) {
			t.Errorf("pts %v: frame has pts = %v, want %v", pts, ok, pts != nil)
			continue
		}
		if pts != nil && uint64(gotPTS) != *pts { //nolint:gosec // the values are small
			t.Errorf("frame pts = %d, want %d", gotPTS, *pts)
		}
	}
}

// TestUnsentFramesProduceNothing checks a frame the format has no message for is
// dropped rather than written as an empty one. Audio goes out only as an
// OutputAudioRawFrame, the frame the transport hands over.
func TestUnsentFramesProduceNothing(t *testing.T) {
	t.Parallel()
	s := protobuf.New()
	for _, f := range []frames.Frame{
		frames.NewEndFrame(),
		frames.NewCancelFrame(),
		frames.NewUserSpeakingFrame(),
		frames.NewTTSAudioRawFrame([]byte{0, 0}, 16000, 1),
	} {
		msg, err := s.Serialize(f)
		if err != nil || len(msg) != 0 {
			t.Errorf("Serialize(%T) = %v, %v; want nothing to send", f, msg, err)
		}
	}
}

// TestAnEmptyPayloadDecodesToNothing checks a payload carrying none of the
// five frames is not turned into one. An empty payload is the case that
// matters: it decodes cleanly as a message with nothing set, which is what a
// client speaking a format this one does not know would send.
func TestAnEmptyPayloadDecodesToNothing(t *testing.T) {
	t.Parallel()
	if f, err := wstest.OnlyFrame(protobuf.New().Deserialize([]byte{})); f != nil || err != nil {
		t.Errorf("Deserialize(empty) = %v, %v; want nothing", f, err)
	}
}

// serializerContract is the compile-time check that this is a usable serializer.
var _ wsserver.Serializer = (*protobuf.Serializer)(nil)

// A malformed message decodes to nothing, and the next one decodes as usual.
func TestMalformedMessageDoesNotPreventNextFrame(t *testing.T) {
	t.Parallel()
	s := protobuf.New()
	for _, data := range [][]byte{{0x80}, {0x0a, 0x05, 'x'}, {0x00}} {
		if f, err := wstest.OnlyFrame(s.Deserialize(data)); f != nil || err != nil {
			t.Errorf("Deserialize(%x) = %v, %v; want nothing", data, f, err)
		}

		got := roundtrip(t, s, frames.NewTextFrame("Still connected"))
		if tf, ok := got.(*frames.TextFrame); !ok || tf.Text != "Still connected" {
			t.Errorf("after %x: got %#v, want the text frame", data, got)
		}
	}
}

// decode deserializes a wire frame built by hand.
func decode(t *testing.T, in *framepb.Frame) frames.Frame {
	t.Helper()
	data, err := proto.Marshal(in)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	f, err := wstest.OnlyFrame(protobuf.New().Deserialize(data))
	if err != nil {
		t.Fatalf("Deserialize: %v", err)
	}
	if f == nil {
		t.Fatal("Deserialize produced no frame")
	}
	return f
}

func TestDeserializedFramesTakeTheWireID(t *testing.T) {
	t.Parallel()
	for _, in := range []*framepb.Frame{
		{Frame: &framepb.Frame_Text{Text: &framepb.TextFrame{Id: 42, Text: "hi"}}},
		{Frame: &framepb.Frame_Audio{Audio: &framepb.AudioRawFrame{
			Id: 42, Audio: []byte{0, 0}, SampleRate: 16000, NumChannels: 1,
		}}},
		{Frame: &framepb.Frame_Transcription{Transcription: &framepb.TranscriptionFrame{Id: 42, Text: "hi"}}},
		{Frame: &framepb.Frame_Interruption{Interruption: &framepb.InterruptionFrame{Id: 42}}},
	} {
		if got := decode(t, in); got.ID() != 42 {
			t.Errorf("%T: ID = %d, want 42", got, got.ID())
		}
	}
}

func TestAZeroWireIDLeavesTheFrameItsOwn(t *testing.T) {
	t.Parallel()
	got := decode(t, &framepb.Frame{Frame: &framepb.Frame_Text{Text: &framepb.TextFrame{Text: "hi"}}})
	if got.ID() == 0 {
		t.Error("ID = 0, want the frame's own id")
	}
}

func TestDeserializedFramesTakeTheWireName(t *testing.T) {
	t.Parallel()
	for _, in := range []*framepb.Frame{
		{Frame: &framepb.Frame_Text{Text: &framepb.TextFrame{Name: "remote#7", Text: "hi"}}},
		{Frame: &framepb.Frame_Audio{Audio: &framepb.AudioRawFrame{
			Name: "remote#7", Audio: []byte{0, 0}, SampleRate: 16000, NumChannels: 1,
		}}},
		{Frame: &framepb.Frame_Transcription{Transcription: &framepb.TranscriptionFrame{Name: "remote#7", Text: "hi"}}},
		{Frame: &framepb.Frame_Interruption{Interruption: &framepb.InterruptionFrame{Name: "remote#7"}}},
	} {
		if got := decode(t, in); got.Name() != "remote#7" {
			t.Errorf("%T: Name = %q, want remote#7", got, got.Name())
		}
	}
}

func TestAnEmptyWireNameLeavesTheFrameItsOwn(t *testing.T) {
	t.Parallel()
	got := decode(t, &framepb.Frame{Frame: &framepb.Frame_Text{Text: &framepb.TextFrame{Text: "hi"}}})
	if !strings.HasPrefix(got.Name(), "TextFrame#") {
		t.Errorf("Name = %q, want the frame's own TextFrame#n", got.Name())
	}
}

func TestAMessageWhoseDataIsNotJSONDecodesToNothing(t *testing.T) {
	t.Parallel()
	s := protobuf.New()
	for _, data := range []string{"", "not json", `{"label":`} {
		wire, err := proto.Marshal(&framepb.Frame{Frame: &framepb.Frame_Message{Message: &framepb.MessageFrame{Data: data}}})
		if err != nil {
			t.Fatalf("Marshal: %v", err)
		}
		if f, err := wstest.OnlyFrame(s.Deserialize(wire)); f != nil || err != nil {
			t.Errorf("Deserialize(%q) = %v, %v; want nothing", data, f, err)
		}
	}
}

func TestAMessageKeepsTheJSONItArrivedIn(t *testing.T) {
	t.Parallel()
	const data = `{"label": "rtvi-ai", "type": "client-ready"}`
	got := decode(t, &framepb.Frame{Frame: &framepb.Frame_Message{Message: &framepb.MessageFrame{Data: data}}})
	mf, ok := got.(*frames.InputTransportMessageFrame)
	if !ok {
		t.Fatalf("Deserialize returned %T, want *frames.InputTransportMessageFrame", got)
	}
	if string(mf.Message) != data {
		t.Errorf("Message = %q, want %q", mf.Message, data)
	}
}

// The output hands every frame it writes to the serializer, so a frame it does
// not send is skipped without a word. Not parallel: it swaps the default
// logger.
func TestFramesItDoesNotSerializeAreSkippedQuietly(t *testing.T) {
	var logs bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	s := protobuf.New()
	for _, f := range []frames.Frame{frames.NewBotStartedSpeakingFrame(), frames.NewLLMTextFrame("hello")} {
		payloads, err := s.Serialize(f)
		if err != nil || len(payloads) != 0 {
			t.Errorf("Serialize(%s) = %d payloads, %v; want none", f.Name(), len(payloads), err)
		}
	}
	if logs.Len() != 0 {
		t.Errorf("logged %q, want nothing", logs.String())
	}
}
