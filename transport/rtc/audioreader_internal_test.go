package rtc

import (
	"slices"
	"testing"

	"github.com/gojargo/jargo/audio/opus"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
)

// audioStream feeds an audio reader the packets of a client's microphone: 20
// ms of Opus each, the timestamp of packet n being 960 times n.
type audioStream struct {
	t      *testing.T
	enc    *opus.Encoder
	track  *Track
	reader audioReader
}

func newAudioStream(t *testing.T) *audioStream {
	t.Helper()
	enc, err := opus.NewEncoder(opus.EncoderConfig{Channels: 1})
	if err != nil {
		t.Fatal(err)
	}
	track := &Track{
		kind: webrtc.RTPCodecTypeAudio, capacity: audioJitterBufferCapacity,
		receiving: true, enabled: true, ready: make(chan struct{}),
	}
	return &audioStream{t: t, enc: enc, track: track, reader: audioReader{track: track}}
}

// send hands the reader the packets with the given sequence numbers, in that
// order.
func (s *audioStream) send(sequenceNumbers ...uint16) {
	s.t.Helper()
	for _, seq := range sequenceNumbers {
		payload, err := s.enc.Encode(make([]byte, opus.FrameBytes(1)))
		if err != nil {
			s.t.Fatal(err)
		}
		s.reader.handle(&rtp.Packet{
			SequenceNumber: seq, Timestamp: uint32(seq) * 960,
			Payload: payload,
		}, webrtc.MimeTypeOpus)
	}
}

// sendRange sends the packets from first up to, not including, end.
func (s *audioStream) sendRange(first, end uint16) {
	s.t.Helper()
	for seq := first; seq != end; seq++ {
		s.send(seq)
	}
}

// frames takes the frames queued so far, as the number of the packet each was
// decoded from, counted from the first packet of the stream.
func (s *audioStream) frames() []int64 {
	s.t.Helper()
	s.track.mu.Lock()
	defer s.track.mu.Unlock()
	out := make([]int64, 0, len(s.track.queue))
	for _, f := range s.track.queue {
		frame, ok := f.(*AudioFrame)
		if !ok {
			s.t.Fatalf("queued %T, want an audio frame", f)
		}
		if frame.SampleRate != opus.SampleRate || frame.Channels != 2 || len(frame.PCM) != opus.FrameBytes(2) {
			s.t.Fatalf("frame of %d bytes at %d Hz with %d channels, want 20 ms of 48 kHz stereo",
				len(frame.PCM), frame.SampleRate, frame.Channels)
		}
		out = append(out, frame.PTS/960)
	}
	s.track.queue = nil
	return out
}

func span(first, end int64) []int64 {
	out := make([]int64, 0, end-first)
	for i := first; i < end; i++ {
		out = append(out, i)
	}
	return out
}

// In order, a frame is handed out once the next packet has arrived, and timed
// from the first packet of the track.
func TestAudioIsHandedOutOnePacketLater(t *testing.T) {
	s := newAudioStream(t)
	s.send(100)
	if got := s.frames(); len(got) != 0 {
		t.Fatalf("the first packet alone gave %v", got)
	}
	s.sendRange(101, 111)
	if got := s.frames(); !slices.Equal(got, span(0, 10)) {
		t.Fatalf("got frames %v, want 0 to 9", got)
	}
}

// Packets that arrive out of order, by fewer than the receiver holds, are put
// back in order.
func TestAudioPacketsArePutBackInOrder(t *testing.T) {
	s := newAudioStream(t)
	s.sendRange(0, 10)
	s.send(11, 10, 14, 12, 13)
	s.sendRange(15, 21)
	if got := s.frames(); !slices.Equal(got, span(0, 20)) {
		t.Fatalf("got frames %v, want 0 to 19 in order", got)
	}
}

// A packet that never comes holds the audio back until the receiver is full,
// 60 ms, and nothing that did arrive is lost.
func TestALostAudioPacketIsGivenUpOnQuickly(t *testing.T) {
	s := newAudioStream(t)
	s.sendRange(0, 20)
	if got := s.frames(); !slices.Equal(got, span(0, 19)) {
		t.Fatalf("got frames %v before the loss, want 0 to 18", got)
	}
	// Packet 20 is lost. The frames behind it wait for three packets.
	s.send(21, 22)
	if got := s.frames(); len(got) != 0 {
		t.Fatalf("got frames %v while the lost packet may still come", got)
	}
	s.send(23, 24)
	if got := s.frames(); !slices.Equal(got, []int64{19, 21, 22, 23}) {
		t.Fatalf("got frames %v once the lost packet is given up on, want 19, 21, 22, 23", got)
	}
	s.sendRange(25, 30)
	if got := s.frames(); !slices.Equal(got, span(24, 29)) {
		t.Fatalf("got frames %v after the loss, want 24 to 28", got)
	}
	// The lost packet arriving now is too late to be played.
	s.send(20)
	s.send(30)
	if got := s.frames(); !slices.Equal(got, []int64{29}) {
		t.Fatalf("got frames %v after the late packet, want 29", got)
	}
}

// A run of lost packets longer than the receiver holds loses those packets
// only.
func TestARunOfLostAudioPackets(t *testing.T) {
	s := newAudioStream(t)
	s.sendRange(0, 10)
	s.sendRange(30, 40)
	if got := s.frames(); !slices.Equal(got, append(span(0, 10), span(30, 39)...)) {
		t.Fatalf("got frames %v, want 0 to 9 then 30 to 38", got)
	}
}

// When the track is consumed again after a pause, the audio starts afresh:
// what was held from before the pause is not handed out.
func TestAudioStartsAfreshAfterAPause(t *testing.T) {
	s := newAudioStream(t)
	s.sendRange(0, 10)
	if got := s.frames(); !slices.Equal(got, span(0, 9)) {
		t.Fatalf("got frames %v before the pause, want 0 to 8", got)
	}
	// Packets 10 to 2999 arrive while nobody reads the track.
	s.reader.skipped()
	s.sendRange(3000, 3010)
	if got := s.frames(); !slices.Equal(got, span(3000, 3009)) {
		t.Fatalf("got frames %v after the pause, want 3000 to 3008", got)
	}
}

// A client that starts its sequence numbers again is heard at once, not once
// the numbers have caught up.
func TestAudioSurvivesSequenceNumbersStartingAgain(t *testing.T) {
	s := newAudioStream(t)
	s.sendRange(1000, 1010)
	s.frames()
	s.sendRange(300, 310)
	got := s.frames()
	if len(got) != 9 {
		t.Fatalf("got %d frames after the restart, want the 9 from packet 300", len(got))
	}
	// They follow one another. Where they start does not matter: a timestamp
	// going back is read as the RTP timestamp having wrapped.
	if !slices.Equal(got, span(got[0], got[0]+9)) {
		t.Fatalf("got frames %v after the restart, want 9 in a row", got)
	}
}

// The sequence numbers wrapping is not a restart.
func TestAudioSequenceNumbersWrap(t *testing.T) {
	s := newAudioStream(t)
	s.sendRange(65530, 6)
	want := make([]int64, 0, 11)
	for seq := uint16(65530); seq != 5; seq++ {
		// The timestamp of a packet is 960 times its sequence number, so it
		// goes back to 0 with it.
		want = append(want, int64(seq)-65530)
	}
	got := s.frames()
	if len(got) != len(want) {
		t.Fatalf("got %d frames across the wrap, want %d", len(got), len(want))
	}
}

// Audio in a codec there is no decoder for is reported once and dropped.
func TestAudioInAnotherCodecIsDropped(t *testing.T) {
	s := newAudioStream(t)
	s.reader.handle(&rtp.Packet{SequenceNumber: 1, Payload: []byte{1}}, webrtc.MimeTypePCMU)
	if !s.reader.failed {
		t.Fatal("the reader goes on with a codec it cannot decode")
	}
	s.sendRange(2, 8)
	if got := s.frames(); len(got) != 0 {
		t.Fatalf("got frames %v from a reader that failed", got)
	}
}

// The times of the frames are counted from the first one, past the point the
// RTP timestamp wraps at.
func TestTimestampMapper(t *testing.T) {
	var m timestampMapper
	for _, tc := range []struct {
		timestamp uint32
		want      int64
	}{
		{4294966336, 0},
		{4294967296 - 960 + 960 - 1, 959},
		{0, 960},
		{960, 1920},
	} {
		if got := m.mapTimestamp(tc.timestamp); got != tc.want {
			t.Fatalf("timestamp %d maps to %d, want %d", tc.timestamp, got, tc.want)
		}
	}
}
