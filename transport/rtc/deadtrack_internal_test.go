package rtc

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/gojargo/jargo/audio/opus"
	"github.com/gojargo/jargo/transport"
	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media"
)

// audioFromClient is a connection a plain Pion client streams audio to.
func audioFromClient(t *testing.T) *Connection {
	t.Helper()
	m := &webrtc.MediaEngine{}
	if err := m.RegisterDefaultCodecs(); err != nil {
		t.Fatal(err)
	}
	client, err := webrtc.NewAPI(webrtc.WithMediaEngine(m)).NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	track, err := webrtc.NewTrackLocalStaticSample(
		webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeOpus, ClockRate: 48000, Channels: 2}, "audio", "client")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.AddTrack(track); err != nil {
		t.Fatal(err)
	}
	offer, err := client.CreateOffer(nil)
	if err != nil {
		t.Fatal(err)
	}
	gathered := webrtc.GatheringCompletePromise(client)
	if err := client.SetLocalDescription(offer); err != nil {
		t.Fatal(err)
	}
	<-gathered

	conn, err := NewConnection(WithICEServers())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	answer, err := conn.Answer(*client.LocalDescription())
	if err != nil {
		t.Fatal(err)
	}
	if err := client.SetRemoteDescription(answer); err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	t.Cleanup(func() { close(stop) })
	silentOpus := []byte{0xf8, 0xff, 0xfe} // one Opus frame of silence
	go func() {
		tick := time.NewTicker(opus.FrameDuration)
		defer tick.Stop()
		for {
			select {
			case <-stop:
				return
			case <-tick.C:
				_ = track.WriteSample(media.Sample{Data: silentOpus, Duration: opus.FrameDuration})
			}
		}
	}()
	return conn
}

// The client's audio comes out of the audio track decoded: 20 ms frames of
// 48 kHz stereo, each with the time of its first sample.
func TestTheAudioTrackHandsOutDecodedAudio(t *testing.T) {
	conn := audioFromClient(t)
	track := conn.AudioInputTrack()
	if track == nil {
		t.Fatal("no audio track")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var last int64 = -1
	for range 3 {
		received, err := track.Recv(ctx)
		if err != nil {
			t.Fatalf("the client's audio never arrived: %v", err)
		}
		frame, ok := received.(*AudioFrame)
		if !ok {
			t.Fatalf("the audio track handed out %T", received)
		}
		if frame.SampleRate != opus.SampleRate || frame.Channels != 2 || len(frame.PCM) != opus.FrameBytes(2) {
			t.Fatalf("frame of %d bytes at %d Hz with %d channels, want 20 ms of 48 kHz stereo",
				len(frame.PCM), frame.SampleRate, frame.Channels)
		}
		if frame.PTS <= last {
			t.Fatalf("frame at %d after the one at %d", frame.PTS, last)
		}
		last = frame.PTS
	}
}

// An audio track whose receiver stopped ends: it is reported ended once, and
// Recv says so from then on.
func TestADeadAudioTrackEnds(t *testing.T) {
	conn := audioFromClient(t)
	ended := make(chan struct{}, 4)
	conn.OnTrackEnded(func(*webrtc.TrackRemote) { ended <- struct{}{} })
	track := conn.AudioInputTrack()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := track.Recv(ctx); err != nil {
		t.Fatalf("the client's audio never arrived: %v", err)
	}
	for _, tr := range conn.pc.GetTransceivers() {
		if tr.Kind() == webrtc.RTPCodecTypeAudio && tr.Receiver() != nil {
			_ = tr.Receiver().Stop()
		}
	}
	for {
		if _, err := track.Recv(ctx); err != nil {
			if !errors.Is(err, ErrTrackEnded) {
				t.Fatalf("Recv = %v on a dead track, want ErrTrackEnded", err)
			}
			break
		}
	}
	select {
	case <-ended:
	case <-time.After(time.Second):
		t.Error("the dead track was not reported ended")
	}
	select {
	case <-ended:
		t.Error("the dead track was reported ended twice")
	case <-time.After(100 * time.Millisecond):
	}
}

// audioFrames returns n frames of 20 ms of silence at 16 kHz mono.
func audioFrames(n int) []Frame {
	out := make([]Frame, n)
	for i := range out {
		out[i] = &AudioFrame{PCM: make([]byte, 640), SampleRate: 16000, Channels: 1, PTS: int64(i) * 320}
	}
	return out
}

// audioClient is the client of a transport that reads audio at 16 kHz mono.
func audioClient(t *testing.T) *client {
	t.Helper()
	conn, err := NewConnection(WithICEServers())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	c := NewTransport(conn, transport.DefaultParams()).client
	c.inSampleRate, c.audioInChannels = 16000, 1
	t.Cleanup(c.closeAudioInput)
	return c
}

// A dead audio track is read once: the reader then parks until a fresh track
// arrives, rather than reading the dead one over and over.
func TestADeadTrackParksTheAudioReaderUntilAFreshTrackArrives(t *testing.T) {
	c := audioClient(t)
	dead := &fakeTrack{err: ErrTrackEnded, enabled: true}
	c.audioInputTrack = dead

	parked, cancelParked := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancelParked()
	for range c.readAudioFrames(parked) {
		t.Fatal("a dead track yielded a frame")
	}
	if n := dead.recvCalls(); n != 1 {
		t.Fatalf("Recv called %d times on the dead track, want 1", n)
	}
	if c.audioTrack() != nil {
		t.Fatal("the dead track was kept")
	}

	fresh := &fakeTrack{frames: audioFrames(3), enabled: true}
	c.mu.Lock()
	c.audioInputTrack = fresh
	c.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	yielded := 0
	for frame := range c.readAudioFrames(ctx) {
		if frame.SampleRate != 16000 || frame.NumChannels != 1 || len(frame.Audio) != 640 {
			t.Fatalf("frame of %d bytes at %d Hz with %d channels",
				len(frame.Audio), frame.SampleRate, frame.NumChannels)
		}
		if pts, ok := frame.PTS(); !ok || pts != int64(yielded)*320 {
			t.Fatalf("frame %d at %d (set %t), want the time of its audio", yielded, pts, ok)
		}
		yielded++
		if yielded == 3 {
			break
		}
	}
	if yielded != 3 {
		t.Fatalf("%d frames from the fresh track, want 3", yielded)
	}
	if n := dead.recvCalls(); n != 1 {
		t.Fatalf("Recv called %d times on the dead track, want 1", n)
	}
	if n := fresh.recvCalls(); n != 3 {
		t.Fatalf("Recv called %d times on the fresh track, want 3", n)
	}
}

// The audio is brought to the rate and the channels the input reads: 48 kHz
// stereo from the track reaches a 16 kHz mono input as a third of the samples
// on one channel.
func TestTheAudioIsConvertedToWhatTheInputReads(t *testing.T) {
	c := audioClient(t)
	stereo := make([]Frame, 50)
	for i := range stereo {
		stereo[i] = &AudioFrame{PCM: make([]byte, opus.FrameBytes(2)), SampleRate: opus.SampleRate, Channels: 2}
	}
	c.audioInputTrack = &fakeTrack{frames: stereo, enabled: true}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	samples := 0
	for frame := range c.readAudioFrames(ctx) {
		if frame.SampleRate != 16000 || frame.NumChannels != 1 {
			t.Fatalf("frame at %d Hz with %d channels, want 16 kHz mono", frame.SampleRate, frame.NumChannels)
		}
		samples += len(frame.Audio) / 2
	}
	// One second of audio went in; the resampler may hold a little back.
	if samples < 15000 || samples > 16000 {
		t.Fatalf("%d samples from one second of audio, want about 16000", samples)
	}
}
