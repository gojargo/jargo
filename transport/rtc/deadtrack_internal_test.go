package rtc

import (
	"context"
	"testing"
	"time"

	"github.com/gojargo/jargo/audio/opus"
	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media"
)

// audioFromClient is a connection a plain Pion client streams audio to, and
// the client's track as the connection receives it.
func audioFromClient(t *testing.T) (*Connection, *webrtc.TrackRemote) {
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
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	remote, err := conn.RemoteAudioTrack(ctx)
	if err != nil {
		t.Fatalf("the client's audio never arrived: %v", err)
	}
	return conn, remote
}

// A dead audio track is read once: the reader then parks until a new track
// comes, rather than reading the dead one over and over.
func TestTheAudioReaderParksOnADeadTrack(t *testing.T) {
	conn, remote := audioFromClient(t)
	ended := make(chan struct{}, 4)
	conn.OnTrackEnded(func(*webrtc.TrackRemote) { ended <- struct{}{} })
	params := videoParams()
	params.AudioInEnabled = true
	in := NewTransport(conn, params).in
	for _, tr := range conn.pc.GetTransceivers() {
		if tr.Kind() == webrtc.RTPCodecTypeAudio && tr.Receiver() != nil {
			_ = tr.Receiver().Stop()
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	type result struct {
		next *webrtc.TrackRemote
		gone bool
	}
	done := make(chan result, 1)
	go func() {
		_, _, next, gone, err := in.readAudio(ctx, remote)
		if err != nil {
			t.Error(err)
		}
		done <- result{next, gone}
	}()
	select {
	case r := <-done:
		cancel()
		t.Fatalf("the reader returned (next %v, gone %t) instead of parking on the dead track", r.next, r.gone)
	case <-time.After(200 * time.Millisecond):
	}
	select {
	case <-ended:
	case <-time.After(time.Second):
		t.Error("the dead track was not reported ended")
	}

	cancel()
	select {
	case r := <-done:
		if !r.gone {
			t.Errorf("the parked reader carried on (next %v) after its context ended", r.next)
		}
	case <-time.After(time.Second):
		t.Fatal("the parked reader did not return once its context ended")
	}
	select {
	case <-ended:
		t.Error("the dead track was reported ended twice")
	default:
	}
}
