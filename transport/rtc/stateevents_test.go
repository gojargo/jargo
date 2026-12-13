package rtc_test

import (
	"testing"
	"time"

	"github.com/gojargo/jargo/transport/rtc"
	"github.com/pion/webrtc/v4"
)

// The connection reports itself connecting, and each track the client sends as
// it starts arriving.
func TestTheConnectionReportsConnectingAndTracksStarting(t *testing.T) {
	connecting := make(chan struct{}, 4)
	tracks := make(chan webrtc.RTPCodecType, 4)

	server, err := rtc.NewConnection(rtc.WithICEServers())
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	server.OnConnecting(func() { connecting <- struct{}{} })
	server.OnTrackStarted(func(tr *webrtc.TrackRemote) { tracks <- tr.Kind() })

	client := newTestClient(t, true)
	answer, err := server.Answer(client.offer(t))
	if err != nil {
		t.Fatal(err)
	}
	if err := client.pc.SetRemoteDescription(answer); err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	defer close(stop)
	client.stream(t, stop)

	select {
	case <-connecting:
	case <-time.After(10 * time.Second):
		t.Fatal("the connection never reported connecting")
	}
	select {
	case kind := <-tracks:
		if kind != webrtc.RTPCodecTypeAudio {
			t.Errorf("track started = %v, want the client's audio", kind)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the client's track never reported starting")
	}
}

// A track the client sends is reported ended once the connection closes, and
// only once.
func TestTheConnectionReportsATrackEndingWhenItCloses(t *testing.T) {
	started := make(chan *webrtc.TrackRemote, 4)
	ended := make(chan *webrtc.TrackRemote, 4)

	server, err := rtc.NewConnection(rtc.WithICEServers())
	if err != nil {
		t.Fatal(err)
	}
	server.OnTrackStarted(func(tr *webrtc.TrackRemote) { started <- tr })
	server.OnTrackEnded(func(tr *webrtc.TrackRemote) { ended <- tr })

	client := newTestClient(t, true)
	answer, err := server.Answer(client.offer(t))
	if err != nil {
		t.Fatal(err)
	}
	if err := client.pc.SetRemoteDescription(answer); err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	defer close(stop)
	client.stream(t, stop)

	var track *webrtc.TrackRemote
	select {
	case track = <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("the client's track never reported starting")
	}
	select {
	case tr := <-ended:
		t.Fatalf("track %v reported ended while the connection is open", tr.Kind())
	default:
	}

	_ = server.Close()
	select {
	case tr := <-ended:
		if tr != track {
			t.Errorf("ended track %v, want the one that started", tr.Kind())
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the client's track never reported ending")
	}
	select {
	case tr := <-ended:
		t.Errorf("track %v reported ended twice", tr.Kind())
	case <-time.After(100 * time.Millisecond):
	}
}
