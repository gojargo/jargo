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
