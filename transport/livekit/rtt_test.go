package livekit

import (
	"testing"
	"time"

	"github.com/pion/webrtc/v4"
)

// TestRoundTripTimeBeforeAnyTrack checks a connection with no remote audio
// reports no round trip rather than a zero one.
func TestRoundTripTimeBeforeAnyTrack(t *testing.T) {
	c := &Connection{}
	if rtt, ok := c.RoundTripTime(); ok {
		t.Fatalf("RoundTripTime() = %v, true; want none before a track", rtt)
	}
}

// TestRoundTripTimeMeasuredOnTheConnection checks the round trip ICE measures
// on the connection a remote audio track arrives on is reported once the
// participant is connected.
func TestRoundTripTimeMeasuredOnTheConnection(t *testing.T) {
	conn, sendTrack := connectParticipant(t, func(*webrtc.TrackRemote) {})
	stop := make(chan struct{})
	done := sendTone(t, sendTrack, stop)
	t.Cleanup(func() {
		close(stop)
		<-done
	})

	deadline := time.Now().Add(10 * time.Second)
	for {
		rtt, ok := conn.RoundTripTime()
		if ok {
			if rtt <= 0 || rtt > time.Second {
				t.Fatalf("RoundTripTime() = %v on a loopback connection, want above 0 and under 1 s", rtt)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("RoundTripTime() reported none within 10 s of connecting")
		}
		time.Sleep(50 * time.Millisecond)
	}
}
