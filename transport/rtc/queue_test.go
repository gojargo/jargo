package rtc

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/gojargo/jargo/audio/opus"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/transport"
)

// newTestTransport builds a transport over a peer connection that reports
// itself connected without a peer, set up and with its client connected.
// Audio goes to a track with nothing bound to it, which is enough to exercise
// the pacing.
func newTestTransport(t *testing.T, params transport.Params) *Transport {
	t.Helper()
	conn, err := NewConnection(WithICEServers())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	markConnected(conn)

	tr := NewTransport(conn, params)
	tr.client.setup(processor.Setup{})
	tr.client.handleClientConnected()
	t.Cleanup(tr.client.handlePeerDisconnected)
	return tr
}

// audioOutParams are the params of a transport that sends audio at the
// codec's rate.
func audioOutParams() transport.Params {
	params := transport.DefaultParams()
	params.AudioOutEnabled = true
	params.AudioOutSampleRate = opus.SampleRate
	return params
}

// newTestOutput is the output of a transport that sends audio.
func newTestOutput(t *testing.T) *outputTransport {
	t.Helper()
	return newTestTransport(t, audioOutParams()).out
}

// markConnected has conn report itself connected for the rest of the test, as
// if the pipeline had started and the client kept pinging.
func markConnected(conn *Connection) {
	conn.mu.Lock()
	conn.connectInvoked = true
	conn.lastReceived = time.Now().Add(time.Hour)
	conn.mu.Unlock()
}

// A write returns once the last of its audio was taken to be sent, which is
// what paces the pipeline to real time: the audio is taken 10 ms at a time.
func TestAWriteWaitsForItsAudioToBeTaken(t *testing.T) {
	out := newTestOutput(t)
	const audioDuration = 200 * time.Millisecond
	pcm := make([]byte, opus.FrameBytes(1)*int(audioDuration/opus.FrameDuration))

	started := time.Now()
	written, err := out.WriteFrame(context.Background(), frames.NewOutputAudioRawFrame(pcm, opus.SampleRate, 1))
	elapsed := time.Since(started)
	if err != nil || !written {
		t.Fatalf("written = %v, %v; want the audio taken", written, err)
	}
	// The last 10 ms chunk is taken one chunk before the audio ends.
	if least := audioDuration - 2*audioChunkDuration; elapsed < least {
		t.Fatalf("writing %v of audio returned in %v, less than the %v it should have "+
			"waited for: output is not paced", audioDuration, elapsed, least)
	}
	if elapsed > 2*audioDuration {
		t.Fatalf("writing %v of audio took %v", audioDuration, elapsed)
	}
}

// Audio that is not a whole number of 10 ms chunks is refused.
func TestAudioHasToBeAMultipleOf10ms(t *testing.T) {
	out := newTestOutput(t)
	pcm := make([]byte, opus.FrameBytes(1)/4) // 5 ms
	written, err := out.WriteFrame(context.Background(), frames.NewOutputAudioRawFrame(pcm, opus.SampleRate, 1))
	if written || !errors.Is(err, errNot10ms) {
		t.Fatalf("written = %v, %v; want the audio refused", written, err)
	}
}

// A message sent once the bot is disconnecting is discarded: it is neither
// sent nor queued for a data channel that may still open.
func TestAMessageIsDiscardedWhileClosing(t *testing.T) {
	out := newTestOutput(t)
	out.closing.Store(true)

	written, err := out.WriteFrame(context.Background(),
		frames.NewOutputTransportMessageUrgentFrame(map[string]any{"type": "server-message"}))
	if err != nil || !written {
		t.Fatalf("written = %v, %v; want the message taken and dropped", written, err)
	}
	out.conn.mu.Lock()
	queued := len(out.conn.outgoing)
	out.conn.mu.Unlock()
	if queued != 0 {
		t.Errorf("%d messages queued, want none", queued)
	}
}

// Audio written with no client connected is dropped at once, unpaced, rather
// than queued for a track nobody receives.
func TestAudioIsDroppedWhileNoClientIsConnected(t *testing.T) {
	out := newTestOutput(t)
	out.conn.mu.Lock()
	out.conn.connectInvoked = false
	out.conn.mu.Unlock()

	pcm := make([]byte, opus.FrameBytes(1)*24)
	started := time.Now()
	written, err := out.WriteFrame(context.Background(), frames.NewOutputAudioRawFrame(pcm, opus.SampleRate, 1))
	if err != nil || written {
		t.Fatalf("written = %v, %v; want the audio declined", written, err)
	}
	if elapsed := time.Since(started); elapsed >= opus.FrameDuration {
		t.Errorf("declining the audio took %v: it was paced", elapsed)
	}
}

// Audio written once the bot is leaving is dropped at once as well.
func TestAudioIsDroppedWhileClosing(t *testing.T) {
	out := newTestOutput(t)
	out.closing.Store(true)

	written, err := out.WriteFrame(context.Background(),
		frames.NewOutputAudioRawFrame(make([]byte, opus.FrameBytes(1)), opus.SampleRate, 1))
	if err != nil || written {
		t.Fatalf("written = %v, %v; want the audio declined", written, err)
	}
}

// Without audio output there is no outgoing audio track, so not even silence
// goes out, and audio written is declined.
func TestNoAudioIsSentWithoutAudioOutput(t *testing.T) {
	params := audioOutParams()
	params.AudioOutEnabled = false
	tr := newTestTransport(t, params)
	tr.client.mu.Lock()
	track := tr.client.audioOutputTrack
	tr.client.mu.Unlock()
	if track != nil {
		t.Fatal("an audio output track with audio output disabled")
	}
	written, err := tr.out.WriteFrame(context.Background(),
		frames.NewOutputAudioRawFrame(make([]byte, opus.FrameBytes(1)), opus.SampleRate, 1))
	if err != nil || written {
		t.Fatalf("written = %v, %v; want the audio declined", written, err)
	}
}

// A write waiting on an output track ends when the track is stopped, told
// that its audio was not sent.
func TestStoppingTheTrackEndsTheWrite(t *testing.T) {
	track, err := newRawAudioTrack(16000, 1, true, 0)
	if err != nil {
		t.Fatal(err)
	}
	// A second of audio, which the track would take a second to send.
	write, err := track.addAudioBytes(make([]byte, 32000))
	if err != nil {
		t.Fatal(err)
	}

	track.stopTrack()

	select {
	case written := <-write:
		if written {
			t.Fatal("the write was told its audio was sent")
		}
	default:
		t.Fatal("the write still waits after the track stopped")
	}
	if !track.ended() {
		t.Fatal("the track is not ended")
	}
	// A track that stopped takes no more audio.
	write, err = track.addAudioBytes(make([]byte, 320))
	if err != nil {
		t.Fatal(err)
	}
	if written := <-write; written {
		t.Fatal("a stopped track took audio")
	}
}

// A write waiting on the output track ends when the track is dropped, or it
// would only end once the whole of its audio had been paced into a track
// nobody receives. The client then has no output track left to write to.
func TestADroppedOutputTrackEndsTheWrite(t *testing.T) {
	for _, tc := range []struct {
		name string
		drop func(*Transport)
	}{
		{"the peer disconnecting", func(tr *Transport) { tr.client.handlePeerDisconnected() }},
		{"the client closing", func(tr *Transport) { tr.clientClosed() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tr := newTestTransport(t, audioOutParams())
			tr.client.mu.Lock()
			track := tr.client.audioOutputTrack
			tr.client.mu.Unlock()

			// A second of audio nobody plays.
			frame := frames.NewOutputAudioRawFrame(make([]byte, opus.FrameBytes(1)*50), opus.SampleRate, 1)
			done := make(chan error, 1)
			go func() {
				_, err := tr.out.WriteFrame(context.Background(), frame)
				done <- err
			}()
			select {
			case err := <-done:
				t.Fatalf("the write returned (%v) before its audio was sent", err)
			case <-time.After(5 * opus.FrameDuration):
			}

			tc.drop(tr)

			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("the write ended with %v", err)
				}
			case <-time.After(300 * time.Millisecond):
				t.Fatal("the write still waits after the output track was dropped")
			}
			if !track.ended() {
				t.Fatal("the output track is not ended")
			}
			written, err := tr.out.WriteFrame(context.Background(), frame)
			if err != nil || written {
				t.Fatalf("written = %v, %v; want the audio declined with no output track", written, err)
			}
		})
	}
}

// A write whose context ends stops waiting.
func TestACanceledWriteStopsWaiting(t *testing.T) {
	out := newTestOutput(t)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	frame := frames.NewOutputAudioRawFrame(make([]byte, opus.FrameBytes(1)*50), opus.SampleRate, 1)
	started := time.Now()
	written, err := out.WriteFrame(ctx, frame)
	if written || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("written = %v, %v; want the write canceled", written, err)
	}
	if elapsed := time.Since(started); elapsed > 500*time.Millisecond {
		t.Fatalf("the canceled write returned after %v", elapsed)
	}
}
