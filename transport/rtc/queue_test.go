package rtc

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gojargo/jargo/audio/opus"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/transport"
)

// newTestOutput builds an output transport over a peer connection that reports
// itself connected without a peer. Writes go to a track with nothing bound to
// it, which is enough to exercise the sender's own behavior.
func newTestOutput(t *testing.T) *outputTransport {
	t.Helper()
	conn, err := NewConnection(WithICEServers())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	markConnected(conn)

	params := transport.DefaultParams()
	params.AudioOutSampleRate = opus.SampleRate
	closing := &atomic.Bool{}
	out := newOutput(conn, params, closing, &client{conn: conn, params: params, closing: closing}, "")
	if err := out.startSending(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(out.stopSending)
	return out
}

// The sender takes whatever is queued at the moment it comes round, so the writer
// has to be allowed to run ahead of it. A writer that could only ever have one
// frame outstanding would leave the queue empty every time the sender looked,
// and any hesitation upstream would put silence in the middle of a word.
func TestWriteAudioRunsAheadOfTheSender(t *testing.T) {
	out := newTestOutput(t)
	frameBytes := opus.FrameBytes(1)

	// Comfortably inside the cushion: this must not wait for playout.
	nFrames := queuedFrames / 2
	pcm := make([]byte, frameBytes*nFrames)

	started := time.Now()
	if _, err := out.WriteFrame(context.Background(), frames.NewOutputAudioRawFrame(pcm, 48000, 1)); err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(started)

	// Handing frames to a queue with room in it is bookkeeping, so this should
	// not take so much as one frame's playout. Waiting even roughly that long
	// means each frame is being waited on individually.
	if elapsed >= opus.FrameDuration {
		t.Fatalf("writing %d frames into a cushion of %d took %v, at least a frame's "+
			"playout: the writer cannot run ahead, so the sender will starve",
			nFrames, queuedFrames, elapsed)
	}
}

// The cushion is slack, not a buffer to dump a whole utterance into: once it is
// full the writer has to wait, which is what paces the pipeline to real time.
func TestWriteAudioBlocksOncePastTheCushion(t *testing.T) {
	out := newTestOutput(t)
	frameBytes := opus.FrameBytes(1)

	nFrames := queuedFrames * 3
	pcm := make([]byte, frameBytes*nFrames)

	started := time.Now()
	if _, err := out.WriteFrame(context.Background(), frames.NewOutputAudioRawFrame(pcm, 48000, 1)); err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(started)

	// Everything past the cushion has to be played before it can be accepted.
	least := time.Duration(nFrames-queuedFrames) * opus.FrameDuration
	// Allow for the sender having drained a frame or two while we measured.
	least -= 2 * opus.FrameDuration
	if elapsed < least {
		t.Fatalf("writing %d frames returned in %v, less than the %v of playout it "+
			"should have waited for: output is not paced", nFrames, elapsed, least)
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

// markConnected has conn report itself connected for the rest of the test, as
// if the pipeline had started and the client kept pinging.
func markConnected(conn *Connection) {
	conn.mu.Lock()
	conn.connectInvoked = true
	conn.lastReceived = time.Now().Add(time.Hour)
	conn.mu.Unlock()
}

// Audio written with no client connected is dropped at once, unpaced, rather
// than queued for a track nobody receives.
func TestAudioIsDroppedWhileNoClientIsConnected(t *testing.T) {
	out := newTestOutput(t)
	out.conn.mu.Lock()
	out.conn.connectInvoked = false
	out.conn.mu.Unlock()

	pcm := make([]byte, opus.FrameBytes(1)*queuedFrames*3)
	started := time.Now()
	written, err := out.WriteFrame(context.Background(), frames.NewOutputAudioRawFrame(pcm, 48000, 1))
	if err != nil || written {
		t.Fatalf("written = %v, %v; want the audio declined", written, err)
	}
	if elapsed := time.Since(started); elapsed >= opus.FrameDuration {
		t.Errorf("declining the audio took %v: it was paced", elapsed)
	}
	if got := out.queued.Load(); got != 0 {
		t.Errorf("%d frames queued, want none", got)
	}
}

// Audio written once the bot is leaving is dropped at once as well.
func TestAudioIsDroppedWhileClosing(t *testing.T) {
	out := newTestOutput(t)
	out.closing.Store(true)

	written, err := out.WriteFrame(context.Background(),
		frames.NewOutputAudioRawFrame(make([]byte, opus.FrameBytes(1)), 48000, 1))
	if err != nil || written {
		t.Fatalf("written = %v, %v; want the audio declined", written, err)
	}
}

// Without audio output the sender is never started, so not even silence goes
// out on the audio track.
func TestNoAudioIsSentWithoutAudioOutput(t *testing.T) {
	conn, err := NewConnection(WithICEServers())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	params := transport.Params{AudioOutSampleRate: opus.SampleRate}
	closing := &atomic.Bool{}
	out := newOutput(conn, params, closing, &client{conn: conn, params: params, closing: closing}, "")
	if err := out.StartWriting(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(out.stopSending)
	out.mu.Lock()
	running := out.running
	out.mu.Unlock()
	if running {
		t.Error("the audio sender runs with audio output disabled")
	}
}

// A write waiting on the sender ends when the audio output is dropped, or it
// would only end once the whole chunk had been paced into a track nobody
// receives.
func TestADroppedAudioOutputEndsTheWrite(t *testing.T) {
	for _, tc := range []struct {
		name string
		drop func(*Transport)
	}{
		{"stopping the sender", func(tr *Transport) { tr.out.stopSending() }},
		{"the peer disconnecting", func(tr *Transport) { tr.client.handlePeerDisconnected() }},
		{"the client closing", func(tr *Transport) { tr.clientClosed() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn, err := NewConnection(WithICEServers())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = conn.Close() })
			markConnected(conn)
			params := transport.DefaultParams()
			params.AudioOutEnabled = true
			params.AudioOutSampleRate = opus.SampleRate
			tr := NewTransport(conn, params)
			if err := tr.out.startSending(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(tr.out.stopSending)

			// A second of audio, far more than the queue holds.
			pcm := make([]byte, opus.FrameBytes(1)*50)
			type result struct {
				written bool
				err     error
			}
			done := make(chan result, 1)
			go func() {
				written, err := tr.out.WriteFrame(context.Background(), frames.NewOutputAudioRawFrame(pcm, 48000, 1))
				done <- result{written, err}
			}()
			time.Sleep(5 * opus.FrameDuration) // the write is waiting on the sender
			tc.drop(tr)
			select {
			case r := <-done:
				if r.err != nil || r.written {
					t.Errorf("written = %v, %v; want the write ended unsent", r.written, r.err)
				}
			case <-time.After(300 * time.Millisecond):
				t.Fatal("the write still waits after the audio output was dropped")
			}
		})
	}
}
