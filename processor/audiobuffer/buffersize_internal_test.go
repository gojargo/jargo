package audiobuffer

import (
	"bytes"
	"context"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
)

// Tests that a recording emitted every BufferSize bytes has no added silence.

const (
	chunkDur   = 20 * time.Millisecond
	chunkBytes = testRate * 2 * 20 / 1000
	bytesPerMs = testRate * 2 / 1000
)

// loudAudio is chunks of 20 ms without any zero sample, different for every one
// of the recording.
func loudAudio(index, chunks int) []byte {
	var b []byte
	for n := range chunks {
		b = append(b, bytes.Repeat(pcm16(int16(index+n+1)), chunkBytes/2)...)
	}
	return b
}

// tracksRecorder records at a buffer size and keeps every pair of tracks the
// recording emitted, in order.
type tracksRecorder struct {
	t       *testing.T
	p       *Processor
	start   time.Time
	emitted []TrackAudioData
}

func newTracksRecorder(t *testing.T, bufferSize int) *tracksRecorder {
	t.Helper()
	r := &tracksRecorder{t: t}
	r.p = newProc(t, Config{BufferSize: bufferSize}, &capture{}, true)
	event.On(r.p.Events(), EventTrackAudioData, func(_ context.Context, d TrackAudioData) {
		r.emitted = append(r.emitted, d)
	})
	r.start = time.Now()
	return r
}

// at waits until d into the recording.
func (r *tracksRecorder) at(d time.Duration) { time.Sleep(d - time.Since(r.start)) }

// send puts f through the processor, and its events through their handlers.
func (r *tracksRecorder) send(f frames.Frame) {
	r.t.Helper()
	send(r.t, r.p, f)
	settle(r.p)
}

func (r *tracksRecorder) stop() []TrackAudioData {
	r.t.Helper()
	if err := r.p.StopRecording(context.Background()); err != nil {
		r.t.Fatal(err)
	}
	settle(r.p)
	return r.emitted
}

// recordCall records a mic sending 20 ms frames and a bot sending 40 ms frames.
// botStopsAt is the user chunk at which the bot is reported to have stopped
// speaking, or -1 for never.
func recordCall(t *testing.T, bufferSize, userChunks, botChunks, botStopsAt int) []TrackAudioData {
	t.Helper()
	r := newTracksRecorder(t, bufferSize)
	r.send(frames.NewBotStartedSpeakingFrame())
	for i := range max(userChunks, 2*botChunks) {
		r.at(time.Duration(i) * chunkDur)
		if i == botStopsAt {
			r.send(frames.NewBotStoppedSpeakingFrame())
		}
		if i%2 == 0 && i/2 < botChunks {
			r.send(frames.NewOutputAudioRawFrame(loudAudio(i, 2), testRate, 1))
		}
		if i < userChunks {
			r.send(frames.NewInputAudioRawFrame(loudAudio(i, 1), testRate, 1))
		}
	}
	return r.stop()
}

func userTrack(ds []TrackAudioData) (b []byte) {
	for _, d := range ds {
		b = append(b, d.User...)
	}
	return b
}

func botTrack(ds []TrackAudioData) (b []byte) {
	for _, d := range ds {
		b = append(b, d.Bot...)
	}
	return b
}

func TestAudioIsTheSameAsWithoutABufferSize(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		whole := recordCall(t, 0, 100, 50, -1)
		if len(whole) != 1 {
			t.Fatalf("emitted %d times without a buffer size, want once", len(whole))
		}
		if bytes.Contains(slices.Concat(whole[0].User, whole[0].Bot), make([]byte, chunkBytes)) {
			t.Fatal("the recording holds silence nobody recorded")
		}
		// 100 ms and 330 ms aren't a whole number of the bot's frames.
		for _, ms := range []int{100, 330, 500} {
			emitted := recordCall(t, ms*bytesPerMs, 100, 50, -1)
			if len(emitted) <= 3 {
				t.Errorf("%d ms: emitted %d times, want more than 3", ms, len(emitted))
			}
			if !bytes.Equal(userTrack(emitted), whole[0].User) || !bytes.Equal(botTrack(emitted), whole[0].Bot) {
				t.Errorf("%d ms: the tracks differ from the ones recorded without a buffer size", ms)
			}
			for _, d := range emitted[:len(emitted)-1] {
				if len(d.User) < ms*bytesPerMs || len(d.User) != len(d.Bot) {
					t.Errorf("%d ms: emitted %d and %d bytes, want both the same and at least the buffer size",
						ms, len(d.User), len(d.Bot))
				}
			}
		}
	})
}

// The track of a speaker who stopped is filled with silence.
func TestAQuietSpeakerDoesNotHoldBackTheOther(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		emitted := recordCall(t, 500*bytesPerMs, 100, 10, 20)
		if len(emitted) != 4 {
			t.Fatalf("emitted %d times, want 4", len(emitted))
		}
		for _, d := range emitted[:3] {
			if len(d.User) > 520*bytesPerMs || len(d.User) != len(d.Bot) {
				t.Errorf("emitted %d and %d bytes, want both the same and at most 520 ms", len(d.User), len(d.Bot))
			}
		}
		var spoken []byte
		for i := 0; i < 20; i += 2 {
			spoken = append(spoken, loudAudio(i, 2)...)
		}
		bot := botTrack(emitted)
		if !bytes.Equal(bot, append(spoken, make([]byte, len(bot)-len(spoken))...)) {
			t.Error("the bot's track is not its speech followed by silence")
		}
	})
}

// Audio waits for a speaker whose audio ended before they're reported to stop.
func TestAudioIsKeptWhileAStalledSpeakerHasNotStopped(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		whole := recordCall(t, 0, 100, 10, 60)
		emitted := recordCall(t, 500*bytesPerMs, 100, 10, 60)
		// Nothing is emitted until the bot is reported to stop, 1.2 s in.
		if len(emitted[0].User) < 1200*bytesPerMs {
			t.Errorf("first emitted %d bytes, want at least 1.2 s", len(emitted[0].User))
		}
		if !bytes.Equal(userTrack(emitted), whole[0].User) || !bytes.Equal(botTrack(emitted), whole[0].Bot) {
			t.Error("the tracks differ from the ones recorded without a buffer size")
		}
	})
}

// The audio left over from a flush is followed by the gap after it, on either
// track.
func TestTheGapAfterAFlushIsMeasuredFromTheLastAudio(t *testing.T) {
	t.Parallel()
	audio := loudAudio(0, 1)
	for name, tc := range map[string]struct {
		frame func() frames.Frame
		track func(TrackAudioData) []byte
	}{
		"user": {
			func() frames.Frame { return frames.NewInputAudioRawFrame(audio, testRate, 1) },
			func(d TrackAudioData) []byte { return d.User },
		},
		"bot": {
			func() frames.Frame { return frames.NewOutputAudioRawFrame(audio, testRate, 1) },
			func(d TrackAudioData) []byte { return d.Bot },
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				// Large enough that only the 5 s gap reaches it.
				r := newTracksRecorder(t, 100_000)
				r.send(tc.frame())
				// The 5 s gap fills the buffer, which is flushed up to this frame.
				r.at(5 * time.Second)
				r.send(tc.frame())
				if len(r.emitted) != 1 {
					t.Fatalf("emitted %d times after the gap, want once", len(r.emitted))
				}
				r.at(6 * time.Second)
				r.send(tc.frame())
				emitted := r.stop()
				want := slices.Concat(audio, make([]byte, silenceFor(time.Second, len(audio))), audio)
				if got := tc.track(emitted[len(emitted)-1]); !bytes.Equal(got, want) {
					t.Errorf("track of %d bytes, want the audio, the 1 s gap and the audio (%d bytes)", len(got), len(want))
				}
			})
		})
	}
}

// The silence of a mute isn't lost when the buffer fills up as it starts.
func TestAMuteThatStartsAtAFullBufferIsRecorded(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		record := func(bufferSize int) []byte {
			r := newTracksRecorder(t, bufferSize)
			// One second of audio, a two second mute, then another second.
			for i := range 200 {
				if i >= 50 && i < 150 {
					continue
				}
				r.at(time.Duration(i) * chunkDur)
				r.send(frames.NewInputAudioRawFrame(loudAudio(i, 1), testRate, 1))
				if i == 49 {
					r.at(2900 * time.Millisecond)
					r.send(frames.NewUserStoppedSpeakingFrame())
				}
			}
			return userTrack(r.stop())
		}
		recorded := record(1000 * bytesPerMs)
		if !bytes.Equal(recorded, record(0)) {
			t.Error("the track differs from the one recorded without a buffer size")
		}
		if d := len(recorded) - 4000*bytesPerMs; d > chunkBytes || d < -chunkBytes {
			t.Errorf("recorded %d bytes, want 4 s", len(recorded))
		}
	})
}
