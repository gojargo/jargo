package wsserver

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/transport"
)

// setUpPacing builds an output with params, sets it up at sampleRate and starts
// its playout clock, without a connection under it.
func setUpPacing(t *testing.T, params transport.Params, sampleRate int) *OutputTransport {
	t.Helper()
	out := &OutputTransport{params: Params{Params: params}}
	out.BaseOutput = transport.NewBaseOutput("WSOutput", params, out)
	if err := out.BaseOutput.Setup(t.Context(), processor.Setup{AudioOutSampleRate: sampleRate}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = out.BaseOutput.Cleanup(context.Background()) })
	if err := out.StartWriting(t.Context()); err != nil {
		t.Fatal(err)
	}
	return out
}

// Each chunk is paced for the time it plays: 40 ms of mono at 16 kHz.
func TestTheMonoSendIntervalMatchesTheChunk(t *testing.T) {
	out := setUpPacing(t, transport.Params{AudioOutEnabled: true, AudioOutChannels: 1, AudioOut10msChunks: 4}, 16000)
	if got := out.ChunkSize(); got != 1280 {
		t.Errorf("chunk size = %d, want 1280", got)
	}
	if out.sendInterval != 40*time.Millisecond {
		t.Errorf("send interval = %v, want 40ms", out.sendInterval)
	}
}

// 40 ms of stereo is twice the bytes of mono, and the same amount of time.
func TestTheStereoSendIntervalIsNotDoubled(t *testing.T) {
	out := setUpPacing(t, transport.Params{AudioOutEnabled: true, AudioOutChannels: 2, AudioOut10msChunks: 4}, 16000)
	if got := out.ChunkSize(); got != 2560 {
		t.Errorf("chunk size = %d, want 2560", got)
	}
	if out.sendInterval != 40*time.Millisecond {
		t.Errorf("send interval = %v, want 40ms", out.sendInterval)
	}
}

// At 48 kHz stereo the interval is the chunk's playing time as well.
func TestTheSendIntervalAt48kHzStereo(t *testing.T) {
	out := setUpPacing(t, transport.Params{AudioOutEnabled: true, AudioOutChannels: 2, AudioOut10msChunks: 4}, 48000)
	if out.sendInterval != 40*time.Millisecond {
		t.Errorf("send interval = %v, want 40ms", out.sendInterval)
	}
}

// Audio is paced at realtime unless a transport opts out.
func TestAudioIsPacedAtRealtimeByDefault(t *testing.T) {
	if DefaultParams().AudioOutSkipPacing {
		t.Fatal("DefaultParams skips pacing, want audio paced at realtime")
	}
}

// Audio is sent at the speed it plays unless pacing is skipped. The clock
// stands still between the two chunks, so the second waits out all of the
// first one's playback.
func TestAudioIsPacedUnlessPacingIsSkipped(t *testing.T) {
	for _, skip := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			out := setUpPacing(t, transport.Params{
				AudioOutEnabled: true, AudioOutChannels: 1, AudioOut10msChunks: 4, AudioOutSkipPacing: skip,
			}, 16000)
			start := time.Now()
			out.writeAudioSleep(t.Context())
			out.writeAudioSleep(t.Context())
			want := 40 * time.Millisecond
			if skip {
				want = 0
			}
			if got := time.Since(start); got != want {
				t.Errorf("skip %v: two chunks waited %v, want %v", skip, got, want)
			}
		})
	}
}
