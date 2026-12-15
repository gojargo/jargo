package loudness

import (
	"encoding/binary"
	"errors"
	"math"
	"math/rand/v2"
	"strconv"
	"testing"
)

const (
	trackerRate = 16000
	// chunkBytes is 20 ms of audio at trackerRate.
	chunkBytes = 320 * 2
)

// tone builds ms milliseconds of a 440 Hz tone at amp, as mono 16-bit PCM.
func tone(ms, rate int, amp float64) []byte {
	n := ms * rate / 1000
	pcm := make([]byte, n*2)
	for i := range n {
		s := int16(amp * math.Sin(2*math.Pi*440*float64(i)/float64(rate)))
		binary.LittleEndian.PutUint16(pcm[2*i:], uint16(s))
	}
	return pcm
}

// noise builds n samples of Gaussian noise of standard deviation amp, as mono
// 16-bit PCM, the same for the same seed.
func noise(n int, amp float64, seed uint64) []byte {
	rng := rand.New(rand.NewPCG(seed, 0)) //nolint:gosec // seeded test noise
	pcm := make([]byte, n*2)
	for i := range n {
		v := max(math.MinInt16, min(math.MaxInt16, rng.NormFloat64()*amp))
		binary.LittleEndian.PutUint16(pcm[2*i:], uint16(int16(v)))
	}
	return pcm
}

// windowNumBytes is the size of the window at a rate.
func windowNumBytes(rate int) int { return int(math.Ceil(windowSecs*float64(rate))) * 2 }

// read is the tracker's volume, failing the test on an error.
func read(tb testing.TB, tr *Tracker) float64 {
	tb.Helper()
	v, err := tr.Volume()
	if err != nil {
		tb.Fatalf("Volume: %v", err)
	}
	return v
}

// feedRate gives the tracker audio in 20 ms chunks and returns the volume read
// after each one.
func feedRate(tb testing.TB, tr *Tracker, pcm []byte, rate int) []float64 {
	tb.Helper()
	chunk := rate / 50 * 2
	var volumes []float64
	for i := 0; i < len(pcm); i += chunk {
		tr.Update(pcm[i:min(i+chunk, len(pcm))], rate)
		volumes = append(volumes, read(tb, tr))
	}
	return volumes
}

// feed is feedRate at trackerRate.
func feed(tb testing.TB, tr *Tracker, pcm []byte) []float64 {
	tb.Helper()
	return feedRate(tb, tr, pcm, trackerRate)
}

// TestTrackerReadsZeroUntilTheWindowFills checks a partly filled window measures
// nothing. Loudness is measured over a gating block, and audio shorter than one
// is not a reading at all: reporting it would let a fraction of a block decide
// whether someone is speaking.
func TestTrackerReadsZeroUntilTheWindowFills(t *testing.T) {
	var tr Tracker
	windowSamples := windowNumBytes(trackerRate) / 2

	// One chunk short of a full window.
	for i, v := range feed(t, &tr, noise(windowSamples-320, 8000, 0)) {
		if v != 0 {
			t.Fatalf("after chunk %d the tracker reads %v, want 0", i+1, v)
		}
	}
	if got := read(t, &tr); got != 0 {
		t.Fatalf("a window a chunk short reads %v, want 0", got)
	}

	// The chunk that completes the window produces a measurement.
	tr.Update(noise(320, 8000, 0), trackerRate)
	if got := read(t, &tr); got <= 0 {
		t.Fatalf("a full window of loud noise reads %v, want a positive volume", got)
	}
}

// TestTrackerReadsLoudAudioLouderThanQuietAudio checks a second of loud noise
// reads louder than a second of quiet noise, on the 0..1 scale.
func TestTrackerReadsLoudAudioLouderThanQuietAudio(t *testing.T) {
	var loud, quiet Tracker
	feed(t, &loud, noise(trackerRate, 8000, 0))
	feed(t, &quiet, noise(trackerRate, 50, 0))

	l, q := read(t, &loud), read(t, &quiet)
	if l <= q {
		t.Errorf("loud noise reads %v, quiet noise %v: want loud above quiet", l, q)
	}
	if l < 0 || l > 1 {
		t.Errorf("loud noise reads %v, want it in [0, 1]", l)
	}
}

// TestTrackerReadsSilenceAsZero checks a second of digital silence reads 0.
func TestTrackerReadsSilenceAsZero(t *testing.T) {
	var tr Tracker
	feed(t, &tr, make([]byte, trackerRate*2))
	if got := read(t, &tr); got != 0 {
		t.Errorf("silence reads %v, want 0", got)
	}
}

// TestTrackerWindowSlides checks the window holds the most recent audio rather
// than growing without bound, so the volume follows the stream.
func TestTrackerWindowSlides(t *testing.T) {
	var tr Tracker

	tr.Update(tone(400, trackerRate, 12000), trackerRate)
	wasLoud := read(t, &tr)
	if wasLoud <= 0 {
		t.Fatalf("a full window of a loud tone reads %v, want a positive volume", wasLoud)
	}

	// A full window of silence pushes the tone out entirely.
	tr.Update(make([]byte, 400*trackerRate/1000*2), trackerRate)
	if got := read(t, &tr); got >= wasLoud {
		t.Errorf("after a window of silence the tracker reads %v, want below %v", got, wasLoud)
	}
}

// TestTrackerWindowIsBounded checks the window never holds more than 400 ms,
// however much audio is fed through it.
func TestTrackerWindowIsBounded(t *testing.T) {
	var tr Tracker
	feed(t, &tr, noise(trackerRate*5, 8000, 0))
	if got, want := len(tr.buf), windowNumBytes(trackerRate); got != want {
		t.Errorf("the window holds %d bytes, want %d", got, want)
	}
}

// TestTrackerChunkLargerThanWindow checks a chunk longer than the window leaves
// only its most recent 400 ms behind, and is measured.
func TestTrackerChunkLargerThanWindow(t *testing.T) {
	var tr Tracker
	tr.Update(noise(trackerRate*3, 8000, 0), trackerRate)
	if got := read(t, &tr); got <= 0 {
		t.Errorf("a chunk longer than the window reads %v, want a positive volume", got)
	}
	if got, want := len(tr.buf), windowNumBytes(trackerRate); got != want {
		t.Errorf("the window holds %d bytes, want %d", got, want)
	}
}

// TestTrackerMeasuresOncePerUpdate checks measuring happens on read and only
// once per update, since it costs a few hundred microseconds: a second read of
// the same window is the cached one, and fresh audio is measured again.
func TestTrackerMeasuresOncePerUpdate(t *testing.T) {
	var tr Tracker
	tr.Update(noise(trackerRate, 8000, 0), trackerRate)

	calls := 0
	tr.measure = func(*Tracker) (float64, error) {
		calls++
		return 0.5, nil
	}
	if got := read(t, &tr); got != 0.5 {
		t.Errorf("first read = %v, want 0.5", got)
	}
	if got := read(t, &tr); got != 0.5 {
		t.Errorf("second read = %v, want 0.5", got)
	}
	if calls != 1 {
		t.Errorf("two reads measured %d times, want 1", calls)
	}

	// Fresh audio invalidates the cached measurement.
	tr.Update(noise(320, 8000, 0), trackerRate)
	if got := read(t, &tr); got != 0.5 {
		t.Errorf("read after fresh audio = %v, want 0.5", got)
	}
	if calls != 2 {
		t.Errorf("a read after fresh audio left %d measurements, want 2", calls)
	}
}

// TestTrackerReadOnceMeasuresTheLatestWindow checks a tracker read once after
// many updates reads what one read after every update ends on.
func TestTrackerReadOnceMeasuresTheLatestWindow(t *testing.T) {
	var periodic, everyChunk Tracker
	data := noise(trackerRate, 8000, 0)

	for i := 0; i < len(data); i += chunkBytes {
		periodic.Update(data[i:i+chunkBytes], trackerRate)
	}
	volumes := feed(t, &everyChunk, data)
	if got, want := read(t, &periodic), volumes[len(volumes)-1]; got != want {
		t.Errorf("read once = %v, read every chunk ends on %v", got, want)
	}
}

// TestTrackerResetsOnASampleRateChange checks the window is discarded when the
// rate changes, since what it holds was measured against a different one, and
// then holds only the audio at the new rate.
func TestTrackerResetsOnASampleRateChange(t *testing.T) {
	var tr Tracker
	feed(t, &tr, noise(trackerRate, 8000, 0))
	if got := read(t, &tr); got <= 0 {
		t.Fatalf("the window did not fill at 16 kHz: it reads %v", got)
	}

	tr.Update(noise(320, 8000, 0), 8000)
	if got := read(t, &tr); got != 0 {
		t.Errorf("after the rate changed the tracker reads %v, want 0", got)
	}
	if got := len(tr.buf); got != 320*2 {
		t.Errorf("after the rate changed the window holds %d bytes, want the %d of the new chunk", got, 320*2)
	}
}

// TestTrackerReset checks an explicit reset clears both the window and the
// reading taken from it, so the next chunk starts a new window.
func TestTrackerReset(t *testing.T) {
	var tr Tracker
	feed(t, &tr, noise(trackerRate, 8000, 0))
	if got := read(t, &tr); got <= 0 {
		t.Fatalf("the window did not fill: it reads %v", got)
	}

	tr.Reset()
	if got := read(t, &tr); got != 0 {
		t.Errorf("after a reset the tracker reads %v, want 0", got)
	}
	if got := feed(t, &tr, noise(320, 8000, 0))[0]; got != 0 {
		t.Errorf("the first chunk after a reset reads %v, want 0", got)
	}
}

// TestTrackerSupportedSampleRates checks a full window measures at the rates a
// pipeline runs at.
func TestTrackerSupportedSampleRates(t *testing.T) {
	for _, rate := range []int{8000, 16000, 22050, 24000, 44100, 48000} {
		var tr Tracker
		feedRate(t, &tr, noise(rate, 8000, 0), rate)
		if got := read(t, &tr); got <= 0 {
			t.Errorf("at %d Hz a full window of loud noise reads %v, want a positive volume", rate, got)
		}
	}
}

// TestTrackerWindowIsNeverShortOfAGatingBlock checks rates where 400 ms is not a
// whole number of samples. Rounding the window down would leave it a sample
// short of a gating block, which is not a measurement.
func TestTrackerWindowIsNeverShortOfAGatingBlock(t *testing.T) {
	for _, rate := range []int{7999, 11999, 16001, 44101} {
		var tr Tracker
		feedRate(t, &tr, noise(rate, 8000, 0), rate)
		if secs := float64(len(tr.buf)) / 2 / float64(rate); secs < windowSecs {
			t.Errorf("at %d Hz the window holds %v s, want at least %v", rate, secs, windowSecs)
		}
		if got := read(t, &tr); got <= 0 {
			t.Errorf("at %d Hz a full window of loud noise reads %v, want a positive volume", rate, got)
		}
	}
}

// TestTrackerFailsAtARateNoMeterMeasuresAt checks a full window at a rate no
// meter can measure at fails rather than reading as silence, and is measured
// again at the next read.
func TestTrackerFailsAtARateNoMeterMeasuresAt(t *testing.T) {
	var tr Tracker
	tr.Update(make([]byte, 64), 15)
	for range 2 {
		if _, err := tr.Volume(); !errors.Is(err, ErrSampleRateOutOfRange) {
			t.Errorf("Volume err = %v, want %v", err, ErrSampleRateOutOfRange)
		}
	}
}

// TestTrackerMeasuresWithoutAllocating checks a stream at a steady rate costs no
// garbage once its window is full: every frame of every stream is measured, so
// an allocation per measurement is garbage at the frame rate times the number
// of streams.
func TestTrackerMeasuresWithoutAllocating(t *testing.T) {
	for _, rate := range []int{16000, 48000} {
		var tr Tracker
		feedRate(t, &tr, tone(1000, rate, 8000), rate)

		frame := tone(32, rate, 8000) // one 32 ms VAD frame
		allocs := testing.AllocsPerRun(100, func() {
			tr.Update(frame, rate)
			_, _ = tr.Volume()
		})
		if allocs != 0 {
			t.Errorf("at %d Hz measuring a frame allocates %v times, want 0", rate, allocs)
		}
	}
}

// BenchmarkTrackerFrame measures the cost of tracking one 32 ms frame, the
// work done for every frame of every stream.
func BenchmarkTrackerFrame(b *testing.B) {
	for _, rate := range []int{16000, 48000} {
		b.Run(strconv.Itoa(rate), func(b *testing.B) {
			var tr Tracker
			feedRate(b, &tr, tone(1000, rate, 8000), rate)
			frame := tone(32, rate, 8000)
			b.ReportAllocs()
			for b.Loop() {
				tr.Update(frame, rate)
				_, _ = tr.Volume()
			}
		})
	}
}
