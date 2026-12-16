package resample_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"testing"

	"github.com/gojargo/jargo/audio/resample"
)

func sine(freq float64, rate, n int) []byte {
	b := make([]byte, n*2)
	for i := range n {
		v := math.Sin(2*math.Pi*freq*float64(i)/float64(rate)) * 0.5 * math.MaxInt16
		binary.LittleEndian.PutUint16(b[i*2:], uint16(int16(v)))
	}
	return b
}

// process runs pcm through r, failing the test if r rejects it.
func process(t *testing.T, r *resample.Resampler, pcm []byte) []byte {
	t.Helper()
	out, err := r.Process(pcm)
	if err != nil {
		t.Fatalf("Process: %v", err)
	}
	return out
}

func TestIdentityWhenRatesMatch(t *testing.T) {
	r, err := resample.New(48000, 48000, 1)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer r.Close()
	in := sine(440, 48000, 100)
	out := process(t, r, in)
	if len(out) != len(in) {
		t.Fatalf("identity changed length: %d -> %d", len(in), len(out))
	}
}

// streamFrames runs `buffers` equal-sized buffers through r and returns the
// total output frames. Streaming a long signal makes the converter's fixed
// filter delay negligible relative to the total, so the output-to-input frame
// ratio converges to outRate/inRate even though any single call is off by the
// delay.
func streamFrames(t *testing.T, r *resample.Resampler, freq float64, inRate, framesPerBuffer, buffers int) int {
	t.Helper()
	total := 0
	for range buffers {
		out := process(t, r, sine(freq, inRate, framesPerBuffer))
		total += len(out) / 2
	}
	return total
}

// assertRatio checks got is within 2% of inFrames*outRate/inRate, tolerating
// the converter's filter delay.
func assertRatio(t *testing.T, got, inFrames, inRate, outRate int) {
	t.Helper()
	want := float64(inFrames) * float64(outRate) / float64(inRate)
	if math.Abs(float64(got)-want) > 0.02*want {
		t.Fatalf("got %d output frames, want ~%.0f (±2%%)", got, want)
	}
}

func TestUpsample24kTo48k(t *testing.T) {
	r, err := resample.New(24000, 48000, 1)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer r.Close()
	// 500 * 480 = 240000 input frames @ 24k -> ~480000 frames @ 48k. The stream
	// is long enough that the fixed filter delay is well under the tolerance.
	got := streamFrames(t, r, 440, 24000, 480, 500)
	assertRatio(t, got, 240000, 24000, 48000)
}

func TestDownsample48kTo16k(t *testing.T) {
	r, err := resample.New(48000, 16000, 1)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer r.Close()
	// 500 * 960 = 480000 input frames @ 48k -> ~160000 frames @ 16k.
	got := streamFrames(t, r, 440, 48000, 960, 500)
	assertRatio(t, got, 480000, 48000, 16000)
}

func TestCloseIsIdempotent(t *testing.T) {
	r, err := resample.New(24000, 48000, 1)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	r.Close()
	r.Close() // must not panic
}

// TestBatchKeepsTheWholeSignal covers the difference between the two entry
// points. A Resampler holds the filter delay back at the end of every call
// because more audio is expected, so a complete buffer pushed through one comes
// out a filter length short. Resample flushes it.
func TestBatchKeepsTheWholeSignal(t *testing.T) {
	const (
		inRate  = 48000
		outRate = 16000
		frames  = inRate // one second
	)
	in := sine(440, inRate, frames)
	want := frames * outRate / inRate

	batch, err := resample.Resample(in, inRate, outRate, 1)
	if err != nil {
		t.Fatalf("Resample: %v", err)
	}
	if got := len(batch) / 2; got != want {
		t.Errorf("Resample dropped audio: got %d frames, want %d", got, want)
	}

	r, err := resample.New(inRate, outRate, 1)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer r.Close()
	// A stream keeps pace instead: one call returns exactly what its input
	// amounts to, and the filter's delay waits for Flush.
	if got := len(process(t, r, in)) / 2; got != want {
		t.Errorf("a single Process call returned %d frames, want %d", got, want)
	}
}

func TestBatchPassesThroughWhenRatesMatch(t *testing.T) {
	in := sine(440, 16000, 100)
	out, err := resample.Resample(in, 16000, 16000, 1)
	if err != nil {
		t.Fatalf("Resample: %v", err)
	}
	if len(out) != len(in) {
		t.Fatalf("passthrough changed length: %d -> %d", len(in), len(out))
	}
}

func TestBatchEmptyInput(t *testing.T) {
	out, err := resample.Resample(nil, 48000, 16000, 1)
	if err != nil {
		t.Fatalf("Resample: %v", err)
	}
	if len(out) != 0 {
		t.Fatalf("empty input produced %d bytes", len(out))
	}
}

// TestClearDropsFilterHistory checks the point of clearing: the filter carries
// the tail of the audio it last saw, so without a clear the end of one signal
// bleeds into the start of the next.
func TestClearDropsFilterHistory(t *testing.T) {
	loud := sine(440, 48000, 4800)  // 100ms at half scale
	silence := make([]byte, 4800*2) // 100ms of nothing

	bleed := func(reset bool) int {
		r, err := resample.New(48000, 16000, 1)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer r.Close()
		process(t, r, loud)
		if reset {
			r.Clear()
		}
		return peak(process(t, r, silence))
	}

	kept := bleed(false)
	if kept == 0 {
		t.Fatal("expected the filter to carry the tail of the previous signal into the silence")
	}
	// A cleared filter can still round a sample to the last bit; anything more
	// than that is the previous signal.
	if got := bleed(true); got > kept/100 {
		t.Errorf("after Clear the silence should be silent, got peak %d (uncleared peak is %d)", got, kept)
	}
}

// peak returns the largest absolute sample in a buffer of S16LE PCM.
func peak(pcm []byte) int {
	most := 0
	for i := 0; i+1 < len(pcm); i += 2 {
		v := int(int16(binary.LittleEndian.Uint16(pcm[i:])))
		if v < 0 {
			v = -v
		}
		if v > most {
			most = v
		}
	}
	return most
}

// TestStreamingLosesNoAudio guards the accounting in Process. A stream
// resampler holds a filter length of audio in flight at all times, so its output
// always trails the rate ratio by that much, but the gap must stay bounded: if
// it grows with the length of the stream, audio is being dropped rather than
// merely delayed.
//
// A converter is not obliged to consume a whole buffer in one call, and a
// backend that silently drops whatever it leaves behind fails here.
func TestStreamingLosesNoAudio(t *testing.T) {
	const (
		inRate          = 48000
		outRate         = 16000
		framesPerBuffer = 4800 // 100ms
		// A tenth of a second of slack, comfortably above any backend's filter
		// length and far below the loss a dropped buffer would show.
		maxTrailingFrames = outRate / 10
	)

	shortfall := func(buffers int) int {
		r, err := resample.New(inRate, outRate, 1)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer r.Close()
		got := streamFrames(t, r, 440, inRate, framesPerBuffer, buffers)
		return buffers*framesPerBuffer*outRate/inRate - got
	}

	short, long := shortfall(20), shortfall(400)
	if short > maxTrailingFrames || long > maxTrailingFrames {
		t.Errorf("output trails the input by more than a filter length: %d frames over 20 buffers, %d over 400", short, long)
	}
	// Twenty times the audio must not mean twenty times the gap.
	if long > short*4 && long-short > outRate/50 {
		t.Errorf("the gap grows with the stream, so audio is being dropped: "+
			"%d frames over 20 buffers, %d over 400", short, long)
	}
}

func TestFlushEmitsTheTailTheFilterHolds(t *testing.T) {
	const (
		inRate  = 16000
		outRate = 24000
		frames  = 320 // 20ms
	)
	r, err := resample.New(inRate, outRate, 1)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer r.Close()

	out := process(t, r, sine(440, inRate, frames))
	tail := r.Flush()
	if len(tail) == 0 {
		t.Fatal("Flush emitted nothing, so the filter tail is being dropped")
	}

	// The stream kept pace, and the flush adds the filter's delay at the output
	// rate on top.
	want := frames * outRate / inRate
	if got := len(out) / 2; got != want {
		t.Errorf("the stream returned %d frames, want %d", got, want)
	}
	if got, delay := len(tail)/2, r.Delay()*outRate/inRate; got < delay || got > delay+1 {
		t.Errorf("the flush returned %d frames, want the filter's delay of %d", got, delay)
	}
}

func TestFlushLeavesNothingBehind(t *testing.T) {
	r, err := resample.New(16000, 24000, 1)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer r.Close()

	process(t, r, sine(440, 16000, 320))
	if tail := r.Flush(); len(tail) == 0 {
		t.Fatal("Flush emitted nothing")
	}
	// Flushing clears the converter, so a second flush has nothing to give and
	// the next stream starts clean.
	if again := r.Flush(); len(again) != 0 {
		t.Errorf("a second Flush emitted %d bytes, so the first left state behind", len(again))
	}
}

func TestFlushPassesThroughNothingWhenRatesMatch(t *testing.T) {
	r, err := resample.New(16000, 16000, 1)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer r.Close()

	process(t, r, sine(440, 16000, 320))
	if tail := r.Flush(); len(tail) != 0 {
		t.Errorf("a passthrough buffers nothing, so Flush should give nothing, got %d bytes", len(tail))
	}
}

// A clip converted in one pass keeps its length, as many samples at the output
// rate as it lasts, to the nearest one.
func TestResampleKeepsTheClipLength(t *testing.T) {
	for _, p := range [][2]int{
		{24000, 8000},
		{24000, 16000},
		{48000, 16000},
		{44100, 16000},
		{8000, 16000},
		{16000, 24000},
		{16000, 44100},
	} {
		in, out := p[0], p[1]
		n := in/10 + 1
		pcm := make([]byte, 2*n)
		for i := range n {
			v := int16(8000 * math.Sin(2*math.Pi*440*float64(i)/float64(in)))
			binary.LittleEndian.PutUint16(pcm[2*i:], uint16(v))
		}
		o, err := resample.Resample(pcm, in, out, 1)
		if err != nil {
			t.Fatal(err)
		}
		want := int(math.Floor(float64(n)*float64(out)/float64(in) + 0.5))
		if len(o)/2 != want {
			t.Errorf("%d->%d: %d samples, want %d", in, out, len(o)/2, want)
		}
	}
}

// TestStreamRejectsAPartialFrame checks a stream refuses audio that is not a
// whole number of frames, mono or stereo, and that the refusal leaves the
// stream as it was: the audio after it converts as though the refused chunk had
// never been fed.
func TestStreamRejectsAPartialFrame(t *testing.T) {
	for _, channels := range []int{1, 2} {
		r, err := resample.New(24000, 16000, channels)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		first := sine(440, 24000, 480*channels)
		next := sine(880, 24000, 480*channels)
		process(t, r, first)
		for _, n := range map[int][]int{1: {1, 3}, 2: {2, 5}}[channels] {
			if _, err := r.Process(make([]byte, n)); !errors.Is(err, resample.ErrPartialFrame) {
				t.Errorf("%d channel(s), %d bytes: err = %v, want ErrPartialFrame", channels, n, err)
			}
		}
		got := process(t, r, next)
		r.Close()

		clean, err := resample.New(24000, 16000, channels)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		process(t, clean, first)
		want := process(t, clean, next)
		clean.Close()
		if !bytes.Equal(got, want) {
			t.Errorf("%d channel(s): the refused chunks changed the stream", channels)
		}
	}
}

// TestStreamPassesAPartialFrameThroughWhenRatesMatch checks equal rates hand
// the audio back as it is, whatever its length.
func TestStreamPassesAPartialFrameThroughWhenRatesMatch(t *testing.T) {
	r, err := resample.New(16000, 16000, 1)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	in := []byte{1, 2, 3}
	if out := process(t, r, in); !bytes.Equal(out, in) {
		t.Errorf("passthrough = %v, want %v", out, in)
	}
}

// TestBatchRejectsAPartialFrame checks a whole clip that is not a whole number
// of frames is refused rather than losing its last bytes.
func TestBatchRejectsAPartialFrame(t *testing.T) {
	if _, err := resample.Resample(make([]byte, 961), 48000, 16000, 1); !errors.Is(err, resample.ErrPartialFrame) {
		t.Errorf("mono, odd byte: err = %v, want ErrPartialFrame", err)
	}
	if _, err := resample.Resample(make([]byte, 962), 48000, 16000, 2); !errors.Is(err, resample.ErrPartialFrame) {
		t.Errorf("stereo, half a frame: err = %v, want ErrPartialFrame", err)
	}
	if out, err := resample.Resample([]byte{1, 2, 3}, 16000, 16000, 1); err != nil || len(out) != 3 {
		t.Errorf("equal rates = %v, %v; want the input", out, err)
	}
}
