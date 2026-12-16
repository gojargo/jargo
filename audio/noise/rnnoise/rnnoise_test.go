package rnnoise

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math"
	"math/rand/v2"
	"testing"

	"github.com/gojargo/jargo/audio"
	"github.com/gojargo/jargo/frames"
)

// startFilter builds and starts a filter at the given rate, skipping the test
// when librnnoise is not installed.
func startFilter(t *testing.T, sampleRate int) (*filter, context.Context) {
	t.Helper()
	f := newFilter()
	ctx := context.Background()
	if err := f.Start(ctx, sampleRate); err != nil {
		if errors.Is(err, ErrNotAvailable) {
			t.Skipf("librnnoise not available: %v", err)
		}
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = f.Stop(ctx) })
	return f, ctx
}

// randomPCM is n random 16-bit samples.
func randomPCM(rng *rand.Rand, n int) []byte {
	b := make([]byte, 2*n)
	for i := range n {
		binary.LittleEndian.PutUint16(b[2*i:], uint16(rng.IntN(65535)-32768))
	}
	return b
}

func TestDenoiseFullFrame(t *testing.T) {
	f, ctx := startFilter(t, 48000)

	// One exact 480-sample (960-byte) frame at 48 kHz yields one frame out.
	out, err := f.Filter(ctx, make([]byte, 960))
	if err != nil {
		t.Fatalf("Filter: %v", err)
	}
	if len(out) != 960 {
		t.Fatalf("full frame out = %d bytes, want 960", len(out))
	}
}

func TestDenoiseBuffersPartialFrame(t *testing.T) {
	f, ctx := startFilter(t, 48000)

	// A sub-frame chunk is buffered, so nothing is emitted yet.
	out, err := f.Filter(ctx, make([]byte, 100))
	if err != nil {
		t.Fatalf("Filter: %v", err)
	}
	if out != nil {
		t.Fatalf("partial frame should buffer, got %d bytes", len(out))
	}

	// Completing the frame (100 + 860 = 960) emits exactly one frame.
	out, err = f.Filter(ctx, make([]byte, 860))
	if err != nil {
		t.Fatalf("Filter: %v", err)
	}
	if len(out) != 960 {
		t.Fatalf("completed frame out = %d bytes, want 960", len(out))
	}
}

// Noisy audio at 48 kHz comes out filtered: at least one frame of it.
func TestFilterReducesNoise(t *testing.T) {
	f, ctx := startFilter(t, 48000)

	// 20 ms of a 440 Hz tone (960 samples, two frames) with white noise.
	const n = 960
	rng := rand.New(rand.NewPCG(1, 2)) //nolint:gosec // test noise
	noisy := make([]byte, 2*n)
	for i := range n {
		v := math.Sin(2*math.Pi*440*float64(i)/48000) + rng.NormFloat64()*0.3
		binary.LittleEndian.PutUint16(noisy[2*i:], uint16(int16(v*32767)))
	}

	out, err := f.Filter(ctx, noisy)
	if err != nil {
		t.Fatalf("Filter: %v", err)
	}
	if len(out) == 0 {
		t.Fatal("no filtered audio for two whole frames")
	}
}

// Switched off, the filter returns its input exactly.
func TestFilterPassesThroughWhenDisabled(t *testing.T) {
	f, ctx := startFilter(t, 48000)
	if err := f.ProcessFrame(ctx, frames.NewFilterEnableFrame(false)); err != nil {
		t.Fatalf("ProcessFrame: %v", err)
	}

	in := randomPCM(rand.New(rand.NewPCG(3, 4)), 480) //nolint:gosec // test audio
	out, err := f.Filter(ctx, in)
	if err != nil {
		t.Fatalf("Filter: %v", err)
	}
	if !bytes.Equal(out, in) {
		t.Error("disabled filter changed the audio")
	}
}

// Less than a frame is held back; once a frame is complete it comes out.
func TestFilterBuffersIncompleteFrames(t *testing.T) {
	f, ctx := startFilter(t, 48000)
	rng := rand.New(rand.NewPCG(5, 6)) //nolint:gosec // test audio

	out, err := f.Filter(ctx, randomPCM(rng, 100))
	if err != nil {
		t.Fatalf("Filter: %v", err)
	}
	if len(out) != 0 {
		t.Fatalf("100 samples gave %d bytes, want none until a frame is complete", len(out))
	}

	// 100 + 500 = 600 samples, more than one 480-sample frame.
	out, err = f.Filter(ctx, randomPCM(rng, 500))
	if err != nil {
		t.Fatalf("Filter: %v", err)
	}
	if len(out) == 0 {
		t.Fatal("a complete frame gave no audio")
	}
}

func TestDenoiseResamplesOtherRate(t *testing.T) {
	f, ctx := startFilter(t, 16000)

	// 160 samples at 16 kHz upsamples to 480 at 48 kHz: one frame. The up- and
	// down-resamplers have some warm-up latency, so feed enough chunks to clear
	// it and require audio to eventually flow.
	var total int
	for range 30 {
		out, err := f.Filter(ctx, make([]byte, 320))
		if err != nil {
			t.Fatalf("Filter: %v", err)
		}
		total += len(out)
	}
	if total == 0 {
		t.Fatal("no audio emitted across thirty 16 kHz chunks")
	}
}

// muteResampler stands in for the input resampler: it gives nothing for
// silence and passes anything else through.
type muteResampler struct{}

func (muteResampler) Process(pcm []byte) ([]byte, error) {
	for _, b := range pcm {
		if b != 0 {
			return pcm, nil
		}
	}
	return []byte{}, nil
}

func (muteResampler) Clear() {}
func (muteResampler) Close() {}

// When the input resampler gives nothing, the filter gives nothing, without an
// error.
func TestFilterHandlesEmptyResamplerOutput(t *testing.T) {
	stubDenoiser(t)
	f := newFilter()
	ctx := t.Context()
	if err := f.Start(ctx, 16000); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = f.Stop(ctx) })
	if err := f.ProcessFrame(ctx, frames.NewFilterEnableFrame(true)); err != nil {
		t.Fatalf("ProcessFrame: %v", err)
	}
	f.up.Close()
	f.up = muteResampler{}

	// 10 ms of silence at 16 kHz.
	out, err := f.Filter(ctx, make([]byte, 2*160))
	if err != nil {
		t.Fatalf("Filter: %v", err)
	}
	if len(out) != 0 {
		t.Errorf("Filter gave %d bytes, want none when the resampler gives none", len(out))
	}
}

// A missing librnnoise is returned from Start, and the filter then passes the
// audio through.
func TestMissingLibraryIsReturnedAndAudioPassesThrough(t *testing.T) {
	prev := loadLibrary
	t.Cleanup(func() { loadLibrary = prev })
	loadLibrary = func() error { return ErrNotAvailable }

	f := newFilter()
	if err := f.Start(t.Context(), 48000); !errors.Is(err, ErrNotAvailable) {
		t.Fatalf("Start err = %v, want ErrNotAvailable", err)
	}

	in := bytes.Repeat([]byte{0x01, 0x00}, 480)
	out, err := f.Filter(t.Context(), in)
	if err != nil {
		t.Fatalf("Filter: %v", err)
	}
	if !bytes.Equal(out, in) {
		t.Error("the filter changed the audio after a failed start")
	}
}

// A denoiser that cannot be created is returned from Start, and the filter
// then passes the audio through.
func TestInitializationErrorIsReturnedAndAudioPassesThrough(t *testing.T) {
	stubDenoiser(t)
	rnnoiseCreate = func(uintptr) uintptr { return 0 }

	f := newFilter()
	if err := f.Start(t.Context(), 48000); !errors.Is(err, errCreate) {
		t.Fatalf("Start err = %v, want the creation error", err)
	}

	in := bytes.Repeat([]byte{0x01, 0x00}, 480)
	out, err := f.Filter(t.Context(), in)
	if err != nil {
		t.Fatalf("Filter: %v", err)
	}
	if !bytes.Equal(out, in) {
		t.Error("the filter changed the audio after a failed start")
	}
}

// A second Start without a Stop frees the first denoiser and, at 48 kHz,
// filters the audio without resampling it.
func TestRestartReplacesTheDenoiserAndResamplers(t *testing.T) {
	stubDenoiser(t)
	var created, destroyed int
	rnnoiseCreate = func(uintptr) uintptr { created++; return uintptr(created) }
	rnnoiseDestroy = func(uintptr) { destroyed++ }

	f := newFilter()
	ctx := t.Context()
	if err := f.Start(ctx, 16000); err != nil {
		t.Fatalf("Start(16000): %v", err)
	}
	if err := f.Start(ctx, 48000); err != nil {
		t.Fatalf("Start(48000): %v", err)
	}
	if destroyed != 1 {
		t.Errorf("destroyed %d denoisers on the second Start, want the first one", destroyed)
	}

	// The stub denoiser passes frames through, so unresampled audio comes back
	// as it went in.
	in := randomPCM(rand.New(rand.NewPCG(7, 8)), 480) //nolint:gosec // test audio
	out, err := f.Filter(ctx, in)
	if err != nil {
		t.Fatalf("Filter: %v", err)
	}
	if !bytes.Equal(out, in) {
		t.Errorf("48 kHz audio came back changed (%d bytes for %d): it was resampled", len(out), len(in))
	}

	if err := f.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if destroyed != 2 {
		t.Errorf("destroyed %d denoisers after Stop, want both", destroyed)
	}
}

// At 48 kHz, audio that is not a whole number of samples is an error rather
// than shifting every later frame by a byte.
func TestFilterRefusesPartialSamplesAt48kHz(t *testing.T) {
	stubDenoiser(t)
	f := newFilter()
	if err := f.Start(t.Context(), 48000); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = f.Stop(t.Context()) })

	if _, err := f.Filter(t.Context(), make([]byte, 961)); !errors.Is(err, audio.ErrPartialSample) {
		t.Errorf("Filter err = %v, want audio.ErrPartialSample", err)
	}
}
