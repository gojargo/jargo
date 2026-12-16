package rnnoise

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"runtime"
	"sync"

	"github.com/ebitengine/purego"
	"github.com/gojargo/jargo/audio"
	"github.com/gojargo/jargo/audio/resample"
	"github.com/gojargo/jargo/frames"
)

// rnnoiseRate is the only sample rate RNNoise operates at.
const rnnoiseRate = 48000

// LibPathEnv points at the librnnoise shared library when it is not on the
// loader's default search path.
const LibPathEnv = "JARGO_RNNOISE_LIB"

// librnnoise is bound at run time through purego (no cgo). RNNoise exposes flat
// exported symbols, so each function binds by name.
//
//nolint:gochecknoglobals // librnnoise is loaded process-wide, guarded by loadOnce
var (
	loadOnce sync.Once
	errLoad  error

	rnnoiseCreate       func(model uintptr) uintptr
	rnnoiseDestroy      func(st uintptr)
	rnnoiseGetFrameSize func() int32
	rnnoiseProcessFrame func(st uintptr, out, in *float32) float32

	// loadLibrary is what Start calls to load librnnoise.
	loadLibrary = load
)

//nolint:gochecknoglobals // sentinel errors
var (
	errCreate = errors.New("rnnoise: failed to create denoise state")
	// ErrNotAvailable is returned by Start when librnnoise cannot be located.
	// The transport reports it and passes the audio through unfiltered.
	ErrNotAvailable = errors.New("rnnoise: librnnoise not available")
)

// load dlopens librnnoise and binds its symbols exactly once.
func load() error {
	loadOnce.Do(func() {
		handle, err := openLib()
		if err != nil {
			errLoad = err
			return
		}
		purego.RegisterLibFunc(&rnnoiseCreate, handle, "rnnoise_create")
		purego.RegisterLibFunc(&rnnoiseDestroy, handle, "rnnoise_destroy")
		purego.RegisterLibFunc(&rnnoiseGetFrameSize, handle, "rnnoise_get_frame_size")
		purego.RegisterLibFunc(&rnnoiseProcessFrame, handle, "rnnoise_process_frame")
	})
	return errLoad
}

// openLib dlopens the library from LibPathEnv, or the platform's conventional
// names on the loader's default search path.
func openLib() (uintptr, error) {
	var candidates []string
	if p := os.Getenv(LibPathEnv); p != "" {
		candidates = []string{p}
	} else {
		switch runtime.GOOS {
		case "windows":
			candidates = []string{"rnnoise.dll", "librnnoise.dll"}
		case "darwin":
			candidates = []string{"librnnoise.0.dylib", "librnnoise.dylib"}
		default:
			candidates = []string{"librnnoise.so.0", "librnnoise.so"}
		}
	}
	var last error
	for _, name := range candidates {
		h, err := purego.Dlopen(name, purego.RTLD_NOW|purego.RTLD_GLOBAL)
		if err == nil {
			return h, nil
		}
		last = err
	}
	return 0, fmt.Errorf("%w (set %s): tried %v: %w", ErrNotAvailable, LibPathEnv, candidates, last)
}

// New builds an RNNoise input audio filter. librnnoise is loaded via purego
// (no cgo) when the filter starts: Start returns ErrNotAvailable if the library
// cannot be found, and the filter then passes audio through unchanged.
func New() audio.Filter {
	return &filter{filtering: true}
}

// streamResampler is what the filter needs of a resample.Resampler.
type streamResampler interface {
	Process(pcm []byte) ([]byte, error)
	Clear()
	Close()
}

type filter struct {
	mu         sync.Mutex
	st         uintptr // RNNoise DenoiseState*, 0 until a Start succeeds
	sampleRate int     // the transport's rate, from Start
	frame      int     // samples RNNoise consumes per call (480)
	filtering  bool    // false once a FilterEnableFrame switches denoising off

	up   streamResampler // input rate -> 48 kHz
	down streamResampler // 48 kHz -> input rate

	buf    []byte    // buffered 48 kHz S16LE mono awaiting whole frames
	in     []float32 // scratch: one frame of input samples
	out    []float32 // scratch: one frame of denoised samples
	frameB int       // frame size in bytes (frame * 2)
}

// Start loads librnnoise, allocates the denoiser and, when the transport runs
// at another rate, the resamplers to and from 48 kHz. When the library is
// missing or the denoiser cannot be created it returns the error, and Filter
// passes audio through unchanged.
func (f *filter) Start(_ context.Context, sampleRate int) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.sampleRate = sampleRate
	// A Start that is not paired with a Stop replaces what the last one set up.
	f.releaseLocked()

	if err := loadLibrary(); err != nil {
		return err
	}
	// RNNoise always requires 48 kHz.
	st := rnnoiseCreate(0)
	if st == 0 {
		return errCreate
	}
	f.frame = int(rnnoiseGetFrameSize())
	f.frameB = f.frame * 2
	f.in = make([]float32, f.frame)
	f.out = make([]float32, f.frame)
	f.buf = nil

	if sampleRate != rnnoiseRate {
		slog.Info(fmt.Sprintf("RNNoise filter enabling resampling: %d <-> %d", sampleRate, rnnoiseRate))
		cfg := resample.Config{}
		up, err := resample.NewWithConfig(sampleRate, rnnoiseRate, 1, cfg)
		if err != nil {
			rnnoiseDestroy(st)
			return err
		}
		down, err := resample.NewWithConfig(rnnoiseRate, sampleRate, 1, cfg)
		if err != nil {
			up.Close()
			rnnoiseDestroy(st)
			return err
		}
		f.up, f.down = up, down
	}
	f.st = st
	return nil
}

// releaseLocked frees the denoiser and the resamplers. The caller holds f.mu.
func (f *filter) releaseLocked() {
	if f.st != 0 {
		rnnoiseDestroy(f.st)
		f.st = 0
	}
	if f.up != nil {
		f.up.Close()
		f.up = nil
	}
	if f.down != nil {
		f.down.Close()
		f.down = nil
	}
	f.buf = nil
}

// Stop frees the denoiser and resamplers.
func (f *filter) Stop(context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.releaseLocked()
	return nil
}

// ProcessFrame applies a runtime control frame. A FilterEnableFrame switches
// denoising on or off, leaving the RNNoise state in place so it can be switched
// back without reloading. Switching it back on discards the audio the
// resamplers held from before it was switched off: the audio since went through
// unconverted, so what they held would be spliced in stale.
func (f *filter) ProcessFrame(_ context.Context, fr frames.FilterControlFrame) error {
	if enable, ok := fr.(*frames.FilterEnableFrame); ok {
		f.mu.Lock()
		if enable.Enable && !f.filtering {
			f.resetResamplersLocked()
		}
		f.filtering = enable.Enable
		f.mu.Unlock()
	}
	return nil
}

// resetResamplersLocked discards the audio the resamplers hold. The caller
// holds f.mu.
func (f *filter) resetResamplersLocked() {
	for _, r := range []streamResampler{f.up, f.down} {
		if r != nil {
			r.Clear()
		}
	}
}

// Filter denoises pcm. It resamples to 48 kHz, processes every complete 480-sample
// frame (buffering any remainder for the next call), resamples back to the input
// rate, and returns the result. The result is empty when no whole frame was
// available yet.
func (f *filter) Filter(_ context.Context, pcm []byte) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.st == 0 || !f.filtering {
		return pcm, nil // not started, failed to start, or switched off: passthrough
	}

	resampling := f.sampleRate != rnnoiseRate && f.up != nil
	wide := pcm
	if resampling {
		var err error
		if wide, err = f.up.Process(pcm); err != nil {
			return nil, err
		}
	} else if len(pcm)%2 != 0 {
		return nil, fmt.Errorf("rnnoise: %w: %d bytes", audio.ErrPartialSample, len(pcm))
	}
	f.buf = append(f.buf, wide...)

	nFrames := len(f.buf) / f.frameB
	if nFrames == 0 {
		return nil, nil
	}

	denoised := make([]byte, 0, nFrames*f.frameB)
	for i := range nFrames {
		chunk := f.buf[i*f.frameB : (i+1)*f.frameB]
		for j := range f.frame {
			f.in[j] = float32(int16(binary.LittleEndian.Uint16(chunk[j*2:])))
		}
		// The return value is a per-frame voice-activity probability we don't use.
		rnnoiseProcessFrame(f.st, &f.out[0], &f.in[0])
		runtime.KeepAlive(f.in)
		frameOut := make([]byte, f.frameB)
		for j := range f.frame {
			binary.LittleEndian.PutUint16(frameOut[j*2:], uint16(clampInt16(f.out[j])))
		}
		denoised = append(denoised, frameOut...)
	}

	// Keep the sub-frame remainder for the next call.
	rem := len(f.buf) - nFrames*f.frameB
	tail := make([]byte, rem)
	copy(tail, f.buf[nFrames*f.frameB:])
	f.buf = tail

	if resampling {
		return f.down.Process(denoised)
	}
	return denoised, nil
}

// clampInt16 saturates a float sample to the 16-bit range.
func clampInt16(v float32) int16 {
	switch {
	case v > 32767:
		return 32767
	case v < -32768:
		return -32768
	default:
		return int16(v)
	}
}
