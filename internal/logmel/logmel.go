// Package logmel computes Whisper-style log-mel features, as
// transformers.WhisperFeatureExtractor with chunk_length=8 does: a fixed
// [80, 800] matrix from exactly 8 seconds of 16 kHz audio. The Smart Turn and
// voice reader models read them.
package logmel

import (
	"math"
	"sync"

	"gonum.org/v1/gonum/dsp/fourier"
)

const (
	// SampleRate is the rate the audio is read at.
	SampleRate = 16000
	// Hop is the samples of audio in one frame of the features.
	Hop = 160
	// Mels is the mel bands of each frame.
	Mels = 80
	// Samples is the audio the features are computed over, 8 seconds.
	Samples = SampleRate * 8
	// Frames is the frames of the features, after the trailing one is dropped.
	Frames = 800

	nFFT       = 400
	melFloor   = 1e-10
	normVarEps = 1e-7
	numFreqs   = nFFT/2 + 1 // 201
)

//nolint:gochecknoglobals // precomputed feature-extraction constants
var (
	hannWindow [nFFT]float64
	// melFilters projects a power spectrum onto the mel scale; it is mel-major so
	// the projection's inner loop over frequency bins is contiguous.
	melFilters [Mels][numFreqs]float64
	// melLo, melHi are the inclusive range of nonzero bins per mel filter; the
	// filters are triangular, so only a handful of bins are nonzero.
	melLo, melHi [Mels]int
	// hannDFTPower is |DFT(hann)|^2, used to shortcut constant frames.
	hannDFTPower [numFreqs]float64
)

// initFeatures builds the window, mel filterbank and DFT tables exactly once,
// the first time features are computed. Every caller after the first waits for
// that build to finish, so two analyses starting together never see the tables
// half built. It runs on first use rather than in init() so importing the
// package stays cheap.
//
//nolint:gochecknoglobals // one-time build of the tables above
var initFeatures = sync.OnceFunc(buildTables)

// featureWorkspace bundles the FFT and scratch buffers one log-mel extraction
// needs. A gonum FFT holds mutable work buffers and is not safe for concurrent
// use, so each Features call borrows a workspace from the pool (one per
// concurrent turn analysis) rather than sharing a global.
type featureWorkspace struct {
	fft      *fourier.FFT
	windowed []float64    // windowed frame, length nFFT
	coeffs   []complex128 // FFT output, length numFreqs
}

//nolint:gochecknoglobals // reusable FFT/scratch workspaces, see featureWorkspace
var workspacePool = sync.Pool{
	New: func() any {
		return &featureWorkspace{
			fft:      fourier.NewFFT(nFFT),
			windowed: make([]float64, nFFT),
			coeffs:   make([]complex128, numFreqs),
		}
	},
}

// buildTables precomputes the window, mel filterbank and DFT tables.
func buildTables() {
	// Periodic Hann window: np.hanning(N+1)[:-1].
	for n := range nFFT {
		hannWindow[n] = 0.5 - 0.5*math.Cos(2*math.Pi*float64(n)/float64(nFFT))
	}
	buildMelFilterbank()

	// |DFT(hann)|^2 per bin, for the constant-frame shortcut in framePower.
	coeffs := fourier.NewFFT(nFFT).Coefficients(nil, hannWindow[:])
	for k := range numFreqs {
		re, im := real(coeffs[k]), imag(coeffs[k])
		hannDFTPower[k] = re*re + im*im
	}
}

func hertzToMelSlaney(freq float64) float64 {
	const minLogHertz = 1000.0
	const minLogMel = 15.0
	logstep := 27.0 / math.Log(6.4)
	if freq >= minLogHertz {
		return minLogMel + math.Log(freq/minLogHertz)*logstep
	}
	return 3.0 * freq / 200.0
}

func melToHertzSlaney(mel float64) float64 {
	const minLogHertz = 1000.0
	const minLogMel = 15.0
	logstep := math.Log(6.4) / 27.0
	if mel >= minLogMel {
		return minLogHertz * math.Exp(logstep*(mel-minLogMel))
	}
	return 200.0 * mel / 3.0
}

// buildMelFilterbank constructs the Slaney-normalized triangular mel
// filterbank, matching the numpy reference's vectorized construction.
func buildMelFilterbank() {
	const maxFreq = SampleRate / 2.0

	melMin := hertzToMelSlaney(0.0)
	melMax := hertzToMelSlaney(maxFreq)

	// num_mel_filters + 2 mel points, linearly spaced, mapped back to hertz.
	filterFreqs := make([]float64, Mels+2)
	for i := range filterFreqs {
		mel := melMin + (melMax-melMin)*float64(i)/float64(Mels+1)
		filterFreqs[i] = melToHertzSlaney(mel)
	}

	// FFT bin center frequencies: linspace(0, sr/2, num_frequency_bins).
	fftFreqs := make([]float64, numFreqs)
	for i := range fftFreqs {
		fftFreqs[i] = maxFreq * float64(i) / float64(numFreqs-1)
	}

	filterDiff := make([]float64, Mels+1)
	for i := range Mels + 1 {
		filterDiff[i] = filterFreqs[i+1] - filterFreqs[i]
	}

	for b := range numFreqs {
		for m := range Mels {
			// slopes[b][j] = filterFreqs[j] - fftFreqs[b]
			down := -(filterFreqs[m] - fftFreqs[b]) / filterDiff[m]
			up := (filterFreqs[m+2] - fftFreqs[b]) / filterDiff[m+1]
			v := math.Min(down, up)
			if v < 0 {
				v = 0
			}
			enorm := 2.0 / (filterFreqs[m+2] - filterFreqs[m]) // Slaney area normalization
			melFilters[m][b] = v * enorm
		}
	}

	// Record each triangular filter's nonzero bin span so the projection skips
	// the long runs of zero weights.
	for m := range Mels {
		lo, hi := 0, -1 // empty by default: lo > hi means no nonzero bins
		for b := range numFreqs {
			if melFilters[m][b] > 0 {
				if hi < lo {
					lo = b
				}
				hi = b
			}
		}
		melLo[m], melHi[m] = lo, hi
	}
}

// waveform returns the audio padded with zeros or truncated to exactly Samples,
// widened for the spectrogram. With doNormalize the waveform is first brought to
// zero mean and unit variance.
//
// The normalization is applied at float32, the width the waveform is carried at,
// and only the result is widened for the spectrogram. Doing the arithmetic at
// float64 instead shifts the features slightly, which is enough to move a
// borderline prediction across the decision threshold. The sums are still
// accumulated at float64 so a long buffer does not lose the accuracy a pairwise
// summation would have kept.
func waveform(audio []float32, doNormalize bool) []float64 {
	src := make([]float32, Samples)
	copy(src, audio[:min(len(audio), Samples)])

	x := make([]float64, Samples)
	if !doNormalize {
		for i, v := range src {
			x[i] = float64(v)
		}
		return x
	}

	var sum float64
	for _, v := range src {
		sum += float64(v)
	}
	mean := float32(sum / float64(Samples))

	var sumSq float64
	for _, v := range src {
		d := float64(v - mean)
		sumSq += d * d
	}
	variance := float32(sumSq / float64(Samples))
	std := float32(math.Sqrt(float64(variance + normVarEps)))

	for i, v := range src {
		x[i] = float64((v - mean) / std)
	}
	return x
}

// reflectPad pads x by pad samples on each side, matching np.pad(mode="reflect").
func reflectPad(x []float64, pad int) []float64 {
	n := len(x)
	out := make([]float64, n+2*pad)
	for j := range pad {
		out[j] = x[pad-j]
		out[pad+n+j] = x[n-2-j]
	}
	copy(out[pad:], x)
	return out
}

// framePower computes the power spectrum of the frame starting at the given
// offset in the reflect-padded signal. A constant frame has power
// c^2 * |DFT(hann)|^2, so the full DFT is skipped for it. Such frames are
// common, since most of the fixed 8-second window is silence padding that
// normalization turns into a single repeated value.
func (ws *featureWorkspace) framePower(padded []float64, start int, power *[numFreqs]float64) {
	c := padded[start]
	constant := true
	for n := 1; n < nFFT; n++ {
		if padded[start+n] != c {
			constant = false
			break
		}
	}
	if constant {
		cc := c * c
		for k := range numFreqs {
			power[k] = cc * hannDFTPower[k]
		}
		return
	}

	for n := range nFFT {
		ws.windowed[n] = padded[start+n] * hannWindow[n]
	}
	ws.fft.Coefficients(ws.coeffs, ws.windowed)
	for k := range numFreqs {
		re, im := real(ws.coeffs[k]), imag(ws.coeffs[k])
		power[k] = re*re + im*im
	}
}

// frameLogMel computes the log10 mel spectrum of the frame starting at the
// given sample offset in the reflect-padded signal, writing Mels values into
// dst.
func (ws *featureWorkspace) frameLogMel(padded []float64, start int, dst []float64) {
	var power [numFreqs]float64
	ws.framePower(padded, start, &power)

	for m := range Mels {
		var sum float64
		filt := &melFilters[m]
		for b := melLo[m]; b <= melHi[m]; b++ {
			sum += filt[b] * power[b]
		}
		if sum < melFloor {
			sum = melFloor
		}
		dst[m] = math.Log10(sum)
	}
}

// Features computes Whisper-style log-mel features for the audio, returning
// an [Mels*Frames] row-major (mel-major) slice ready as the model's
// [1, 80, 800] input. The audio is float32 PCM normalized to [-1,1] at 16 kHz;
// it is zero-padded at the end or truncated to 8 seconds internally. The
// waveform is normalized to zero mean and unit variance first, as both models
// reading the features expect.
func Features(audio []float32) []float32 { return features(audio, true) }

// features is Features with the waveform normalization optional.
func features(audio []float32, doNormalize bool) []float32 {
	initFeatures()

	padded := reflectPad(waveform(audio, doNormalize), nFFT/2)

	ws, _ := workspacePool.Get().(*featureWorkspace)
	defer workspacePool.Put(ws)

	mels := make([]float64, Mels*Frames)
	logMel := make([]float64, Mels)
	maxLog := math.Inf(-1)

	// One extra frame is computed then dropped, matching the reference; only the
	// first Frames are kept.
	for f := range Frames {
		ws.frameLogMel(padded, f*Hop, logMel)
		for m := range Mels {
			mels[m*Frames+f] = logMel[m]
			if logMel[m] > maxLog {
				maxLog = logMel[m]
			}
		}
	}

	// Dynamic-range clamp and scale: max(v, max-8); (v+4)/4.
	floor := maxLog - 8.0
	out := make([]float32, Mels*Frames)
	for i, v := range mels {
		if v < floor {
			v = floor
		}
		out[i] = float32((v + 4.0) / 4.0)
	}
	return out
}
