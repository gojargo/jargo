package rnnoise

import (
	"encoding/binary"
	"math"
	"math/rand/v2"
	"testing"

	"github.com/gojargo/jargo/frames"
)

// TestNoiseCancellation runs two seconds of speech-like audio with white noise
// through the real denoiser and checks the noise goes down: in the quiet
// stretches between bursts, and over the whole signal unless the denoiser's
// distortion of the speech outweighs it there.
func TestNoiseCancellation(t *testing.T) {
	const (
		sampleRate = 48000
		n          = 2 * sampleRate
	)

	// A 200 Hz fundamental with two harmonics, in bursts: a 2 Hz envelope
	// clipped to [0, 1].
	clean := make([]float64, n)
	for i := range clean {
		ti := float64(i) / sampleRate
		v := math.Sin(2*math.Pi*200*ti)*0.5 +
			math.Sin(2*math.Pi*400*ti)*0.3 +
			math.Sin(2*math.Pi*600*ti)*0.2
		clean[i] = v * max(0, min(1, math.Sin(2*math.Pi*2*ti)))
	}

	// White noise at a standard deviation of 0.1.
	rng := rand.New(rand.NewPCG(1, 1)) //nolint:gosec // test noise
	noisyPCM := make([]byte, 2*n)
	noisy := make([]int16, n)
	cleanInt := make([]int16, n)
	for i := range clean {
		v := max(-1, min(1, clean[i]+rng.NormFloat64()*0.1))
		noisy[i] = int16(v * 32767)
		cleanInt[i] = int16(clean[i] * 32767)
		binary.LittleEndian.PutUint16(noisyPCM[2*i:], uint16(noisy[i]))
	}

	f, ctx := startFilter(t, sampleRate)
	if err := f.ProcessFrame(ctx, frames.NewFilterEnableFrame(true)); err != nil {
		t.Fatalf("ProcessFrame: %v", err)
	}

	// 20 ms chunks.
	var processed []byte
	for i := 0; i < len(noisyPCM); i += 960 {
		out, err := f.Filter(ctx, noisyPCM[i:min(i+960, len(noisyPCM))])
		if err != nil {
			t.Fatalf("Filter: %v", err)
		}
		processed = append(processed, out...)
	}
	if err := f.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	output := make([]int16, len(processed)/2)
	for i := range output {
		output[i] = int16(binary.LittleEndian.Uint16(processed[2*i:]))
	}
	minLen := min(len(cleanInt), len(output))
	cleanT, outputT, noisyT := cleanInt[:minLen], output[:minLen], noisy[:minLen]

	// Find the denoiser's delay by cross-correlating 100 ms from the middle
	// of the clean signal with the output, 50 ms either side.
	const searchRange, windowLen = 2400, 4800
	mid := minLen / 2
	ref := cleanT[mid : mid+windowLen]
	target := outputT[mid-searchRange : mid+windowLen+searchRange]
	best, bestCorr := 0, math.Inf(-1)
	for k := 0; k+len(ref) <= len(target); k++ {
		var c float64
		for j, r := range ref {
			c += float64(target[k+j]) * float64(r)
		}
		if c > bestCorr {
			best, bestCorr = k, c
		}
	}
	delay := best - searchRange
	t.Logf("delay: %d samples (%.2f ms)", delay, float64(delay)/sampleRate*1000)

	alignedOutput, alignedClean, alignedNoisy := outputT, cleanT, noisyT
	switch {
	case delay > 0:
		alignedOutput = outputT[delay:]
		alignedClean = cleanT[:len(alignedOutput)]
		alignedNoisy = noisyT[:len(alignedOutput)]
	case delay < 0:
		alignedOutput = outputT[:len(outputT)+delay]
		alignedClean = cleanT[-delay:]
		alignedNoisy = noisyT[-delay:]
	}

	var mseInput, mseOutput float64
	for i := range alignedOutput {
		c := float64(alignedClean[i])
		mseInput += (float64(alignedNoisy[i]) - c) * (float64(alignedNoisy[i]) - c)
		mseOutput += (float64(alignedOutput[i]) - c) * (float64(alignedOutput[i]) - c)
	}
	mseInput /= float64(len(alignedOutput))
	mseOutput /= float64(len(alignedOutput))
	t.Logf("MSE: input %.2f, output %.2f", mseInput, mseOutput)

	// Noise in the quiet stretches, where the clean signal is under 100.
	var silent int
	var noiseInput, noiseOutput float64
	for i, c := range alignedClean {
		if c > -100 && c < 100 {
			silent++
			noiseInput += float64(alignedNoisy[i]) * float64(alignedNoisy[i])
			noiseOutput += float64(alignedOutput[i]) * float64(alignedOutput[i])
		}
	}
	enoughSilence := silent > 1000
	if enoughSilence {
		noiseInput /= float64(silent)
		noiseOutput /= float64(silent)
		t.Logf("noise power in silence: input %.2f, output %.2f", noiseInput, noiseOutput)
		if noiseOutput >= noiseInput {
			t.Errorf("noise power in silence not reduced: %.2f, was %.2f", noiseOutput, noiseInput)
		}
	} else {
		t.Log("not enough silent samples for the noise floor check")
	}

	// The denoiser distorts speech too, so where the MSE does not improve the
	// noise check in silence has to have passed.
	if mseOutput >= mseInput && (!enoughSilence || noiseOutput >= noiseInput) {
		t.Errorf("MSE did not improve (%.2f, was %.2f) and noise in silence was not reduced", mseOutput, mseInput)
	}
}
