// Package onset detects the first audible sample in a stream of PCM audio. A TTS
// service measures the leading silence it pads onto the start of its response by
// feeding audio here as it streams; the leading-silence duration turns
// time-to-first-byte into time-to-first-audio (the perceived latency).
package onset

import (
	"math"

	"github.com/gojargo/jargo/audio"
)

// Default detection parameters. Short-time RMS energy is measured over a
// frame-ms window hopping every hop-ms; an onset is the first run of windows
// whose energy stays above the threshold for at least min-voiced-ms. Working on
// energy rather than per-sample amplitude rejects noise-floor blips, and the
// minimum duration rejects brief transients.
const (
	DefaultFrameMs     = 10.0
	DefaultHopMs       = 1.0
	DefaultThresholdDB = -40.0 // energy gate in dBFS; above TTS noise-floor padding.
	DefaultMinVoicedMs = 50.0
)

// params holds the detection parameters Detect runs with.
type params struct {
	frameMs     float64
	hopMs       float64
	thresholdDB float64
	minVoicedMs float64
}

// Option changes one of Detect's detection parameters from its default.
type Option func(*params)

// WithFrameMs sets the analysis window length in milliseconds. The default is
// DefaultFrameMs.
func WithFrameMs(ms float64) Option { return func(p *params) { p.frameMs = ms } }

// WithHopMs sets the step between windows in milliseconds, which is the onset
// resolution. The default is DefaultHopMs.
func WithHopMs(ms float64) Option { return func(p *params) { p.hopMs = ms } }

// WithThresholdDB sets the energy gate in dBFS: windows quieter than this are
// silence. The default, DefaultThresholdDB, sits above typical TTS noise-floor
// padding and below a voiced onset.
func WithThresholdDB(db float64) Option { return func(p *params) { p.thresholdDB = db } }

// WithMinVoicedMs sets the minimum duration, in milliseconds, the energy must
// stay above the gate for an onset to count. The default is DefaultMinVoicedMs.
func WithMinVoicedMs(ms float64) Option { return func(p *params) { p.minVoicedMs = ms } }

// Detect returns the per-channel sample index of the first sustained audible
// onset in pcm (16-bit signed little-endian samples, numChannels interleaved),
// or -1 when no confirmed onset is present yet. Feed it a growing buffer as
// audio streams in and stop once it returns a non-negative index. The detection
// parameters default to the Default constants; opts change them.
func Detect(pcm []byte, sampleRate, numChannels int, opts ...Option) int {
	p := params{
		frameMs:     DefaultFrameMs,
		hopMs:       DefaultHopMs,
		thresholdDB: DefaultThresholdDB,
		minVoicedMs: DefaultMinVoicedMs,
	}
	for _, opt := range opts {
		opt(&p)
	}

	if sampleRate <= 0 {
		return -1
	}
	samples := audio.MixChannels(pcm, numChannels)
	if len(samples) == 0 {
		return -1
	}

	// Normalize to [-1, 1], keeping the sign so that mean-removed RMS measures
	// energy correctly.
	mono := make([]float64, len(samples)/2)
	for i := range mono {
		mono[i] = float64(sampleAt(samples, i)) / 32768.0
	}

	n := len(mono)
	frame := roundPos(float64(sampleRate) * p.frameMs / 1000.0)
	hop := roundPos(float64(sampleRate) * p.hopMs / 1000.0)
	if n < frame {
		// Not enough audio for even one window; wait for more.
		return -1
	}

	gate := math.Pow(10, p.thresholdDB/20.0) // normalized RMS gate (-40 dBFS = 0.01).

	// Edge-pad so each window stays centered on its hop position and a constant
	// start isn't read as a step (which would carry energy).
	pad := frame / 2
	padded := make([]float64, n+2*pad)
	for i := range pad {
		padded[i] = mono[0]
		padded[pad+n+i] = mono[n-1]
	}
	copy(padded[pad:pad+n], mono)

	// Onset is the start of the first run of active windows lasting at least
	// min-voiced-ms. A window spreads a lone sample across ~frame-ms, so the
	// minimum voiced duration must exceed the frame to tell a real onset from a
	// blip.
	minWindows := roundPos(p.minVoicedMs / p.hopMs)
	run := 0
	for j := 0; j*hop+frame <= len(padded); j++ {
		start := j * hop
		var mean float64
		for k := range frame {
			mean += padded[start+k]
		}
		mean /= float64(frame)
		var ss float64
		for k := range frame {
			d := padded[start+k] - mean
			ss += d * d
		}
		if math.Sqrt(ss/float64(frame)) > gate {
			run++
			if run >= minWindows {
				return (j - minWindows + 1) * hop
			}
		} else {
			run = 0
		}
	}
	return -1
}

// sampleAt reads the i-th 16-bit little-endian sample from pcm.
func sampleAt(pcm []byte, i int) int16 {
	return int16(uint16(pcm[2*i]) | uint16(pcm[2*i+1])<<8)
}

// roundPos rounds v to the nearest integer, clamped to at least 1. A value
// exactly halfway between two integers rounds to the even one, so a 22050 Hz
// stream gets a 220-sample window rather than 221.
func roundPos(v float64) int {
	n := int(math.RoundToEven(v))
	if n < 1 {
		return 1
	}
	return n
}
