package loudness

import (
	"fmt"
	"math"
)

// windowSecs is the span of audio a Tracker measures. Loudness is measured over
// a BS.1770 gating block, which is 400 ms. The audio chunks flowing through a
// pipeline are shorter than that, so they accumulate into a rolling window of
// this size.
const windowSecs = 0.4

// Tracker measures the volume of an audio stream over a rolling window.
//
// Audio is fed in chunks of any size with Update, which retains the most recent
// windowSecs of it, and Volume measures that window. Volume reads 0 until the
// window holds enough audio for loudness to be measurable, and the window is
// discarded if the sample rate changes.
//
// Measuring costs a few hundred microseconds and grows with the sample rate, so
// it happens on read and the result is cached until more audio arrives. A caller
// that reports volume less often than it receives audio pays only for the reads.
// The window and the meter that measures it are kept from one read to the next,
// so a stream measured at a steady rate allocates nothing once its window is
// full.
//
// Audio is expected to be mono; interleaved channels would be measured as if
// they were consecutive samples.
//
// The zero value is ready to use.
type Tracker struct {
	sampleRate     int
	windowNumBytes int
	buf            []byte
	volume         float64
	// meter measures the window. It is nil while the sample rate is one no
	// meter can measure at.
	meter *Meter
	// stale is set once the window holds audio that has not been measured yet.
	stale bool
	// measure measures the window, nil for measureWindow. A test replaces it
	// to count the measurements.
	measure func(t *Tracker) (float64, error)
}

// Volume is the volume of the audio in the rolling window, between 0 (quiet)
// and 1 (loud). It reads 0 until the window holds a measurable amount of audio.
//
// A full window at a sample rate no meter can measure at fails with
// ErrSampleRateOutOfRange, and is measured again at the next read.
func (t *Tracker) Volume() (float64, error) {
	if t.stale {
		measure := t.measure
		if measure == nil {
			measure = measureWindow
		}
		volume, err := measure(t)
		if err != nil {
			return 0, err
		}
		t.volume = volume
		t.stale = false
	}
	return t.volume, nil
}

// measureWindow measures the window through the tracker's meter.
func measureWindow(t *Tracker) (float64, error) {
	if t.meter == nil {
		return 0, fmt.Errorf("%w: %d Hz", ErrSampleRateOutOfRange, t.sampleRate)
	}
	return t.meter.volume(t.buf)
}

// Update adds audio to the rolling window. Changing the sample rate discards
// what the window held, since it was measured against a different one.
func (t *Tracker) Update(audio []byte, sampleRate int) {
	if sampleRate != t.sampleRate {
		t.sampleRate = sampleRate
		// Rounded up so the window is never a sample short of a gating block,
		// which loudness rejects.
		t.windowNumBytes = int(math.Ceil(windowSecs*float64(sampleRate))) * 2
		switch {
		case sampleRate < minSampleRate || sampleRate > maxSampleRate:
			t.meter = nil
		case t.meter == nil:
			t.meter = NewMeter(sampleRate)
		default:
			t.meter.init(sampleRate)
		}
		t.Reset()
	}

	t.buf = append(t.buf, audio...)
	if len(t.buf) > t.windowNumBytes {
		// Slide the window down to the front of the buffer rather than slicing
		// past the old audio, so the buffer's capacity is reused rather than
		// walked off the end of and reallocated.
		n := copy(t.buf, t.buf[len(t.buf)-t.windowNumBytes:])
		t.buf = t.buf[:n]
	}
	if len(t.buf) == t.windowNumBytes {
		t.stale = true
	}
}

// Reset clears the rolling window and the tracked volume.
func (t *Tracker) Reset() {
	t.buf = t.buf[:0]
	t.volume = 0
	t.stale = false
}
