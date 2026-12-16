package vad

import (
	"encoding/binary"
	"errors"
	"math"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/gojargo/jargo/audio/loudness"
)

// fakeConfidencer returns scripted confidences, one per analysis frame, so the
// state machine can be tested without a model.
type fakeConfidencer struct {
	frameSamples int
	confs        []float64
	i            int
}

func (f *fakeConfidencer) NumFramesRequired() int { return f.frameSamples }

func (f *fakeConfidencer) VoiceConfidence([]byte) float64 {
	c := f.confs[f.i%len(f.confs)]
	f.i++
	return c
}

// newTestMachine builds a state machine at 16 kHz with frames sized so that one
// frame is 0.1 s: start needs 2 speaking frames (0.2 s), stop needs 3 silent
// frames (0.3 s).
func newTestMachine(confs []float64) *Base {
	fc := &fakeConfidencer{frameSamples: 1600, confs: confs}
	m := NewBase(fc, 0, Params{Confidence: 0.7, StartSecs: 0.2, StopSecs: 0.3})
	_ = m.SetSampleRate(16000)
	return m
}

const frameBytes = 1600 * 2

func feed(t *testing.T, m *Base) State { t.Helper(); return analyze(t, m, make([]byte, frameBytes)) }

// analyze runs AnalyzeAudio on an analyzer whose rate is set, which does not
// fail.
func analyze(t *testing.T, m *Base, buffer []byte) State {
	t.Helper()
	state, err := m.AnalyzeAudio(buffer)
	if err != nil {
		t.Fatalf("AnalyzeAudio: %v", err)
	}
	return state
}

func TestStateMachineConfirmsSpeechAfterStartFrames(t *testing.T) {
	m := newTestMachine([]float64{0.9, 0.9, 0.9})

	if got := feed(t, m); got != StateStarting {
		t.Fatalf("frame 1 state = %v, want starting", got)
	}
	if got := feed(t, m); got != StateSpeaking {
		t.Fatalf("frame 2 state = %v, want speaking (start needs 2 frames)", got)
	}
	if got := feed(t, m); got != StateSpeaking {
		t.Fatalf("frame 3 state = %v, want speaking", got)
	}
}

func TestStateMachineConfirmsSilenceAfterStopFrames(t *testing.T) {
	// Two speaking frames confirm speech, then silence must persist 3 frames.
	m := newTestMachine([]float64{0.9, 0.9, 0.1, 0.1, 0.1})

	feed(t, m) // starting
	if got := feed(t, m); got != StateSpeaking {
		t.Fatalf("want speaking after 2 frames, got %v", got)
	}
	if got := feed(t, m); got != StateStopping {
		t.Fatalf("first silent frame state = %v, want stopping", got)
	}
	if got := feed(t, m); got != StateStopping {
		t.Fatalf("second silent frame state = %v, want stopping", got)
	}
	if got := feed(t, m); got != StateQuiet {
		t.Fatalf("third silent frame state = %v, want quiet (stop needs 3 frames)", got)
	}
}

func TestStateMachineDebouncesBriefSpeech(t *testing.T) {
	// A single speaking frame followed by silence must not confirm speech.
	m := newTestMachine([]float64{0.9, 0.1})

	if got := feed(t, m); got != StateStarting {
		t.Fatalf("frame 1 state = %v, want starting", got)
	}
	if got := feed(t, m); got != StateQuiet {
		t.Fatalf("frame 2 state = %v, want quiet (brief speech debounced)", got)
	}
}

func TestStateMachineBuffersPartialFrames(t *testing.T) {
	m := newTestMachine([]float64{0.9})
	// Less than one frame: no analysis yet, stays quiet.
	if got := analyze(t, m, make([]byte, frameBytes/2)); got != StateQuiet {
		t.Fatalf("partial frame state = %v, want quiet", got)
	}
	// The remaining half completes one frame and is analyzed.
	if got := analyze(t, m, make([]byte, frameBytes/2)); got != StateStarting {
		t.Fatalf("completed frame state = %v, want starting", got)
	}
}

// loudFrame is one analysis frame of a 440 Hz tone at the given amplitude, loud
// enough at 8000 to carry well past the volume gate.
func loudFrame(amp float64) []byte {
	pcm := make([]byte, frameBytes)
	for i := range frameBytes / 2 {
		t := float64(i) / 16000
		s := int16(amp * math.Sin(2*math.Pi*440*t))
		binary.LittleEndian.PutUint16(pcm[2*i:], uint16(s))
	}
	return pcm
}

// TestStateMachineGatesOnVolume covers the volume gate: a model confident about
// something barely audible must not open a turn, because a confident guess at
// near-silence is how a room's own noise gets mistaken for speech.
func TestStateMachineGatesOnVolume(t *testing.T) {
	confident := func() *Base {
		fc := &fakeConfidencer{frameSamples: 1600, confs: []float64{1.0}}
		m := NewBase(fc, 0, Params{Confidence: 0.7, StartSecs: 0.2, StopSecs: 0.3, MinVolume: 0.6})
		_ = m.SetSampleRate(16000)
		return m
	}

	t.Run("silence stays quiet however confident", func(t *testing.T) {
		m := confident()
		for i := range 5 {
			if got := analyze(t, m, make([]byte, frameBytes)); got != StateQuiet {
				t.Fatalf("frame %d state = %v, want quiet: silence passed the volume gate", i+1, got)
			}
		}
	})

	t.Run("audible speech gets through", func(t *testing.T) {
		m := confident()
		frame := loudFrame(8000)

		// Each reading is smoothed against the one before it, starting from
		// silence, so the measured volume climbs toward the tone's rather than
		// arriving at it. Speech is confirmed once it has climbed past the gate
		// and held there for StartSecs.
		var frames int
		for range 20 {
			frames++
			if analyze(t, m, frame) == StateSpeaking {
				break
			}
		}
		if m.state != StateSpeaking {
			t.Fatalf("state = %v after 20 frames, want speaking: audible speech was gated out", m.state)
		}
		if frames < 3 {
			t.Errorf("speech confirmed after %d frames; the volume gate cannot have been applied", frames)
		}
		t.Logf("speech confirmed after %d frames of 0.1 s", frames)
	})

	t.Run("the gate can be turned off", func(t *testing.T) {
		fc := &fakeConfidencer{frameSamples: 1600, confs: []float64{1.0}}
		m := NewBase(fc, 0, Params{Confidence: 0.7, StartSecs: 0.2, StopSecs: 0.3})
		_ = m.SetSampleRate(16000)
		for range 3 {
			analyze(t, m, make([]byte, frameBytes))
		}
		if m.state != StateSpeaking {
			t.Fatalf("state = %v, want speaking with no minimum volume set", m.state)
		}
	})
}

// TestSetParamsKeepsBufferedAudio checks that changing a parameter mid-stream
// restarts the decision without discarding the audio already buffered behind it.
// The stream carries on across a settings change, so a partial frame is still
// the audio that comes next; dropping it would put a gap in what is analyzed.
func TestSetParamsKeepsBufferedAudio(t *testing.T) {
	fc := &fakeConfidencer{frameSamples: 1600, confs: []float64{1.0}}
	m := NewBase(fc, 0, Params{Confidence: 0.7, StartSecs: 0.2, StopSecs: 0.3})
	_ = m.SetSampleRate(16000)

	// Half an analysis frame, which stays buffered because it cannot be decided.
	half := make([]byte, frameBytes/2)
	if got := analyze(t, m, half); got != StateQuiet {
		t.Fatalf("state = %v, want quiet with only half a frame in", got)
	}
	if len(m.buf) != frameBytes/2 {
		t.Fatalf("buffered %d bytes, want the half frame held", len(m.buf))
	}

	if err := m.SetParams(Params{Confidence: 0.5, StartSecs: 0.2, StopSecs: 0.3}); err != nil {
		t.Fatal(err)
	}

	if len(m.buf) != frameBytes/2 {
		t.Errorf("buffered %d bytes after a parameter change, want the half frame kept", len(m.buf))
	}
	// The detection itself starts over.
	if m.state != StateQuiet || m.startingCount != 0 || m.stoppingCount != 0 {
		t.Errorf("state = %v (%d starting, %d stopping), want a restarted decision",
			m.state, m.startingCount, m.stoppingCount)
	}

	// The other half completes the frame that was waiting.
	analyze(t, m, make([]byte, frameBytes/2))
	if len(m.buf) != 0 {
		t.Errorf("buffered %d bytes, want the completed frame consumed", len(m.buf))
	}
}

func TestSetSampleRateTakesTheGivenRate(t *testing.T) {
	m := NewBase(&fakeConfidencer{frameSamples: 1600, confs: []float64{0}}, 0, DefaultParams())
	if err := m.SetSampleRate(8000); err != nil {
		t.Fatal(err)
	}
	if got := m.SampleRate(); got != 8000 {
		t.Errorf("SampleRate() = %d, want 8000", got)
	}
}

func TestSetSampleRateKeepsTheRateTheAnalyzerWasBuiltFor(t *testing.T) {
	m := NewBase(&fakeConfidencer{frameSamples: 1600, confs: []float64{0}}, 16000, DefaultParams())
	if err := m.SetSampleRate(8000); err != nil {
		t.Fatal(err)
	}
	if got := m.SampleRate(); got != 16000 {
		t.Errorf("SampleRate() = %d, want 16000", got)
	}
}

// TestFrameCountsRoundHalfToEven checks a start or stop window that lands
// exactly half way between two frame counts rounds to the even count. With
// Silero's 32 ms frames every odd multiple of 16 ms does: 0.4 s is 12.5 frames
// and confirms after 12 (384 ms), not 13.
func TestFrameCountsRoundHalfToEven(t *testing.T) {
	cases := []struct {
		rate, frameSamples int
		secs               float64
		want               int
	}{
		{16000, 512, 0.4, 12},
		{16000, 512, 0.08, 2},
		{16000, 512, 0.72, 22},
		{16000, 512, 0.016, 0},
		{8000, 256, 0.4, 12},
		{16000, 512, 0.2, 6},
	}
	for _, c := range cases {
		fc := &fakeConfidencer{frameSamples: c.frameSamples, confs: []float64{0}}
		m := NewBase(fc, 0, Params{Confidence: 0.7, StartSecs: c.secs, StopSecs: c.secs})
		if err := m.SetSampleRate(c.rate); err != nil {
			t.Fatal(err)
		}
		if m.startFrames != c.want || m.stopFrames != c.want {
			t.Errorf("%v s at %d Hz: start %d, stop %d frames, want %d",
				c.secs, c.rate, m.startFrames, m.stopFrames, c.want)
		}
	}
}

// TestAnalyzeAudioFailsBeforeTheSampleRateIsSet checks an analysis asked for
// before SetSampleRate fails rather than spinning: with no rate there is no
// frame size to cut the audio into. The audio is kept, and analyzed once the
// rate is set.
func TestAnalyzeAudioFailsBeforeTheSampleRateIsSet(t *testing.T) {
	fc := &fakeConfidencer{frameSamples: 1600, confs: []float64{0.9}}
	m := NewBase(fc, 0, Params{Confidence: 0.7, StartSecs: 0.2, StopSecs: 0.3})

	state, err := m.AnalyzeAudio(make([]byte, frameBytes))
	if !errors.Is(err, errNoSampleRate) {
		t.Fatalf("AnalyzeAudio err = %v, want %v", err, errNoSampleRate)
	}
	if state != StateQuiet {
		t.Errorf("state = %v, want quiet", state)
	}

	if err := m.SetSampleRate(16000); err != nil {
		t.Fatal(err)
	}
	if got := analyze(t, m, nil); got != StateStarting {
		t.Errorf("state = %v once the rate is set, want starting on the audio kept", got)
	}
}

// gatedConfidencer holds each frame it scores until the test lets it go, and
// counts the frames being scored at once.
type gatedConfidencer struct {
	gate    chan struct{}
	mu      sync.Mutex
	scoring int
	most    int
}

func (*gatedConfidencer) NumFramesRequired() int { return 1600 }

func (g *gatedConfidencer) VoiceConfidence([]byte) float64 {
	g.mu.Lock()
	g.scoring++
	g.most = max(g.most, g.scoring)
	g.mu.Unlock()
	<-g.gate
	g.mu.Lock()
	g.scoring--
	g.mu.Unlock()
	return 0
}

// TestAnalysesOfOneAnalyzerRunOneAtATime checks two callers sharing an
// analyzer do not analyze at once: the second waits for the first, since both
// read and write the same buffer, state and model.
func TestAnalysesOfOneAnalyzerRunOneAtATime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := &gatedConfidencer{gate: make(chan struct{})}
		m := NewBase(g, 0, DefaultParams())
		if err := m.SetSampleRate(16000); err != nil {
			t.Fatal(err)
		}

		var wg sync.WaitGroup
		for range 2 {
			wg.Go(func() { _, _ = m.AnalyzeAudio(make([]byte, frameBytes)) })
		}
		synctest.Wait()
		g.mu.Lock()
		scoring := g.scoring
		g.mu.Unlock()
		if scoring != 1 {
			t.Fatalf("%d frames scored at once with the first held, want 1", scoring)
		}

		g.gate <- struct{}{}
		g.gate <- struct{}{}
		wg.Wait()
		if g.most != 1 {
			t.Errorf("up to %d frames scored at once, want 1", g.most)
		}
	})
}

// TestAnalyzeAudioFailsWhenTheVolumeCannotBeMeasured checks a frame whose
// volume cannot be measured (at a rate no loudness meter runs at) fails the
// analysis rather than reading as silence.
func TestAnalyzeAudioFailsWhenTheVolumeCannotBeMeasured(t *testing.T) {
	fc := &fakeConfidencer{frameSamples: 8, confs: []float64{0.9}}
	m := NewBase(fc, 0, DefaultParams())
	if err := m.SetSampleRate(15); err != nil {
		t.Fatal(err)
	}
	if _, err := m.AnalyzeAudio(make([]byte, 16)); !errors.Is(err, loudness.ErrSampleRateOutOfRange) {
		t.Errorf("AnalyzeAudio err = %v, want %v", err, loudness.ErrSampleRateOutOfRange)
	}
}

// TestSetParamsFailsBeforeTheSampleRateIsSet checks parameters set before a
// sample rate is known are kept, but fail: nothing can be sized from them yet.
func TestSetParamsFailsBeforeTheSampleRateIsSet(t *testing.T) {
	fc := &fakeConfidencer{frameSamples: 1600, confs: []float64{0}}
	m := NewBase(fc, 0, DefaultParams())
	params := Params{Confidence: 0.5, StartSecs: 0.4, StopSecs: 0.4}
	if err := m.SetParams(params); !errors.Is(err, errNoSampleRate) {
		t.Fatalf("SetParams err = %v, want %v", err, errNoSampleRate)
	}
	if got := m.Params(); got != params {
		t.Errorf("Params() = %+v, want the parameters kept: %+v", got, params)
	}
}
