package turn

import (
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// bufferTestRate is the rate every buffer test runs at, so a 320-sample chunk is
// exactly 20 ms of audio.
const bufferTestRate = 16000

// chunkSamples is 20 ms at bufferTestRate.
const chunkSamples = 320

// recordingPredictor stands in for the model. It records the segment it was
// handed, so a test can assert on exactly what the model would have seen, and
// always reports the turn complete.
type recordingPredictor struct {
	captured []float32
	calls    int
}

func (p *recordingPredictor) PredictEndpoint(audio []float32) (Prediction, error) {
	p.captured = append([]float32(nil), audio...)
	p.calls++
	return Prediction{Complete: true, Probability: 0.99}, nil
}

// newBufferTestBase builds a base analyzer on a recording predictor, at the test
// sample rate.
func newBufferTestBase(t *testing.T, params *SmartTurnParams) (*BaseSmartTurn, *recordingPredictor) {
	t.Helper()
	p := &recordingPredictor{}
	b := NewBaseSmartTurn(p, SmartTurnConfig{Params: params})
	b.SetSampleRate(bufferTestRate)
	return b, p
}

// mustAppend appends audio to an analyzer, failing the test on an error.
func mustAppend(t *testing.T, a Analyzer, pcm []byte, isSpeech bool) EndOfTurnState {
	t.Helper()
	state, err := a.AppendAudio(pcm, isSpeech)
	if err != nil {
		t.Fatalf("AppendAudio: %v", err)
	}
	return state
}

// pcmOf builds n samples of little-endian PCM all holding value, the wire format
// AppendAudio takes.
func pcmOf(value int16, n int) []byte {
	pcm := make([]byte, n*2)
	for i := range n {
		binary.LittleEndian.PutUint16(pcm[i*2:], uint16(value))
	}
	return pcm
}

// TestSmartTurnBufferKeepsSamplesAsInt16 covers where the conversion happens.
// The buffer holds the samples as they arrived, and the float32 conversion is
// deferred to the segment built once per turn, rather than run over every 20 ms
// chunk on the way in.
func TestSmartTurnBufferKeepsSamplesAsInt16(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b, _ := newBufferTestBase(t, nil)

		want := []int16{100, -200, 300, -400}
		pcm := make([]byte, len(want)*2)
		for i, s := range want {
			binary.LittleEndian.PutUint16(pcm[i*2:], uint16(s))
		}
		mustAppend(t, b, pcm, true)

		if len(b.buffer) != 1 {
			t.Fatalf("buffered %d chunks, want 1", len(b.buffer))
		}
		got := b.buffer[0].samples
		if len(got) != len(want) {
			t.Fatalf("buffered %d samples, want %d", len(got), len(want))
		}
		for i := range want {
			if got[i] != want[i] {
				t.Errorf("sample %d = %d, want %d", i, got[i], want[i])
			}
		}
	})
}

// TestSmartTurnSegmentIsNormalizedFloat32 covers the conversion itself: the
// model is handed float32 in [-1, 1], scaled by 32768. That divisor is a power
// of two, so the conversion is exact rather than approximate, and this asserts
// the exact value to keep it that way.
func TestSmartTurnSegmentIsNormalizedFloat32(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b, p := newBufferTestBase(t, nil)

		const level = 16000
		for range 4 {
			mustAppend(t, b, pcmOf(level, chunkSamples), true)
		}

		if _, _, err := b.processSpeechSegment(); err != nil {
			t.Fatalf("process segment: %v", err)
		}
		if p.calls != 1 {
			t.Fatalf("the model was run %d times, want 1", p.calls)
		}
		if len(p.captured) != 4*chunkSamples {
			t.Fatalf("the model saw %d samples, want %d", len(p.captured), 4*chunkSamples)
		}

		const want = float32(level) / 32768.0
		for i, got := range p.captured {
			if got != want {
				t.Fatalf("sample %d = %v, want exactly %v", i, got, want)
			}
			if got > 1 || got < -1 {
				t.Fatalf("sample %d = %v, outside [-1, 1]", i, got)
			}
		}
	})
}

// TestSmartTurnTrimsThePreSpeechBuffer covers a line that stays open with nobody
// speaking on it. Nothing closes a turn that never opened, so without the trim
// the buffer would grow for as long as the call lasts.
func TestSmartTurnTrimsThePreSpeechBuffer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// A short window, so the trim can be observed without a slow test.
		params := &SmartTurnParams{PreSpeechMs: 50, StopSecs: 0.05, MaxDurationSecs: 0.1}
		b, _ := newBufferTestBase(t, params)

		const appends = 30
		for range appends {
			mustAppend(t, b, pcmOf(0, chunkSamples), false)
			// The trim is by arrival time, so the chunks have to arrive apart.
			time.Sleep(10 * time.Millisecond)
		}

		// The window is 0.2 s, so at one chunk per 10 ms it holds about 20. Anything
		// short of every chunk ever appended proves the trim ran.
		if len(b.buffer) >= appends {
			t.Errorf("buffered %d of %d chunks with nobody speaking: the pre-speech trim never ran",
				len(b.buffer), appends)
		}
	})
}

// TestSmartTurnClearKillsTheStaleSilenceTimer covers a turn ended from outside,
// by a maximum-speech cap or a mute, while the user was still speaking. That
// leaves the analyzer mid-turn with silence accumulating against the safety net.
// Clearing has to stop that count, or the net fires later on ambient silence and
// ends a turn that is no longer running, in the middle of the bot's reply.
func TestSmartTurnClearKillsTheStaleSilenceTimer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		params := DefaultSmartTurnParams()
		params.StopSecs = 0.2
		b, _ := newBufferTestBase(t, params)

		for range 4 {
			mustAppend(t, b, pcmOf(16000, chunkSamples), true)
		}
		if !b.SpeechTriggered() {
			t.Fatal("four chunks of speech did not open a turn")
		}

		b.Clear()
		if b.SpeechTriggered() {
			t.Fatal("clearing left the turn open")
		}

		// 30 chunks is 600 ms, three times the safety net. None of it belongs to a
		// turn, so none of it may end one.
		for i := range 30 {
			if state, _ := b.AppendAudio(pcmOf(0, chunkSamples), false); state != Incomplete {
				t.Fatalf("silence chunk %d after the clear reported %v, want incomplete: "+
					"the stale silence timer fired a turn that was already over", i, state)
			}
		}
	})
}

// TestSmartTurnClearDropsAudioFromTheEndedTurn is the other half of that
// contract. The audio buffered for the turn that was ended from outside must not
// reach the model when the next turn is analyzed, or the model scores an
// utterance spliced together from two different turns.
func TestSmartTurnClearDropsAudioFromTheEndedTurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b, p := newBufferTestBase(t, nil)

		const (
			ended = 1000
			next  = 2000
		)
		for range 4 {
			mustAppend(t, b, pcmOf(ended, chunkSamples), true)
		}
		b.Clear()

		for range 4 {
			mustAppend(t, b, pcmOf(next, chunkSamples), true)
		}
		if _, _, err := b.processSpeechSegment(); err != nil {
			t.Fatalf("process segment: %v", err)
		}

		if len(p.captured) != 4*chunkSamples {
			t.Fatalf("the model saw %d samples, want only the %d from the new turn",
				len(p.captured), 4*chunkSamples)
		}
		const wantSample = float32(next) / 32768.0
		for i, got := range p.captured {
			if got != wantSample {
				t.Fatalf("sample %d = %v, want %v: audio from the turn that was cleared reached the model",
					i, got, wantSample)
			}
		}
	})
}

// TestSmartTurnSilenceClosesTheTurn covers the safety net itself: with a turn
// open, silence past the stop window ends it without the model being consulted,
// and clears the analyzer behind it.
func TestSmartTurnSilenceClosesTheTurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		params := DefaultSmartTurnParams()
		params.StopSecs = 0.2
		b, p := newBufferTestBase(t, params)

		mustAppend(t, b, pcmOf(16000, chunkSamples), true)

		// 20 ms per chunk, so the tenth crosses the 200 ms net.
		var state EndOfTurnState
		appended := 0
		for range 20 {
			appended++
			state, _ = b.AppendAudio(pcmOf(0, chunkSamples), false)
			if state == Complete {
				break
			}
		}

		if state != Complete {
			t.Fatal("silence past the stop window never closed the turn")
		}
		if appended != 10 {
			t.Errorf("the turn closed after %d chunks of silence, want 10 (200 ms at 20 ms a chunk)", appended)
		}
		if p.calls != 0 {
			t.Errorf("the model was run %d times, want 0: the safety net decides without it", p.calls)
		}
		if b.speechTriggered || len(b.buffer) != 0 {
			t.Error("closing the turn left the analyzer holding state from it")
		}

		// The strategy asks for the metrics as soon as the safety net fires. The
		// model never ran, so there are none to report.
		state, metrics, err := b.AnalyzeEndOfTurn()
		if err != nil {
			t.Fatalf("AnalyzeEndOfTurn: %v", err)
		}
		if state != Incomplete || metrics != nil {
			t.Errorf("after the safety net, AnalyzeEndOfTurn = (%v, %+v), want (incomplete, no metrics)", state, metrics)
		}
		if p.calls != 0 {
			t.Errorf("the model was run %d times on the cleared buffer, want 0", p.calls)
		}
	})
}

// With no audio buffered there is nothing to run the model on, so there is no
// prediction and no metrics.
func TestSmartTurnWithoutAudioReportsNoMetrics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b, p := newBufferTestBase(t, nil)

		state, metrics, err := b.AnalyzeEndOfTurn()
		if err != nil {
			t.Fatalf("AnalyzeEndOfTurn: %v", err)
		}
		if state != Incomplete || metrics != nil {
			t.Errorf("AnalyzeEndOfTurn = (%v, %+v), want (incomplete, no metrics)", state, metrics)
		}
		if p.calls != 0 {
			t.Errorf("the model was run %d times, want 0", p.calls)
		}
	})
}

// A prediction the model made comes back with its metrics.
func TestSmartTurnReportsThePredictionMetrics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b, _ := newBufferTestBase(t, nil)
		mustAppend(t, b, pcmOf(16000, chunkSamples), true)

		state, metrics, err := b.AnalyzeEndOfTurn()
		if err != nil {
			t.Fatalf("AnalyzeEndOfTurn: %v", err)
		}
		if state != Complete {
			t.Errorf("state = %v, want complete", state)
		}
		if metrics == nil {
			t.Fatal("no metrics for a prediction the model made")
		}
		if metrics.Processor != "BaseSmartTurn" || !metrics.Complete || metrics.Probability != 0.99 {
			t.Errorf("metrics = %+v, want BaseSmartTurn, complete, probability 0.99", metrics)
		}
	})
}

// A predictor that could not predict in time ends the turn, as the stop-seconds
// safety net would, and reports no metrics since nothing was predicted.
func TestSmartTurnTimeoutCompletesTheTurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := NewBaseSmartTurn(PredictorFunc(func([]float32) (Prediction, error) {
			return Prediction{}, fmt.Errorf("request exceeded 3 seconds: %w", ErrSmartTurnTimeout)
		}), SmartTurnConfig{})
		b.SetSampleRate(bufferTestRate)
		mustAppend(t, b, pcmOf(16000, chunkSamples), true)

		state, metrics, err := b.AnalyzeEndOfTurn()
		if err != nil {
			t.Fatalf("AnalyzeEndOfTurn: %v", err)
		}
		if state != Complete || metrics != nil {
			t.Errorf("AnalyzeEndOfTurn = (%v, %+v), want (complete, no metrics)", state, metrics)
		}
		if b.SpeechTriggered() || len(b.buffer) != 0 {
			t.Error("the completed turn left the analyzer holding state from it")
		}
	})
}

// errModelFailed is a predictor failure other than a timeout.
var errModelFailed = errors.New("model failed")

// Any other failure of the predictor is the caller's to handle, and leaves the
// turn open.
func TestSmartTurnPredictorErrorIsReturned(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		boom := errModelFailed
		b := NewBaseSmartTurn(PredictorFunc(func([]float32) (Prediction, error) {
			return Prediction{}, boom
		}), SmartTurnConfig{})
		b.SetSampleRate(bufferTestRate)
		mustAppend(t, b, pcmOf(16000, chunkSamples), true)

		state, metrics, err := b.AnalyzeEndOfTurn()
		if !errors.Is(err, boom) {
			t.Fatalf("AnalyzeEndOfTurn error = %v, want %v", err, boom)
		}
		if state != Incomplete || metrics != nil {
			t.Errorf("AnalyzeEndOfTurn = (%v, %+v), want (incomplete, no metrics)", state, metrics)
		}
		if !b.SpeechTriggered() {
			t.Error("a failed prediction closed the turn")
		}
	})
}

// blockingPredictor holds every prediction until it is released, and records
// how many ran at once.
type blockingPredictor struct {
	mu      sync.Mutex
	running int
	most    int
	release chan struct{}
}

func (p *blockingPredictor) PredictEndpoint([]float32) (Prediction, error) {
	p.mu.Lock()
	p.running++
	p.most = max(p.most, p.running)
	p.mu.Unlock()
	<-p.release
	p.mu.Lock()
	p.running--
	p.mu.Unlock()
	return Prediction{}, nil
}

// The predictions of one analyzer run one at a time: a prediction asked for
// while another runs waits for it.
func TestSmartTurnPredictionsDoNotOverlap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := &blockingPredictor{release: make(chan struct{})}
		b := NewBaseSmartTurn(p, SmartTurnConfig{})

		var wg sync.WaitGroup
		for range 2 {
			wg.Go(func() { _, _, _ = b.predict(make([]float32, 16)) })
		}
		synctest.Wait()
		p.mu.Lock()
		running := p.running
		p.mu.Unlock()
		if running != 1 {
			t.Errorf("%d predictions are running at once, want 1", running)
		}

		p.release <- struct{}{}
		p.release <- struct{}{}
		wg.Wait()
		if p.most != 1 {
			t.Errorf("up to %d predictions ran at once, want 1", p.most)
		}
	})
}

// A segment cap of zero keeps the whole segment rather than none of it.
func TestSmartTurnZeroMaxDurationKeepsTheSegment(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		params := DefaultSmartTurnParams()
		params.MaxDurationSecs = 0
		b, p := newBufferTestBase(t, params)
		for range 4 {
			mustAppend(t, b, pcmOf(16000, chunkSamples), true)
		}

		if _, _, err := b.processSpeechSegment(); err != nil {
			t.Fatalf("process segment: %v", err)
		}
		if len(p.captured) != 4*chunkSamples {
			t.Errorf("the model saw %d samples, want the whole %d", len(p.captured), 4*chunkSamples)
		}
	})
}

// A segment longer than the cap is cut to its most recent audio.
func TestSmartTurnMaxDurationKeepsTheEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		params := DefaultSmartTurnParams()
		params.MaxDurationSecs = 0.04 // two chunks
		b, p := newBufferTestBase(t, params)
		for i := range 4 {
			mustAppend(t, b, pcmOf(int16(1000*(i+1)), chunkSamples), true)
		}

		if _, _, err := b.processSpeechSegment(); err != nil {
			t.Fatalf("process segment: %v", err)
		}
		if len(p.captured) != 2*chunkSamples {
			t.Fatalf("the model saw %d samples, want %d", len(p.captured), 2*chunkSamples)
		}
		if first := p.captured[0]; first != float32(3000)/32768 {
			t.Errorf("the segment starts with %v, want the third chunk's %v", first, float32(3000)/32768)
		}
	})
}

// TestSmartTurnRejectsAPartialSample checks a chunk that is not a whole number
// of 16-bit samples fails rather than losing its last byte, and is not
// buffered.
func TestSmartTurnRejectsAPartialSample(t *testing.T) {
	b, _ := newBufferTestBase(t, nil)
	if _, err := b.AppendAudio(make([]byte, 641), true); !errors.Is(err, errPartialSample) {
		t.Fatalf("AppendAudio err = %v, want %v", err, errPartialSample)
	}
	if len(b.buffer) != 0 || b.speechTriggered {
		t.Errorf("buffered %d chunks, speech triggered %v: want the chunk refused whole",
			len(b.buffer), b.speechTriggered)
	}
}

// TestSmartTurnSilenceBeforeTheSampleRateFails checks silence after speech
// fails before a sample rate is set, since its length cannot be counted,
// rather than ending the turn at once.
func TestSmartTurnSilenceBeforeTheSampleRateFails(t *testing.T) {
	b := NewBaseSmartTurn(&recordingPredictor{}, SmartTurnConfig{})
	if _, err := b.AppendAudio(pcmOf(16000, 320), true); err != nil {
		t.Fatalf("AppendAudio(speech): %v", err)
	}
	state, err := b.AppendAudio(pcmOf(0, 320), false)
	if !errors.Is(err, errNoSampleRate) {
		t.Fatalf("AppendAudio(silence) err = %v, want %v", err, errNoSampleRate)
	}
	if state != Incomplete {
		t.Errorf("state = %v, want incomplete", state)
	}
}
