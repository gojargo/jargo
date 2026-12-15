package turn

import (
	"encoding/binary"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/gojargo/jargo/internal/logmel"
	"github.com/gojargo/jargo/internal/onnxrt"
)

// TestSmartTurnModelMatchesReference runs the embedded smart-turn-v3 model over
// features computed for the reference signal and checks the completion
// probability against the reference. It needs the ONNX runtime.
//
// The tolerance is wide because of what this test can actually pin down. The
// features are jargo's own arithmetic, and TestComputeLogMel holds them to 1e-6
// against the same reference; everything after that is the runtime's inference,
// which picks its kernels from what the host CPU offers. The same model over the
// same features drifts by a few thousandths between machines, so a tolerance
// tight enough to catch that would fail on the next processor rather than on a
// defect. What is left to check here is that the model is wired to the features
// correctly, and a wiring error moves the probability by tenths, not
// thousandths.
// refAudio is a deterministic 2-second signal of three tones.
func refAudio() []float32 {
	const n = 32000
	audio := make([]float32, n)
	for i := range n {
		t := float64(i) / 16000
		audio[i] = float32(0.3*math.Sin(2*math.Pi*150*t) +
			0.2*math.Sin(2*math.Pi*440*t) +
			0.1*math.Sin(2*math.Pi*900*t))
	}
	return audio
}

func TestSmartTurnModelMatchesReference(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		if !onnxrt.Available() {
			t.Skip("ONNX runtime not configured; set JARGO_ONNXRUNTIME_LIB")
		}

		s, err := NewSmartTurnV3()
		if err != nil {
			t.Fatalf("NewSmartTurnV3: %v", err)
		}

		features := logmel.Features(refAudio())
		prob, err := s.runModel(features)
		if err != nil {
			t.Fatalf("runModel: %v", err)
		}

		const (
			want = 0.980147
			tol  = 1e-2
		)
		if math.Abs(prob-want) > tol {
			t.Errorf("smart-turn probability = %v, want %v (tol %v)", prob, want, tol)
		}
		// And the decision the pipeline actually takes from it.
		if prob <= 0.5 {
			t.Errorf("smart-turn probability = %v, want the turn read as complete", prob)
		}
	})
}

// The model session is opened with the analyzer and kept for as long as it
// lives: cleaning up leaves it in place, so the next turn does not wait for the
// model to load again. It needs the ONNX runtime.
func TestSmartTurnCleanupKeepsTheSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		if !onnxrt.Available() {
			t.Skip("ONNX runtime not configured; set JARGO_ONNXRUNTIME_LIB")
		}

		s, err := NewSmartTurnV3()
		if err != nil {
			t.Fatalf("NewSmartTurnV3: %v", err)
		}
		session := s.session
		if session == nil {
			t.Fatal("a new analyzer holds no session")
		}

		if err := s.Cleanup(); err != nil {
			t.Fatalf("Cleanup: %v", err)
		}
		if s.session != session {
			t.Error("Cleanup replaced or dropped the session")
		}
		if _, err := s.runModel(logmel.Features(refAudio())); err != nil {
			t.Errorf("the model no longer runs after Cleanup: %v", err)
		}
	})
}

// Cleaning up is not only teardown. A turn strategy is cleaned up and set up
// again whenever the strategies are updated, so an analyzer that released its
// session for good would leave end-of-turn detection dead for the rest of the
// session. It needs the ONNX runtime.
func TestSmartTurnAnalyzesAgainAfterCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		if !onnxrt.Available() {
			t.Skip("ONNX runtime not configured; set JARGO_ONNXRUNTIME_LIB")
		}

		s, err := NewSmartTurnV3()
		if err != nil {
			t.Fatalf("NewSmartTurnV3: %v", err)
		}
		s.SetSampleRate(logmel.SampleRate)

		speech := make([]byte, logmel.SampleRate/50*2) // 20 ms
		for i := range 2 {
			mustAppend(t, s, speech, true)
			if _, _, err := s.AnalyzeEndOfTurn(); err != nil {
				t.Fatalf("analysis %d: %v", i+1, err)
			}
			if err := s.Cleanup(); err != nil {
				t.Fatalf("Cleanup %d: %v", i+1, err)
			}
		}
	})
}

// A model can be loaded from a file rather than the one built in. It needs the
// ONNX runtime.
func TestSmartTurnLoadsAModelFromAPath(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		if !onnxrt.Available() {
			t.Skip("ONNX runtime not configured; set JARGO_ONNXRUNTIME_LIB")
		}
		path := filepath.Join(t.TempDir(), "model.onnx")
		if err := os.WriteFile(path, smartTurnModel, 0o600); err != nil {
			t.Fatal(err)
		}

		s, err := NewSmartTurnV3(WithModelPath(path), WithCPUCount(2))
		if err != nil {
			t.Fatalf("NewSmartTurnV3: %v", err)
		}
		if _, err := s.runModel(logmel.Features(refAudio())); err != nil {
			t.Errorf("the model loaded from %s does not run: %v", path, err)
		}

		if _, err := NewSmartTurnV3(WithModelPath(filepath.Join(t.TempDir(), "missing.onnx"))); err == nil {
			t.Error("a model path that does not exist loaded")
		}
	})
}

// With the audio log on, every analyzed segment is written to a WAV file at
// the rate the analyzer was given it, named for the prediction. It needs the
// ONNX runtime.
func TestSmartTurnLogsTheAnalyzedAudio(t *testing.T) {
	if !onnxrt.Available() {
		t.Skip("ONNX runtime not configured; set JARGO_ONNXRUNTIME_LIB")
	}
	t.Chdir(t.TempDir())
	synctest.Test(t, func(t *testing.T) {
		s, err := NewSmartTurnV3(WithLogData(true))
		if err != nil {
			t.Fatalf("NewSmartTurnV3: %v", err)
		}
		s.SetSampleRate(48000)

		audio := sine(440, 48000, 1)
		pred, err := s.predictEndpoint(audio)
		if err != nil {
			t.Fatalf("predictEndpoint: %v", err)
		}
		synctest.Wait() // the file is written in the background

		files, err := filepath.Glob(filepath.Join("smart_turn_audio_log", "*.wav"))
		if err != nil || len(files) != 1 {
			t.Fatalf("logged %v (%v), want one WAV file", files, err)
		}
		want := "_incomplete.wav"
		if pred.Complete {
			want = "_complete.wav"
		}
		if !strings.HasSuffix(files[0], want) {
			t.Errorf("logged %s, want a name ending in %s", files[0], want)
		}
		data, err := os.ReadFile(files[0])
		if err != nil {
			t.Fatal(err)
		}
		if rate := binary.LittleEndian.Uint32(data[24:28]); rate != 48000 {
			t.Errorf("the log is at %d Hz, want the analyzer's 48000", rate)
		}
		if samples := (len(data) - 44) / 2; samples != len(audio) {
			t.Errorf("the log holds %d samples, want the %d analyzed", samples, len(audio))
		}
	})
}

// End to end on 48 kHz input: the segment is resampled, its features computed
// and the model run, and the result is a well-formed prediction. The value
// itself is not pinned, since the model can move. It needs the ONNX runtime.
func TestSmartTurnPredictsOn48kInput(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		if !onnxrt.Available() {
			t.Skip("ONNX runtime not configured; set JARGO_ONNXRUNTIME_LIB")
		}
		s, err := NewSmartTurnV3()
		if err != nil {
			t.Fatalf("NewSmartTurnV3: %v", err)
		}
		s.SetSampleRate(48000)

		pred, err := s.predictEndpoint(speechlike48k())
		if err != nil {
			t.Fatalf("predictEndpoint: %v", err)
		}
		if pred.Probability < 0 || pred.Probability > 1 {
			t.Errorf("probability = %v, want it in [0, 1]", pred.Probability)
		}
		if pred.Complete != (pred.Probability > 0.5) {
			t.Errorf("prediction = %+v, want complete exactly when the probability is above 0.5", pred)
		}
	})
}
