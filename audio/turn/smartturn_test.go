package turn

import (
	"math"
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
			s.AppendAudio(speech, true)
			if _, _, err := s.AnalyzeEndOfTurn(); err != nil {
				t.Fatalf("analysis %d: %v", i+1, err)
			}
			if err := s.Cleanup(); err != nil {
				t.Fatalf("Cleanup %d: %v", i+1, err)
			}
		}
	})
}
