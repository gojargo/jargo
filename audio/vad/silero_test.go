package vad

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strings"
	"testing"

	"github.com/gojargo/jargo/internal/onnxrt"
)

var errConfidenceMismatch = errors.New("vad: confidence mismatch")

// toneFrames builds n frames of 512 mono 16-bit samples of a continuous 300 Hz
// sine at amplitude 0.5; silenceFrames builds n frames of zeros.
func toneFrames(n int) [][]byte {
	frames := make([][]byte, n)
	for f := range n {
		buf := make([]byte, 512*2)
		for i := range 512 {
			global := f*512 + i
			v := 0.5 * math.Sin(2*math.Pi*300*float64(global)/16000)
			binary.LittleEndian.PutUint16(buf[i*2:], uint16(int16(v*32767)))
		}
		frames[f] = buf
	}
	return frames
}

func silenceFrames(n int) [][]byte {
	frames := make([][]byte, n)
	for f := range n {
		frames[f] = make([]byte, 512*2)
	}
	return frames
}

// speechFrames returns the first n frames of 512 samples of the 16 kHz speech
// fixture.
func speechFrames(t *testing.T, n int) [][]byte {
	t.Helper()
	pcm := readSpeechPCM(t)
	frames := make([][]byte, n)
	for f := range n {
		frames[f] = pcm[f*512*2 : (f+1)*512*2]
	}
	return frames
}

// TestSileroMatchesReference verifies the Silero confidence sequence against
// reference values, confirming the context and recurrent-state management
// match. The values come from running the embedded model in a standalone
// onnxruntime script over the same frames, zeroing the state and the 64-sample
// context at the start and carrying both from one frame to the next;
// regenerate them that way whenever the model changes. It needs the ONNX
// runtime.
func TestSileroMatchesReference(t *testing.T) {
	if !onnxrt.Available() {
		t.Skip("ONNX runtime not configured; set JARGO_ONNXRUNTIME_LIB")
	}

	const tol = 1e-3
	toneWant := []float64{0.002657, 0.001875, 0.001425, 0.001144, 0.000907, 0.000863, 0.000693, 0.000712}
	silenceWant := []float64{0.001670, 0.006884, 0.008911, 0.007857, 0.005907, 0.005961, 0.005853, 0.005640}
	speechWant := []float64{
		0.423911, 0.939346, 0.951095, 0.988661, 0.977613, 0.985255, 0.999242, 0.999576,
		0.999373, 0.999875, 0.999624, 0.999816, 0.999824, 0.999856, 0.999968, 0.999962,
	}
	cases := []struct {
		name   string
		frames [][]byte
		want   []float64
	}{
		{"tone", toneFrames(8), toneWant},
		{"silence", silenceFrames(8), silenceWant},
		{"speech", speechFrames(t, 16), speechWant},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s, err := NewSilero()
			if err != nil {
				t.Fatalf("NewSilero: %v", err)
			}
			defer func() { _ = s.Close() }()
			if err := s.SetSampleRate(16000); err != nil {
				t.Fatalf("SetSampleRate: %v", err)
			}

			for i, frame := range c.frames {
				got := s.VoiceConfidence(frame)
				if math.Abs(got-c.want[i]) > tol {
					t.Errorf("frame %d confidence = %v, want %v (tol %v)", i, got, c.want[i], tol)
				}
			}
		})
	}
}

// TestSileroVoiceConfidenceSilence checks that voiceConfidence scores a raw
// 16-bit buffer and that silence is not confidently classified as speech.
func TestSileroVoiceConfidenceSilence(t *testing.T) {
	if !onnxrt.Available() {
		t.Skip("ONNX runtime not configured; set JARGO_ONNXRUNTIME_LIB")
	}
	s, err := NewSilero()
	if err != nil {
		t.Fatalf("NewSilero: %v", err)
	}
	defer func() { _ = s.Close() }()
	if err := s.SetSampleRate(16000); err != nil {
		t.Fatalf("SetSampleRate: %v", err)
	}

	got := s.VoiceConfidence(make([]byte, 512*2))
	if got < 0 || got >= 0.5 {
		t.Errorf("silence confidence = %v, want in [0, 0.5)", got)
	}
}

// TestPCMToFloat32 checks that the 16-bit to float conversion feeds the model
// samples normalized by 32768.
func TestPCMToFloat32(t *testing.T) {
	samples := []int16{0, 16384, -32768, 32767}
	pcm := make([]byte, len(samples)*2)
	for i, v := range samples {
		binary.LittleEndian.PutUint16(pcm[i*2:], uint16(v))
	}

	got := pcmToFloat32(pcm)
	for i, v := range samples {
		if want := float32(v) / 32768.0; got[i] != want {
			t.Errorf("sample %d = %v, want %v", i, got[i], want)
		}
	}
}

// TestSileroSharedModel verifies that multiple Silero analyzers sharing a single
// SileroModel produce the exact same confidence sequence as dedicated sessions,
// and that closing an analyzer does not invalidate the shared session.
func TestSileroSharedModel(t *testing.T) {
	if !onnxrt.Available() {
		t.Skip("ONNX runtime not configured; set JARGO_ONNXRUNTIME_LIB")
	}

	model, err := NewSileroModel()
	if err != nil {
		t.Fatalf("NewSileroModel: %v", err)
	}
	defer func() { _ = model.Close() }()

	const tol = 1e-3
	toneWant := []float64{0.002657, 0.001875, 0.001425, 0.001144, 0.000907, 0.000863, 0.000693, 0.000712}
	frames := toneFrames(8)

	// Analyzer 1 using shared model
	s1, err := NewSilero(WithModel(model))
	if err != nil {
		t.Fatalf("NewSilero with shared model: %v", err)
	}
	if err := s1.SetSampleRate(16000); err != nil {
		t.Fatalf("SetSampleRate: %v", err)
	}

	for i, frame := range frames {
		got := s1.VoiceConfidence(frame)
		if math.Abs(got-toneWant[i]) > tol {
			t.Errorf("s1 frame %d confidence = %v, want %v", i, got, toneWant[i])
		}
	}

	// Close s1; this should NOT close the shared model
	if err := s1.Close(); err != nil {
		t.Fatalf("s1.Close: %v", err)
	}

	// Analyzer 2 using the same shared model must still function properly
	s2, err := NewSilero(WithModel(model))
	if err != nil {
		t.Fatalf("NewSilero s2 with shared model: %v", err)
	}
	defer func() { _ = s2.Close() }()
	if err := s2.SetSampleRate(16000); err != nil {
		t.Fatalf("SetSampleRate: %v", err)
	}

	for i, frame := range frames {
		got := s2.VoiceConfidence(frame)
		if math.Abs(got-toneWant[i]) > tol {
			t.Errorf("s2 frame %d confidence = %v, want %v", i, got, toneWant[i])
		}
	}
}

// TestSileroSharedModelConcurrency verifies that multiple concurrent goroutines
// can run inference through separate Silero analyzers backed by one SileroModel
// without data races or corruption.
func TestSileroSharedModelConcurrency(t *testing.T) {
	if !onnxrt.Available() {
		t.Skip("ONNX runtime not configured; set JARGO_ONNXRUNTIME_LIB")
	}

	model, err := NewSileroModel()
	if err != nil {
		t.Fatalf("NewSileroModel: %v", err)
	}
	defer func() { _ = model.Close() }()

	const (
		numWorkers = 20
		numFrames  = 8
		tol        = 1e-3
	)
	toneWant := []float64{0.002657, 0.001875, 0.001425, 0.001144, 0.000907, 0.000863, 0.000693, 0.000712}

	errs := make(chan error, numWorkers)
	for range numWorkers {
		go func() {
			s, err := NewSilero(WithModel(model))
			if err != nil {
				errs <- err
				return
			}
			defer func() { _ = s.Close() }()

			if err := s.SetSampleRate(16000); err != nil {
				errs <- err
				return
			}

			frames := toneFrames(numFrames)
			for i, frame := range frames {
				got := s.VoiceConfidence(frame)
				if math.Abs(got-toneWant[i]) > tol {
					errs <- fmt.Errorf("%w: frame %d confidence = %v, want %v", errConfidenceMismatch, i, got, toneWant[i])
					return
				}
			}
			errs <- nil
		}()
	}

	for range numWorkers {
		if err := <-errs; err != nil {
			t.Errorf("worker failed: %v", err)
		}
	}
}

func TestSileroModelEdgeCases(t *testing.T) {
	if !onnxrt.Available() {
		t.Skip("ONNX runtime not configured; set JARGO_ONNXRUNTIME_LIB")
	}

	model, err := NewSileroModel()
	if err != nil {
		t.Fatalf("NewSileroModel: %v", err)
	}

	s, err := NewSilero(WithModel(model), WithParams(DefaultParams()))
	if err != nil {
		t.Fatalf("NewSilero with model: %v", err)
	}
	_ = s.Close()

	// NewSilero with nil or uninitialized model returns an error.
	if _, err := NewSilero(WithModel(nil)); !errors.Is(err, errClosedModel) {
		t.Errorf("NewSilero(WithModel(nil)) err = %v, want %v", err, errClosedModel)
	}

	emptyModel := &SileroModel{}
	if _, err := NewSilero(WithModel(emptyModel)); !errors.Is(err, errClosedModel) {
		t.Errorf("NewSilero(WithModel(emptyModel)) err = %v, want %v", err, errClosedModel)
	}

	var nilModel *SileroModel
	if err := nilModel.Close(); err != nil {
		t.Errorf("nilModel.Close(): %v", err)
	}
	if err := emptyModel.Close(); err != nil {
		t.Errorf("emptyModel.Close(): %v", err)
	}

	if err := model.Close(); err != nil {
		t.Errorf("model.Close(): %v", err)
	}

	// Model is now closed; NewSilero using it must return an error.
	if _, err := NewSilero(WithModel(model)); !errors.Is(err, errClosedModel) {
		t.Errorf("NewSilero with closed model err = %v, want %v", err, errClosedModel)
	}
}

// Setting the rate it already runs at leaves the model and the audio buffered
// for the next frame alone; a new rate starts the model over.
func TestSileroSetSampleRateResetsOnlyOnAChange(t *testing.T) {
	if !onnxrt.Available() {
		t.Skip("ONNX runtime not configured; set JARGO_ONNXRUNTIME_LIB")
	}
	s, err := NewSilero()
	if err != nil {
		t.Fatalf("NewSilero: %v", err)
	}
	defer func() { _ = s.Close() }()
	if err := s.SetSampleRate(16000); err != nil {
		t.Fatal(err)
	}
	s.buf = append(s.buf, 1, 2, 3, 4)
	s.context[0] = 0.5

	if err := s.SetSampleRate(16000); err != nil {
		t.Fatal(err)
	}
	if len(s.buf) != 4 || s.context[0] != 0.5 {
		t.Errorf("buffered %d bytes, context[0] = %v: the same rate reset the analyzer", len(s.buf), s.context[0])
	}

	if err := s.SetSampleRate(8000); err != nil {
		t.Fatal(err)
	}
	if len(s.context) != 32 || s.context[0] != 0 {
		t.Errorf("context = %d samples starting %v, want a fresh one of 32", len(s.context), s.context[0])
	}
}

func TestSileroRejectsUnsupportedSampleRates(t *testing.T) {
	if !onnxrt.Available() {
		t.Skip("ONNX runtime not configured; set JARGO_ONNXRUNTIME_LIB")
	}
	s, err := NewSilero()
	if err != nil {
		t.Fatalf("NewSilero: %v", err)
	}
	defer func() { _ = s.Close() }()
	for _, rate := range []int{24000, 44100, 48000} {
		if err := s.SetSampleRate(rate); !errors.Is(err, errUnsupportedSampleRate) {
			t.Errorf("SetSampleRate(%d) err = %v, want %v", rate, err, errUnsupportedSampleRate)
		}
	}
}

func TestSileroKeepsTheSampleRateItWasBuiltFor(t *testing.T) {
	if !onnxrt.Available() {
		t.Skip("ONNX runtime not configured; set JARGO_ONNXRUNTIME_LIB")
	}
	s, err := NewSilero(WithSampleRate(8000))
	if err != nil {
		t.Fatalf("NewSilero: %v", err)
	}
	defer func() { _ = s.Close() }()
	if err := s.SetSampleRate(16000); err != nil {
		t.Fatal(err)
	}
	if got := s.SampleRate(); got != 8000 {
		t.Errorf("SampleRate() = %d, want 8000", got)
	}
	if got := s.NumFramesRequired(); got != 256 {
		t.Errorf("NumFramesRequired() = %d, want 256", got)
	}
	if len(s.context) != 32 {
		t.Errorf("context = %d samples, want 32", len(s.context))
	}
}

// TestSileroStopWindowOfAHalfFrameRoundsToEven checks a 0.4 s stop window,
// which is 12.5 of Silero's 32 ms frames, confirms after 12 frames (384 ms) at
// either rate.
func TestSileroStopWindowOfAHalfFrameRoundsToEven(t *testing.T) {
	if !onnxrt.Available() {
		t.Skip("ONNX runtime not configured; set JARGO_ONNXRUNTIME_LIB")
	}
	for _, rate := range []int{16000, 8000} {
		params := DefaultParams()
		params.StopSecs = 0.4
		s, err := NewSilero(WithParams(params))
		if err != nil {
			t.Fatalf("NewSilero: %v", err)
		}
		if err := s.SetSampleRate(rate); err != nil {
			t.Fatal(err)
		}
		if s.stopFrames != 12 {
			t.Errorf("at %d Hz a 0.4 s stop window is %d frames, want 12", rate, s.stopFrames)
		}
		_ = s.Close()
	}
}

// captureErrors routes error logs to a buffer for the rest of the test.
func captureErrors(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelError})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return &buf
}

// TestValidateModelInput checks the frames the model is refused: a rate it
// does not run at, too few samples for the rate, and a window of the wrong
// length.
func TestValidateModelInput(t *testing.T) {
	cases := []struct {
		samples, rate int
		want          error
	}{
		{512, 16000, nil},
		{256, 8000, nil},
		{256, 44100, errModelSampleRate},
		{512, 24000, errModelSampleRate},
		{0, 16000, errChunkTooShort},
		{256, 16000, errChunkTooShort},
		{320, 8000, errModelWindowLength},
		{1024, 16000, errModelWindowLength},
	}
	for _, c := range cases {
		err := validateModelInput(make([]float32, c.samples), c.rate)
		if !errors.Is(err, c.want) || (c.want == nil) != (err == nil) {
			t.Errorf("%d samples at %d Hz: err = %v, want %v", c.samples, c.rate, err, c.want)
		}
	}
}

// TestSileroAtARateTheModelDoesNotRunAtScoresZero checks an analyzer built for
// a rate the model does not run at scores every window 0 and logs why, rather
// than running the model at that rate.
func TestSileroAtARateTheModelDoesNotRunAtScoresZero(t *testing.T) {
	if !onnxrt.Available() {
		t.Skip("ONNX runtime not configured; set JARGO_ONNXRUNTIME_LIB")
	}
	logs := captureErrors(t)
	s, err := NewSilero(WithSampleRate(44100))
	if err != nil {
		t.Fatalf("NewSilero: %v", err)
	}
	defer func() { _ = s.Close() }()
	if err := s.SetSampleRate(16000); err != nil {
		t.Fatal(err)
	}

	if got := s.VoiceConfidence(speechFrames(t, 1)[0][:256*2]); got != 0 {
		t.Errorf("confidence = %v, want 0", got)
	}
	if !strings.Contains(logs.String(), "Error analyzing audio with Silero VAD") {
		t.Errorf("logs = %q, want the failed analysis logged", logs.String())
	}
	if s.windowsSinceReset != 0 {
		t.Errorf("windows since reset = %d, want a failed window left uncounted", s.windowsSinceReset)
	}
}

// TestSileroLogsAFrameOfTheWrongLength checks a frame the model cannot score
// is logged as an error and scores 0, leaving the input context alone.
func TestSileroLogsAFrameOfTheWrongLength(t *testing.T) {
	if !onnxrt.Available() {
		t.Skip("ONNX runtime not configured; set JARGO_ONNXRUNTIME_LIB")
	}
	logs := captureErrors(t)
	s, err := NewSilero()
	if err != nil {
		t.Fatalf("NewSilero: %v", err)
	}
	defer func() { _ = s.Close() }()
	if err := s.SetSampleRate(16000); err != nil {
		t.Fatal(err)
	}
	s.context[0] = 0.5

	if got := s.VoiceConfidence(make([]byte, 600*2)); got != 0 {
		t.Errorf("confidence = %v, want 0", got)
	}
	if !strings.Contains(logs.String(), "provided number of samples is 600") {
		t.Errorf("logs = %q, want the frame length logged", logs.String())
	}
	if s.context[0] != 0.5 {
		t.Errorf("context[0] = %v, want the context left alone", s.context[0])
	}
}
