package turn

import (
	_ "embed"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/gojargo/jargo/audio/resample"
	"github.com/gojargo/jargo/internal/logmel"
	"github.com/gojargo/jargo/internal/onnxrt"
)

//go:embed smart-turn-v3.2-cpu.onnx
//nolint:gochecknoglobals // embedded model weights
var smartTurnModel []byte

var errUnexpectedTensor = errors.New("turn: unexpected output tensor type")

// SmartTurnV3 is an end-of-turn Analyzer backed by the smart-turn-v3 ONNX model.
type SmartTurnV3 struct {
	*BaseSmartTurn
	// session runs the model. Cleanup releases it and the next turn that needs
	// it opens it again, so it is nil between the two.
	session *onnxrt.Session
}

// Option configures a SmartTurnV3 analyzer.
type Option func(*SmartTurnConfig)

// WithParams sets the analysis parameters; nil keeps the defaults.
func WithParams(p *SmartTurnParams) Option {
	return func(cfg *SmartTurnConfig) { cfg.Params = p }
}

// WithSampleRate fixes the rate of the audio the analyzer is given, in Hz,
// over the one the pipeline sets.
func WithSampleRate(sampleRate int) Option {
	return func(cfg *SmartTurnConfig) { cfg.SampleRate = sampleRate }
}

// NewSmartTurnV3 loads the embedded smart-turn-v3 model and returns an analyzer.
// It requires the ONNX runtime to be locatable (see the onnxrt package).
func NewSmartTurnV3(opts ...Option) (*SmartTurnV3, error) {
	var cfg SmartTurnConfig
	for _, opt := range opts {
		opt(&cfg)
	}

	session, err := newSmartTurnSession()
	if err != nil {
		return nil, err
	}

	s := &SmartTurnV3{session: session}
	s.BaseSmartTurn = NewBaseSmartTurn(PredictorFunc(s.predictEndpoint), cfg)
	return s, nil
}

// newSmartTurnSession opens a session on the embedded model.
func newSmartTurnSession() (*onnxrt.Session, error) {
	// One thread per Run, for the reason given in the VAD analyzer: this model
	// runs only at the end of an utterance, so a spinning pool sized to the host
	// burns cores between inferences without making any of them faster.
	session, err := onnxrt.NewWithOptions(smartTurnModel,
		[]string{"input_features"}, []string{"logits"},
		onnxrt.Options{IntraOpThreads: 1})
	if err != nil {
		return nil, fmt.Errorf("turn: load Smart Turn model: %w", err)
	}
	return session, nil
}

// modelSession is the session the model runs on, opened again the first time
// it is needed after a Cleanup.
func (s *SmartTurnV3) modelSession() (*onnxrt.Session, error) {
	if s.session == nil {
		session, err := newSmartTurnSession()
		if err != nil {
			return nil, err
		}
		s.session = session
	}
	return s.session, nil
}

// predictEndpoint computes Whisper log-mel features over the last 8 seconds of
// the segment and runs the model, returning whether the turn is complete and
// the completion probability.
func (s *SmartTurnV3) predictEndpoint(audio []float32) (Prediction, error) {
	audio, err := resampleToModelRate(audio, s.sampleRate)
	if err != nil {
		return Prediction{}, err
	}
	audio = lastNSamples(audio, logmel.Samples) // keep the last 8s, zero-pad the front
	features := logmel.Features(audio)
	prob, err := s.runModel(features)
	if err != nil {
		return Prediction{}, err
	}
	return Prediction{Complete: prob > 0.5, Probability: prob}, nil
}

// runModel runs the model on a precomputed [80*800] feature matrix and returns
// the completion probability. The model's output is already sigmoid-activated.
func (s *SmartTurnV3) runModel(features []float32) (float64, error) {
	session, err := s.modelSession()
	if err != nil {
		return 0, err
	}
	outs, err := session.Run([]onnxrt.Tensor{
		onnxrt.Float32([]int64{1, logmel.Mels, logmel.Frames}, features),
	})
	if err != nil {
		return 0, err
	}
	if len(outs) != 1 || len(outs[0].F32) == 0 {
		return 0, fmt.Errorf("%w: got %d outputs", errUnexpectedTensor, len(outs))
	}
	return float64(outs[0].F32[0]), nil
}

// Cleanup releases the model session, the native resource the analyzer holds.
// The analyzer stays usable: the session is opened again when the next turn
// needs it.
func (s *SmartTurnV3) Cleanup() error {
	if s.session == nil {
		return nil
	}
	err := s.session.Close()
	s.session = nil
	return err
}

// lastNSamples returns the last n samples of audio, zero-padding at the front
// if audio is shorter than n.
func lastNSamples(audio []float32, n int) []float32 {
	if len(audio) == n {
		return audio
	}
	if len(audio) > n {
		return audio[len(audio)-n:]
	}
	out := make([]float32, n)
	copy(out[n-len(audio):], audio)
	return out
}

// resampleToModelRate converts audio to the 16 kHz the model expects, through
// the pipeline's own converter, a sinc polyphase filter. It is used only when a
// non-16 kHz turn stream is configured;
// the turntaking processor normally feeds 16 kHz directly.
//
// The filter is the point. Rate conversion without one folds everything above
// the new Nyquist back down into the band below it, and for a 48 kHz stream that
// is most of the spectrum landing on top of the speech. The model reads log-mel
// features of exactly that band, so the aliases would not be noise it could see
// past: they would be the features.
//
// The turn's audio is complete by the time it gets here, so it converts in a
// single pass rather than through a stream resampler. A stream resampler holds
// its filter delay back for audio it expects to follow, and here nothing does:
// it would clip the last millisecond or two off the end of the turn, which is
// the part the model reads most closely.
//
// The audio reached the analyzer as 16-bit PCM and is converted back to it here,
// which is what the converter takes and costs nothing that was not already spent
// quantizing it in the first place.
func resampleToModelRate(audio []float32, inRate int) ([]float32, error) {
	if inRate == logmel.SampleRate || inRate == 0 || len(audio) == 0 {
		return audio, nil
	}

	pcm := make([]byte, len(audio)*2)
	for i, s := range audio {
		binary.LittleEndian.PutUint16(pcm[i*2:], uint16(f32ToS16(s)))
	}

	out, err := resample.Resample(pcm, inRate, logmel.SampleRate, 1)
	if err != nil {
		return nil, fmt.Errorf("turn: resample %d Hz to %d Hz: %w", inRate, logmel.SampleRate, err)
	}

	res := make([]float32, len(out)/2)
	for i := range res {
		res[i] = float32(int16(binary.LittleEndian.Uint16(out[i*2:]))) / 32768
	}
	return res, nil
}

// f32ToS16 converts a normalized float sample to S16 with rounding and clamping.
// Sinc interpolation can overshoot past [-1, 1), so the clamp is load-bearing.
func f32ToS16(f float32) int16 {
	v := float64(f) * 32768
	if v >= 0 {
		v += 0.5
	} else {
		v -= 0.5
	}
	switch {
	case v > 32767:
		return 32767
	case v < -32768:
		return -32768
	default:
		return int16(v)
	}
}

var _ Analyzer = (*SmartTurnV3)(nil)
