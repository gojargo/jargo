package turn

import (
	"cmp"
	_ "embed"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"time"

	"github.com/gojargo/jargo/audio/resample"
	"github.com/gojargo/jargo/internal/logmel"
	"github.com/gojargo/jargo/internal/onnxrt"
	"github.com/gojargo/jargo/internal/wavenc"
)

//go:embed smart-turn-v3.2-cpu.onnx
//nolint:gochecknoglobals // embedded model weights
var smartTurnModel []byte

// embeddedModelName names the model built into the package.
const embeddedModelName = "smart-turn-v3.2-cpu.onnx"

var errUnexpectedTensor = errors.New("turn: unexpected output tensor type")

// SmartTurnV3 is an end-of-turn Analyzer backed by the smart-turn-v3 ONNX model.
type SmartTurnV3 struct {
	*BaseSmartTurn
	// session runs the model. It is opened with the analyzer and kept for as
	// long as the analyzer lives: Cleanup leaves it, and it is released when the
	// analyzer is garbage collected.
	session *onnxrt.Session
	// logData writes every analyzed segment to a WAV file.
	logData bool
}

// smartTurnV3Config is what the options of NewSmartTurnV3 set.
type smartTurnV3Config struct {
	SmartTurnConfig
	modelPath string
	cpuCount  int
	logData   bool
}

// Option configures a SmartTurnV3 analyzer.
type Option func(*smartTurnV3Config)

// WithParams sets the analysis parameters; nil keeps the defaults.
func WithParams(p *SmartTurnParams) Option {
	return func(cfg *smartTurnV3Config) { cfg.Params = p }
}

// WithSampleRate fixes the rate of the audio the analyzer is given, in Hz,
// over the one the pipeline sets.
func WithSampleRate(sampleRate int) Option {
	return func(cfg *smartTurnV3Config) { cfg.SampleRate = sampleRate }
}

// WithModelPath loads the model from an ONNX file compatible with
// smart-turn-v3 rather than the one built into the package. An empty path keeps
// the built-in smart-turn-v3.2-cpu model.
func WithModelPath(path string) Option {
	return func(cfg *smartTurnV3Config) { cfg.modelPath = path }
}

// WithCPUCount sets the number of CPUs the model runs on, its intra-op
// threads. The default is 1; zero leaves the runtime's own default of about one
// per core.
func WithCPUCount(n int) Option {
	return func(cfg *smartTurnV3Config) { cfg.cpuCount = n }
}

// WithLogData writes every segment the model analyzes to a WAV file, at the
// rate the analyzer was given it, under smart_turn_audio_log in the working
// directory. Each file is named for the time of the analysis and ends in
// _complete or _incomplete for the prediction. It is for collecting the audio
// turns are decided on, to examine or to train on.
func WithLogData(enabled bool) Option {
	return func(cfg *smartTurnV3Config) { cfg.logData = enabled }
}

// NewSmartTurnV3 loads the smart-turn-v3 model, the built-in one unless
// WithModelPath names another, and returns an analyzer. It requires the ONNX
// runtime to be locatable (see the onnxrt package).
func NewSmartTurnV3(opts ...Option) (*SmartTurnV3, error) {
	cfg := smartTurnV3Config{cpuCount: 1}
	for _, opt := range opts {
		opt(&cfg)
	}

	model, name := smartTurnModel, embeddedModelName
	if cfg.modelPath != "" {
		name = cfg.modelPath
	}
	slog.Debug(fmt.Sprintf("Loading Local Smart Turn v3.x model from %s...", name))
	if cfg.modelPath != "" {
		var err error
		if model, err = os.ReadFile(cfg.modelPath); err != nil {
			return nil, fmt.Errorf("turn: load Smart Turn model: %w", err)
		}
	}
	session, err := newSmartTurnSession(model, cfg.cpuCount)
	if err != nil {
		return nil, err
	}
	slog.Debug("Loaded Local Smart Turn v3.x")

	s := &SmartTurnV3{session: session, logData: cfg.logData}
	// Nothing closes the session while the analyzer is in use, since a cleaned
	// up analyzer goes on analyzing. It is the analyzer becoming unreachable
	// that ends the session's use.
	runtime.AddCleanup(s, func(session *onnxrt.Session) { _ = session.Close() }, session)
	s.BaseSmartTurn = NewBaseSmartTurn(PredictorFunc(s.predictEndpoint), cfg.SmartTurnConfig)
	return s, nil
}

// newSmartTurnSession opens a session on a smart-turn-v3 model, running on the
// given number of intra-op threads.
//
// One thread per Run is the default, for the reason given in the VAD analyzer:
// this model runs only at the end of an utterance, so a spinning pool sized to
// the host burns cores between inferences without making any of them faster.
func newSmartTurnSession(model []byte, cpuCount int) (*onnxrt.Session, error) {
	session, err := onnxrt.NewWithOptions(model,
		[]string{"input_features"}, []string{"logits"},
		onnxrt.Options{IntraOpThreads: cpuCount})
	if err != nil {
		return nil, fmt.Errorf("turn: load Smart Turn model: %w", err)
	}
	return session, nil
}

// predictEndpoint computes Whisper log-mel features over the last 8 seconds of
// the segment and runs the model, returning whether the turn is complete and
// the completion probability.
func (s *SmartTurnV3) predictEndpoint(audio []float32) (Prediction, error) {
	analyzed := audio
	actualRate := cmp.Or(s.sampleRate, logmel.SampleRate)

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
	pred := Prediction{Complete: prob > 0.5, Probability: prob}

	if s.logData {
		suffix := "_incomplete"
		if pred.Complete {
			suffix = "_complete"
		}
		if err := writeAudioLog(analyzed, actualRate, suffix); err != nil {
			return Prediction{}, err
		}
	}
	return pred, nil
}

// audioLogDir is where WithLogData writes the analyzed segments, under the
// working directory.
const audioLogDir = "smart_turn_audio_log"

// writeAudioLog writes a segment to a WAV file named for the current time,
// with the given suffix, under audioLogDir. The directory is made at once; the
// file is written in the background, and how that went is logged.
func writeAudioLog(audio []float32, sampleRate int, suffix string) error {
	timestamp := time.Now().Format("2006-01-02__15:04:05.000")
	if err := os.MkdirAll(audioLogDir, 0o750); err != nil {
		return fmt.Errorf("turn: make the audio log directory: %w", err)
	}
	filename := filepath.Join(".", audioLogDir, timestamp+suffix+".wav")

	pcm := make([]byte, len(audio)*2)
	for i, v := range audio {
		binary.LittleEndian.PutUint16(pcm[i*2:], uint16(int16(v*32767)))
	}
	go func() {
		if err := os.WriteFile(filename, wavenc.Encode(pcm, sampleRate, 1), 0o600); err != nil {
			slog.Error(fmt.Sprintf("Failed to write audio to %s: %v", filename, err))
			return
		}
		slog.Debug("Wrote audio to " + filename)
	}()
	return nil
}

// runModel runs the model on a precomputed [80*800] feature matrix and returns
// the completion probability. The model's output is already sigmoid-activated.
func (s *SmartTurnV3) runModel(features []float32) (float64, error) {
	outs, err := s.session.Run([]onnxrt.Tensor{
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
