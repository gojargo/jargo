package turn

import (
	_ "embed"
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"github.com/gojargo/jargo/audio/resample"
	"github.com/gojargo/jargo/internal/logmel"
	"github.com/gojargo/jargo/internal/onnxrt"
	"github.com/gojargo/jargo/tasks"
)

//go:embed smart-turn-v3.2-cpu.onnx
//nolint:gochecknoglobals // embedded model weights
var smartTurnModel []byte

var errUnexpectedTensor = errors.New("turn: unexpected output tensor type")

// smartTurnMetricsProcessor labels the metrics a smart-turn analyzer reports.
const smartTurnMetricsProcessor = "BaseSmartTurn"

// segment is one appended chunk of turn audio with the wall-clock time it
// arrived, used to bound the buffer and to locate the pre-speech window.
type segment struct {
	at      time.Time
	samples []int16
}

// predictor is the model half of a smart-turn analyzer: it scores a float32
// audio segment for turn completion. smartTurnBase drives it.
type predictor interface {
	predictEndpoint(audio []float32) (complete bool, probability float64, err error)
}

// smartTurnBase holds the audio buffering and silence tracking shared by
// smart-turn analyzers. A concrete analyzer embeds it and supplies itself as
// the predictor.
type smartTurnBase struct {
	Base

	self   predictor
	params Params

	stopMs float64

	buffer          []segment
	speechTriggered bool
	silenceMs       float64
	speechStart     time.Time
	vadStartSecs    float64
}

// Params are the analysis parameters this analyzer runs with.
func (b *smartTurnBase) Params() Params { return b.params }

func newSmartTurnBase(self predictor, params Params) *smartTurnBase {
	return &smartTurnBase{
		self:   self,
		params: params,
		stopMs: params.StopSecs * 1000,
	}
}

// SpeechTriggered reports whether speech has been heard since the turn began.
func (b *smartTurnBase) SpeechTriggered() bool { return b.speechTriggered }

// UpdateVADStartSecs stores the VAD start delay used to widen the pre-speech
// window.
func (b *smartTurnBase) UpdateVADStartSecs(secs float64) { b.vadStartSecs = secs }

// AppendAudio buffers a chunk of turn audio and tracks silence. It returns
// Complete only when accumulated silence crosses the stop-seconds safety net;
// the model decision happens in AnalyzeEndOfTurn.
func (b *smartTurnBase) AppendAudio(buffer []byte, isSpeech bool) EndOfTurnState {
	samples := pcmToInt16(buffer)
	now := time.Now()
	b.buffer = append(b.buffer, segment{at: now, samples: samples})

	state := Incomplete
	switch {
	case isSpeech:
		b.silenceMs = 0
		b.speechTriggered = true
		if b.speechStart.IsZero() {
			b.speechStart = now
		}
	case b.speechTriggered:
		chunkMs := float64(len(samples)) / (float64(b.sampleRate) / 1000)
		b.silenceMs += chunkMs
		if b.silenceMs >= b.stopMs {
			state = Complete
			b.clear(Complete)
		}
	default:
		// Trim pre-speech buffer to bound growth before the turn starts.
		maxBufferSecs := b.params.PreSpeechMs/1000 + b.params.StopSecs + b.params.MaxDurationSecs
		cutoff := now.Add(-time.Duration(maxBufferSecs * float64(time.Second)))
		for len(b.buffer) > 0 && b.buffer[0].at.Before(cutoff) {
			b.buffer = b.buffer[1:]
		}
	}
	return state
}

// AnalyzeEndOfTurn runs the model over the buffered turn and returns the
// predicted state, with the metrics of the prediction. The metrics are nil when
// there was no audio to run the model on. On Complete it clears the buffer.
func (b *smartTurnBase) AnalyzeEndOfTurn() (EndOfTurnState, *MetricsData, error) {
	state, metrics, err := b.processSpeechSegment()
	if err != nil {
		return Incomplete, nil, err
	}
	if state == Complete {
		b.clear(Complete)
	}
	return state, metrics, nil
}

// Clear resets the analyzer to its initial state.
func (b *smartTurnBase) Clear() { b.clear(Complete) }

func (b *smartTurnBase) clear(state EndOfTurnState) {
	// On an incomplete turn the user is still considered speaking.
	b.speechTriggered = state == Incomplete
	b.buffer = nil
	b.speechStart = time.Time{}
	b.silenceMs = 0
}

// processSpeechSegment assembles the analyzed audio segment and runs the model.
func (b *smartTurnBase) processSpeechSegment() (EndOfTurnState, *MetricsData, error) {
	if len(b.buffer) == 0 {
		return Incomplete, nil, nil
	}

	// Start the segment a little before speech onset.
	effectivePreSpeechMs := b.params.PreSpeechMs + b.vadStartSecs*1000
	startTime := b.speechStart.Add(-time.Duration(effectivePreSpeechMs * float64(time.Millisecond)))
	startIndex := 0
	for i := range b.buffer {
		if !b.buffer[i].at.Before(startTime) {
			startIndex = i
			break
		}
	}

	var total int
	for _, seg := range b.buffer[startIndex:] {
		total += len(seg.samples)
	}
	if total == 0 {
		// An empty segment is not judged, so there is no prediction to report.
		return Incomplete, nil, nil
	}
	audio := make([]float32, 0, total)
	for _, seg := range b.buffer[startIndex:] {
		for _, s := range seg.samples {
			audio = append(audio, float32(s)/32768.0)
		}
	}

	// Keep only the most recent MaxDurationSecs of audio.
	maxSamples := int(b.params.MaxDurationSecs * float64(b.sampleRate))
	if len(audio) > maxSamples {
		audio = audio[len(audio)-maxSamples:]
	}

	start := time.Now()
	// The prediction runs a model or calls a service, so a task of a session
	// lets the session's other tasks run until it is back.
	var (
		complete bool
		prob     float64
		err      error
	)
	tasks.Await(func() { complete, prob, err = b.self.predictEndpoint(audio) })
	if err != nil {
		return Incomplete, nil, err
	}
	metrics := &MetricsData{
		Processor:     smartTurnMetricsProcessor,
		Complete:      complete,
		Probability:   prob,
		E2EProcessing: time.Since(start),
	}
	if complete {
		return Complete, metrics, nil
	}
	return Incomplete, metrics, nil
}

// SmartTurnV3 is an end-of-turn Analyzer backed by the smart-turn-v3 ONNX model.
type SmartTurnV3 struct {
	*smartTurnBase
	// session runs the model. Cleanup releases it and the next turn that needs
	// it opens it again, so it is nil between the two.
	session *onnxrt.Session
}

// Option configures a SmartTurnV3 analyzer.
type Option func(*Params)

// WithParams sets the analysis parameters.
func WithParams(p Params) Option {
	return func(dst *Params) { *dst = p }
}

// NewSmartTurnV3 loads the embedded smart-turn-v3 model and returns an analyzer.
// It requires the ONNX runtime to be locatable (see the onnxrt package).
func NewSmartTurnV3(opts ...Option) (*SmartTurnV3, error) {
	params := DefaultParams()
	for _, opt := range opts {
		opt(&params)
	}

	session, err := newSmartTurnSession()
	if err != nil {
		return nil, err
	}

	s := &SmartTurnV3{session: session}
	s.smartTurnBase = newSmartTurnBase(s, params)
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
func (s *SmartTurnV3) predictEndpoint(audio []float32) (bool, float64, error) {
	audio, err := resampleToModelRate(audio, s.sampleRate)
	if err != nil {
		return false, 0, err
	}
	audio = lastNSamples(audio, logmel.Samples) // keep the last 8s, zero-pad the front
	features := logmel.Features(audio)
	prob, err := s.runModel(features)
	if err != nil {
		return false, 0, err
	}
	return prob > 0.5, prob, nil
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

// pcmToInt16 reinterprets mono 16-bit little-endian PCM as int16 samples.
func pcmToInt16(pcm []byte) []int16 {
	n := len(pcm) / 2
	out := make([]int16, n)
	for i := range out {
		out[i] = int16(binary.LittleEndian.Uint16(pcm[i*2:]))
	}
	return out
}

var _ Analyzer = (*SmartTurnV3)(nil)
