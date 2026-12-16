package turn

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/gojargo/jargo/tasks"
)

// Default timing parameters of the smart-turn analyzers.
const (
	defaultStopSecs        = 3.0
	defaultPreSpeechMs     = 500.0
	defaultMaxDurationSecs = 8.0
)

// smartTurnMetricsProcessor labels the metrics a smart-turn analyzer reports.
const smartTurnMetricsProcessor = "BaseSmartTurn"

// levelTrace is the level below debug that the most verbose logs go out at.
const levelTrace = slog.LevelDebug - 4

// SmartTurnParams configures the smart-turn analyzers.
type SmartTurnParams struct {
	BaseParams
	// StopSecs is the silence duration that forces a turn complete even if the
	// model has not fired, as a safety net.
	StopSecs float64
	// PreSpeechMs is how much audio before speech onset to include in the
	// analyzed segment.
	PreSpeechMs float64
	// MaxDurationSecs caps the analyzed segment length; only the most recent
	// audio is kept.
	MaxDurationSecs float64
}

// DefaultSmartTurnParams returns the default smart-turn parameters: a 3 second
// stop window, 500 ms of audio before speech and at most 8 seconds analyzed.
// Start from them to change one field and keep the others.
func DefaultSmartTurnParams() *SmartTurnParams {
	return &SmartTurnParams{
		StopSecs:        defaultStopSecs,
		PreSpeechMs:     defaultPreSpeechMs,
		MaxDurationSecs: defaultMaxDurationSecs,
	}
}

// ErrSmartTurnTimeout is what a Predictor returns, or wraps, when it could not
// predict in time. The analyzer then reports the turn complete, as the
// stop-seconds safety net would, with no metrics since nothing was predicted.
var ErrSmartTurnTimeout = errors.New("turn: smart turn analysis timed out")

var (
	errPartialSample = errors.New("turn: the audio is not a whole number of 16-bit samples")
	errNoSampleRate  = errors.New("turn: no sample rate set; call SetSampleRate before AppendAudio")
)

// Prediction is what a smart-turn model predicted for a segment of the user's
// audio.
type Prediction struct {
	// Complete is whether the turn is predicted to be finished.
	Complete bool
	// Probability is the model's confidence that it is finished, in [0,1].
	Probability float64
}

// Predictor is the model half of a smart-turn analyzer, the part an analyzer
// built on BaseSmartTurn supplies. PredictEndpoint scores a segment of the
// user's audio, mono float32 normalized to [-1, 1] at the analyzer's sample
// rate, for turn completion. It runs off the session loop, and the analyzer
// never runs two predictions at once.
type Predictor interface {
	PredictEndpoint(audio []float32) (Prediction, error)
}

// PredictorFunc adapts a function to a Predictor.
type PredictorFunc func(audio []float32) (Prediction, error)

// PredictEndpoint calls f.
func (f PredictorFunc) PredictEndpoint(audio []float32) (Prediction, error) { return f(audio) }

// SmartTurnConfig configures BaseSmartTurn.
type SmartTurnConfig struct {
	// SampleRate fixes the rate of the audio the analyzer is given, in Hz,
	// over the one the pipeline sets; zero takes the pipeline's.
	SampleRate int
	// Params are the analysis parameters; nil uses DefaultSmartTurnParams.
	Params *SmartTurnParams
}

// segment is one appended chunk of turn audio with the wall-clock time it
// arrived, used to bound the buffer and to locate the pre-speech window.
type segment struct {
	at      time.Time
	samples []int16
}

// BaseSmartTurn is the part of a smart-turn analyzer that is not the model: it
// buffers the user's audio with a window of it from before speech began,
// tracks silence against the stop-seconds safety net, caps the analyzed
// segment to the most recent audio, and reports the metrics of each
// prediction. An analyzer embeds it and supplies the model as a Predictor:
//
//	type MyTurn struct{ *turn.BaseSmartTurn }
//
//	func NewMyTurn() *MyTurn {
//		t := &MyTurn{}
//		t.BaseSmartTurn = turn.NewBaseSmartTurn(t, turn.SmartTurnConfig{})
//		return t
//	}
//
//	func (t *MyTurn) PredictEndpoint(audio []float32) (turn.Prediction, error) { ... }
type BaseSmartTurn struct {
	Base

	predictor Predictor
	params    SmartTurnParams

	// predicting holds a token while the model runs, so the predictions of one
	// analyzer never overlap: a prediction asked for while another runs waits
	// for it, in the order they were asked for, as on a single worker.
	predicting chan struct{}

	stopMs float64

	buffer          []segment
	speechTriggered bool
	silenceMs       float64
	speechStart     time.Time
	vadStartSecs    float64
}

// NewBaseSmartTurn builds the shared part of a smart-turn analyzer around the
// predictor that supplies the model.
func NewBaseSmartTurn(predictor Predictor, cfg SmartTurnConfig) *BaseSmartTurn {
	params := cfg.Params
	if params == nil {
		params = DefaultSmartTurnParams()
	}
	return &BaseSmartTurn{
		Base:       NewBase(cfg.SampleRate),
		predictor:  predictor,
		predicting: make(chan struct{}, 1),
		params:     *params,
		stopMs:     params.StopSecs * 1000,
	}
}

// Params are the analysis parameters this analyzer runs with, a
// *SmartTurnParams.
func (b *BaseSmartTurn) Params() Params {
	p := b.params
	return &p
}

// SpeechTriggered reports whether speech has been heard since the turn began.
func (b *BaseSmartTurn) SpeechTriggered() bool { return b.speechTriggered }

// UpdateVADStartSecs stores the VAD start delay used to widen the pre-speech
// window.
func (b *BaseSmartTurn) UpdateVADStartSecs(secs float64) { b.vadStartSecs = secs }

// AppendAudio buffers a chunk of turn audio and tracks silence. It returns
// Complete only when accumulated silence crosses the stop-seconds safety net;
// the model decision happens in AnalyzeEndOfTurn.
//
// A chunk that is not a whole number of 16-bit samples fails, and is not
// buffered. Silence heard after speech before SetSampleRate has set a rate
// fails too, since its length cannot be counted.
func (b *BaseSmartTurn) AppendAudio(buffer []byte, isSpeech bool) (EndOfTurnState, error) {
	if len(buffer)%2 != 0 {
		return Incomplete, fmt.Errorf("%w: got %d bytes", errPartialSample, len(buffer))
	}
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
		if b.sampleRate == 0 {
			return Incomplete, errNoSampleRate
		}
		chunkMs := float64(len(samples)) / (float64(b.sampleRate) / 1000)
		b.silenceMs += chunkMs
		if b.silenceMs >= b.stopMs {
			slog.Debug(fmt.Sprintf("End of Turn complete due to stop_secs. Silence in ms: %v", b.silenceMs))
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
	return state, nil
}

// AnalyzeEndOfTurn runs the model over the buffered turn and returns the
// predicted state, with the metrics of the prediction. The metrics are nil when
// there was no audio to run the model on. On Complete it clears the buffer.
func (b *BaseSmartTurn) AnalyzeEndOfTurn() (EndOfTurnState, *MetricsData, error) {
	state, metrics, err := b.processSpeechSegment()
	if err != nil {
		return Incomplete, nil, err
	}
	if state == Complete {
		b.clear(Complete)
	}
	slog.Debug(fmt.Sprintf("End of Turn result: %v", state))
	return state, metrics, nil
}

// Clear resets the analyzer to its initial state.
func (b *BaseSmartTurn) Clear() { b.clear(Complete) }

func (b *BaseSmartTurn) clear(state EndOfTurnState) {
	// On an incomplete turn the user is still considered speaking.
	b.speechTriggered = state == Incomplete
	b.buffer = nil
	b.speechStart = time.Time{}
	b.silenceMs = 0
}

// processSpeechSegment assembles the analyzed audio segment and runs the model.
func (b *BaseSmartTurn) processSpeechSegment() (EndOfTurnState, *MetricsData, error) {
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
	audio := make([]float32, 0, total)
	for _, seg := range b.buffer[startIndex:] {
		for _, s := range seg.samples {
			audio = append(audio, float32(s)/32768.0)
		}
	}

	// Keep only the most recent MaxDurationSecs of audio. A cap of zero keeps
	// the whole segment.
	maxSamples := int(b.params.MaxDurationSecs * float64(b.sampleRate))
	if maxSamples > 0 && len(audio) > maxSamples {
		audio = audio[len(audio)-maxSamples:]
	}

	if len(audio) == 0 {
		// An empty segment is not judged, so there is no prediction to report.
		ctx := context.Background()
		slog.Log(ctx, levelTrace, fmt.Sprintf("params: %+v, stop_ms: %v", b.params, b.stopMs))
		slog.Log(ctx, levelTrace, "Captured empty audio segment, skipping prediction.")
		return Incomplete, nil, nil
	}

	// The prediction runs a model or calls a service, so a task of a session
	// lets the session's other tasks run until it is back.
	var (
		pred    Prediction
		elapsed time.Duration
		err     error
	)
	tasks.Await(func() { pred, elapsed, err = b.predict(audio) })
	if errors.Is(err, ErrSmartTurnTimeout) {
		slog.Debug(fmt.Sprintf("End of Turn complete due to stop_secs. Silence in ms: %v", b.silenceMs))
		return Complete, nil, nil
	}
	if err != nil {
		return Incomplete, nil, err
	}
	metrics := &MetricsData{
		Processor:     smartTurnMetricsProcessor,
		Complete:      pred.Complete,
		Probability:   pred.Probability,
		E2EProcessing: elapsed,
	}
	if ctx := context.Background(); slog.Default().Enabled(ctx, levelTrace) {
		verdict := "Incomplete"
		if metrics.Complete {
			verdict = "Complete"
		}
		slog.Log(ctx, levelTrace, "Prediction: "+verdict)
		slog.Log(ctx, levelTrace, fmt.Sprintf("Probability of complete: %.4f", metrics.Probability))
		slog.Log(ctx, levelTrace, fmt.Sprintf("E2E processing time: %.2fms",
			float64(metrics.E2EProcessing)/float64(time.Millisecond)))
	}
	if pred.Complete {
		return Complete, metrics, nil
	}
	return Incomplete, metrics, nil
}

// predict runs the model over a segment, after any prediction already running
// for this analyzer, and reports how long the model took.
func (b *BaseSmartTurn) predict(audio []float32) (Prediction, time.Duration, error) {
	b.predicting <- struct{}{}
	defer func() { <-b.predicting }()
	start := time.Now()
	pred, err := b.predictor.PredictEndpoint(audio)
	return pred, time.Since(start), err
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

var _ Analyzer = (*BaseSmartTurn)(nil)
