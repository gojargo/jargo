// Package turn provides end-of-turn detection: it decides when a user has
// actually finished speaking, as opposed to merely pausing. The Analyzer
// interface is the contract; the package ships SmartTurnV3, an ONNX model that
// predicts turn completion from the audio of the user's turn, as the default.
//
// Unlike a voice activity detector, which reacts to silence, a turn analyzer
// listens to the shape of speech (intonation, trailing words) to tell a
// mid-sentence pause from a finished thought. The turntaking package feeds it
// the user's audio and asks it, when speech stops, whether the turn is over.
package turn

import (
	"cmp"
	"time"
)

// EndOfTurnState is the result of end-of-turn analysis.
type EndOfTurnState int

const (
	// Incomplete means the user is likely still speaking or about to continue.
	Incomplete EndOfTurnState = iota
	// Complete means the user has finished their turn.
	Complete
)

// String returns the lowercase state name.
func (s EndOfTurnState) String() string {
	if s == Complete {
		return "complete"
	}
	return "incomplete"
}

// MetricsData is what an end-of-turn model decided about a turn and what it
// cost to decide. An analyzer reports it only for a prediction the model
// actually made.
type MetricsData struct {
	// Processor names the analyzer that made the prediction.
	Processor string
	// Complete is whether the turn was predicted to be finished.
	Complete bool
	// Probability is the model's confidence that it was finished, in [0,1].
	Probability float64
	// E2EProcessing is how long the prediction took.
	E2EProcessing time.Duration
}

// Params are the parameters an end-of-turn analyzer runs with. Each kind of
// analyzer has parameters of its own (SmartTurnParams for the smart-turn
// analyzers), and a type is turn parameters by embedding BaseParams, so an
// analyzer written outside jargo can publish parameters of its own kind.
type Params interface {
	// turnParams is provided only by BaseParams.
	turnParams()
}

// BaseParams is what the parameters of every end-of-turn analyzer embed. It
// carries no parameters of its own.
type BaseParams struct{}

// turnParams makes a pointer to a type embedding BaseParams turn parameters.
func (*BaseParams) turnParams() {}

// Analyzer decides when a user's turn has ended. An analyzer is built by
// embedding Base, which supplies the sample rate and the defaults for
// UpdateVADStartSecs and Cleanup.
type Analyzer interface {
	// turnBase is provided only by Base: an analyzer is built by embedding Base,
	// which is what lets this interface grow in a minor release without breaking
	// an analyzer written outside jargo.
	turnBase()

	// SetSampleRate sets the input sample rate in Hz. It is called once before
	// analysis begins.
	SetSampleRate(sampleRate int)
	// AppendAudio adds a chunk of the user's audio along with whether voice
	// activity considers it speech. It returns Complete when a non-model
	// condition (the silence safety net) ends the turn, otherwise Incomplete,
	// and an error for audio it cannot take in.
	AppendAudio(buffer []byte, isSpeech bool) (EndOfTurnState, error)
	// SpeechTriggered reports whether the analyzer has heard speech since the
	// turn began, which is what tells a turn that is under way from one that has
	// not started. It stays true across a turn the analyzer judged unfinished,
	// and Clear puts it back to false.
	SpeechTriggered() bool
	// AnalyzeEndOfTurn runs the model over the buffered turn audio and returns
	// the predicted state, with the metrics of the prediction. The metrics are
	// nil when the model did not run, because there was no audio to judge.
	AnalyzeEndOfTurn() (EndOfTurnState, *MetricsData, error)
	// UpdateVADStartSecs informs the analyzer of the VAD start delay so it can
	// align its pre-speech buffering.
	UpdateVADStartSecs(secs float64)
	// Params are the analysis parameters in force, of the analyzer's own kind
	// (a *SmartTurnParams for a smart-turn analyzer). They are published to the
	// pipeline when it starts, so a processor downstream can size its own
	// behavior to them and clients and observers can mirror them.
	Params() Params
	// Clear resets the analyzer to its initial state.
	Clear()
	// Cleanup releases the resources the analyzer acquires as it analyzes. The
	// turn strategy driving the analyzer calls it when it is cleaned up itself.
	// What the analyzer was built with (a model session, say) is kept for as
	// long as the analyzer lives.
	//
	// The analyzer stays usable afterwards. Cleaning up is not only teardown: a
	// turn strategy is cleaned up and set up again whenever the strategies are
	// updated, so what Cleanup released is acquired again when the next turn
	// needs it.
	Cleanup() error
}

// Base is what every end-of-turn analyzer shares: the sample rate it runs at,
// and the defaults for the methods an analyzer has no use for. Its zero value
// is ready to use and takes the rate the pipeline gives it; embed it in an
// analyzer.
type Base struct {
	initSampleRate int
	sampleRate     int
}

// NewBase returns a Base fixed to the given sample rate in Hz, which then
// overrides the rate the pipeline gives SetSampleRate. Zero takes the
// pipeline's rate, as the zero Base does.
func NewBase(sampleRate int) Base { return Base{initSampleRate: sampleRate} }

// turnBase seals Analyzer: a type is an analyzer by embedding Base.
func (*Base) turnBase() {}

// SampleRate is the input sample rate in Hz, zero until SetSampleRate is
// called.
func (b *Base) SampleRate() int { return b.sampleRate }

// SetSampleRate sets the input sample rate in Hz: the rate the Base was fixed
// to by NewBase if it was, the given one otherwise.
func (b *Base) SetSampleRate(sampleRate int) { b.sampleRate = cmp.Or(b.initSampleRate, sampleRate) }

// UpdateVADStartSecs does nothing: an analyzer that sizes its buffering to the
// VAD start delay overrides it.
func (*Base) UpdateVADStartSecs(float64) {}

// Cleanup releases nothing: an analyzer that acquires something as it analyzes
// overrides it.
func (*Base) Cleanup() error { return nil }
