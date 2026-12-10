package tts

import (
	"time"

	"github.com/gojargo/jargo/processor"
)

// Option configures a Base when New builds it.
type Option func(*options)

type options struct {
	self                processor.Processor
	stopFrameTimeout    time.Duration
	textAggregationMode TextAggregationMode
}

// TextAggregationMode controls how incoming text is aggregated before
// synthesis.
type TextAggregationMode string

const (
	// TextAggregationModeSentence buffers text until sentence boundaries are
	// detected before synthesis. It produces more natural speech but adds
	// latency (about 200 to 300 ms per sentence).
	TextAggregationModeSentence TextAggregationMode = "sentence"
	// TextAggregationModeToken streams text tokens directly to the provider as
	// they arrive. It reduces latency but may affect speech quality depending
	// on the provider.
	TextAggregationModeToken TextAggregationMode = "token"
)

// WithTextAggregationMode sets how incoming text is aggregated before
// synthesis. The empty mode keeps the default, TextAggregationModeSentence.
func WithTextAggregationMode(m TextAggregationMode) Option {
	return func(o *options) { o.textAggregationMode = m }
}

// WithSelf names the service type that embeds the Base: the value the pipeline
// runs, and the one frames, observers and service switchers know the service
// by. A provider whose constructor returns its own type passes that value.
// Without it, or with nil, the Base is the service.
func WithSelf(self processor.Processor) Option {
	return func(o *options) { o.self = self }
}

// WithStopFrameTimeout sets how long an audio context waits, idle, for more of
// its audio before it is taken as finished and its TTSStoppedFrame is pushed.
// Zero or less keeps the default of three seconds.
func WithStopFrameTimeout(d time.Duration) Option {
	return func(o *options) { o.stopFrameTimeout = d }
}
