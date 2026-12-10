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
	pushTextFrames      *bool
	pushStopFrames      bool
	pushStartFrame      bool
}

// WithPushTextFrames says whether the base pushes the text it speaks as
// TTSTextFrames, whole units queued behind their audio. It is on by default.
// A provider that reports when each word is spoken turns it off: its words
// are pushed as they are spoken instead.
func WithPushTextFrames(push bool) Option {
	return func(o *options) { o.pushTextFrames = &push }
}

// WithPushStopFrames says whether the base pushes a TTSStoppedFrame when an
// audio context ends, or goes quiet for the stop frame timeout. It is off by
// default: the provider pushes its own.
func WithPushStopFrames(push bool) Option {
	return func(o *options) { o.pushStopFrames = push }
}

// WithPushStartFrame says whether the base opens an audio context, with its
// TTSStartedFrame, before each request it hands the provider. It is off by
// default: the provider opens its own, in RunTTS.
func WithPushStartFrame(push bool) Option {
	return func(o *options) { o.pushStartFrame = push }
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
