package tts_test

import "github.com/gojargo/jargo/service/tts"

// newTestTTS builds a service the way the tests' fake providers expect: the
// base opens each request's audio context and pushes its stop frame, and pushes
// the spoken text itself unless the fake reports word timings.
func newTestTTS(name string, syn tts.Synthesizer, opts ...tts.Option) *tts.Base {
	_, timed := syn.(tts.WordTimestamps)
	return tts.New(name, syn, append([]tts.Option{
		tts.WithPushStartFrame(true),
		tts.WithPushStopFrames(true),
		tts.WithPushTextFrames(!timed),
	}, opts...)...)
}
