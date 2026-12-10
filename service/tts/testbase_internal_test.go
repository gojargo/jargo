package tts

// newTestBase builds a service the way the tests' fake providers expect: the
// base opens each request's audio context and pushes its stop frame, and pushes
// the spoken text itself unless the fake reports word timings.
func newTestBase(name string, syn Synthesizer, opts ...Option) *Base {
	_, timed := syn.(WordTimestamps)
	return New(name, syn, append([]Option{
		WithPushStartFrame(true),
		WithPushStopFrames(true),
		WithPushTextFrames(!timed),
	}, opts...)...)
}
