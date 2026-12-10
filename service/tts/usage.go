package tts

import (
	"context"
	"sync"
)

// usageKey carries the service a RunTTS call is made for, so the provider can
// report what it sends. See StartUsageMetrics.
type usageKey struct{}

// withUsageReporter returns ctx carrying b, for the RunTTS call it is passed to.
func withUsageReporter(ctx context.Context, b *Base) context.Context {
	return context.WithValue(ctx, usageKey{}, b)
}

// StartUsageMetrics reports the characters of text a provider has just sent for
// synthesis, as the TTS usage the service is billed for. A provider calls it
// from RunTTS, with the context RunTTS was given, once the text is sent: after
// the request is accepted, or the message is written to its connection. Text
// that never reached the provider is not counted.
//
// The count is in runes, the unit providers bill in. It is recorded to
// OpenTelemetry, and pushed downstream as a TTSUsageMetricsData when usage
// metrics are enabled. Streaming tokens, the calls are not reported one by one:
// the service reports the whole reply's text once it ends.
//
// A context that did not come from a TTS service's RunTTS call reports nothing.
func StartUsageMetrics(ctx context.Context, text string) {
	if b, ok := ctx.Value(usageKey{}).(*Base); ok {
		b.StartTTSUsageMetrics(ctx, text)
	}
}

// StartTTSUsageMetrics reports text as TTS usage. See StartUsageMetrics, the way
// a provider reaches it from RunTTS.
func (b *Base) StartTTSUsageMetrics(ctx context.Context, text string) {
	if b.isStreamingTokens() {
		return
	}
	// A provider run off the loop reports its usage from there.
	b.onLoop(func() { b.reportUsage(ctx, text) })
}

// reportUsage reports text's characters through the processor, past the
// streaming-tokens gate, for the reply streamed token by token that is reported
// whole.
func (b *Base) reportUsage(ctx context.Context, text string) {
	b.Base.StartTTSUsageMetrics(ctx, text)
}

// streamedText gathers the text of a reply spoken token by token, whose usage
// is reported once, for the whole reply, when it ends, is interrupted or is
// canceled.
type streamedText struct {
	mu   sync.Mutex
	text string
}

func (s *streamedText) add(text string) {
	s.mu.Lock()
	s.text += text
	s.mu.Unlock()
}

// get returns the gathered text.
func (s *streamedText) get() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.text
}

// take returns the gathered text and starts over.
func (s *streamedText) take() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	t := s.text
	s.text = ""
	return t
}

// reportStreamedUsage reports the usage of the text streamed since the last
// report. The text is taken before the report goes out, so an interruption or
// cancel handled meanwhile does not report it again.
func (b *Base) reportStreamedUsage(ctx context.Context) {
	if text := b.streamed.take(); text != "" {
		b.reportUsage(ctx, text)
	}
}
