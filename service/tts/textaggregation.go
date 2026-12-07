package tts

import (
	"context"
	"sync"

	"github.com/gojargo/jargo/frames"
)

// textAggregationMetrics records whether the service has started timing how long
// grouping text into sentences takes: from a model's first token to the
// sentence it completes, which is the delay before synthesis of that sentence
// can start at all. The time itself is taken by the processor's metrics
// collector.
type textAggregationMetrics struct {
	mu      sync.Mutex
	started bool
}

// tokenSpacing records whether anything but whitespace has been sent on the
// current context. It only matters when tokens are streamed: it is what tells
// the whitespace at the start of a context, which attaches to nothing, from the
// whitespace between two words, which is what holds them apart.
type tokenSpacing struct {
	mu   sync.Mutex
	sent bool
}

// sentNonWhitespace reports whether a unit carrying more than whitespace has
// been sent on the context being spoken.
func (b *Base) sentNonWhitespace() bool {
	b.tokens.mu.Lock()
	defer b.tokens.mu.Unlock()
	return b.tokens.sent
}

// setSentNonWhitespace records, or forgets, that the context being spoken has
// carried more than whitespace. It is forgotten when the turn ends and when an
// interruption drops it, so the next context starts its own leading whitespace
// afresh.
func (b *Base) setSentNonWhitespace(v bool) {
	b.tokens.mu.Lock()
	b.tokens.sent = v
	b.tokens.mu.Unlock()
}

// isStreamingTokens reports whether the service passes text straight through as
// it arrives rather than grouping it into sentences. Per-token aggregation time
// is not a meaningful measurement, so it is not taken.
func (b *Base) isStreamingTokens() bool {
	return b.aggregator != nil && b.aggregator.Type() == frames.TextTypeToken
}

// IsStreamingTokens reports whether the service passes text straight through
// as it arrives rather than grouping it into sentences, for a provider that
// sends a turn's text differently in that mode.
func (b *Base) IsStreamingTokens() bool { return b.isStreamingTokens() }

// StartTextAggregationMetrics starts the clock, unless it is already running or
// the service streams tokens. Text keeps arriving while a sentence is being
// waited for, and the measurement runs from the first of it, not the most
// recent: it is started once per response. Per-token aggregation time is not a
// meaningful measurement, so it is not taken when streaming tokens.
func (b *Base) StartTextAggregationMetrics() {
	if b.isStreamingTokens() {
		return
	}
	b.textAgg.mu.Lock()
	if b.textAgg.started {
		b.textAgg.mu.Unlock()
		return
	}
	b.textAgg.started = true
	b.textAgg.mu.Unlock()
	b.Base.StartTextAggregationMetrics()
}

// StopTextAggregationMetrics stops the clock and reports what it measured, and
// lets the next text start it again. It reports nothing when the clock was not
// running, so it is safe to call again at the end of a response after the first
// sentence already stopped it.
func (b *Base) StopTextAggregationMetrics(ctx context.Context) {
	b.resetTextAggregationMetrics()
	b.Base.StopTextAggregationMetrics(ctx)
}

// resetTextAggregationMetrics lets the next text start the clock again.
func (b *Base) resetTextAggregationMetrics() {
	b.textAgg.mu.Lock()
	b.textAgg.started = false
	b.textAgg.mu.Unlock()
}
