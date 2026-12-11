package processor

import (
	"context"
	"log/slog"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/gojargo/jargo/audio/onset"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/tasks"
)

// ttfaMaxBuffer is how much audio a TTFA measurement scans for a speech onset
// before giving up, which bounds the memory a response of long or endless
// silence can hold.
const ttfaMaxBuffer = 3 * time.Second

// MetricsCollector is what a processor measures with. FrameProcessorMetrics is
// the collector every processor has unless it is given another (see
// WithMetrics). A collector that measures differently, for example one that
// also reports each measurement to a monitoring service, embeds
// *FrameProcessorMetrics and overrides the methods it changes, calling the
// embedded ones for the measurement itself.
//
// The processor sets its collector up when it is set up and cleans it up when
// it is cleaned up, so a collector can run tasks of its own between the two.
type MetricsCollector interface {
	// Setup prepares the collector, with the task manager of the processor's
	// session for any task it runs.
	Setup(ctx context.Context, tm *tasks.Manager) error
	// Cleanup releases what Setup acquired.
	Cleanup(ctx context.Context) error

	// TTFB is the last time to first byte measured, or the time elapsed so far
	// in a measurement still running, and false when none has been started.
	TTFB() (time.Duration, bool)
	// SetCoreMetricsData sets the processor and model every measurement is
	// attributed to.
	SetCoreMetricsData(data frames.BaseMetricsData)
	// SetProcessorName attributes every measurement to the named processor,
	// with no model.
	SetProcessorName(name string)
	// CoreMetricsData is the processor and model measurements are attributed
	// to.
	CoreMetricsData() frames.BaseMetricsData

	// StartTTFBMetrics starts a time-to-first-byte measurement.
	StartTTFBMetrics(start time.Time, reportOnlyInitialTTFB bool)
	// CancelTTFBMetrics drops the running time-to-first-byte measurement.
	CancelTTFBMetrics()
	// StopTTFBMetrics ends the time-to-first-byte measurement and returns it.
	StopTTFBMetrics(end time.Time) *frames.MetricsFrame
	// ProcessTTFAMetrics scans output audio for the first audible sample.
	ProcessTTFAMetrics(audio []byte, sampleRate, numChannels int) *frames.MetricsFrame
	// StopTTFATMetrics ends the time-to-first-answer-token measurement.
	StopTTFATMetrics(end time.Time) *frames.MetricsFrame
	// StartProcessingMetrics starts a processing-time measurement.
	StartProcessingMetrics(start time.Time)
	// StopProcessingMetrics ends the processing-time measurement.
	StopProcessingMetrics(end time.Time) *frames.MetricsFrame
	// StartLLMUsageMetrics returns the tokens an LLM used, as a measurement.
	StartLLMUsageMetrics(tokens frames.LLMTokenUsage) *frames.MetricsFrame
	// StartSTTUsageMetrics returns the audio an STT service was given.
	StartSTTUsageMetrics(usage frames.STTUsage) *frames.MetricsFrame
	// StartTTSUsageMetrics returns the characters a TTS service synthesized.
	StartTTSUsageMetrics(text string) *frames.MetricsFrame
	// StartTextAggregationMetrics starts a text-aggregation measurement.
	StartTextAggregationMetrics()
	// StopTextAggregationMetrics ends the text-aggregation measurement.
	StopTextAggregationMetrics() *frames.MetricsFrame
}

// FrameProcessorMetrics measures what a processor does: its time to first
// byte, first audible sample and first answer token, its processing and text
// aggregation times, and its usage. Each measurement it completes comes back as
// a MetricsFrame for the processor to push.
//
// Every processor owns a collector, this one unless it is given another (see
// WithMetrics), and reaches it through the measuring methods of its Base, which
// only measure when the processor can generate metrics and the pipeline asked
// for them.
type FrameProcessorMetrics struct {
	// mu guards the clocks: a service may stop a measurement from the task
	// reading its provider while its frame path starts the next one.
	mu   sync.Mutex
	core frames.BaseMetricsData

	startTTFB            time.Time
	startProcessing      time.Time
	startTextAggregation time.Time
	lastTTFB             time.Duration
	shouldReportTTFB     bool

	ttfaActive bool
	ttfaBuffer []byte

	ttfatActive bool
	startTTFAT  time.Time
}

// NewFrameProcessorMetrics builds a FrameProcessorMetrics with no measurement
// running.
func NewFrameProcessorMetrics() *FrameProcessorMetrics {
	return &FrameProcessorMetrics{shouldReportTTFB: true}
}

// Setup implements MetricsCollector. FrameProcessorMetrics runs no task of its
// own, so there is nothing to prepare.
func (m *FrameProcessorMetrics) Setup(context.Context, *tasks.Manager) error { return nil }

// Cleanup implements MetricsCollector. There is nothing to release.
func (m *FrameProcessorMetrics) Cleanup(context.Context) error { return nil }

// ShouldReportTTFB reports whether the next time-to-first-byte measurement
// started will be reported: false once the only measurement asked for has been
// started. A collector embedding FrameProcessorMetrics reads it before starting
// one, since starting it is what clears it.
func (m *FrameProcessorMetrics) ShouldReportTTFB() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.shouldReportTTFB
}

// TTFB is the last time to first byte measured, or the time elapsed so far in
// a measurement still running, and false when none has been started.
func (m *FrameProcessorMetrics) TTFB() (time.Duration, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.lastTTFB > 0 {
		return m.lastTTFB, true
	}
	if !m.startTTFB.IsZero() {
		return time.Since(m.startTTFB), true
	}
	return 0, false
}

// TTFBStarted reports whether a time-to-first-byte measurement is running.
func (m *FrameProcessorMetrics) TTFBStarted() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return !m.startTTFB.IsZero()
}

// SetCoreMetricsData sets the processor and model every measurement is
// attributed to.
func (m *FrameProcessorMetrics) SetCoreMetricsData(data frames.BaseMetricsData) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.core = data
}

// SetProcessorName attributes every measurement to the named processor, with
// no model.
func (m *FrameProcessorMetrics) SetProcessorName(name string) {
	m.SetCoreMetricsData(frames.BaseMetricsData{Processor: name})
}

// CoreMetricsData is the processor and model measurements are attributed to.
func (m *FrameProcessorMetrics) CoreMetricsData() frames.BaseMetricsData {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.core
}

// orNow is t, or the current time when t is zero.
func orNow(t time.Time) time.Time {
	if t.IsZero() {
		return time.Now()
	}
	return t
}

// StartTTFBMetrics starts a time-to-first-byte measurement at start, or now
// when start is zero. With reportOnlyInitialTTFB, the first measurement is the
// only one ever started.
//
// Starting a request also drops a time-to-first-answer-token measurement the
// previous one left armed, so a response interrupted before its answer does not
// leak into the next.
func (m *FrameProcessorMetrics) StartTTFBMetrics(start time.Time, reportOnlyInitialTTFB bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ttfatActive = false
	m.startTTFAT = time.Time{}
	if m.shouldReportTTFB {
		m.startTTFB = orNow(start)
		m.lastTTFB = 0
		m.shouldReportTTFB = !reportOnlyInitialTTFB
	}
}

// CancelTTFBMetrics drops the running time-to-first-byte measurement, for a
// request whose response never came: there is no interval to report, and
// leaving it open would measure the next unrelated output against it.
func (m *FrameProcessorMetrics) CancelTTFBMetrics() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.startTTFB = time.Time{}
}

// StopTTFBMetrics ends the time-to-first-byte measurement at end, or now when
// end is zero, and returns it. It returns nil when nothing is being measured,
// so only the first call per measurement counts and a service may call it from
// every branch that handles output.
//
// TTFB ends at the first output of any kind, a model's reasoning included.
// Events that only acknowledge the request carry no output and must not stop
// it, or it measures the connection rather than the response. Output that
// predates the start of the measurement is not reported.
//
// Recording the first byte arms the time to first audible sample and the time
// to first answer token, both measured from the same request.
func (m *FrameProcessorMetrics) StopTTFBMetrics(end time.Time) *frames.MetricsFrame {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.startTTFB.IsZero() {
		return nil
	}
	end = orNow(end)
	if end.Before(m.startTTFB) {
		slog.Warn("TTFB not reported: output predates the start of the measurement",
			"processor", m.core.Processor, "by", m.startTTFB.Sub(end))
		m.startTTFB = time.Time{}
		return nil
	}
	m.lastTTFB = end.Sub(m.startTTFB)
	slog.Debug("TTFB", "processor", m.core.Processor, "ttfb", m.lastTTFB)
	ttfb := frames.TTFBMetricsData{BaseMetricsData: m.core, Value: m.lastTTFB}
	m.ttfaActive = true
	m.ttfaBuffer = nil
	m.ttfatActive = true
	m.startTTFAT = m.startTTFB
	m.startTTFB = time.Time{}
	return frames.NewMetricsFrame(ttfb)
}

// ProcessTTFAMetrics scans a chunk of output audio for the start of speech, and
// returns the time to first audible sample once it is found: the TTFB plus the
// silence ahead of the speech. The leading silence may span several chunks, so
// the audio is held across calls until the onset is confirmed, or until a
// bounded amount held none. It returns nil until then, and after, until the
// next TTFB arms it again.
func (m *FrameProcessorMetrics) ProcessTTFAMetrics(audio []byte, sampleRate, numChannels int) *frames.MetricsFrame {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.ttfaActive || sampleRate <= 0 {
		return nil
	}
	m.ttfaBuffer = append(m.ttfaBuffer, audio...)
	idx := onset.Detect(m.ttfaBuffer, sampleRate, numChannels)
	if idx < 0 {
		maxBytes := int(ttfaMaxBuffer.Seconds()) * sampleRate * max(numChannels, 1) * 2
		if len(m.ttfaBuffer) >= maxBytes {
			slog.Debug("TTFA: no onset within the audio scanned; not reporting",
				"processor", m.core.Processor, "scanned", ttfaMaxBuffer)
			m.ttfaActive = false
			m.ttfaBuffer = nil
		}
		return nil
	}
	silence := time.Duration(float64(idx) / float64(sampleRate) * float64(time.Second))
	value := m.lastTTFB + silence
	slog.Debug("TTFA", "processor", m.core.Processor, "ttfa", value, "leading_silence", silence)
	ttfa := frames.TTFAMetricsData{BaseMetricsData: m.core, TTFA: value, TTFB: m.lastTTFB, LeadingSilence: silence}
	m.ttfaActive = false
	m.ttfaBuffer = nil
	return frames.NewMetricsFrame(ttfa)
}

// StopTTFATMetrics ends the time-to-first-answer-token measurement at end, or
// now when end is zero, and returns it with the TTFB and the thinking time
// between them. It measures from the request the TTFB was measured from, so a
// model's reasoning falls between the two. It returns nil unless a TTFB armed
// it, so only the first call per response counts.
func (m *FrameProcessorMetrics) StopTTFATMetrics(end time.Time) *frames.MetricsFrame {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.ttfatActive || m.startTTFAT.IsZero() {
		return nil
	}
	value := orNow(end).Sub(m.startTTFAT)
	thinking := value - m.lastTTFB
	slog.Debug("TTFAT", "processor", m.core.Processor, "ttfat", value, "thinking", thinking)
	ttfat := frames.TTFATMetricsData{BaseMetricsData: m.core, TTFAT: value, TTFB: m.lastTTFB, ThinkingTime: thinking}
	m.ttfatActive = false
	m.startTTFAT = time.Time{}
	return frames.NewMetricsFrame(ttfat)
}

// StartProcessingMetrics starts a processing-time measurement at start, or now
// when start is zero.
func (m *FrameProcessorMetrics) StartProcessingMetrics(start time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.startProcessing = orNow(start)
}

// StopProcessingMetrics ends the processing-time measurement at end, or now
// when end is zero, and returns it. It returns nil when nothing is being
// measured.
func (m *FrameProcessorMetrics) StopProcessingMetrics(end time.Time) *frames.MetricsFrame {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.startProcessing.IsZero() {
		return nil
	}
	value := orNow(end).Sub(m.startProcessing)
	slog.Debug("processing time", "processor", m.core.Processor, "value", value)
	m.startProcessing = time.Time{}
	return frames.NewMetricsFrame(frames.ProcessingMetricsData{BaseMetricsData: m.core, Value: value})
}

// StartLLMUsageMetrics returns the tokens an LLM used, as a measurement.
func (m *FrameProcessorMetrics) StartLLMUsageMetrics(tokens frames.LLMTokenUsage) *frames.MetricsFrame {
	core := m.CoreMetricsData()
	slog.Debug("LLM usage", "processor", core.Processor,
		"prompt_tokens", tokens.PromptTokens, "completion_tokens", tokens.CompletionTokens)
	return frames.NewMetricsFrame(frames.LLMUsageMetricsData{BaseMetricsData: core, Value: tokens})
}

// StartSTTUsageMetrics returns the audio an STT service was given, as a
// measurement.
func (m *FrameProcessorMetrics) StartSTTUsageMetrics(usage frames.STTUsage) *frames.MetricsFrame {
	core := m.CoreMetricsData()
	slog.Debug("STT usage", "processor", core.Processor, "audio_seconds", usage.AudioSeconds)
	return frames.NewMetricsFrame(frames.STTUsageMetricsData{BaseMetricsData: core, Value: usage})
}

// StartTTSUsageMetrics returns the characters a TTS service synthesized, as a
// measurement. Characters are counted as runes, so accented text is not counted
// twice.
func (m *FrameProcessorMetrics) StartTTSUsageMetrics(text string) *frames.MetricsFrame {
	core := m.CoreMetricsData()
	characters := utf8.RuneCountInString(text)
	slog.Debug("TTS usage", "processor", core.Processor, "characters", characters)
	return frames.NewMetricsFrame(frames.TTSUsageMetricsData{BaseMetricsData: core, Value: characters})
}

// StartTextAggregationMetrics starts a text-aggregation measurement now.
func (m *FrameProcessorMetrics) StartTextAggregationMetrics() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.startTextAggregation = time.Now()
}

// StopTextAggregationMetrics ends the text-aggregation measurement and returns
// it. It returns nil when nothing is being measured.
func (m *FrameProcessorMetrics) StopTextAggregationMetrics() *frames.MetricsFrame {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.startTextAggregation.IsZero() {
		return nil
	}
	value := time.Since(m.startTextAggregation)
	slog.Debug("text aggregation time", "processor", m.core.Processor, "value", value)
	m.startTextAggregation = time.Time{}
	return frames.NewMetricsFrame(frames.TextAggregationMetricsData{BaseMetricsData: m.core, Value: value})
}

// WithMetrics gives the processor m to measure with, in place of a
// FrameProcessorMetrics of its own.
func WithMetrics(m MetricsCollector) Option {
	return func(b *Base) { b.metrics = m }
}

// Metrics is the collector the processor measures with.
func (b *Base) Metrics() MetricsCollector { return b.metrics }

// measures reports whether the processor reports timing metrics: it can
// generate them, and the pipeline asked for them.
func (b *Base) measures() bool { return b.self.CanGenerateMetrics() && b.MetricsEnabled() }

// measuresUsage reports whether the processor reports usage metrics.
func (b *Base) measuresUsage() bool { return b.self.CanGenerateMetrics() && b.UsageMetricsEnabled() }

// pushMetrics pushes a completed measurement downstream, when there is one.
func (b *Base) pushMetrics(ctx context.Context, f *frames.MetricsFrame) {
	if f != nil {
		_ = b.self.PushFrame(ctx, f, Downstream)
	}
}

// SetCoreMetricsData sets the processor and model this processor's
// measurements are attributed to.
func (b *Base) SetCoreMetricsData(data frames.BaseMetricsData) { b.metrics.SetCoreMetricsData(data) }

// StartTTFBMetrics starts a time-to-first-byte measurement at start, or now
// when start is zero. See FrameProcessorMetrics.StartTTFBMetrics.
func (b *Base) StartTTFBMetrics(start time.Time) {
	if b.measures() {
		b.metrics.StartTTFBMetrics(start, b.ReportOnlyInitialTTFB())
	}
}

// CancelTTFBMetrics drops the running time-to-first-byte measurement. See
// FrameProcessorMetrics.CancelTTFBMetrics.
func (b *Base) CancelTTFBMetrics() {
	if b.measures() {
		b.metrics.CancelTTFBMetrics()
	}
}

// StopTTFBMetrics ends the time-to-first-byte measurement at end, or now when
// end is zero, and pushes it. See FrameProcessorMetrics.StopTTFBMetrics.
func (b *Base) StopTTFBMetrics(ctx context.Context, end time.Time) {
	if b.measures() {
		b.pushMetrics(ctx, b.metrics.StopTTFBMetrics(end))
	}
}

// ProcessTTFAMetrics scans a chunk of output audio for the start of speech, and
// pushes the time to first audible sample once it is found. See
// FrameProcessorMetrics.ProcessTTFAMetrics.
func (b *Base) ProcessTTFAMetrics(ctx context.Context, f *frames.TTSAudioRawFrame) {
	if b.measures() {
		b.pushMetrics(ctx, b.metrics.ProcessTTFAMetrics(f.Audio, f.SampleRate, f.NumChannels))
	}
}

// StopTTFATMetrics ends the time-to-first-answer-token measurement at end, or
// now when end is zero, and pushes it. See FrameProcessorMetrics.StopTTFATMetrics.
func (b *Base) StopTTFATMetrics(ctx context.Context, end time.Time) {
	if b.measures() {
		b.pushMetrics(ctx, b.metrics.StopTTFATMetrics(end))
	}
}

// StartProcessingMetrics starts a processing-time measurement at start, or now
// when start is zero.
func (b *Base) StartProcessingMetrics(start time.Time) {
	if b.measures() {
		b.metrics.StartProcessingMetrics(start)
	}
}

// StopProcessingMetrics ends the processing-time measurement at end, or now
// when end is zero, and pushes it.
func (b *Base) StopProcessingMetrics(ctx context.Context, end time.Time) {
	if b.measures() {
		b.pushMetrics(ctx, b.metrics.StopProcessingMetrics(end))
	}
}

// StartLLMUsageMetrics pushes the tokens an LLM used, when usage metrics are
// enabled.
func (b *Base) StartLLMUsageMetrics(ctx context.Context, tokens frames.LLMTokenUsage) {
	if b.measuresUsage() {
		b.pushMetrics(ctx, b.metrics.StartLLMUsageMetrics(tokens))
	}
}

// StartSTTUsageMetrics pushes the audio an STT service was given, when usage
// metrics are enabled.
func (b *Base) StartSTTUsageMetrics(ctx context.Context, usage frames.STTUsage) {
	if b.measuresUsage() {
		b.pushMetrics(ctx, b.metrics.StartSTTUsageMetrics(usage))
	}
}

// StartTTSUsageMetrics pushes the characters a TTS service synthesized, when
// usage metrics are enabled.
func (b *Base) StartTTSUsageMetrics(ctx context.Context, text string) {
	if b.measuresUsage() {
		b.pushMetrics(ctx, b.metrics.StartTTSUsageMetrics(text))
	}
}

// StartTextAggregationMetrics starts a text-aggregation measurement now.
func (b *Base) StartTextAggregationMetrics() {
	if b.measures() {
		b.metrics.StartTextAggregationMetrics()
	}
}

// StopTextAggregationMetrics ends the text-aggregation measurement and pushes
// it.
func (b *Base) StopTextAggregationMetrics(ctx context.Context) {
	if b.measures() {
		b.pushMetrics(ctx, b.metrics.StopTextAggregationMetrics())
	}
}

// metricsStops is the part of a processor StopAllMetrics stops through, so that
// a processor overriding one of them (a TTS service keeping its own record of
// the text aggregation it started) has its override called.
type metricsStops interface {
	StopTTFBMetrics(ctx context.Context, end time.Time)
	StopProcessingMetrics(ctx context.Context, end time.Time)
	StopTextAggregationMetrics(ctx context.Context)
}

// StopAllMetrics stops and pushes every measurement running: the time to first
// byte, the processing time and the text aggregation time. A processor's
// pipeline calls it on an interruption, since what they measure will never
// finish. Each is stopped through the processor itself, so its overrides apply.
func (b *Base) StopAllMetrics(ctx context.Context) {
	var stops metricsStops = b
	if s, ok := b.self.(metricsStops); ok {
		stops = s
	}
	stops.StopTTFBMetrics(ctx, time.Time{})
	stops.StopProcessingMetrics(ctx, time.Time{})
	stops.StopTextAggregationMetrics(ctx)
}

var _ MetricsCollector = (*FrameProcessorMetrics)(nil)
