package observers

import (
	"context"
	"sync"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
)

// ServiceLatencyKind is which measurement of a service's own time a record
// carries.
type ServiceLatencyKind string

// The waits a service reports.
const (
	LatencyTTFB  ServiceLatencyKind = "ttfb"
	LatencyTTFA  ServiceLatencyKind = "ttfa"
	LatencyTTFAT ServiceLatencyKind = "ttfat"
)

// ServiceUsageKind is which kind of service consumed something.
type ServiceUsageKind string

// The kinds of service that report usage.
const (
	UsageSTT ServiceUsageKind = "stt"
	UsageLLM ServiceUsageKind = "llm"
	UsageTTS ServiceUsageKind = "tts"
)

// ServiceLatencyRecord is one measurement of how long a service took.
type ServiceLatencyRecord struct {
	// Kind is which wait was measured.
	Kind ServiceLatencyKind
	// Processor is the name of the processor that reported it.
	Processor string
	// Model is the model the processor was using, "" where it names none.
	Model string
	// Timestamp is the wall-clock time the measurement was observed at.
	Timestamp time.Time
	// Duration is the measurement itself.
	Duration time.Duration
	// TTFB is the time to first byte the measurement builds on, on the kinds
	// that report one. It is that same measurement rather than another one, so
	// do not add it to Duration.
	TTFB time.Duration
	// LeadingSilence is the silence at the head of the first audio, on the time
	// to first audible sample.
	LeadingSilence time.Duration
	// ThinkingTime is the time between a model's first output and its first
	// answer token, on the time to first answer token.
	ThinkingTime time.Duration
}

// ServiceUsageRecord is what one service consumed doing a piece of work.
//
// A field is set only where the kind of service reports it, so an LLM record
// carries token counts and a text-to-speech record carries characters. The
// counts a service may leave unreported are pointers, because a count nobody
// measured must not read as a measured zero to whoever is adding up a bill.
type ServiceUsageRecord struct {
	// Kind is which kind of service reported.
	Kind ServiceUsageKind
	// Processor is the name of the processor that reported it.
	Processor string
	// Model is the model the processor was using, "" where it names none.
	Model string
	// Timestamp is the wall-clock time the usage was observed at.
	Timestamp time.Time

	// AudioSeconds is the audio transcribed, for speech-to-text.
	AudioSeconds float64
	// Characters is the characters synthesized, for text-to-speech.
	Characters int

	// PromptTokens is the tokens in the prompt, for an LLM.
	PromptTokens int64
	// CompletionTokens is the tokens generated.
	CompletionTokens int64
	// TotalTokens is the tokens in the prompt and the completion together.
	TotalTokens int64
	// CacheReadTokens is the prompt tokens served from cache.
	CacheReadTokens *int64
	// CacheCreationTokens is the prompt tokens written to cache.
	CacheCreationTokens *int64
	// ReasoningTokens is the tokens spent reasoning before answering.
	ReasoningTokens *int64
	// InputAudioTokens is the audio tokens in the prompt.
	InputAudioTokens *int64
	// OutputAudioTokens is the audio tokens generated.
	OutputAudioTokens *int64
	// CacheReadAudioTokens is the audio prompt tokens served from cache.
	CacheReadAudioTokens *int64
	// InputTextTokens is the text tokens in the prompt, where the model reports
	// a per-modality breakdown.
	InputTextTokens *int64
	// OutputTextTokens is the text tokens generated, where the model reports a
	// per-modality breakdown.
	OutputTextTokens *int64
}

// The events a ServiceMetrics observer raises. Each handler runs as a task of its
// own (see package event):
//
//	event.On(&metrics.Registry, observers.EventServiceLatency,
//		func(ctx context.Context, r observers.ServiceLatencyRecord) { … })
const (
	// EventServiceLatency fires for each measurement of a service's own time,
	// with a ServiceLatencyRecord.
	EventServiceLatency = "on_service_latency"
	// EventServiceUsage fires for each report of what a service consumed, with a
	// ServiceUsageRecord.
	EventServiceUsage = "on_service_usage"
)

// ServiceMetricsConfig configures a ServiceMetrics observer.
type ServiceMetricsConfig struct {
	// Now reads the current time. Nil uses time.Now. Supplying one lets a test
	// place records without waiting.
	Now func() time.Time
}

// ServiceMetrics reports each metric a service publishes as its own record.
//
// Services report metrics as they finish a piece of work, and this observer
// turns each one into a record: what was measured, which processor and model
// reported it, and when. Nothing is summed, so a consumer groups the records by
// turn, session or model as it needs, and a session that ends abruptly still
// leaves behind everything that happened before it did. A turn that runs two
// inferences reports two records, and a consumer that wants a total groups them
// itself: summing here would lose the grain, and a total held in memory is lost
// with the process holding it.
//
// What a service made someone wait for is here; what it did with its own time is
// not. Processing time, text aggregation and end-of-turn predictions are all
// deliberately absent: aggregation already appears as a span in
// [LatencyBreakdown], and the other two describe how work was done rather than
// what it cost the person waiting.
//
// It raises EventServiceLatency and EventServiceUsage.
type ServiceMetrics struct {
	event.Registry

	cfg ServiceMetricsConfig

	mu sync.Mutex
}

// NewServiceMetrics builds a ServiceMetrics observer.
func NewServiceMetrics(cfg ServiceMetricsConfig) *ServiceMetrics {
	o := &ServiceMetrics{cfg: cfg}
	o.Register(EventServiceLatency, false)
	o.Register(EventServiceUsage, false)
	return o
}

// Cleanup waits for the event handlers still running. It implements
// processor.CleanupObserver.
func (o *ServiceMetrics) Cleanup(ctx context.Context) error {
	o.Registry.Cleanup(ctx)
	return nil
}

// ObserveEveryPush implements processor.EveryPushObserver: a frame's metrics are
// reported once, on its first push.
func (o *ServiceMetrics) ObserveEveryPush() bool { return false }

// now reads the clock the observer was configured with.
func (o *ServiceMetrics) now() time.Time {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.cfg.Now != nil {
		return o.cfg.Now()
	}
	return time.Now()
}

// OnPushFrame implements processor.Observer. It reports the metrics a frame
// carries.
//
// Metrics travel in one direction. A frame broadcast both ways would arrive as
// two frames, and would be reported twice.
func (o *ServiceMetrics) OnPushFrame(data processor.FramePushed) {
	f, ok := data.Frame.(*frames.MetricsFrame)
	if !ok {
		return
	}

	ctx := context.Background()
	for _, m := range f.Data {
		// Each record reads the clock when it is built.
		if r, ok := latencyRecord(m, o.now()); ok {
			o.Call(ctx, EventServiceLatency, o, r)
			continue
		}
		if r, ok := usageRecord(m, o.now()); ok {
			o.Call(ctx, EventServiceUsage, o, r)
		}
	}
}

// latencyRecord builds a record for a metric that measures time spent waiting,
// reporting false for one that measures something else.
func latencyRecord(m frames.MetricsData, at time.Time) (ServiceLatencyRecord, bool) {
	r := ServiceLatencyRecord{
		Processor: m.MetricsProcessor(),
		Model:     m.MetricsModel(),
		Timestamp: at,
	}
	switch m := m.(type) {
	case frames.TTFAMetricsData:
		r.Kind = LatencyTTFA
		r.Duration = m.TTFA
		r.TTFB = m.TTFB
		r.LeadingSilence = m.LeadingSilence
	case frames.TTFATMetricsData:
		r.Kind = LatencyTTFAT
		r.Duration = m.TTFAT
		r.TTFB = m.TTFB
		r.ThinkingTime = m.ThinkingTime
	case frames.TTFBMetricsData:
		r.Kind = LatencyTTFB
		r.Duration = m.Value
	default:
		return ServiceLatencyRecord{}, false
	}
	return r, true
}

// usageRecord builds a record for a metric that measures what was consumed,
// reporting false for one that measures something else.
func usageRecord(m frames.MetricsData, at time.Time) (ServiceUsageRecord, bool) {
	r := ServiceUsageRecord{
		Processor: m.MetricsProcessor(),
		Model:     m.MetricsModel(),
		Timestamp: at,
	}
	switch m := m.(type) {
	case frames.LLMUsageMetricsData:
		t := m.Value
		r.Kind = UsageLLM
		r.PromptTokens = t.PromptTokens
		r.CompletionTokens = t.CompletionTokens
		r.TotalTokens = t.TotalTokens
		r.CacheReadTokens = t.CacheReadTokens
		r.CacheCreationTokens = t.CacheCreationTokens
		r.ReasoningTokens = t.ReasoningTokens
		r.InputAudioTokens = t.InputAudioTokens
		r.OutputAudioTokens = t.OutputAudioTokens
		r.CacheReadAudioTokens = t.CacheReadAudioTokens
		r.InputTextTokens = t.InputTextTokens
		r.OutputTextTokens = t.OutputTextTokens
	case frames.STTUsageMetricsData:
		r.Kind = UsageSTT
		r.AudioSeconds = m.Value.AudioSeconds
	case frames.TTSUsageMetricsData:
		r.Kind = UsageTTS
		r.Characters = m.Value
	default:
		return ServiceUsageRecord{}, false
	}
	return r, true
}

// Compile-time interface checks.
var (
	_ processor.Observer        = (*ServiceMetrics)(nil)
	_ processor.CleanupObserver = (*ServiceMetrics)(nil)
)
