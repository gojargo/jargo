package observers

import (
	"encoding/json"
	"time"

	"github.com/gojargo/jargo/errclass"
)

// The records the observers report are serialized the way their upstream
// models are: snake_case keys in declaration order, times as Unix timestamps in
// seconds, durations in seconds, and null for whatever the record leaves unset.

// unixSeconds is t as a Unix timestamp in seconds, nil for the zero time.
func unixSeconds(t time.Time) *float64 {
	if t.IsZero() {
		return nil
	}
	s := float64(t.UnixNano()) / float64(time.Second)
	return &s
}

// optional is s, nil when it is empty.
func optional(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// secondsOf is d in seconds.
func secondsOf(d time.Duration) *float64 {
	s := d.Seconds()
	return &s
}

// MarshalJSON writes the event as its upstream model serializes.
func (e FunctionCallEvent) MarshalJSON() ([]byte, error) {
	var arguments json.RawMessage
	if len(e.Arguments) > 0 {
		arguments = e.Arguments
	}
	return json.Marshal(struct {
		Kind         FunctionCallEventKind `json:"kind"`
		FunctionName string                `json:"function_name"`
		ToolCallID   string                `json:"tool_call_id"`
		Timestamp    *float64              `json:"timestamp"`
		GroupID      *string               `json:"group_id"`
		Blocking     *bool                 `json:"blocking"`
		Arguments    json.RawMessage       `json:"arguments"`
		StartedAt    *float64              `json:"started_at"`
		InProgressAt *float64              `json:"in_progress_at"`
		Result       *string               `json:"result"`
		Error        *string               `json:"error"`
	}{
		Kind:         e.Kind,
		FunctionName: e.FunctionName,
		ToolCallID:   e.ToolCallID,
		Timestamp:    unixSeconds(e.Timestamp),
		GroupID:      optional(e.GroupID),
		Blocking:     e.Blocking,
		Arguments:    arguments,
		StartedAt:    unixSeconds(e.StartedAt),
		InProgressAt: unixSeconds(e.InProgressAt),
		Result:       optional(e.Result),
		Error:        optional(e.Error),
	})
}

// MarshalJSON writes the event as its upstream model serializes.
func (e SpeechEvent) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Kind      SpeechEventKind `json:"kind"`
		Timestamp *float64        `json:"timestamp"`
		StartedAt *float64        `json:"started_at"`
	}{
		Kind:      e.Kind,
		Timestamp: unixSeconds(e.Timestamp),
		StartedAt: unixSeconds(e.StartedAt),
	})
}

// MarshalJSON writes the event as its upstream model serializes.
func (e ErrorEvent) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Message         string            `json:"message"`
		Category        errclass.Category `json:"category"`
		ExceptionType   *string           `json:"exception_type"`
		Processor       string            `json:"processor"`
		ProcessorUsable bool              `json:"processor_usable"`
		Timestamp       *float64          `json:"timestamp"`
	}{
		Message:         e.Message,
		Category:        e.Category,
		ExceptionType:   optional(e.ExceptionType),
		Processor:       e.Processor,
		ProcessorUsable: e.ProcessorUsable,
		Timestamp:       unixSeconds(e.Timestamp),
	})
}

// MarshalJSON writes the record as its upstream model serializes. The time to
// first byte is set on the kinds that build on one, the leading silence on the
// time to first audible sample, and the thinking time on the time to first
// answer token.
func (r ServiceLatencyRecord) MarshalJSON() ([]byte, error) {
	out := struct {
		Kind           ServiceLatencyKind `json:"kind"`
		Processor      string             `json:"processor"`
		Model          *string            `json:"model"`
		Timestamp      *float64           `json:"timestamp"`
		Seconds        *float64           `json:"seconds"`
		TTFB           *float64           `json:"ttfb_secs"`
		LeadingSilence *float64           `json:"leading_silence_secs"`
		ThinkingTime   *float64           `json:"thinking_time_secs"`
	}{
		Kind:      r.Kind,
		Processor: r.Processor,
		Model:     optional(r.Model),
		Timestamp: unixSeconds(r.Timestamp),
		Seconds:   secondsOf(r.Duration),
	}
	switch r.Kind {
	case LatencyTTFA:
		out.TTFB = secondsOf(r.TTFB)
		out.LeadingSilence = secondsOf(r.LeadingSilence)
	case LatencyTTFAT:
		out.TTFB = secondsOf(r.TTFB)
		out.ThinkingTime = secondsOf(r.ThinkingTime)
	case LatencyTTFB:
	}
	return json.Marshal(out)
}

// MarshalJSON writes the record as its upstream model serializes. A count is
// set only on the kind of service that reports it, and an optional count only
// where the service reported it.
func (r ServiceUsageRecord) MarshalJSON() ([]byte, error) {
	out := struct {
		Kind                 ServiceUsageKind `json:"kind"`
		Processor            string           `json:"processor"`
		Model                *string          `json:"model"`
		Timestamp            *float64         `json:"timestamp"`
		AudioSeconds         *float64         `json:"audio_seconds"`
		Characters           *int             `json:"characters"`
		PromptTokens         *int64           `json:"prompt_tokens"`
		CompletionTokens     *int64           `json:"completion_tokens"`
		TotalTokens          *int64           `json:"total_tokens"`
		CacheReadTokens      *int64           `json:"cache_read_input_tokens"`
		CacheCreationTokens  *int64           `json:"cache_creation_input_tokens"`
		ReasoningTokens      *int64           `json:"reasoning_tokens"`
		InputAudioTokens     *int64           `json:"input_audio_tokens"`
		OutputAudioTokens    *int64           `json:"output_audio_tokens"`
		CacheReadAudioTokens *int64           `json:"cache_read_input_audio_tokens"`
		InputTextTokens      *int64           `json:"input_text_tokens"`
		OutputTextTokens     *int64           `json:"output_text_tokens"`
	}{
		Kind:      r.Kind,
		Processor: r.Processor,
		Model:     optional(r.Model),
		Timestamp: unixSeconds(r.Timestamp),
	}
	switch r.Kind {
	case UsageSTT:
		out.AudioSeconds = &r.AudioSeconds
	case UsageTTS:
		out.Characters = &r.Characters
	case UsageLLM:
		out.PromptTokens = &r.PromptTokens
		out.CompletionTokens = &r.CompletionTokens
		out.TotalTokens = &r.TotalTokens
		out.CacheReadTokens = r.CacheReadTokens
		out.CacheCreationTokens = r.CacheCreationTokens
		out.ReasoningTokens = r.ReasoningTokens
		out.InputAudioTokens = r.InputAudioTokens
		out.OutputAudioTokens = r.OutputAudioTokens
		out.CacheReadAudioTokens = r.CacheReadAudioTokens
		out.InputTextTokens = r.InputTextTokens
		out.OutputTextTokens = r.OutputTextTokens
	}
	return json.Marshal(out)
}
