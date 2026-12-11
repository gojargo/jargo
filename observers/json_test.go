package observers_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/observers"
)

// at is a moment whose Unix timestamp in seconds is exact in a float.
//
//nolint:gochecknoglobals // a fixed moment the records are dated at
var at = time.Unix(1_757_764_800, 500_000_000)

// marshaled is v serialized, failing the test when it does not serialize.
func marshaled(t *testing.T, v any) string {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return string(data)
}

// TestFunctionCallEventSerializesAsUpstream pins the keys, their order, the
// timestamps in seconds and the nulls for what a moment leaves unset.
func TestFunctionCallEventSerializesAsUpstream(t *testing.T) {
	started := observers.FunctionCallEvent{
		Kind:         observers.FunctionCallStarted,
		FunctionName: "get_weather",
		ToolCallID:   "call_1",
		Timestamp:    at,
		Arguments:    json.RawMessage(`{"city":"SF"}`),
	}
	want := `{"kind":"function_call_started","function_name":"get_weather","tool_call_id":"call_1",` +
		`"timestamp":1757764800.5,"group_id":null,"blocking":null,"arguments":{"city":"SF"},` +
		`"started_at":null,"in_progress_at":null,"result":null,"error":null}`
	if got := marshaled(t, started); got != want {
		t.Errorf("started =\n%s\nwant\n%s", got, want)
	}

	blocking := true
	inProgress := observers.FunctionCallEvent{
		Kind:         observers.FunctionCallInProgress,
		FunctionName: "get_weather",
		ToolCallID:   "call_1",
		Timestamp:    at.Add(time.Second),
		GroupID:      "group_1",
		Blocking:     &blocking,
		StartedAt:    at,
	}
	want = `{"kind":"function_call_in_progress","function_name":"get_weather","tool_call_id":"call_1",` +
		`"timestamp":1757764801.5,"group_id":"group_1","blocking":true,"arguments":null,` +
		`"started_at":1757764800.5,"in_progress_at":null,"result":null,"error":null}`
	if got := marshaled(t, inProgress); got != want {
		t.Errorf("in progress =\n%s\nwant\n%s", got, want)
	}
}

// TestSpeechEventSerializesAsUpstream pins a moment that opens a stretch and
// one that closes it.
func TestSpeechEventSerializesAsUpstream(t *testing.T) {
	opened := observers.SpeechEvent{Kind: observers.BotSpeechStarted, Timestamp: at}
	if got, want := marshaled(t, opened),
		`{"kind":"bot_speech_started","timestamp":1757764800.5,"started_at":null}`; got != want {
		t.Errorf("opened = %s, want %s", got, want)
	}
	closed := observers.SpeechEvent{Kind: observers.BotSpeechStopped, Timestamp: at.Add(time.Second), StartedAt: at}
	if got, want := marshaled(t, closed),
		`{"kind":"bot_speech_stopped","timestamp":1757764801.5,"started_at":1757764800.5}`; got != want {
		t.Errorf("closed = %s, want %s", got, want)
	}
}

// TestErrorEventSerializesAsUpstream pins a failure no error caused, whose
// exception type is null.
func TestErrorEventSerializesAsUpstream(t *testing.T) {
	e := observers.ErrorEvent{
		Message:         "failed",
		Category:        errclass.Server,
		Processor:       "llm",
		ProcessorUsable: true,
		Timestamp:       at,
	}
	want := `{"message":"failed","category":"server","exception_type":null,"processor":"llm",` +
		`"processor_usable":true,"timestamp":1757764800.5}`
	if got := marshaled(t, e); got != want {
		t.Errorf("error =\n%s\nwant\n%s", got, want)
	}
}

// TestServiceLatencyRecordSerializesAsUpstream pins the durations in seconds,
// and the parts a kind does not carry left null.
func TestServiceLatencyRecordSerializesAsUpstream(t *testing.T) {
	ttfb := observers.ServiceLatencyRecord{
		Kind:      observers.LatencyTTFB,
		Processor: "llm",
		Timestamp: at,
		Duration:  250 * time.Millisecond,
	}
	want := `{"kind":"ttfb","processor":"llm","model":null,"timestamp":1757764800.5,"seconds":0.25,` +
		`"ttfb_secs":null,"leading_silence_secs":null,"thinking_time_secs":null}`
	if got := marshaled(t, ttfb); got != want {
		t.Errorf("ttfb =\n%s\nwant\n%s", got, want)
	}

	ttfa := observers.ServiceLatencyRecord{
		Kind:           observers.LatencyTTFA,
		Processor:      "tts",
		Model:          "sonic",
		Timestamp:      at,
		Duration:       500 * time.Millisecond,
		TTFB:           250 * time.Millisecond,
		LeadingSilence: 250 * time.Millisecond,
	}
	want = `{"kind":"ttfa","processor":"tts","model":"sonic","timestamp":1757764800.5,"seconds":0.5,` +
		`"ttfb_secs":0.25,"leading_silence_secs":0.25,"thinking_time_secs":null}`
	if got := marshaled(t, ttfa); got != want {
		t.Errorf("ttfa =\n%s\nwant\n%s", got, want)
	}
}

// TestServiceUsageRecordSerializesAsUpstream pins a count set only on the kind
// of service that reports it.
func TestServiceUsageRecordSerializesAsUpstream(t *testing.T) {
	tts := observers.ServiceUsageRecord{
		Kind:       observers.UsageTTS,
		Processor:  "tts",
		Timestamp:  at,
		Characters: 42,
	}
	want := `{"kind":"tts","processor":"tts","model":null,"timestamp":1757764800.5,"audio_seconds":null,` +
		`"characters":42,"prompt_tokens":null,"completion_tokens":null,"total_tokens":null,` +
		`"cache_read_input_tokens":null,"cache_creation_input_tokens":null,"reasoning_tokens":null,` +
		`"input_audio_tokens":null,"output_audio_tokens":null,"cache_read_input_audio_tokens":null,` +
		`"input_text_tokens":null,"output_text_tokens":null}`
	if got := marshaled(t, tts); got != want {
		t.Errorf("tts =\n%s\nwant\n%s", got, want)
	}

	cached := int64(3)
	llm := observers.ServiceUsageRecord{
		Kind:             observers.UsageLLM,
		Processor:        "llm",
		Timestamp:        at,
		PromptTokens:     10,
		CompletionTokens: 5,
		TotalTokens:      15,
		CacheReadTokens:  &cached,
	}
	want = `{"kind":"llm","processor":"llm","model":null,"timestamp":1757764800.5,"audio_seconds":null,` +
		`"characters":null,"prompt_tokens":10,"completion_tokens":5,"total_tokens":15,` +
		`"cache_read_input_tokens":3,"cache_creation_input_tokens":null,"reasoning_tokens":null,` +
		`"input_audio_tokens":null,"output_audio_tokens":null,"cache_read_input_audio_tokens":null,` +
		`"input_text_tokens":null,"output_text_tokens":null}`
	if got := marshaled(t, llm); got != want {
		t.Errorf("llm =\n%s\nwant\n%s", got, want)
	}
}
