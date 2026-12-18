package amazonconnect

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
)

// rpcID is the JSON-RPC id the test requests carry unless they name another.
const rpcID = "1"

// request builds a SendMessage request for the event named, carrying data as
// its only part, or parts when given. An empty event names none.
func request(t *testing.T, eventType string, data any, parts ...any) []byte {
	t.Helper()
	return requestWithID(t, rpcID, eventType, data, parts...)
}

// requestWithID is request with the JSON-RPC id given.
func requestWithID(t *testing.T, id any, eventType string, data any, parts ...any) []byte {
	t.Helper()
	if len(parts) == 0 {
		parts = []any{map[string]any{"data": data, "mediaType": "application/json"}}
	}
	metadata := map[string]any{}
	if eventType != "" {
		metadata[eventTypeKey] = eventType
	}
	return marshalJSON(t, map[string]any{
		"jsonrpc": "2.0",
		"method":  "SendMessage",
		"id":      id,
		"params": map[string]any{
			"message": map[string]any{
				"messageId": "m-1",
				"contextId": "ctx-1",
				"role":      "ROLE_USER",
				"parts":     parts,
				"metadata":  metadata,
			},
		},
	})
}

// textPart is a message part carrying text.
func textPart(text string) map[string]any {
	return map[string]any{"text": text, "mediaType": "text/plain"}
}

// audioPart is a message part carrying base64 audio.
func audioPart(raw string) map[string]any {
	return map[string]any{"raw": raw, "mediaType": "audio/lpcm"}
}

func marshalJSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return b
}

// unmarshal decodes JSON text, numbers as float64.
func unmarshal(t *testing.T, text string) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal([]byte(text), &m); err != nil {
		t.Fatalf("unmarshal %q: %v", text, err)
	}
	return m
}

func audioConfig(rate int) map[string]any {
	return map[string]any{
		"encoding":        "LINEAR_PCM",
		"sampleRateHertz": rate,
		"sampleSizeBits":  16,
		"channelCount":    1,
	}
}

// voiceInit is an INIT_SESSION payload for a voice contact, 8 kHz in and 16 kHz
// out.
func voiceInit() map[string]any {
	return map[string]any{"initSession": map[string]any{
		"instanceArn":              "arn:instance",
		"contactArn":               "arn:contact",
		"supportedFinishTypes":     []any{"COMPLETE", "ESCALATE"},
		"audioInputConfiguration":  audioConfig(8000),
		"audioOutputConfiguration": audioConfig(16000),
	}}
}

// chatInit is an INIT_SESSION payload for a chat contact.
func chatInit() map[string]any {
	return map[string]any{"initSession": map[string]any{
		"supportedFinishTypes": []any{"COMPLETE"},
		"history": []any{map[string]any{
			"messageId": "h", "role": "ROLE_USER", "parts": []any{map[string]any{"text": "hi"}},
		}},
	}}
}

// delegateInit is an INIT_SESSION payload for a delegated session.
func delegateInit() map[string]any {
	return map[string]any{"initSession": map[string]any{
		"interactionMode": "DELEGATE", "subscribeToTracingEvents": true,
	}}
}

// newSerializer builds a serializer for cfg.
func newSerializer(t *testing.T, cfg Config) *Serializer {
	t.Helper()
	s, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(s.Close)
	return s
}

// first deserializes data and returns its only frame, or nil when it carries
// none.
func first(t *testing.T, s *Serializer, data []byte) frames.Frame {
	t.Helper()
	fs, err := s.Deserialize(data)
	if err != nil {
		t.Fatalf("Deserialize: %v", err)
	}
	if len(fs) > 1 {
		t.Fatalf("Deserialize returned %d frames, want at most one", len(fs))
	}
	if len(fs) == 0 {
		return nil
	}
	return fs[0]
}

// raw is the protocol reply a frame carries.
func raw(f frames.Frame) string {
	if f == nil {
		return TakeRawReply(nil)
	}
	return TakeRawReply([]frames.Frame{f})
}

// started builds a serializer for cfg, set up for a pipeline at sampleRate, and
// initializes its session with init. It returns the INIT_SESSION reply too.
func started(t *testing.T, init map[string]any, sampleRate int, cfg Config) (*Serializer, frames.Frame) {
	t.Helper()
	s := newSerializer(t, cfg)
	if err := s.Setup(processor.Setup{AudioInSampleRate: sampleRate, AudioOutSampleRate: sampleRate}); err != nil {
		t.Fatalf("Setup: %v", err)
	}
	reply := first(t, s, request(t, "INIT_SESSION", init))
	return s, reply
}

// voice is a voice session for a pipeline at 16 kHz.
func voice(t *testing.T) *Serializer {
	t.Helper()
	s, _ := started(t, voiceInit(), 16000, Config{})
	return s
}

// chat is a chat session for a pipeline at 16 kHz.
func chat(t *testing.T) *Serializer {
	t.Helper()
	s, _ := started(t, chatInit(), 16000, Config{})
	return s
}

// markReady reports the customer channel live.
func markReady(t *testing.T, s *Serializer) {
	t.Helper()
	first(t, s, request(t, "CHANNEL_STATE", map[string]any{"channelState": map[string]any{"state": "READY"}}))
}

// send serializes fs in order and returns every A2A result written, in order.
func send(t *testing.T, s *Serializer, fs ...frames.Frame) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, f := range fs {
		payloads, err := s.Serialize(f)
		if err != nil {
			t.Fatalf("Serialize(%s): %v", f.Name(), err)
		}
		for _, p := range payloads {
			if p.Binary {
				t.Fatalf("Serialize(%s) wrote a binary message", f.Name())
			}
			result, _ := unmarshal(t, string(p.Data))["result"].(map[string]any)
			out = append(out, result)
		}
	}
	return out
}

func userTurn(text string) *frames.LLMContextUserTurnFrame {
	return frames.NewLLMContextUserTurnFrame(text, "2026-01-01T00:00:00Z")
}

// audio is n samples of 16 kHz output audio.
func audio(n int) *frames.OutputAudioRawFrame {
	return frames.NewOutputAudioRawFrame(bytes.Repeat([]byte{1, 0}, n), 16000, 1)
}

func ttsText(text string) *frames.TTSTextFrame {
	return frames.NewTTSTextFrame(text, frames.TextTypeWord)
}

func llmText(text string) *frames.LLMTextFrame { return frames.NewLLMTextFrame(text) }

func stop() *frames.TTSStoppedFrame { return frames.NewTTSStoppedFrame() }

func responseStart() *frames.LLMFullResponseStartFrame { return frames.NewLLMFullResponseStartFrame() }

func responseEnd() *frames.LLMFullResponseEndFrame { return frames.NewLLMFullResponseEndFrame() }

func obj(v any) map[string]any {
	m, _ := v.(map[string]any)
	return m
}

func str(v any) string {
	s, _ := v.(string)
	return s
}

// appended is f as the frame a chat message becomes.
func appended(t *testing.T, f frames.Frame) *frames.LLMMessagesAppendFrame {
	t.Helper()
	a, ok := f.(*frames.LLMMessagesAppendFrame)
	if !ok {
		t.Fatalf("frame = %T, want *frames.LLMMessagesAppendFrame", f)
	}
	return a
}

func list(v any) []any {
	l, _ := v.([]any)
	return l
}

// eventOf names what a result is: the event of an artifact or a message, or
// the state of a status update.
func eventOf(t *testing.T, result map[string]any) string {
	t.Helper()
	if body, ok := result["artifactUpdate"]; ok {
		return str(obj(obj(obj(body)["artifact"])["metadata"])[eventTypeKey])
	}
	if body, ok := result["statusUpdate"]; ok {
		return str(obj(obj(body)["status"])["state"])
	}
	if body, ok := result["message"]; ok {
		return str(obj(obj(body)["metadata"])[eventTypeKey])
	}
	t.Fatalf("result names no event: %v", result)
	return ""
}

func eventsOf(t *testing.T, out []map[string]any) []string {
	t.Helper()
	events := []string{}
	for _, r := range out {
		events = append(events, eventOf(t, r))
	}
	return events
}

// taskOf is the task a result belongs to.
func taskOf(result map[string]any) any {
	if body, ok := result["artifactUpdate"]; ok {
		return obj(body)["taskId"]
	}
	return obj(result["statusUpdate"])["taskId"]
}

// spansOf is the spans of the first tracing span artifact in out.
func spansOf(t *testing.T, out []map[string]any) []map[string]any {
	t.Helper()
	for _, r := range out {
		if _, ok := r["artifactUpdate"]; !ok || eventOf(t, r) != "TRACING_SPAN" {
			continue
		}
		part := obj(list(obj(obj(r["artifactUpdate"])["artifact"])["parts"])[0])
		otlp := obj(obj(obj(part["data"])["tracingSpan"])["otlp"])
		scope := obj(list(obj(list(otlp["resourceSpans"])[0])["scopeSpans"])[0])
		var spans []map[string]any
		for _, span := range list(scope["spans"]) {
			spans = append(spans, obj(span))
		}
		return spans
	}
	t.Fatalf("no tracing span in %v", out)
	return nil
}

// attrs is the attributes of a span or an event, by key.
func attrs(item map[string]any) map[string]string {
	out := map[string]string{}
	for _, a := range list(item["attributes"]) {
		value, _ := obj(obj(a)["value"])["stringValue"].(string)
		out[str(obj(a)["key"])] = value
	}
	return out
}

// traceContents is the content of each message event of the root span: what
// the customer said, then what the agent said.
func traceContents(t *testing.T, out []map[string]any) []string {
	t.Helper()
	root := spansOf(t, out)[0]
	var contents []string
	for _, e := range list(root["events"]) {
		if content, ok := attrs(obj(e))["aws.connect.span.message.content"]; ok {
			contents = append(contents, content)
		}
	}
	return contents
}

// statuses is the state of each status update in out.
func statuses(out []map[string]any) []string {
	var states []string
	for _, r := range out {
		if body, ok := r["statusUpdate"]; ok {
			states = append(states, str(obj(obj(body)["status"])["state"]))
		}
	}
	return states
}

// errorReason is the reason of the JSON-RPC error reply among fs.
func errorReason(t *testing.T, fs []frames.Frame) string {
	t.Helper()
	reply := unmarshal(t, TakeRawReply(fs))
	return str(obj(list(obj(reply["error"])["data"])[0])["reason"])
}

func call(name, id string) frames.FunctionCallFromLLM {
	return frames.FunctionCallFromLLM{FunctionName: name, ToolCallID: id, Arguments: json.RawMessage("{}")}
}

func callsStarted(calls ...frames.FunctionCallFromLLM) *frames.FunctionCallsStartedFrame {
	return frames.NewFunctionCallsStartedFrame(calls)
}

func inProgress(name, id, arguments string) *frames.FunctionCallInProgressFrame {
	return frames.NewFunctionCallInProgressFrame(id, name, json.RawMessage(arguments), false, "")
}

// result is the final result of a call. An empty result is a call that has
// none.
func result(name, id, arguments, result string) *frames.FunctionCallResultFrame {
	return frames.NewFunctionCallResultFrame(id, name, json.RawMessage(arguments), result)
}

func cancel(name, id string, runLLM bool) *frames.FunctionCallCancelFrame {
	f := frames.NewFunctionCallCancelFrame(id, name)
	f.RunLLM = runLLM
	return f
}

// toolCall is a call that starts and returns a result, with the arguments
// {"order": 7} and the result "ok" unless edit changes them.
func toolCall(name, id string, edit func(*frames.FunctionCallResultFrame)) []frames.Frame {
	arguments := `{"order": 7}`
	r := result(name, id, arguments, "ok")
	if edit != nil {
		edit(r)
	}
	return []frames.Frame{inProgress(name, id, string(r.Arguments)), r}
}

// with is fs and more, in order.
func with(fs []frames.Frame, more ...frames.Frame) []frames.Frame {
	return append(append([]frames.Frame(nil), fs...), more...)
}
