package realtime_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/gojargo/jargo/provider/xai/realtime"
)

// wire renders v the way it goes on the wire, read back as plain values.
func wire(t *testing.T, v any) map[string]any {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var out map[string]any
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	return out
}

// session.created is sent on every connect and has to parse cleanly.
func TestParseSessionCreatedFromLiveShape(t *testing.T) {
	ev, err := realtime.ParseServerEvent([]byte(`{
		"type": "session.created",
		"event_id": "evt-1",
		"session": {
			"id": "sess-1",
			"object": "realtime.session",
			"instructions": "",
			"voice": "xai_ara",
			"modalities": ["audio"],
			"turn_detection": {"type": null},
			"tools": [],
			"model": "grok-voice-think-fast-2.0"
		}
	}`))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if ev.Type != "session.created" || ev.Session == nil {
		t.Fatalf("event = %+v, want session.created with its session", ev)
	}
	if ev.Session.Voice != "xai_ara" {
		t.Errorf("voice = %q, want xai_ara", ev.Session.Voice)
	}
	if ev.Session.TurnDetection == nil || ev.Session.TurnDetection.Type != "" {
		t.Errorf("turn detection = %+v, want one with no type", ev.Session.TurnDetection)
	}
}

func TestParseTranscriptionUpdatedIsCumulative(t *testing.T) {
	ev, err := realtime.ParseServerEvent([]byte(`{
		"type": "conversation.item.input_audio_transcription.updated",
		"event_id": "evt-2", "item_id": "item-1", "content_index": 0,
		"transcript": "hello there"
	}`))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if ev.Transcript != "hello there" {
		t.Errorf("transcript = %q, want hello there", ev.Transcript)
	}
}

func TestParseTextDeltaAliases(t *testing.T) {
	for _, eventType := range []string{"response.output_text.delta", "response.text.delta"} {
		ev, err := realtime.ParseServerEvent([]byte(`{"type":"` + eventType + `","event_id":"evt-3",` +
			`"response_id":"resp-1","item_id":"item-1","output_index":0,"content_index":0,"delta":"Hi"}`))
		if err != nil {
			t.Fatalf("%s: parse: %v", eventType, err)
		}
		if ev.Delta != "Hi" {
			t.Errorf("%s: delta = %q, want Hi", eventType, ev.Delta)
		}
	}
}

// Every server event type the API documents parses.
func TestDocumentedServerEventsAreRegistered(t *testing.T) {
	for _, eventType := range []string{
		"conversation.item.deleted",
		"conversation.item.truncated",
		"input_audio_buffer.timeout_triggered",
		"input_audio_buffer.dtmf_event_received",
		"mcp_list_tools.in_progress",
		"mcp_list_tools.completed",
		"mcp_list_tools.failed",
		"response.mcp_call_arguments.delta",
		"response.mcp_call_arguments.done",
		"response.mcp_call.in_progress",
		"response.mcp_call.completed",
		"response.mcp_call.failed",
	} {
		payload := map[string]any{"type": eventType, "event_id": "evt-x"}
		switch {
		case eventType == "conversation.item.deleted":
			payload["item_id"] = "item-1"
		case eventType == "conversation.item.truncated":
			payload["item_id"], payload["content_index"], payload["audio_end_ms"] = "item-1", 0, 250
		case eventType == "input_audio_buffer.timeout_triggered":
			payload["item_id"] = "item-1"
		case eventType == "input_audio_buffer.dtmf_event_received":
			payload["digit"] = "5"
		case strings.Contains(eventType, "mcp_call_arguments"):
			payload["delta"], payload["arguments"], payload["name"], payload["call_id"] = "{}", "{}", "tool", "c1"
		}
		raw, _ := json.Marshal(payload)
		ev, err := realtime.ParseServerEvent(raw)
		if err != nil {
			t.Errorf("%s: parse: %v", eventType, err)
			continue
		}
		if ev.Type != eventType {
			t.Errorf("type = %q, want %q", ev.Type, eventType)
		}
	}
}

func TestUnknownEventStillRaises(t *testing.T) {
	_, err := realtime.ParseServerEvent([]byte(`{"type":"not.a.real.event","event_id":"e"}`))
	if err == nil || !strings.Contains(err.Error(), "Unimplemented server event type") {
		t.Errorf("err = %v, want the event type reported as unimplemented", err)
	}
}

func TestClientTruncateAndDeleteEventsSerialize(t *testing.T) {
	truncate := wire(t, realtime.NewConversationItemTruncateEvent("item-1", 0, 250))
	deleteEvent := wire(t, realtime.NewConversationItemDeleteEvent("item-1"))
	if truncate["type"] != "conversation.item.truncate" {
		t.Errorf("truncate type = %v", truncate["type"])
	}
	if deleteEvent["type"] != "conversation.item.delete" {
		t.Errorf("delete type = %v", deleteEvent["type"])
	}
	if truncate["event_id"] == "" || deleteEvent["event_id"] == "" {
		t.Error("a client event carries no event id")
	}
}

func TestSessionPropertiesAcceptExtendedFields(t *testing.T) {
	enabled, idle, threshold := true, 5000, 0.85
	got := wire(t, realtime.SessionProperties{
		Reasoning:  &realtime.Reasoning{Effort: "none"},
		Resumption: &realtime.SessionResumption{Enabled: &enabled},
		Replace:    map[string]string{"Acme Mobile": "Acme Mobull"},
		TurnDetection: &realtime.TurnDetection{
			Type: realtime.TurnDetectionServerVAD, IdleTimeoutMs: &idle, Threshold: &threshold,
		},
		Audio: &realtime.AudioConfiguration{Input: &realtime.AudioInput{
			Transcription: &realtime.InputAudioTranscription{Model: "grok-transcribe"},
		}},
	})
	reasoning, _ := got["reasoning"].(map[string]any)
	resumption, _ := got["resumption"].(map[string]any)
	turn, _ := got["turn_detection"].(map[string]any)
	audio, _ := got["audio"].(map[string]any)
	input, _ := audio["input"].(map[string]any)
	transcription, _ := input["transcription"].(map[string]any)
	if reasoning["effort"] != "none" || resumption["enabled"] != true || turn["idle_timeout_ms"] != float64(5000) ||
		transcription["model"] != "grok-transcribe" {
		t.Errorf("session = %v, want the extended fields on the wire", got)
	}
}

// The voice.

func TestDefaultVoiceMatchesXAIDefault(t *testing.T) {
	if realtime.DefaultVoice != "eve" {
		t.Errorf("default voice = %q, want eve", realtime.DefaultVoice)
	}
}

func TestDefaultVoiceReachesTheWire(t *testing.T) {
	session, _ := wire(t, realtime.NewSessionUpdateEvent(realtime.SessionProperties{}))["session"].(map[string]any)
	if session["voice"] != "eve" {
		t.Errorf("voice = %v, want eve", session["voice"])
	}
}

func TestVoiceIsAPlainString(t *testing.T) {
	session, _ := wire(t, realtime.NewSessionUpdateEvent(realtime.SessionProperties{
		Voice: "my-custom-voice-1",
	}))["session"].(map[string]any)
	if session["voice"] != "my-custom-voice-1" {
		t.Errorf("voice = %v, want the custom id", session["voice"])
	}
}

// The defaults the session properties carry.

func TestSessionPropertiesDefaults(t *testing.T) {
	got := wire(t, realtime.SessionProperties{})
	turn, _ := got["turn_detection"].(map[string]any)
	if turn["type"] != "server_vad" {
		t.Errorf("turn detection = %v, want server VAD by default", got["turn_detection"])
	}
	if _, ok := got["tools"]; ok {
		t.Error("tools are on the wire with none configured")
	}
	if _, ok := got["model"]; ok {
		t.Error("the model is on the wire, but xAI selects it on the handshake")
	}
}

// With turn detection off the field is left out, which is how the session is
// put into manual turn detection.
func TestNoTurnDetectionIsLeftOut(t *testing.T) {
	got := wire(t, realtime.SessionProperties{TurnDetection: realtime.NoTurnDetection()})
	if _, ok := got["turn_detection"]; ok {
		t.Errorf("turn detection = %v, want it left out", got["turn_detection"])
	}
	if (realtime.SessionProperties{TurnDetection: realtime.NoTurnDetection()}).TurnDetectionEnabled() {
		t.Error("turn detection reported on")
	}
}

func TestAudioFormats(t *testing.T) {
	if got := wire(t, realtime.PCMAudioFormat(0)); got["type"] != "audio/pcm" || got["rate"] != float64(24000) {
		t.Errorf("PCM = %v, want 24 kHz by default", got)
	}
	if got := wire(t, realtime.PCMAudioFormat(16000)); got["rate"] != float64(16000) {
		t.Errorf("PCM = %v, want the rate given", got)
	}
	for format, want := range map[*realtime.AudioFormat]string{
		realtime.PCMUAudioFormat(): "audio/pcmu",
		realtime.PCMAAudioFormat(): "audio/pcma",
	} {
		got := wire(t, format)
		if _, ok := got["rate"]; got["type"] != want || ok {
			t.Errorf("format = %v, want %s with no rate", got, want)
		}
	}
}

func TestBuiltInToolsOnTheWire(t *testing.T) {
	limit := 5
	session, _ := wire(t, realtime.SessionProperties{ProviderTools: []any{
		realtime.WebSearchTool{},
		realtime.XSearchTool{AllowedXHandles: []string{"xai"}},
		realtime.XSearchTool{},
		realtime.FileSearchTool{VectorStoreIDs: []string{"col_1"}},
		realtime.FileSearchTool{VectorStoreIDs: []string{"col_1"}, MaxNumResults: &limit},
		realtime.FunctionTool{Name: "get_weather", Description: "d", Parameters: map[string]any{"type": "object"}},
	}})["tools"].([]any)
	if len(session) != 6 {
		t.Fatalf("tools = %v, want six", session)
	}
	tool := func(i int) map[string]any { m, _ := session[i].(map[string]any); return m }
	if tool(0)["type"] != "web_search" {
		t.Errorf("tool 0 = %v, want web_search", tool(0))
	}
	if handles, _ := tool(1)["allowed_x_handles"].([]any); tool(1)["type"] != "x_search" || len(handles) != 1 {
		t.Errorf("tool 1 = %v, want x_search with the handle", tool(1))
	}
	if _, ok := tool(2)["allowed_x_handles"]; ok {
		t.Errorf("tool 2 = %v, want no handle filter", tool(2))
	}
	if tool(3)["type"] != "file_search" || tool(3)["max_num_results"] != float64(10) {
		t.Errorf("tool 3 = %v, want file_search with 10 results by default", tool(3))
	}
	if tool(4)["max_num_results"] != float64(5) {
		t.Errorf("tool 4 = %v, want 5 results", tool(4))
	}
	if tool(5)["type"] != "function" || tool(5)["name"] != "get_weather" {
		t.Errorf("tool 5 = %v, want the function", tool(5))
	}
}

// response.done carries its token accounting in either of two places.
func TestResponseDoneUsageParsing(t *testing.T) {
	nested, err := realtime.ParseServerEvent([]byte(`{"type":"response.done","response":` +
		`{"usage":{"total_tokens":200,"input_tokens":150,"output_tokens":50}}}`))
	if err != nil || nested.Response == nil || nested.Response.Usage == nil ||
		*nested.Response.Usage.TotalTokens != 200 {
		t.Errorf("nested usage = %+v, err %v", nested, err)
	}
	top, err := realtime.ParseServerEvent([]byte(`{"type":"response.done",` +
		`"usage":{"total_tokens":200,"input_tokens":150,"output_tokens":50}}`))
	if err != nil || top.Usage == nil || *top.Usage.InputTokens != 150 {
		t.Errorf("top-level usage = %+v, err %v", top, err)
	}
}

func TestConfigValidate(t *testing.T) {
	for _, c := range []struct {
		name  string
		cfg   realtime.Config
		valid bool
	}{
		{"missing API key", realtime.Config{}, false},
		{"API key only", realtime.Config{APIKey: "k"}, true},
		{"supported sample rate", realtime.Config{APIKey: "k", SessionProperties: &realtime.SessionProperties{
			Audio: &realtime.AudioConfiguration{Input: &realtime.AudioInput{Format: realtime.PCMAudioFormat(11025)}},
		}}, true},
		{"unsupported sample rate", realtime.Config{APIKey: "k", SessionProperties: &realtime.SessionProperties{
			Audio: &realtime.AudioConfiguration{Output: &realtime.AudioOutput{Format: realtime.PCMAudioFormat(12345)}},
		}}, false},
		{"unknown reasoning effort", realtime.Config{APIKey: "k", SessionProperties: &realtime.SessionProperties{
			Reasoning: &realtime.Reasoning{Effort: "medium"},
		}}, false},
	} {
		err := c.cfg.Validate()
		if c.valid != (err == nil) {
			t.Errorf("%s: Validate() = %v, want valid %v", c.name, err, c.valid)
		}
	}
}

func TestTurnDetectionDecoding(t *testing.T) {
	for _, tc := range []struct {
		name, json string
		enabled    bool
	}{
		{"left out", `{}`, true},
		{"null", `{"turn_detection":null}`, false},
		{"no type", `{"turn_detection":{"threshold":0.5}}`, true},
		{"server_vad", `{"turn_detection":{"type":"server_vad"}}`, true},
		{"null type", `{"turn_detection":{"type":null}}`, false},
	} {
		var sp realtime.SessionProperties
		if err := json.Unmarshal([]byte(tc.json), &sp); err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if got := sp.TurnDetectionEnabled(); got != tc.enabled {
			t.Errorf("%s: server VAD = %v, want %v", tc.name, got, tc.enabled)
		}
	}
}
