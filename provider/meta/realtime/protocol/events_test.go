package protocol

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
)

// envelope is a server event in its envelope, with event id e1.
func envelope(t *testing.T, kind string, message map[string]any) []byte {
	t.Helper()
	m := map[string]any{"type": kind}
	maps.Copy(m, message)
	b, err := json.Marshal(map[string]any{"event_id": "e1", "type": kind, "message": m})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// asJSON decodes wire bytes, or marshals a value, into plain JSON values.
func asJSON(t *testing.T, v any) any {
	t.Helper()
	b, ok := v.([]byte)
	if !ok {
		var err error
		if b, err = json.Marshal(v); err != nil {
			t.Fatal(err)
		}
	}
	var out any
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func wireOf(t *testing.T, ev ClientEvent) map[string]any {
	t.Helper()
	b, err := ToWire(ev)
	if err != nil {
		t.Fatal(err)
	}
	m, _ := asJSON(t, b).(map[string]any)
	return m
}

func TestHandshakeWireShape(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		handshake := HandshakeRequest{
			Model: "muse-realtime-voice-1.0",
			Session: SessionConfig{
				Audio: AudioConfig{
					Input: AudioInput{TurnDetection: TurnDetection{
						CreateResponse: new(false),
						VADSettings:    VADSettings{Type: VADManualEndpointing},
					}},
					Output: AudioOutput{Voice: "test-voice"},
				},
				Instructions:           "Be brief.",
				DelegationInstructions: "Delegate weather questions.",
				MaxOutputTokens:        new(512),
				Delegation: &Delegation{
					Type: DelegationResponses,
					Responses: &ResponsesDelegation{
						Model:                 "backend-model",
						Tools:                 []any{map[string]any{"type": "function", "name": "f"}},
						MaxToolCallsPerAnswer: new(3),
						Reasoning:             &Reasoning{Effort: "low"},
					},
				},
				PreseededHistory: []HistoryEntry{{Role: "user", Text: "a"}, {Role: "developer", Text: "b"}},
			},
			Authorization: Authorization{AccessToken: "LLM|1|key"},
		}
		wire, err := handshake.ToWire()
		if err != nil {
			t.Fatal(err)
		}
		want := asJSON(t, []byte(`{
			"model": "muse-realtime-voice-1.0",
			"session": {
				"audio": {
					"input": {
						"format": {"type": "audio/pcm", "rate": 24000},
						"turn_detection": {"create_response": false, "vad_settings": {"type": "manual_endpointing"}}
					},
					"output": {"format": {"type": "audio/pcm", "rate": 24000}, "voice": "test-voice"}
				},
				"instructions": "Be brief.",
				"delegation_instructions": "Delegate weather questions.",
				"max_output_tokens": 512,
				"delegation": {
					"type": "RESPONSES",
					"responses": {
						"model": "backend-model",
						"tools": [{"type": "function", "name": "f"}],
						"max_tool_calls_per_answer": 3,
						"reasoning": {"effort": "low"}
					}
				},
				"preseeded_history": [{"role": "user", "text": "a"}, {"role": "developer", "text": "b"}]
			},
			"authorization": {"access_token": "LLM|1|key"}
		}`))
		if got := asJSON(t, wire); !reflect.DeepEqual(got, want) {
			t.Errorf("handshake = %v\nwant %v", got, want)
		}
	})
}

func TestHandshakeLeavesUnsetFieldsOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wire, err := HandshakeRequest{Model: "m", Authorization: Authorization{AccessToken: "LLM|1|key"}}.ToWire()
		if err != nil {
			t.Fatal(err)
		}
		got, _ := asJSON(t, wire).(map[string]any)
		want := asJSON(t, []byte(`{"audio": {
			"input": {
				"format": {"type": "audio/pcm", "rate": 24000},
				"turn_detection": {"create_response": true, "vad_settings": {"type": "native_vad"}}
			},
			"output": {"format": {"type": "audio/pcm", "rate": 24000}}
		}}`))
		if !reflect.DeepEqual(got["session"], want) {
			t.Errorf("session = %v, want %v", got["session"], want)
		}
	})
}

func TestAccessTokenIsLeftOutOfRepr(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		key := "LLM|1|hidden-key" //nolint:gosec // a fake key
		handshake := HandshakeRequest{Model: "m", Authorization: Authorization{AccessToken: key}}
		for _, verb := range []string{"%v", "%+v", "%#v", "%s"} {
			if s := fmt.Sprintf(verb, handshake); strings.Contains(s, "hidden-key") {
				t.Errorf("%s shows the key: %s", verb, s)
			}
		}
		if v := handshake.Authorization.LogValue().String(); strings.Contains(v, "hidden-key") {
			t.Errorf("log value shows the key: %s", v)
		}
	})
}

func TestClientEventsTravelInTheEnvelope(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		audio := base64.StdEncoding.EncodeToString([]byte{1, 2})
		sent := []ClientEvent{
			InputAudioBufferAppendEvent{Audio: audio},
			InputAudioBufferCommitEvent{},
			ResponseCreateEvent{},
			ResponseCancelEvent{},
			ConversationItemCreateEvent{Item: InstructionItem("x")},
			DelegationResponseCreateEvent{},
		}
		ids := map[any]bool{}
		wires := make([]map[string]any, 0, len(sent))
		for _, ev := range sent {
			wire := wireOf(t, ev)
			if len(wire) != 3 || wire["event_id"] == nil || wire["message"] == nil {
				t.Errorf("envelope = %v, want event_id, type and message", wire)
			}
			message, _ := wire["message"].(map[string]any)
			if wire["type"] != message["type"] {
				t.Errorf("type %v, message type %v", wire["type"], message["type"])
			}
			if _, ok := message["event_id"]; ok {
				t.Errorf("message %v carries the event id", message)
			}
			ids[wire["event_id"]] = true
			wires = append(wires, wire)
		}
		if len(ids) != len(wires) {
			t.Errorf("event ids = %v, want one each", ids)
		}
		if message, _ := wires[0]["message"].(map[string]any); message["audio"] != audio {
			got := message["audio"]
			t.Errorf("audio = %v", got)
		}
		for i, want := range map[int]map[string]any{
			2: {"type": "response.create"},
			3: {"type": "response.cancel"},
			// It names no delegation: the server matches results to their calls.
			5: {"type": "delegation.response.create"},
		} {
			if !reflect.DeepEqual(wires[i]["message"], want) {
				t.Errorf("message %d = %v, want %v", i, wires[i]["message"], want)
			}
		}
	})
}

func TestCharacterLimitsLeaveRoomUnderTheTokenLimits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// The server counts tokens, about four characters each in English.
		for _, c := range []struct{ chars, tokens int }{
			{MaxInstructionsChars, 16_384},
			{MaxDelegationInstructionsChars, 4_096},
			{MaxHistoryChars, 8_192},
		} {
			if float64(c.chars) > float64(c.tokens)*4*0.75 {
				t.Errorf("%d characters leave no room under %d tokens", c.chars, c.tokens)
			}
		}
		message, _ := wireOf(t, ResponseCancelEvent{ResponseID: "r1"})["message"].(map[string]any)
		if message["response_id"] != "r1" {
			t.Errorf("message = %v, want the response id", message)
		}
	})
}

func TestConversationItems(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		item := func(i ConversationItem) any {
			message, _ := wireOf(t, ConversationItemCreateEvent{Item: i})["message"].(map[string]any)
			return message["item"]
		}
		// No user or assistant text items: the server takes none, and there is
		// no constructor for one.
		if got, want := item(InstructionItem("be brief")), asJSON(t, []byte(`{
			"type": "instruction", "role": "developer",
			"content": [{"type": "input_text", "text": "be brief"}]
		}`)); !reflect.DeepEqual(got, want) {
			t.Errorf("instruction = %v, want %v", got, want)
		}
		if got, want := item(DelegationOutputItem("d1", "42")), asJSON(t, []byte(`{
			"type": "commentary", "role": "delegation_output", "delegation_id": "d1",
			"content": [{"type": "input_text", "text": "42"}]
		}`)); !reflect.DeepEqual(got, want) {
			t.Errorf("delegation output = %v, want %v", got, want)
		}
	})
}

func TestDelegationResult(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		output := FunctionCallOutput{CallID: "c1", Output: TextValue{Value: `{"t": 1}`}}
		got := wireOf(t, DelegationItemCreateEvent{Item: output})["message"]
		want := asJSON(t, []byte(`{
			"type": "delegation.item.create",
			"item": {"type": "function_call_output", "call_id": "c1", "output": {"type": "text", "value": "{\"t\": 1}"}}
		}`))
		if !reflect.DeepEqual(got, want) {
			t.Errorf("message = %v, want %v", got, want)
		}
	})
}

func parse(t *testing.T, raw []byte) ServerEvent {
	t.Helper()
	ev, err := ParseServerEvent(raw)
	if err != nil {
		t.Fatalf("parse %s: %v", raw, err)
	}
	return ev
}

func TestEveryServerEventParses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pcm := []byte{1, 0, 1, 0, 1, 0, 1, 0}
		cases := []struct {
			raw  []byte
			want ServerEvent
		}{
			{envelope(t, "session.created", map[string]any{"session": map[string]any{}}), &SessionCreatedEvent{}},
			{
				envelope(t, "input_audio_buffer.speech_started", map[string]any{"audio_start_ms": 1}),
				&InputAudioBufferSpeechStartedEvent{},
			},
			{
				envelope(t, "input_audio_buffer.speech_stopped", map[string]any{"audio_end_ms": 2}),
				&InputAudioBufferSpeechStoppedEvent{},
			},
			{
				envelope(t, "conversation.item.input_audio_transcription.delta", map[string]any{"delta": "he"}),
				&InputAudioTranscriptionDeltaEvent{},
			},
			{
				envelope(t, "conversation.item.input_audio_transcription.completed", map[string]any{"transcript": "hello"}),
				&InputAudioTranscriptionCompletedEvent{},
			},
			{envelope(t, "conversation.item.input_audio_transcription.failed", map[string]any{
				"item_id": "i", "error": map[string]any{"type": "server_error", "message": "m"},
			}), &InputAudioTranscriptionFailedEvent{}},
			{
				envelope(t, "conversation.item.added", map[string]any{"item": map[string]any{"id": "i", "role": "assistant"}}),
				&ConversationItemAddedEvent{},
			},
			{envelope(t, "response.created", map[string]any{"response": map[string]any{"id": "r"}}), &ResponseCreatedEvent{}},
			{envelope(t, "response.output_audio.delta", map[string]any{
				"response_id": "r", "delta": base64.StdEncoding.EncodeToString(pcm),
			}), &ResponseOutputAudioDeltaEvent{}},
			{
				envelope(t, "response.output_audio_transcript.delta", map[string]any{"response_id": "r", "delta": "x"}),
				&ResponseOutputAudioTranscriptDeltaEvent{},
			},
			{
				envelope(t, "response.done", map[string]any{"response": map[string]any{"id": "r", "status": "completed"}}),
				&ResponseDoneEvent{},
			},
			{
				envelope(t, "conversation.delegation.created", map[string]any{"delegation_id": "d"}),
				&ConversationDelegationCreatedEvent{},
			},
			{envelope(t, "delegation.tool_call", map[string]any{
				"delegation_id": "d", "call_id": "c", "name": "f", "arguments": "{}",
			}), &DelegationToolCallEvent{}},
			{envelope(t, "delegation.response.done", map[string]any{
				"delegation_id": "d", "status": "failed", "error": map[string]any{"message": "m"},
			}), &DelegationResponseDoneEvent{}},
			{envelope(t, "safety_violation", map[string]any{"violation_type": "PROMPT"}), &SafetyViolationEvent{}},
			{
				envelope(t, "error", map[string]any{"error": map[string]any{"type": "invalid_request_error", "message": "m"}}),
				&ErrorEvent{},
			},
		}
		for _, c := range cases {
			ev := parse(t, c.raw)
			if reflect.TypeOf(ev) != reflect.TypeOf(c.want) {
				t.Errorf("%s parsed as %T, want %T", c.raw, ev, c.want)
				continue
			}
			if ev.Header().EventID != "e1" {
				t.Errorf("%s: event id = %q", c.raw, ev.Header().EventID)
			}
		}
		audio, ok := parse(t, cases[8].raw).(*ResponseOutputAudioDeltaEvent)
		if !ok || !reflect.DeepEqual(audio.Audio(), pcm) {
			t.Errorf("audio = %v, want %v", audio, pcm)
		}
		if added, ok := parse(t, cases[6].raw).(*ConversationItemAddedEvent); !ok || added.Item.Role != "assistant" {
			t.Errorf("added = %v, want an assistant item", added)
		}
	})
}

func TestParsedFields(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		done, ok := parse(t, envelope(t, "response.done", map[string]any{"response": map[string]any{
			"id":             "r",
			"status":         DelegationStatusCancelled,
			"status_details": map[string]any{"type": DelegationStatusCancelled, "reason": "turn_detected"},
			"usage":          map[string]any{"total_tokens": 9, "output_tokens": 4},
		}})).(*ResponseDoneEvent)
		if !ok || done.Response.Status != DelegationStatusCancelled {
			t.Fatalf("done = %+v", done)
		}
		if d := done.Response.StatusDetails; d == nil || d.Reason != "turn_detected" {
			t.Errorf("status details = %+v", d)
		}
		if u := done.Response.Usage; u == nil || u.TotalTokens == nil || *u.TotalTokens != 9 {
			t.Errorf("usage = %+v", u)
		}
		errEv, ok := parse(t, envelope(t, "error", map[string]any{"error": map[string]any{
			"type": "invalid_request_error", "message": "m", "param": "p", "event_id": "c1",
		}})).(*ErrorEvent)
		if !ok {
			t.Fatalf("error event = %T", errEv)
		}
		if e := errEv.Error; e.Type != "invalid_request_error" || e.Message != "m" || e.Param != "p" || e.EventID != "c1" {
			t.Errorf("error = %+v", e)
		}
	})
}

func TestAMissingMessageParsesWithDefaults(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		raw := []byte(`{"event_id": "e", "type": "response.output_audio.delta", "message": null}`)
		ev, ok := parse(t, raw).(*ResponseOutputAudioDeltaEvent)
		if !ok || len(ev.Audio()) != 0 || ev.ResponseID != "" {
			t.Errorf("event = %+v, want the defaults", ev)
		}
		bad, ok := parse(t,
			envelope(t, "response.output_audio.delta", map[string]any{"delta": "%%%"})).(*ResponseOutputAudioDeltaEvent)
		if !ok || len(bad.Audio()) != 0 {
			t.Errorf("event = %+v, want no audio", bad)
		}
	})
}

func TestUnknownAndGarbageFramesAreIgnored(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, raw := range [][]byte{
			{0, 1},
			[]byte("not json"), []byte("[1]"), []byte("null"),
			envelope(t, "delegation.item.created", nil),
		} {
			if ev := parse(t, raw); ev != nil {
				t.Errorf("%q parsed as %+v, want nothing", raw, ev)
			}
		}
	})
}

func TestToolCallArgumentsObjectBecomesJSON(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ev, ok := parse(t, envelope(t, "delegation.tool_call", map[string]any{
			"call_id": "c", "name": "f", "arguments": map[string]any{"city": "Paris"},
		})).(*DelegationToolCallEvent)
		if !ok {
			t.Fatalf("event = %T", ev)
		}
		var args map[string]any
		if err := json.Unmarshal([]byte(ev.Arguments), &args); err != nil || args["city"] != "Paris" {
			t.Errorf("arguments = %q (%v)", ev.Arguments, err)
		}
	})
}

func TestAMalformedKnownEventRaisesWithoutItsValues(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, err := ParseServerEvent(envelope(t, "response.created", map[string]any{"response": "not an object"}))
		var malformed *MalformedEventError
		if !errors.As(err, &malformed) {
			t.Fatalf("err = %v, want a MalformedEventError", err)
		}
		if malformed.EventType != "response.created" || malformed.ErrorType != "*json.UnmarshalTypeError" {
			t.Errorf("err = %+v", malformed)
		}
		if errors.Unwrap(err) != nil {
			t.Errorf("err wraps %v, want no cause", errors.Unwrap(err))
		}
		secret := "my order number is 12345"
		_, err = ParseServerEvent(envelope(t, "conversation.item.input_audio_transcription.completed",
			map[string]any{"transcript": []string{secret}}))
		if err == nil || strings.Contains(err.Error(), "12345") || !strings.Contains(err.Error(), "transcription.completed") {
			t.Errorf("err = %v, want one naming the event and not the values", err)
		}
	})
}
