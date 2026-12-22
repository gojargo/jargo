package realtime

import (
	"context"
	"encoding/base64"
	"strings"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
)

// itemOutput is the output of the function_call_output item an event creates.
func itemOutput(t *testing.T, ev any) string {
	t.Helper()
	created, ok := ev.(ConversationItemCreateEvent)
	if !ok || created.Item.Output == nil {
		t.Fatalf("event = %+v, want an item carrying an output", ev)
	}
	return *created.Item.Output
}

// The conversation stores a tool's result already encoded, so it is sent as it
// stands rather than encoded again.
func TestSendToolResultPassesThroughPreEncodedJSON(t *testing.T) {
	s, sent := offlineService(t, Config{}, 24000, 24000)
	s.sendToolResult(context.Background(), "call_123", `{"temperature": 72}`)
	if got := itemOutput(t, sent.events[0]); got != `{"temperature": 72}` {
		t.Errorf("output = %q, want the encoded result as it stands", got)
	}
}

// Audio arriving before the session is ready is dropped, and the drop reported
// once.
func TestUserAudioDroppedUntilSessionReady(t *testing.T) {
	buf := captureLogs(t)
	s, sent := offlineService(t, Config{}, 24000, 24000)
	s.sendUserAudio(context.Background(), []byte{0xaa, 0xbb})
	s.sendUserAudio(context.Background(), []byte{0xaa, 0xbb})
	if len(sent.events) != 0 {
		t.Errorf("sent %v, want nothing", sent.events)
	}
	if n := strings.Count(buf.String(), "dropping user audio"); n != 1 {
		t.Errorf("drop reported %d times, want once", n)
	}
}

func TestUserAudioFlowsAfterSessionReadyWithoutConversationSetup(t *testing.T) {
	s, sent := offlineService(t, Config{}, 24000, 24000)
	s.sessionReady = true
	s.sendUserAudio(context.Background(), []byte{0x11, 0x22})
	appended, ok := sent.events[0].(InputAudioBufferAppendEvent)
	if len(sent.events) != 1 || !ok || appended.Audio != base64.StdEncoding.EncodeToString([]byte{0x11, 0x22}) {
		t.Errorf("sent %+v, want the audio appended", sent.events)
	}
}

// eventTypes are the types of the client events sent.
func eventTypes(events []any) []string {
	var out []string
	for _, e := range events {
		switch ev := e.(type) {
		case ClientEvent:
			out = append(out, ev.Type)
		case InputAudioBufferAppendEvent:
			out = append(out, ev.Type)
		case ConversationItemTruncateEvent:
			out = append(out, ev.Type)
		case ConversationItemCreateEvent:
			out = append(out, ev.Type)
		}
	}
	return out
}

// User audio is sent unless it is paused, and the frame travels on either way.
func TestPausedUserAudioIsNotSent(t *testing.T) {
	s, sent := offlineService(t, Config{StartAudioPaused: true}, 24000, 24000)
	s.sessionReady = true
	ctx := context.Background()
	audio := frames.NewInputAudioRawFrame([]byte{1, 2}, 24000, 1)
	if err := s.ProcessFrame(ctx, audio, processor.Downstream); err != nil {
		t.Fatal(err)
	}
	if len(sent.events) != 0 {
		t.Errorf("sent %v while paused, want nothing", eventTypes(sent.events))
	}
	s.SetAudioInputPaused(false)
	if err := s.ProcessFrame(ctx, audio, processor.Downstream); err != nil {
		t.Fatal(err)
	}
	if got := eventTypes(sent.events); len(got) != 1 || got[0] != "input_audio_buffer.append" {
		t.Errorf("sent %v, want the audio appended once resumed", got)
	}
}

func TestDeleteConversationItemSendsClientEvent(t *testing.T) {
	s, sent := offlineService(t, Config{}, 24000, 24000)
	s.DeleteConversationItem(context.Background(), "item-1")
	deleted, ok := sent.events[0].(ConversationItemDeleteEvent)
	if !ok || deleted.ItemID != "item-1" {
		t.Errorf("sent %+v, want the item deleted", sent.events)
	}
}

func TestForceMessageSendsForceMessageItem(t *testing.T) {
	s, sent := offlineService(t, Config{}, 24000, 24000)
	s.ForceMessage(context.Background(), "This call is being recorded.")
	created, ok := sent.events[0].(ConversationItemCreateEvent)
	if !ok || created.Item.Type != ItemForceMessage || created.Item.Content[0].Text != "This call is being recorded." {
		t.Errorf("sent %+v, want a force_message item", sent.events)
	}
}

// Arguments that are not JSON are reported and the call is not run; it stays
// announced.
func TestUnparseableArgumentsAreNotRun(t *testing.T) {
	buf := captureLogs(t)
	s, _ := offlineService(t, Config{}, 24000, 24000)
	ctx := context.Background()
	s.handleEvent(ctx, &ServerEvent{Type: "conversation.item.added", Item: &ConversationItem{
		ID: "item-1", Type: ItemFunctionCall, CallID: "call_1", Name: "get_weather",
	}})
	s.handleEvent(ctx, &ServerEvent{
		Type: "response.function_call_arguments.done", CallID: "call_1", Name: "get_weather", Arguments: "{not json",
	})
	if !strings.Contains(buf.String(), "failed to process function call arguments") {
		t.Errorf("log = %q, want the arguments reported", buf.String())
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.openCalls["call_1"] || s.pendingCalls["call_1"] == nil {
		t.Error("a call with unreadable arguments was run")
	}
}

// The service emits no turn frames with turn detection off, which is reported.
func TestNoTurnFramesAreReported(t *testing.T) {
	buf := captureLogs(t)
	s := New(Config{APIKey: "k", SessionProperties: &SessionProperties{TurnDetection: NoTurnDetection()}})
	f, _ := s.ServiceMetadataFrame().(*frames.LLMServiceMetadataFrame)
	if f == nil || f.Kind != frames.LLMServiceKindRealtime || f.UserTurnStrategies != nil {
		t.Errorf("metadata = %+v, want a realtime service with no strategies", f)
	}
	if buf.Len() == 0 {
		t.Error("the missing turn frames were not reported")
	}
}

func TestServerVADRecommendsExternalStrategies(t *testing.T) {
	s := New(Config{APIKey: "k"})
	f, _ := s.ServiceMetadataFrame().(*frames.LLMServiceMetadataFrame)
	if f == nil || f.UserTurnStrategies == nil {
		t.Errorf("metadata = %+v, want the external strategies", f)
	}
}

func TestAnErrorEventWithoutAnErrorIsSkipped(t *testing.T) {
	s := New(Config{APIKey: "k"})
	if s.handleEvtServerError(t.Context(), &ServerEvent{Type: "error"}) {
		t.Error("the read loop ends on a malformed error event, want it skipped")
	}
}
