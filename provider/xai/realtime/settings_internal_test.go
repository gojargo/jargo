package realtime

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/clock"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/service/llm/adapter"
	"github.com/gojargo/jargo/service/settings"
)

// sentEvents records the client events a service sends.
type sentEvents struct {
	mu     sync.Mutex
	events []any
}

func (r *sentEvents) sessionUpdates() []SessionUpdateEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []SessionUpdateEvent
	for _, e := range r.events {
		if u, ok := e.(SessionUpdateEvent); ok {
			out = append(out, u)
		}
	}
	return out
}

// silentServer accepts a session and never answers.
func silentServer(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
		if err != nil {
			return
		}
		defer func() { _ = c.Close(websocket.StatusNormalClosure, "") }()
		for {
			if _, _, err := c.Read(r.Context()); err != nil {
				return
			}
		}
	}))
	t.Cleanup(srv.Close)
	return "ws" + strings.TrimPrefix(srv.URL, "http")
}

// offlineService is a service set up against a server that never answers, at
// the pipeline rates given, its events captured rather than sent.
func offlineService(t *testing.T, cfg Config, inRate, outRate int) (*LLMService, *sentEvents) {
	t.Helper()
	return offlineServiceWith(t, cfg, processor.Setup{
		Clock: clock.NewSystem(), AudioInSampleRate: inRate, AudioOutSampleRate: outRate,
	})
}

// offlineServiceWith is offlineService, set up with setup.
func offlineServiceWith(t *testing.T, cfg Config, setup processor.Setup) (*LLMService, *sentEvents) {
	t.Helper()
	cfg.APIKey = "test-key"
	cfg.BaseURL = silentServer(t)
	s := New(cfg)
	ctx := context.Background()
	if err := s.Setup(ctx, setup); err != nil {
		t.Fatalf("setup: %v", err)
	}
	t.Cleanup(func() { _ = s.Cleanup(ctx) })
	sent := &sentEvents{}
	s.write = func(v any) error {
		sent.mu.Lock()
		sent.events = append(sent.events, v)
		sent.mu.Unlock()
		return nil
	}
	return s, sent
}

// attachContext gives the service the conversation its session is part of, without
// starting the session.
func attachContext(s *LLMService, convo *frames.LLMContext) {
	s.contextSync.HandleFrame(context.Background(), frames.NewLLMContextFrame(convo), processor.Downstream)
}

// sendAndCapture runs a session update and returns the session it sent.
func sendAndCapture(t *testing.T, s *LLMService, sent *sentEvents) SessionProperties {
	t.Helper()
	s.sendSessionUpdate(context.Background())
	updates := sent.sessionUpdates()
	if len(updates) == 0 {
		t.Fatal("no session update was sent")
	}
	return updates[len(updates)-1].Session
}

func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return &buf
}

// Applying a settings update.

// store is a settings store holding sp and instruction.
func store(sp SessionProperties, instruction string) *Settings {
	return newSettings(Config{Instructions: instruction, SessionProperties: &sp})
}

func TestTopLevelSystemInstructionSyncsToSP(t *testing.T) {
	s := store(SessionProperties{}, "")
	delta := &Settings{}
	delta.SystemInstruction = settings.Set("Be helpful.")
	changed, err := settings.Apply(s, delta)
	sp, _ := s.SessionProperties.Value()
	if err != nil || !changed.Has("system_instruction") || s.SystemInstruction.Or("") != "Be helpful." ||
		sp.Instructions != "Be helpful." {
		t.Errorf("changed = %v, err = %v, instructions = %q, want both updated", changed, err, sp.Instructions)
	}
}

func TestSPReplacesWholesale(t *testing.T) {
	s := store(SessionProperties{Voice: "Rex", Instructions: "Old instructions."}, "Old instructions.")
	changed, _ := settings.Apply(s, &Settings{SessionProperties: settings.Set(SessionProperties{Voice: "Sal"})})
	sp, _ := s.SessionProperties.Value()
	if !changed.Has("session_properties") || sp.Voice != "Sal" {
		t.Errorf("properties = %+v, want them replaced", sp)
	}
	if sp.Instructions != "Old instructions." {
		t.Errorf("instructions = %q, want them synced from the top level", sp.Instructions)
	}
}

func TestSPInstructionsSyncsToTopLevel(t *testing.T) {
	s := store(SessionProperties{}, "")
	changed, _ := settings.Apply(s, &Settings{SessionProperties: settings.Set(SessionProperties{
		Instructions: "New instructions.",
	})})
	sp, _ := s.SessionProperties.Value()
	if !changed.Has("system_instruction") || s.SystemInstruction.Or("") != "New instructions." ||
		sp.Instructions != "New instructions." {
		t.Errorf("changed = %v, instruction = %q, want the properties' taken up", changed, s.SystemInstruction.Or(""))
	}
}

func TestTopLevelSITakesPrecedenceOverSPInstructions(t *testing.T) {
	s := store(SessionProperties{}, "")
	delta := &Settings{SessionProperties: settings.Set(SessionProperties{Instructions: "sp instructions"})}
	delta.SystemInstruction = settings.Set("top instructions")
	_, _ = settings.Apply(s, delta)
	sp, _ := s.SessionProperties.Value()
	if s.SystemInstruction.Or("") != "top instructions" || sp.Instructions != "top instructions" {
		t.Errorf("instruction = %q, properties' = %q, want the top level in both",
			s.SystemInstruction.Or(""), sp.Instructions)
	}
}

func TestNonSyncedFieldUpdateDoesNotAffectSP(t *testing.T) {
	s := store(SessionProperties{Instructions: "Keep me."}, "Keep me.")
	delta := &Settings{}
	delta.Temperature = settings.Set(0.5)
	changed, _ := settings.Apply(s, delta)
	sp, _ := s.SessionProperties.Value()
	if !changed.Has("temperature") || changed.Has("session_properties") || s.Temperature.Or(0) != 0.5 ||
		sp.Instructions != "Keep me." {
		t.Errorf("changed = %v, instructions = %q, want only the temperature changed", changed, sp.Instructions)
	}
}

// fromMap builds a delta from plain names and values.
func fromMap(t *testing.T, values map[string]any) *Settings {
	t.Helper()
	delta := &Settings{}
	if err := delta.FromMap(values); err != nil {
		t.Fatalf("from map: %v", err)
	}
	return delta
}

func TestSPKeysRouteToSessionProperties(t *testing.T) {
	delta := fromMap(t, map[string]any{"instructions": "Be concise.", "voice": "Rex"})
	sp, ok := delta.SessionProperties.Value()
	if !ok || sp.Instructions != "Be concise." || sp.Voice != "Rex" {
		t.Errorf("properties = %+v, want the keys routed into them", sp)
	}
}

func TestModelRoutesToTopLevel(t *testing.T) {
	delta := fromMap(t, map[string]any{"model": "some-model"})
	if delta.Model.Or("") != "some-model" || delta.SessionProperties.IsGiven() {
		t.Errorf("delta = %+v, want the model at the top level and no properties", delta)
	}
}

func TestUnknownKeysGoToExtra(t *testing.T) {
	delta := fromMap(t, map[string]any{"unknown_param": 42})
	if delta.Model.IsGiven() || delta.SessionProperties.IsGiven() || delta.Extra["unknown_param"] != 42 {
		t.Errorf("delta = %+v, want the key in extra", delta)
	}
}

func TestMixedKeys(t *testing.T) {
	delta := fromMap(t, map[string]any{"model": "some-model", "instructions": "Be helpful.", "unknown": "val"})
	sp, _ := delta.SessionProperties.Value()
	if delta.Model.Or("") != "some-model" || sp.Instructions != "Be helpful." || delta.Extra["unknown"] != "val" {
		t.Errorf("delta = %+v, want each key routed", delta)
	}
}

func TestRoundtripFromMappingApplyUpdate(t *testing.T) {
	s := store(SessionProperties{}, "")
	delta := fromMap(t, map[string]any{"instructions": "Be concise.", "voice": "Eve"})
	changed, err := settings.Apply(s, delta)
	if err != nil || !changed.Has("session_properties") {
		t.Fatalf("changed = %v, err = %v", changed, err)
	}
	sp, _ := s.SessionProperties.Value()
	if sp.Instructions != "Be concise." || sp.Voice != "Eve" || s.SystemInstruction.Or("") != "Be concise." {
		t.Errorf("settings = %+v, properties = %+v, want the update applied and synced", s, sp)
	}
}

func TestDefaultModelIsGrokVoiceLatest(t *testing.T) {
	if got := New(Config{APIKey: "test-key"}).model(); got != "grok-voice-latest" {
		t.Errorf("model = %q, want grok-voice-latest", got)
	}
}

// The service-tool sync cases. A plain list of standard tools is the same Go
// type as a schema's, so no case normalizes one.

func sampleHandler(ctx context.Context, p llm.FunctionCallParams) error {
	return p.Result(ctx, "{}", nil)
}

func sampleTools() frames.ToolsSchema {
	return frames.ToolsSchema{Standard: []frames.Tool{{
		Name: "sample", Description: "A sample tool.", Parameters: json.RawMessage(`{"type":"object"}`),
		Handler: llm.FunctionCallHandler(sampleHandler),
	}}}
}

func TestServiceSchemaHandlerRegisters(t *testing.T) {
	s := New(Config{APIKey: "test-key", SessionProperties: &SessionProperties{Tools: sampleTools()}})
	s.SyncToolHandlers(context.Background(), frames.ToolsSchema{})
	if !s.HasFunction("sample") {
		t.Error("the configured tool's handler was not registered")
	}
}

func TestServiceAsyncToolOptionHonored(t *testing.T) {
	keep := false
	tools := sampleTools()
	tools.Standard[0].CancelOnInterruption = &keep
	s := New(Config{APIKey: "test-key", SessionProperties: &SessionProperties{Tools: tools}})
	s.SyncToolHandlers(context.Background(), frames.ToolsSchema{})
	if !s.FunctionIsAsync("sample") {
		t.Error("a configured tool not canceled on interruption should register as async")
	}
}

func TestNoServiceToolsIsSafe(t *testing.T) {
	s := New(Config{APIKey: "test-key"})
	s.SyncToolHandlers(context.Background(), frames.ToolsSchema{})
	if s.HasFunction("sample") {
		t.Error("nothing should be registered")
	}
}

// Tools in the API's own form carry no handler, so they register nothing.
func TestProviderServiceToolsRegisterNothing(t *testing.T) {
	s := New(Config{APIKey: "test-key", SessionProperties: &SessionProperties{ProviderTools: []any{WebSearchTool{}}}})
	if got := s.ServiceTools(); !got.Empty() {
		t.Errorf("service tools = %+v, want none", got)
	}
}

// toolNames are the names of the tools a session carries.
func toolNames(t *testing.T, sp SessionProperties) []string {
	t.Helper()
	var out []string
	for _, tool := range sp.ProviderTools {
		raw, err := json.Marshal(tool)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		var spec map[string]any
		_ = json.Unmarshal(raw, &spec)
		name, _ := spec["name"].(string)
		if name == "" {
			name, _ = spec["type"].(string)
		}
		out = append(out, name)
	}
	return out
}

func TestSendSessionUpdatePreservesServiceTools(t *testing.T) {
	s, sent := offlineService(t, Config{SessionProperties: &SessionProperties{Tools: sampleTools()}}, 24000, 24000)
	sendAndCapture(t, s, sent)
	// The stored schema survives, so the empty-conversation fallback still finds
	// and registers the handler.
	if sp := s.sessionProperties(); len(sp.Tools.Standard) != 1 || sp.ProviderTools != nil {
		t.Errorf("stored properties = %+v, want the schema untouched", sp)
	}
	s.SyncToolHandlers(context.Background(), frames.ToolsSchema{})
	if !s.HasFunction("sample") {
		t.Error("the configured tool's handler was not registered")
	}
}

func TestBuiltInToolsJoinTheServiceTools(t *testing.T) {
	s, sent := offlineService(t, Config{SessionProperties: &SessionProperties{Tools: sampleTools()}}, 24000, 24000)
	s.adapter.SetBuiltin(adapter.Builtin{Tool: frames.Tool{Name: "delegate"}})
	attachContext(s, frames.NewLLMContext(""))
	got := toolNames(t, sendAndCapture(t, s, sent))
	if len(got) != 2 || got[0] != "sample" || got[1] != "delegate" {
		t.Errorf("tools = %v, want the configured one and the built-in", got)
	}
}

func TestBuiltInToolsAreSentWhenTheServiceHasNone(t *testing.T) {
	s, sent := offlineService(t, Config{}, 24000, 24000)
	s.adapter.SetBuiltin(adapter.Builtin{Tool: frames.Tool{Name: "delegate"}})
	attachContext(s, frames.NewLLMContext(""))
	if got := toolNames(t, sendAndCapture(t, s, sent)); len(got) != 1 || got[0] != "delegate" {
		t.Errorf("tools = %v, want the built-in alone", got)
	}
}

// Without a conversation, the session carries the configured tools with the
// built-in ones.
func TestBuiltInToolsJoinTheServiceToolsBeforeAConversation(t *testing.T) {
	s, sent := offlineService(t, Config{SessionProperties: &SessionProperties{Tools: sampleTools()}}, 24000, 24000)
	s.adapter.SetBuiltin(adapter.Builtin{Tool: frames.Tool{Name: "delegate"}})
	got := toolNames(t, sendAndCapture(t, s, sent))
	if len(got) != 2 || got[0] != "sample" || got[1] != "delegate" {
		t.Errorf("tools = %v, want the configured one and the built-in", got)
	}
}

// Tools in the API's own form pass through as they are, with a warning that
// the built-in tools could not join them.
func TestProviderServiceToolsPassThrough(t *testing.T) {
	buf := captureLogs(t)
	s, sent := offlineService(t, Config{SessionProperties: &SessionProperties{
		ProviderTools: []any{WebSearchTool{}, XSearchTool{}},
	}}, 24000, 24000)
	s.adapter.SetBuiltin(adapter.Builtin{Tool: frames.Tool{Name: "delegate"}})
	attachContext(s, frames.NewLLMContext(""))
	if got := toolNames(t, sendAndCapture(t, s, sent)); len(got) != 2 || got[0] != "web_search" ||
		got[1] != "x_search" {
		t.Errorf("tools = %v, want the configured ones as they are", got)
	}
	sendAndCapture(t, s, sent)
	if n := strings.Count(buf.String(), "could not be injected"); n != 1 {
		t.Errorf("warned %d times, want once: %s", n, buf.String())
	}
}

// A conversation advertising tools wins over the configured ones.
func TestTheConversationsToolsWin(t *testing.T) {
	s, sent := offlineService(t, Config{SessionProperties: &SessionProperties{
		ProviderTools: []any{WebSearchTool{}},
	}}, 24000, 24000)
	convo := frames.NewLLMContext("")
	convo.SetTools([]frames.Tool{{Name: "from_context"}})
	attachContext(s, convo)
	if got := toolNames(t, sendAndCapture(t, s, sent)); len(got) != 1 || got[0] != "from_context" {
		t.Errorf("tools = %v, want the conversation's", got)
	}
}

// Tool sync, with tools that carry their handler: an LLMSetToolsFrame
// registers its handlers and sends the whole session again.
func TestSetToolsFrameRegistersHandlersAndUpdatesTheSession(t *testing.T) {
	s, sent := offlineService(t, Config{Instructions: "be brief"}, 24000, 24000)
	ctx := context.Background()
	if err := s.ProcessFrame(ctx, frames.NewLLMSetToolsFrame(sampleTools()), processor.Downstream); err != nil {
		t.Fatalf("set tools: %v", err)
	}
	if !s.HasFunction("sample") {
		t.Fatal("the advertised tool's handler was not registered")
	}
	updates := sent.sessionUpdates()
	if len(updates) != 1 || updates[0].Session.Instructions != "be brief" ||
		updates[0].Session.Audio == nil || updates[0].Session.Audio.Input == nil {
		t.Errorf("updates = %+v, want one carrying the whole session", updates)
	}
	if err := s.ProcessFrame(ctx, frames.NewLLMSetToolsFrame(frames.ToolsSchema{}), processor.Downstream); err != nil {
		t.Fatalf("clear tools: %v", err)
	}
	if s.HasFunction("sample") {
		t.Error("the handler of a tool no longer advertised was kept")
	}
}

// The session's audio configuration.

// Setup fills the audio formats left unset with PCM at the pipeline's rates,
// one per direction, and opens the session.
func TestSetupFillsTheAudioFormatsAndConnects(t *testing.T) {
	s, sent := offlineService(t, Config{}, 16000, 48000)
	s.mu.Lock()
	connected := s.conn != nil
	s.mu.Unlock()
	if !connected {
		t.Error("the session was not opened at setup")
	}
	audio := sendAndCapture(t, s, sent).Audio
	if audio == nil || audio.Input.Format.Rate != 16000 || audio.Output.Format.Rate != 48000 ||
		audio.Input.Format.Type != FormatPCM {
		t.Errorf("audio = %+v, want PCM at the pipeline's rates", audio)
	}
	if got := s.outputSampleRate(); got != 48000 {
		t.Errorf("output rate = %d, want 48000", got)
	}
}

// Formats the properties configure are kept; G.711 plays at 8 kHz.
func TestConfiguredAudioFormatsAreKept(t *testing.T) {
	s, _ := offlineService(t, Config{SessionProperties: &SessionProperties{Audio: &AudioConfiguration{
		Output: &AudioOutput{Format: PCMUAudioFormat()},
	}}}, 16000, 48000)
	sp := s.sessionProperties()
	if sp.Audio.Input.Format.Rate != 16000 || sp.Audio.Output.Format.Type != FormatPCMU {
		t.Errorf("audio = %+v, want the input filled and the output kept", sp.Audio)
	}
	if got := s.outputSampleRate(); got != g711SampleRate {
		t.Errorf("output rate = %d, want 8000", got)
	}
}

// update sends a settings update the way the pipeline does.
func update(t *testing.T, s *LLMService, delta *Settings) {
	t.Helper()
	if err := s.Base.ProcessFrame(context.Background(), frames.NewLLMUpdateSettingsFrame(delta),
		processor.Downstream); err != nil {
		t.Fatalf("update: %v", err)
	}
}

// Properties replaced at runtime reach the session, with the audio
// configuration filled in at setup kept.
func TestRuntimeSessionPropertiesUpdateReachesTheSession(t *testing.T) {
	s, sent := offlineService(t, Config{}, 16000, 48000)
	update(t, s, &Settings{SessionProperties: settings.Set(SessionProperties{Voice: "rex"})})
	updates := sent.sessionUpdates()
	if len(updates) != 1 {
		t.Fatalf("sent %d session updates, want one", len(updates))
	}
	got := updates[0].Session
	if got.Voice != "rex" || got.Audio == nil || got.Audio.Input.Format.Rate != 16000 ||
		got.Audio.Output.Format.Rate != 48000 {
		t.Errorf("session = %+v, want the new voice and the audio kept", got)
	}
}

func TestRuntimeSystemInstructionUpdateReachesTheSession(t *testing.T) {
	s, sent := offlineService(t, Config{Instructions: "old"}, 24000, 24000)
	delta := &Settings{}
	delta.SystemInstruction = settings.Set("new")
	update(t, s, delta)
	updates := sent.sessionUpdates()
	if len(updates) != 1 || updates[0].Session.Instructions != "new" {
		t.Errorf("updates = %+v, want one with the new instructions", updates)
	}
}

func TestRuntimeUpdateOfOtherSettingsIsReported(t *testing.T) {
	buf := captureLogs(t)
	s, sent := offlineService(t, Config{}, 24000, 24000)
	delta := &Settings{}
	delta.Temperature = settings.Set(0.5)
	update(t, s, delta)
	if n := len(sent.sessionUpdates()); n != 0 {
		t.Errorf("sent %d session updates, want none", n)
	}
	if !strings.Contains(buf.String(), "temperature") {
		t.Errorf("log = %q, want the temperature reported as not applied", buf.String())
	}
}

// The ids the server gives the session, its conversation and its responses.
func TestTheServerIDsAreTracked(t *testing.T) {
	s, _ := offlineService(t, Config{}, 24000, 24000)
	ctx := context.Background()
	s.handleEvent(ctx, &ServerEvent{Type: "session.created", Session: &SessionProperties{ID: "sess-1"}})
	s.handleEvent(ctx, &ServerEvent{Type: "conversation.created", Conversation: &Conversation{ID: "conv-1"}})
	s.handleEvent(ctx, &ServerEvent{Type: "response.created", Response: &Response{ID: "resp-1"}})
	s.mu.Lock()
	session, conversation, response := s.sessionID, s.conversationID, s.currentResponseID
	s.mu.Unlock()
	if session != "sess-1" || conversation != "conv-1" || response != "resp-1" {
		t.Errorf("ids = %q %q %q, want the server's", session, conversation, response)
	}
	s.handleEvent(ctx, &ServerEvent{Type: "response.done", Response: &Response{ID: "resp-1"}})
	s.mu.Lock()
	response = s.currentResponseID
	s.mu.Unlock()
	if response != "" {
		t.Errorf("response id = %q, want it cleared once the response is done", response)
	}
}

// A send that fails while the session is open is reported as an error.
func TestAFailedSendIsReported(t *testing.T) {
	s, _ := offlineService(t, Config{}, 24000, 24000)
	s.write = nil
	var reported []string
	var mu sync.Mutex
	event.On(s.Events(), processor.EventError, func(_ context.Context, ef *frames.ErrorFrame) {
		mu.Lock()
		reported = append(reported, ef.Error)
		mu.Unlock()
	})
	s.mu.Lock()
	conn := s.conn
	s.mu.Unlock()
	_ = conn.Close(websocket.StatusNormalClosure, "")
	s.SendClientEvent(context.Background(), NewResponseCancelEvent())
	mu.Lock()
	defer mu.Unlock()
	if len(reported) != 1 || !strings.HasPrefix(reported[0], "Error sending client event") {
		t.Errorf("reported = %v, want the failed send", reported)
	}
}

// Nothing is sent, or reported, while the session is closed.
func TestNothingIsSentWhileClosed(t *testing.T) {
	s, _ := offlineService(t, Config{}, 24000, 24000)
	s.write = nil
	reported := 0
	event.On(s.Events(), processor.EventError, func(context.Context, *frames.ErrorFrame) { reported++ })
	s.disconnect(context.Background())
	s.SendClientEvent(context.Background(), NewResponseCancelEvent())
	if reported != 0 {
		t.Errorf("reported %d errors, want none", reported)
	}
}

func TestClearingTheSystemInstructionClearsTheSPInstructions(t *testing.T) {
	s := store(SessionProperties{}, "Be helpful.")
	delta := &Settings{}
	delta.SystemInstruction = settings.Cleared[string]()
	if _, err := settings.Apply(s, delta); err != nil {
		t.Fatal(err)
	}
	if sp, _ := s.SessionProperties.Value(); sp.Instructions != "" {
		t.Errorf("instructions = %q, want them cleared with the system instruction", sp.Instructions)
	}
}

func TestPlainNullTurnDetectionIsManual(t *testing.T) {
	delta := fromMap(t, map[string]any{"turn_detection": nil})
	sp, ok := delta.SessionProperties.Value()
	if !ok || sp.TurnDetectionEnabled() {
		t.Errorf("properties = %+v, want server VAD turned off", sp)
	}
}

func TestPlainTurnDetectionWithoutATypeIsServerVAD(t *testing.T) {
	delta := fromMap(t, map[string]any{"turn_detection": map[string]any{"silence_duration_ms": 800}})
	sp, ok := delta.SessionProperties.Value()
	if !ok || !sp.TurnDetectionEnabled() || sp.TurnDetection.SilenceDurationMs == nil ||
		*sp.TurnDetection.SilenceDurationMs != 800 {
		t.Errorf("properties = %+v, want server VAD with its tuning", sp)
	}
}

// SetSystemInstruction reaches the session properties, which keep their own copy
// of the prompt, and so the session.
func TestSetSystemInstructionReachesTheSessionProperties(t *testing.T) {
	for _, instruction := range []string{"AGENT", ""} {
		s, sent := offlineService(t, Config{Instructions: "APP"}, 24000, 24000)
		s.SetSystemInstruction(instruction)
		if got := s.live.SystemInstruction.Or(""); got != instruction {
			t.Errorf("system instruction = %q, want %q", got, instruction)
		}
		if got := s.sessionProperties().Instructions; got != instruction {
			t.Errorf("properties' instructions = %q, want %q", got, instruction)
		}
		if got := sendAndCapture(t, s, sent).Instructions; got != instruction {
			t.Errorf("instructions sent = %q, want %q", got, instruction)
		}
	}
}
