package genesys

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/gojargo/jargo/audio/g711"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/wstest"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/rtvi"
	"github.com/gojargo/jargo/transport/wsserver"
)

// newSerializer builds a serializer for cfg, set up for a pipeline running at
// 8 kHz.
func newSerializer(t *testing.T, cfg Config) *Serializer {
	t.Helper()
	s, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := s.Setup(processor.Setup{AudioInSampleRate: 8000, AudioOutSampleRate: 8000}); err != nil {
		t.Fatalf("Setup: %v", err)
	}
	t.Cleanup(s.Close)
	return s
}

func text(t *testing.T, message map[string]any) wsserver.Message {
	t.Helper()
	b, err := json.Marshal(message)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return wsserver.Message{Data: b}
}

func binaryMsg(data []byte) wsserver.Message { return wsserver.Message{Data: data, Binary: true} }

func deserialize(t *testing.T, s *Serializer, m wsserver.Message) frames.Frame {
	t.Helper()
	f, err := wstest.OnlyFrame(s.DeserializeMessage(m))
	if err != nil {
		t.Fatalf("DeserializeMessage: %v", err)
	}
	return f
}

func serialize(t *testing.T, s *Serializer, f frames.Frame) wsserver.Message {
	t.Helper()
	m, err := s.Serialize(f)
	if err != nil {
		t.Fatalf("Serialize: %v", err)
	}
	return onePayload(t, m)
}

// onePayload is the single payload of a frame serialized to at most one: the
// zero Message for none.
func onePayload(t *testing.T, payloads []wsserver.Message) wsserver.Message {
	t.Helper()
	switch len(payloads) {
	case 0:
		return wsserver.Message{}
	case 1:
		return payloads[0]
	}
	t.Fatalf("serialized to %d payloads, want at most one", len(payloads))
	return wsserver.Message{}
}

// reply is the AudioHook message an urgent frame carries.
func reply(t *testing.T, f frames.Frame) map[string]any {
	t.Helper()
	u, ok := f.(*frames.OutputTransportMessageUrgentFrame)
	if !ok {
		t.Fatalf("frame = %T, want *frames.OutputTransportMessageUrgentFrame", f)
	}
	m, ok := u.Message.(map[string]any)
	if !ok {
		t.Fatalf("message = %T, want map[string]any", u.Message)
	}
	return m
}

func parameters(t *testing.T, msg map[string]any) map[string]any {
	t.Helper()
	p, ok := msg["parameters"].(map[string]any)
	if !ok {
		t.Fatalf("parameters = %T, want map[string]any", msg["parameters"])
	}
	return p
}

// jsonOf decodes a text message sent on the wire.
func jsonOf(t *testing.T, m wsserver.Message) map[string]any {
	t.Helper()
	if m.Binary {
		t.Fatalf("message is binary, want JSON text")
	}
	var v map[string]any
	if err := json.Unmarshal(m.Data, &v); err != nil {
		t.Fatalf("unmarshal %q: %v", m.Data, err)
	}
	return v
}

// sameJSON reports whether a and b encode to the same JSON.
func sameJSON(t *testing.T, a, b any) bool {
	t.Helper()
	ja, err := json.Marshal(a)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	jb, err := json.Marshal(b)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return bytes.Equal(ja, jb)
}

// logged runs fn with the default logger writing every level to the returned
// builder. It swaps the default logger, so a test calling it does not run in
// parallel.
func logged(t *testing.T, fn func()) string {
	t.Helper()
	var logs strings.Builder
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	defer slog.SetDefault(previous)
	fn()
	return logs.String()
}

// recorder collects the messages an event carries.
type recorder struct {
	mu       sync.Mutex
	messages []map[string]any
}

func record(s *Serializer, name string) *recorder {
	r := &recorder{}
	event.On(s.Events(), name, func(_ context.Context, msg map[string]any) {
		r.mu.Lock()
		r.messages = append(r.messages, msg)
		r.mu.Unlock()
	})
	return r
}

// got waits for the event's handlers to finish and returns what they saw.
func (r *recorder) got(t *testing.T, s *Serializer) []map[string]any {
	t.Helper()
	s.Events().Cleanup(t.Context())
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]map[string]any(nil), r.messages...)
}

func TestDefaultsGiveARandomSessionIDAndAClosedSession(t *testing.T) {
	t.Parallel()
	s := newSerializer(t, Config{})

	if s.SessionID() == "" || len(s.SessionID()) != 36 {
		t.Errorf("SessionID = %q, want a UUID", s.SessionID())
	}
	if s.IsOpen() {
		t.Error("IsOpen = true, want false")
	}
	if s.IsPaused() {
		t.Error("IsPaused = true, want false")
	}
}

func TestACustomConfigIsAccepted(t *testing.T) {
	t.Parallel()
	s := newSerializer(t, Config{
		Channel:            ChannelBoth,
		Audio:              wsserver.AudioConfig{AudioInSampleRate: 16000},
		SupportedLanguages: []string{"es-ES", "en-US"},
		SelectedLanguage:   "es-ES",
		StartPaused:        true,
	})

	if s.SessionID() == "" {
		t.Error("SessionID is empty")
	}
}

func TestOpenedResponseOpensTheSession(t *testing.T) {
	t.Parallel()
	s := newSerializer(t, Config{})

	msg := s.CreateOpenedResponse(false, nil, "")

	if msg["type"] != "opened" || msg["version"] != "2" {
		t.Errorf("type, version = %v, %v; want opened, 2", msg["type"], msg["version"])
	}
	if msg["id"] != s.SessionID() {
		t.Errorf("id = %v, want %q", msg["id"], s.SessionID())
	}
	if _, ok := msg["parameters"]; !ok {
		t.Error("no parameters")
	}
	if !s.IsOpen() {
		t.Error("IsOpen = false, want true")
	}
}

func TestOpenedResponseStatesTheLanguages(t *testing.T) {
	t.Parallel()
	s := newSerializer(t, Config{})

	msg := s.CreateOpenedResponse(false, []string{"es", "en", "fr"}, "es")

	p := parameters(t, msg)
	if !reflect.DeepEqual(p["supportedLanguages"], []string{"es", "en", "fr"}) {
		t.Errorf("supportedLanguages = %v, want [es en fr]", p["supportedLanguages"])
	}
	if p["selectedLanguage"] != "es" {
		t.Errorf("selectedLanguage = %v, want es", p["selectedLanguage"])
	}
}

func TestPongResponse(t *testing.T) {
	t.Parallel()
	s := newSerializer(t, Config{})

	msg := s.CreatePongResponse()

	if msg["type"] != "pong" || msg["id"] != s.SessionID() {
		t.Errorf("type, id = %v, %v; want pong, %q", msg["type"], msg["id"], s.SessionID())
	}
	if p := parameters(t, msg); len(p) != 0 {
		t.Errorf("parameters = %v, want empty", p)
	}
}

func TestClosedResponseClosesTheSession(t *testing.T) {
	t.Parallel()
	s := newSerializer(t, Config{})
	s.isOpen = true

	msg := s.CreateClosedResponse(nil)

	if msg["type"] != "closed" {
		t.Errorf("type = %v, want closed", msg["type"])
	}
	if s.IsOpen() {
		t.Error("IsOpen = true, want false")
	}
	if p := parameters(t, msg); len(p) != 0 {
		t.Errorf("parameters = %v, want empty without output variables", p)
	}
}

func TestClosedResponseCarriesTheOutputVariables(t *testing.T) {
	t.Parallel()
	s := newSerializer(t, Config{})
	s.isOpen = true

	msg := s.CreateClosedResponse(map[string]any{
		"intent":            "billing_inquiry",
		"customer_verified": true,
		"summary":           "Customer asked about their bill",
	})

	if msg["type"] != "closed" {
		t.Errorf("type = %v, want closed", msg["type"])
	}
	out, _ := parameters(t, msg)["outputVariables"].(map[string]any)
	if out["intent"] != "billing_inquiry" || out["customer_verified"] != true ||
		out["summary"] != "Customer asked about their bill" {
		t.Errorf("outputVariables = %v", out)
	}
}

func TestAPauseRequestLeavesTheSessionRunning(t *testing.T) {
	t.Parallel()
	s := newSerializer(t, Config{})

	msg := s.CreatePauseRequest()

	if msg["type"] != "pause" {
		t.Errorf("type = %v, want pause", msg["type"])
	}
	if p := parameters(t, msg); len(p) != 0 {
		t.Errorf("parameters = %v, want empty", p)
	}
	// The session pauses when Genesys confirms with paused.
	if s.IsPaused() {
		t.Error("IsPaused = true, want false")
	}
}

func TestAResumeRequestLeavesTheSessionPaused(t *testing.T) {
	t.Parallel()
	s := newSerializer(t, Config{})
	s.isPaused = true

	msg := s.CreateResumeRequest()

	if msg["type"] != "resume" {
		t.Errorf("type = %v, want resume", msg["type"])
	}
	if p := parameters(t, msg); len(p) != 0 {
		t.Errorf("parameters = %v, want empty", p)
	}
	// The session resumes when Genesys confirms with resumed.
	if !s.IsPaused() {
		t.Error("IsPaused = false, want true")
	}
}

func TestCreateResumedResponseWarnsAndBuildsAResumeRequest(t *testing.T) {
	s := newSerializer(t, Config{})

	var msg map[string]any
	logs := logged(t, func() { msg = s.CreateResumedResponse() })

	if !strings.Contains(logs, "level=WARN") || !strings.Contains(logs, "CreateResumeRequest") {
		t.Errorf("logged %q, want a deprecation warning naming CreateResumeRequest", logs)
	}
	if msg["type"] != "resume" {
		t.Errorf("type = %v, want resume", msg["type"])
	}
}

func TestDisconnectMessage(t *testing.T) {
	t.Parallel()
	s := newSerializer(t, Config{})

	msg := s.CreateDisconnectMessage("completed", "transfer", nil, "")

	p := parameters(t, msg)
	out, _ := p["outputVariables"].(map[string]any)
	if msg["type"] != "disconnect" || p["reason"] != "completed" || out["action"] != "transfer" {
		t.Errorf("message = %v, want a completed disconnect transferring", msg)
	}
}

func TestDisconnectMessageCarriesTheOutputVariables(t *testing.T) {
	t.Parallel()
	s := newSerializer(t, Config{})

	msg := s.CreateDisconnectMessage("completed", "finished",
		map[string]any{"result": "success", "code": "123"}, "")

	out, _ := parameters(t, msg)["outputVariables"].(map[string]any)
	if out["result"] != "success" || out["code"] != "123" {
		t.Errorf("outputVariables = %v", out)
	}
}

func TestErrorMessage(t *testing.T) {
	t.Parallel()
	s := newSerializer(t, Config{})

	msg := s.CreateErrorMessage(500, "Internal error", true)

	p := parameters(t, msg)
	if msg["type"] != "error" || p["code"] != 500 || p["message"] != "Internal error" || p["retryable"] != true {
		t.Errorf("message = %v, want error 500 Internal error, retryable", msg)
	}
}

func TestAnOpenMessageIsAnsweredWithOpened(t *testing.T) {
	t.Parallel()
	s := newSerializer(t, Config{})

	msg := reply(t, deserialize(t, s, text(t, sampleOpenMessage())))

	if msg["type"] != "opened" {
		t.Errorf("type = %v, want opened", msg["type"])
	}
	if s.SessionID() != "test-session-123" {
		t.Errorf("SessionID = %q, want test-session-123", s.SessionID())
	}
	if s.ConversationID() != "conv-456" {
		t.Errorf("ConversationID = %q, want conv-456", s.ConversationID())
	}
}

func TestAnOpenMessageGivesTheParticipant(t *testing.T) {
	t.Parallel()
	s := newSerializer(t, Config{})

	deserialize(t, s, text(t, sampleOpenMessage()))

	p := s.Participant()
	if p == nil || p["ani"] != "+1234567890" || p["dnis"] != "+0987654321" {
		t.Errorf("Participant = %v", p)
	}
}

func TestAnOpenMessageIsAnsweredFromTheConfig(t *testing.T) {
	t.Parallel()
	s := newSerializer(t, Config{
		SupportedLanguages: []string{"es-ES", "en-US"},
		SelectedLanguage:   "es-ES",
		StartPaused:        true,
	})

	p := parameters(t, reply(t, deserialize(t, s, text(t, sampleOpenMessage()))))

	if !reflect.DeepEqual(p["supportedLanguages"], []string{"es-ES", "en-US"}) {
		t.Errorf("supportedLanguages = %v", p["supportedLanguages"])
	}
	if p["selectedLanguage"] != "es-ES" {
		t.Errorf("selectedLanguage = %v", p["selectedLanguage"])
	}
	if p["startPaused"] != true {
		t.Errorf("startPaused = %v, want true", p["startPaused"])
	}
}

func TestAnOpenMessageGivesTheInputVariables(t *testing.T) {
	t.Parallel()
	s := newSerializer(t, Config{})

	deserialize(t, s, text(t, sampleOpenMessageWithInputVariables()))

	v := s.InputVariables()
	if v == nil || v["customer_id"] != "cust-789" || v["queue_name"] != "billing" ||
		v["priority"] != "high" || v["language"] != "es-ES" {
		t.Errorf("InputVariables = %v", v)
	}
}

func TestAPingIsAnsweredWithPong(t *testing.T) {
	t.Parallel()
	s := newSerializer(t, Config{})

	msg := reply(t, deserialize(t, s, text(t, samplePingMessage())))

	if msg["type"] != "pong" {
		t.Errorf("type = %v, want pong", msg["type"])
	}
}

func TestACloseMessageIsAnsweredWithClosed(t *testing.T) {
	t.Parallel()
	s := newSerializer(t, Config{})
	s.isOpen = true

	msg := reply(t, deserialize(t, s, text(t, sampleCloseMessage())))

	if msg["type"] != "closed" {
		t.Errorf("type = %v, want closed", msg["type"])
	}
	if s.IsOpen() {
		t.Error("IsOpen = true, want false")
	}
}

func TestTheClosedAnswerCarriesTheOutputVariables(t *testing.T) {
	t.Parallel()
	s := newSerializer(t, Config{})
	s.isOpen = true
	s.SetOutputVariables(map[string]any{"intent": "support", "resolved": true, "transfer_to": "agent_queue"})

	msg := reply(t, deserialize(t, s, text(t, sampleCloseMessage())))

	if msg["type"] != "closed" {
		t.Errorf("type = %v, want closed", msg["type"])
	}
	out, _ := parameters(t, msg)["outputVariables"].(map[string]any)
	if out["intent"] != "support" || out["resolved"] != true || out["transfer_to"] != "agent_queue" {
		t.Errorf("outputVariables = %v", out)
	}
}

func TestSetOutputVariables(t *testing.T) {
	t.Parallel()
	s := newSerializer(t, Config{})

	if s.OutputVariables() != nil {
		t.Errorf("OutputVariables = %v, want nil", s.OutputVariables())
	}

	s.SetOutputVariables(map[string]any{"intent": "billing", "score": 0.95})

	v := s.OutputVariables()
	if v == nil || v["intent"] != "billing" || v["score"] != 0.95 {
		t.Errorf("OutputVariables = %v", v)
	}
}

func TestSetOutputVariablesReplacesTheEarlierOnes(t *testing.T) {
	t.Parallel()
	s := newSerializer(t, Config{})

	s.SetOutputVariables(map[string]any{"first": "value"})
	s.SetOutputVariables(map[string]any{"second": "value"})

	v := s.OutputVariables()
	if _, ok := v["first"]; ok {
		t.Errorf("OutputVariables = %v, want first gone", v)
	}
	if v["second"] != "value" {
		t.Errorf("OutputVariables = %v, want second", v)
	}
}

func TestAPausedMessagePausesTheSession(t *testing.T) {
	t.Parallel()
	s := newSerializer(t, Config{})
	s.isOpen = true
	paused := record(s, EventPaused)

	f := deserialize(t, s, text(t, samplePausedMessage()))

	if f != nil {
		t.Errorf("frame = %v, want none", f)
	}
	if !s.IsPaused() {
		t.Error("IsPaused = false, want true")
	}
	if got := paused.got(t, s); len(got) != 1 || !sameJSON(t, got[0], samplePausedMessage()) {
		t.Errorf("EventPaused carried %v, want the paused message", got)
	}
}

func TestAResumedMessageResumesTheSession(t *testing.T) {
	t.Parallel()
	s := newSerializer(t, Config{})
	s.isOpen = true
	resumed := record(s, EventResumed)

	deserialize(t, s, text(t, samplePausedMessage()))
	f := deserialize(t, s, text(t, sampleResumedMessage()))

	if f != nil {
		t.Errorf("frame = %v, want none", f)
	}
	if s.IsPaused() {
		t.Error("IsPaused = true, want false")
	}
	if got := resumed.got(t, s); len(got) != 1 || !sameJSON(t, got[0], sampleResumedMessage()) {
		t.Errorf("EventResumed carried %v, want the resumed message", got)
	}
}

func TestThePauseEventIsDeprecatedAndStillFires(t *testing.T) {
	s := newSerializer(t, Config{})
	s.isOpen = true
	var paused *recorder
	logs := logged(t, func() {
		paused = record(s, EventPause) //nolint:staticcheck // the deprecated event is what is under test
	})
	if !strings.Contains(logs, "on_paused") {
		t.Errorf("adding a handler to on_pause logged %q, want a warning naming on_paused", logs)
	}

	deserialize(t, s, text(t, samplePausedMessage()))

	if got := paused.got(t, s); len(got) != 1 || !sameJSON(t, got[0], samplePausedMessage()) {
		t.Errorf("EventPause carried %v, want the paused message", got)
	}
}

func TestADiscardedMessageChangesNothing(t *testing.T) {
	t.Parallel()
	s := newSerializer(t, Config{})
	s.isOpen = true

	f := deserialize(t, s, text(t, map[string]any{
		"version":    "2",
		"type":       "discarded",
		"seq":        9,
		"id":         "test-session-123",
		"parameters": map[string]any{"start": "PT1.0S", "discarded": "PT0.5S"},
	}))

	if f != nil {
		t.Errorf("frame = %v, want none", f)
	}
	if s.IsPaused() {
		t.Error("IsPaused = true, want false")
	}
}

func TestASessionOpenedPausedStaysPausedUntilResumed(t *testing.T) {
	t.Parallel()
	s := newSerializer(t, Config{StartPaused: true})

	deserialize(t, s, text(t, sampleOpenMessage()))

	if !s.IsOpen() || !s.IsPaused() {
		t.Errorf("IsOpen, IsPaused = %v, %v; want true, true", s.IsOpen(), s.IsPaused())
	}
}

func TestAudioIsDroppedBothWaysWhilePaused(t *testing.T) {
	t.Parallel()
	s := newSerializer(t, Config{})
	caller := binaryMsg(bytes.Repeat([]byte{0xff}, 160))
	bot := frames.NewOutputAudioRawFrame(make([]byte, 320), 8000, 1)

	deserialize(t, s, text(t, sampleOpenMessage()))
	if _, ok := deserialize(t, s, caller).(*frames.InputAudioRawFrame); !ok {
		t.Error("caller audio dropped while open")
	}
	if serialize(t, s, bot).Empty() {
		t.Error("bot audio dropped while open")
	}

	deserialize(t, s, text(t, samplePausedMessage()))
	if f := deserialize(t, s, caller); f != nil {
		t.Errorf("caller audio while paused = %v, want none", f)
	}
	if m := serialize(t, s, bot); !m.Empty() {
		t.Errorf("bot audio while paused = %d bytes, want none", len(m.Data))
	}

	deserialize(t, s, text(t, sampleResumedMessage()))
	if _, ok := deserialize(t, s, caller).(*frames.InputAudioRawFrame); !ok {
		t.Error("caller audio dropped after resumed")
	}
	if serialize(t, s, bot).Empty() {
		t.Error("bot audio dropped after resumed")
	}
}

func TestAPauseDropsTheBotAudioTheResamplerHolds(t *testing.T) {
	t.Parallel()
	s := newSerializer(t, Config{})
	tone := make([]byte, 0, 480*2)
	for n := range 480 {
		sample := int16(8000 * math.Sin(2*math.Pi*440*float64(n)/24000))
		tone = binary.LittleEndian.AppendUint16(tone, uint16(sample))
	}
	silence := make([]byte, 480*2)

	deserialize(t, s, text(t, sampleOpenMessage()))
	for range 5 {
		serialize(t, s, frames.NewOutputAudioRawFrame(tone, 24000, 1))
	}
	deserialize(t, s, text(t, samplePausedMessage()))
	deserialize(t, s, text(t, sampleResumedMessage()))
	written := serialize(t, s, frames.NewOutputAudioRawFrame(silence, 24000, 1)).Data

	pcm := g711.DecodeULaw(written)
	if len(pcm) < 2 {
		t.Fatal("nothing written, want silence")
	}
	peak := 0
	for i := 0; i+1 < len(pcm); i += 2 {
		v := int(int16(binary.LittleEndian.Uint16(pcm[i:])))
		peak = max(peak, v, -v)
	}
	if peak >= 100 {
		t.Errorf("peak = %d, want under 100", peak)
	}
}

func TestAnUpdateReplacesTheParticipant(t *testing.T) {
	t.Parallel()
	s := newSerializer(t, Config{})

	f := deserialize(t, s, text(t, sampleUpdateMessage()))

	if f != nil {
		t.Errorf("frame = %v, want none", f)
	}
	if p := s.Participant(); p == nil || p["name"] != "John Doe" {
		t.Errorf("Participant = %v, want John Doe's", p)
	}
}

func TestAnErrorMessageYieldsNoFrame(t *testing.T) {
	t.Parallel()
	s := newSerializer(t, Config{})

	if f := deserialize(t, s, text(t, sampleErrorMessage())); f != nil {
		t.Errorf("frame = %v, want none", f)
	}
}

func TestADTMFDigitBecomesAKeypress(t *testing.T) {
	t.Parallel()
	for _, digit := range []frames.KeypadEntry{frames.KeypadFive, frames.KeypadStar, frames.KeypadPound} {
		s := newSerializer(t, Config{})

		f := deserialize(t, s, text(t, sampleDTMFMessage(string(digit))))

		if d, ok := f.(*frames.InputDTMFFrame); !ok || d.Button != digit {
			t.Errorf("digit %q: frame = %v, want the keypress", digit, f)
		}
	}
}

func TestADTMFMessageWithoutADigitYieldsNoFrame(t *testing.T) {
	t.Parallel()
	s := newSerializer(t, Config{})

	f := deserialize(t, s, text(t, map[string]any{
		"version":    "2",
		"type":       "dtmf",
		"seq":        6,
		"id":         "test-session-123",
		"parameters": map[string]any{},
	}))

	if f != nil {
		t.Errorf("frame = %v, want none", f)
	}
}

func TestSequenceNumbersIncrement(t *testing.T) {
	t.Parallel()
	s := newSerializer(t, Config{})

	for want := 1; want <= 3; want++ {
		if seq := s.CreatePongResponse()["seq"]; seq != want {
			t.Errorf("seq = %v, want %d", seq, want)
		}
	}
}

// The tests below pin behavior the protocol and the transport rely on beyond
// the cases above.

func TestTheEnvelopeEchoesWhatGenesysLastSent(t *testing.T) {
	t.Parallel()
	s := newSerializer(t, Config{})

	deserialize(t, s, text(t, sampleOpenMessage()))
	pong := reply(t, deserialize(t, s, text(t, samplePingMessage())))

	if !sameJSON(t, pong["clientseq"], 5) || pong["position"] != "PT10.500S" || pong["id"] != "test-session-123" {
		t.Errorf("pong = %v, want clientseq 5, position PT10.500S, id test-session-123", pong)
	}
	if _, ok := reply(t, deserialize(t, s, text(t, sampleOpenMessage())))["position"]; ok {
		t.Error("opened carries a position, want none")
	}
}

func TestAnOpenMessageStatesTheChannelLayout(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		channels []any
		want     Channel
	}{
		{[]any{"external", "internal"}, ChannelBoth},
		{[]any{"external"}, ChannelExternal},
		{[]any{"internal"}, ChannelInternal},
	} {
		s := newSerializer(t, Config{})
		open := withChannels(sampleOpenMessage(), c.channels)

		p := parameters(t, reply(t, deserialize(t, s, text(t, open))))

		if s.channel != c.want {
			t.Errorf("channels %v: layout = %q, want %q", c.channels, s.channel, c.want)
		}
		media, ok := p["media"].([]map[string]any)
		if !ok || len(media) != 1 {
			t.Fatalf("channels %v: opened media = %v", c.channels, p["media"])
		}
		m := media[0]
		if m["format"] != "PCMU" || m["rate"] != 8000 || !reflect.DeepEqual(m["channels"], toStrings(c.channels)) {
			t.Errorf("channels %v: opened media = %v", c.channels, m)
		}
	}
}

// withChannels sets the channels of an open message's media.
func withChannels(open map[string]any, channels []any) map[string]any {
	params, _ := open["parameters"].(map[string]any)
	media, _ := params["media"].([]any)
	entry, _ := media[0].(map[string]any)
	entry["channels"] = channels
	return open
}

func toStrings(v []any) []string {
	out := make([]string, len(v))
	for i, s := range v {
		out[i], _ = s.(string)
	}
	return out
}

func TestStereoAudioKeepsTheExternalChannel(t *testing.T) {
	t.Parallel()
	s := newSerializer(t, Config{})
	deserialize(t, s, text(t, withChannels(sampleOpenMessage(), []any{"external", "internal"})))
	// External samples are μ-law silence (0xff), internal ones loud (0x00).
	stereo := bytes.Repeat([]byte{0xff, 0x00}, 160)

	f, ok := deserialize(t, s, binaryMsg(stereo)).(*frames.InputAudioRawFrame)
	if !ok {
		t.Fatal("no audio frame")
	}
	if !bytes.Equal(f.Audio, g711.DecodeULaw(bytes.Repeat([]byte{0xff}, 160))) {
		t.Error("audio is not the external channel alone")
	}
	if f.NumChannels != 1 || f.SampleRate != 8000 {
		t.Errorf("frame = %d Hz, %d channels; want 8000 Hz mono", f.SampleRate, f.NumChannels)
	}
}

func TestAudioBeforeTheSessionOpensIsDropped(t *testing.T) {
	t.Parallel()
	s := newSerializer(t, Config{})

	if f := deserialize(t, s, binaryMsg(bytes.Repeat([]byte{0xff}, 160))); f != nil {
		t.Errorf("caller audio = %v, want none", f)
	}
	if m := serialize(t, s, frames.NewOutputAudioRawFrame(make([]byte, 320), 8000, 1)); !m.Empty() {
		t.Errorf("bot audio = %d bytes, want none", len(m.Data))
	}
}

func TestBotAudioGoesOutAsBinaryPCMU(t *testing.T) {
	t.Parallel()
	s := newSerializer(t, Config{})
	deserialize(t, s, text(t, sampleOpenMessage()))

	m := serialize(t, s, frames.NewOutputAudioRawFrame(make([]byte, 320), 8000, 1))

	if !m.Binary || len(m.Data) != 160 {
		t.Errorf("message = binary %v, %d bytes; want 160 bytes of binary μ-law", m.Binary, len(m.Data))
	}
}

func TestTheEndOfThePipelineDisconnects(t *testing.T) {
	t.Parallel()
	for _, f := range []frames.Frame{frames.NewEndFrame(), frames.NewCancelFrame()} {
		s := newSerializer(t, Config{})
		s.SetOutputVariables(map[string]any{"intent": "billing"})

		msg := jsonOf(t, serialize(t, s, f))

		p, _ := msg["parameters"].(map[string]any)
		out, _ := p["outputVariables"].(map[string]any)
		if msg["type"] != "disconnect" || p["reason"] != "completed" ||
			out["action"] != "transfer" || out["intent"] != "billing" {
			t.Errorf("%T: message = %v, want a completed disconnect with the variables", f, msg)
		}
	}
}

func TestAnInterruptionSendsABargeIn(t *testing.T) {
	t.Parallel()
	s := newSerializer(t, Config{})

	msg := jsonOf(t, serialize(t, s, frames.NewInterruptionFrame()))

	want := map[string]any{"entities": []any{map[string]any{"type": "barge_in", "data": map[string]any{}}}}
	if msg["type"] != "event" || !reflect.DeepEqual(msg["parameters"], want) {
		t.Errorf("message = %v, want a barge_in event", msg)
	}
}

func TestOnlyAudioHookMessagesAreSent(t *testing.T) {
	t.Parallel()
	s := newSerializer(t, Config{})

	resume := s.CreateResumeRequest()
	if m := serialize(t, s, frames.NewOutputTransportMessageUrgentFrame(resume)); !sameJSON(t, jsonOf(t, m), resume) {
		t.Errorf("resume request sent as %q", m.Data)
	}
	if m := serialize(t, s, frames.NewOutputTransportMessageFrame(map[string]any{"hello": "world"})); !m.Empty() {
		t.Errorf("message without a version sent as %q, want nothing", m.Data)
	}
	rtviMsg := map[string]any{"label": rtvi.MessageLabel, "type": "bot-ready", "version": "1"}
	if m := serialize(t, s, frames.NewOutputTransportMessageFrame(rtviMsg)); !m.Empty() {
		t.Errorf("RTVI message sent as %q, want nothing", m.Data)
	}
}

func TestAMessageThatIsNotJSONIsLoggedAndYieldsNoFrame(t *testing.T) {
	s := newSerializer(t, Config{})

	var f frames.Frame
	var err error
	logs := logged(t, func() {
		f, err = wstest.OnlyFrame(s.DeserializeMessage(wsserver.Message{Data: []byte("{not json")}))
	})

	if f != nil || err != nil {
		t.Errorf("DeserializeMessage = %v, %v; want nil, nil", f, err)
	}
	if !strings.Contains(logs, "level=ERROR") {
		t.Errorf("logged %q, want an error", logs)
	}
}

func TestAMessageThatIsNotAnObjectFails(t *testing.T) {
	t.Parallel()
	s := newSerializer(t, Config{})

	if _, err := wstest.OnlyFrame(
		s.DeserializeMessage(wsserver.Message{Data: []byte(`[1,2]`)}),
	); !errors.Is(err, ErrMalformedMessage) {
		t.Errorf("err = %v, want ErrMalformedMessage", err)
	}
}

func TestEveryEventCarriesItsMessage(t *testing.T) {
	t.Parallel()
	for name, message := range map[string]map[string]any{
		EventOpen:    sampleOpenMessage(),
		EventClose:   sampleCloseMessage(),
		EventPing:    samplePingMessage(),
		EventUpdate:  sampleUpdateMessage(),
		EventError:   sampleErrorMessage(),
		EventDTMF:    sampleDTMFMessage("5"),
		EventPaused:  samplePausedMessage(),
		EventResumed: sampleResumedMessage(),
	} {
		s := newSerializer(t, Config{})
		r := record(s, name)

		deserialize(t, s, text(t, message))

		if got := r.got(t, s); len(got) != 1 || !sameJSON(t, got[0], message) {
			t.Errorf("%s carried %v, want the message", name, got)
		}
	}
}

func TestAnUnknownChannelOrFormatIsRefused(t *testing.T) {
	t.Parallel()
	for _, cfg := range []Config{{Channel: "left"}, {MediaFormat: "OPUS"}} {
		if _, err := New(cfg); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("New(%+v) err = %v, want ErrInvalidConfig", cfg, err)
		}
	}
}
