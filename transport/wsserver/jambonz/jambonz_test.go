package jambonz

import (
	"encoding/binary"
	"encoding/json"
	"log/slog"
	"maps"
	"math"
	"strings"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/wstest"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/transport/wsserver"
)

// preambleFields is the preamble jambonz sends before any audio, with
// identifiers anonymized.
func preambleFields() map[string]any {
	return map[string]any{
		"sampleRate": 16000,
		"mixType":    "mono",
		"callSid":    "3e5d869a-0000-0000-0000-000000000000",
		"direction":  "inbound",
		"from":       "alice",
		"to":         "1234",
		"callId":     "94682bcc-0000-0000-0000-000000000000",
		"sipStatus":  200,
		"sipReason":  "OK",
		"callStatus": "in-progress",
		"accountSid": "00000000-0000-0000-0000-000000000000",
		"traceId":    "00000000000000000000000000000000",
	}
}

const (
	jambonzRate = 16000
	// pipelineRate is deliberately different, so resampling has to happen.
	pipelineRate = 24000
	// frameBytes is 20 ms of 16-bit mono at 16 kHz, the size jambonz sends.
	frameBytes = 640
	// pump is how many messages a test drives: the stream resampler buffers and
	// flushes in bursts rather than returning one chunk per chunk, so the tests
	// assert on the total.
	pump = 20
)

func audio(numBytes int) []byte {
	b := make([]byte, 0, numBytes)
	for range numBytes / 2 {
		b = append(b, 0x01, 0x02)
	}
	return b
}

// preambleWith is the preamble with fields replaced, for the cases jambonz can
// negotiate.
func preambleWith(t *testing.T, overrides map[string]any) wsserver.Message {
	t.Helper()
	fields := preambleFields()
	maps.Copy(fields, overrides)
	return jsonText(t, fields)
}

func preamble(t *testing.T) wsserver.Message {
	t.Helper()
	return preambleWith(t, nil)
}

func jsonText(t *testing.T, v any) wsserver.Message {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("json.Marshal(%v): %v", v, err)
	}
	return wsserver.Message{Data: data}
}

func text(data string) wsserver.Message      { return wsserver.Message{Data: []byte(data)} }
func binaryMsg(data []byte) wsserver.Message { return wsserver.Message{Data: data, Binary: true} }

// setUp returns a serializer set up for a pipeline at pipelineRate, which has
// not yet seen the preamble.
func setUp(t *testing.T, cfg Config) *Serializer {
	t.Helper()
	s := New(cfg)
	if err := s.Setup(processor.Setup{AudioInSampleRate: pipelineRate}); err != nil {
		t.Fatalf("Setup: %v", err)
	}
	t.Cleanup(s.Close)
	return s
}

// connected returns a serializer set up and given the preamble.
func connected(t *testing.T, cfg Config) *Serializer {
	t.Helper()
	s := setUp(t, cfg)
	deserialize(t, s, preamble(t))
	return s
}

func deserialize(t *testing.T, s *Serializer, m wsserver.Message) frames.Frame {
	t.Helper()
	f, err := wstest.OnlyFrame(s.DeserializeMessage(m))
	if err != nil {
		t.Fatalf("DeserializeMessage(%q): %v", m.Data, err)
	}
	return f
}

func serialize(t *testing.T, s *Serializer, f frames.Frame) wsserver.Message {
	t.Helper()
	m, err := s.Serialize(f)
	if err != nil {
		t.Fatalf("Serialize(%T): %v", f, err)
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

// receivedAudio feeds pump messages of frameBytes and returns the frames that
// came out.
func receivedAudio(t *testing.T, s *Serializer) []frames.Frame {
	t.Helper()
	var received []frames.Frame
	for range pump {
		if f := deserialize(t, s, binaryMsg(audio(frameBytes))); f != nil {
			received = append(received, f)
		}
	}
	return received
}

func jsonOf(t *testing.T, m wsserver.Message) map[string]any {
	t.Helper()
	if m.Binary {
		t.Fatalf("message is binary, want JSON text")
	}
	var got map[string]any
	if err := json.Unmarshal(m.Data, &got); err != nil {
		t.Fatalf("message %q is not a JSON object: %v", m.Data, err)
	}
	return got
}

func off() *bool {
	b := false
	return &b
}

func TestThePipelineEndingEndsTheCall(t *testing.T) {
	t.Parallel()
	for _, f := range []frames.Frame{frames.NewEndFrame(), frames.NewCancelFrame()} {
		s := connected(t, Config{})

		got := jsonOf(t, serialize(t, s, f))

		if !maps.Equal(got, map[string]any{"type": "disconnect"}) {
			t.Errorf("Serialize(%T) = %v, want {\"type\":\"disconnect\"}", f, got)
		}
	}
}

func TestDisconnectIsSentOnce(t *testing.T) {
	t.Parallel()
	s := connected(t, Config{})

	if m := serialize(t, s, frames.NewEndFrame()); m.Empty() {
		t.Errorf("Serialize(EndFrame) sent nothing, want disconnect")
	}
	if m := serialize(t, s, frames.NewCancelFrame()); !m.Empty() {
		t.Errorf("Serialize(CancelFrame) after EndFrame = %q, want nothing", m.Data)
	}
	if m := serialize(t, s, frames.NewEndFrame()); !m.Empty() {
		t.Errorf("Serialize(EndFrame) again = %q, want nothing", m.Data)
	}
}

func TestDisconnectCanBeTurnedOff(t *testing.T) {
	t.Parallel()
	s := connected(t, Config{DisconnectOnEnd: off()})

	for _, f := range []frames.Frame{frames.NewEndFrame(), frames.NewCancelFrame()} {
		if m := serialize(t, s, f); !m.Empty() {
			t.Errorf("Serialize(%T) = %q, want nothing", f, m.Data)
		}
	}
}

// connectedForEvents returns a serializer given the preamble, and a check that
// the call it learned from the preamble is still there.
func connectedForEvents(t *testing.T) (*Serializer, func()) {
	t.Helper()
	s := connected(t, Config{})
	callSID, traceID := s.CallSID(), s.TraceID()
	return s, func() {
		t.Helper()
		if s.CallSID() != callSID || s.TraceID() != traceID {
			t.Errorf("call = %q, %q; want %q, %q", s.CallSID(), s.TraceID(), callSID, traceID)
		}
		if got := s.AudioInSampleRate(); got != jambonzRate {
			t.Errorf("AudioInSampleRate = %d, want %d", got, jambonzRate)
		}
	}
}

func TestADTMFDigitBecomesAFrameAndKeepsTheCall(t *testing.T) {
	t.Parallel()
	s, callSurvived := connectedForEvents(t)

	f := deserialize(t, s, jsonText(t, map[string]any{"event": "dtmf", "dtmf": "5", "duration": "1600"}))

	if d, ok := f.(*frames.InputDTMFFrame); !ok || d.Button != frames.KeypadFive {
		t.Errorf("frame = %T %+v, want the keypress 5", f, f)
	}
	callSurvived()
}

func TestEveryKeypadEntryIsRecognised(t *testing.T) {
	t.Parallel()
	s, _ := connectedForEvents(t)

	for _, digit := range "0123456789*#" {
		f := deserialize(t, s, jsonText(t, map[string]any{"event": "dtmf", "dtmf": string(digit)}))

		if d, ok := f.(*frames.InputDTMFFrame); !ok || string(d.Button) != string(digit) {
			t.Errorf("digit %q: frame = %T %+v, want the keypress", digit, f, f)
		}
	}
}

func TestADigitThatIsNotOnAKeypadIsIgnored(t *testing.T) {
	t.Parallel()
	s, callSurvived := connectedForEvents(t)

	if f := deserialize(t, s, jsonText(t, map[string]any{"event": "dtmf", "dtmf": "A"})); f != nil {
		t.Errorf("frame = %T %+v, want none", f, f)
	}
	callSurvived()
}

func TestMarkAndPlayDoneRepliesAreIgnored(t *testing.T) {
	t.Parallel()
	s, callSurvived := connectedForEvents(t)

	for _, event := range []map[string]any{
		{"type": "mark", "data": map[string]any{"name": "my-mark-1", "event": "playout"}},
		{"type": "mark", "data": map[string]any{"name": "my-mark-1", "event": "cleared"}},
		{"type": "playDone"},
	} {
		if f := deserialize(t, s, jsonText(t, event)); f != nil {
			t.Errorf("Deserialize(%v) = %T %+v, want none", event, f, f)
		}
		callSurvived()
	}
}

func TestOnlyTheFirstTextMessageIsThePreamble(t *testing.T) {
	t.Parallel()
	s, callSurvived := connectedForEvents(t)

	deserialize(t, s, preambleWith(t, map[string]any{"sampleRate": 8000, "callSid": "other", "traceId": "other"}))

	callSurvived()
}

func TestAnUndecodableEventIsIgnored(t *testing.T) {
	t.Parallel()
	s, callSurvived := connectedForEvents(t)

	if f := deserialize(t, s, text("not json")); f != nil {
		t.Errorf("frame = %T %+v, want none", f, f)
	}
	callSurvived()
}

func TestAudioStillArrivesAfterAnEvent(t *testing.T) {
	t.Parallel()
	s, _ := connectedForEvents(t)

	deserialize(t, s, jsonText(t, map[string]any{"event": "dtmf", "dtmf": "1"}))

	if len(receivedAudio(t, s)) == 0 {
		t.Errorf("no audio after the event, want some")
	}
}

func mixTypeSerializer(t *testing.T, mixType string) *Serializer {
	t.Helper()
	s := setUp(t, Config{})
	deserialize(t, s, preambleWith(t, map[string]any{"mixType": mixType}))
	return s
}

func TestAMonoCallIsInterpreted(t *testing.T) {
	t.Parallel()
	s := mixTypeSerializer(t, "mono")
	if got := s.MixType(); got != "mono" {
		t.Errorf("MixType = %q, want mono", got)
	}

	if len(receivedAudio(t, s)) == 0 {
		t.Errorf("no audio, want some")
	}
}

func TestStereoIsDroppedRatherThanMisread(t *testing.T) {
	t.Parallel()
	s := mixTypeSerializer(t, "stereo")
	if got := s.MixType(); got != "stereo" {
		t.Errorf("MixType = %q, want stereo", got)
	}

	if got := receivedAudio(t, s); len(got) != 0 {
		t.Errorf("%d audio frames, want none", len(got))
	}
}

func TestMixedIsDroppedEvenThoughItWouldDecode(t *testing.T) {
	t.Parallel()
	s := mixTypeSerializer(t, "mixed")
	if got := s.MixType(); got != "mixed" {
		t.Errorf("MixType = %q, want mixed", got)
	}

	if got := receivedAudio(t, s); len(got) != 0 {
		t.Errorf("%d audio frames, want none", len(got))
	}
}

func TestSampleRateIsReadFromThePreamble(t *testing.T) {
	t.Parallel()
	s := connected(t, Config{})

	if got := s.AudioInSampleRate(); got != jambonzRate {
		t.Errorf("AudioInSampleRate = %d, want %d", got, jambonzRate)
	}
}

func TestCallIdentifiersAreKept(t *testing.T) {
	t.Parallel()
	s := connected(t, Config{})

	if got := s.CallSID(); got != "3e5d869a-0000-0000-0000-000000000000" {
		t.Errorf("CallSID = %q", got)
	}
	if got := s.TraceID(); got != "00000000000000000000000000000000" {
		t.Errorf("TraceID = %q", got)
	}
}

// assertAbout checks got is within 0.7 and 1.05 times ideal.
func assertAbout(t *testing.T, what string, got, ideal int) {
	t.Helper()
	if float64(got) < 0.7*float64(ideal) || float64(got) > 1.05*float64(ideal) {
		t.Errorf("%s = %d, want about %d", what, got, ideal)
	}
}

func TestAudioBecomesInputFramesAtThePipelineRate(t *testing.T) {
	t.Parallel()
	s := connected(t, Config{})

	received := receivedAudio(t, s)

	if len(received) == 0 {
		t.Fatalf("no audio, want some")
	}
	got := 0
	for _, f := range received {
		af, ok := f.(*frames.InputAudioRawFrame)
		if !ok {
			t.Fatalf("frame = %T, want *frames.InputAudioRawFrame", f)
		}
		if af.SampleRate != pipelineRate || af.NumChannels != 1 {
			t.Errorf("frame = %d Hz, %d channels; want %d Hz mono", af.SampleRate, af.NumChannels, pipelineRate)
		}
		got += len(af.Audio)
	}
	assertAbout(t, "bytes received", got, pump*frameBytes*pipelineRate/jambonzRate)
}

func TestAnUndecodableTextMessageIsIgnored(t *testing.T) {
	t.Parallel()
	s := connected(t, Config{})

	if f := deserialize(t, s, text("not json")); f != nil {
		t.Errorf("frame = %T %+v, want none", f, f)
	}
	if got := s.AudioInSampleRate(); got != jambonzRate {
		t.Errorf("AudioInSampleRate = %d, want %d", got, jambonzRate)
	}
}

func TestANarrowbandCallIsFollowed(t *testing.T) {
	t.Parallel()
	s := setUp(t, Config{})

	deserialize(t, s, preambleWith(t, map[string]any{"sampleRate": 8000}))

	if got := s.AudioInSampleRate(); got != 8000 {
		t.Errorf("AudioInSampleRate = %d, want 8000", got)
	}
}

func TestAudioBeforeThePreambleIsDropped(t *testing.T) {
	t.Parallel()
	s := setUp(t, Config{})

	if f := deserialize(t, s, binaryMsg(audio(frameBytes))); f != nil {
		t.Errorf("frame = %T, want none", f)
	}
}

func TestAConfiguredRateIsNotOverriddenByThePreamble(t *testing.T) {
	t.Parallel()
	s := setUp(t, Config{Audio: wsserver.AudioConfig{AudioInSampleRate: 8000}})

	deserialize(t, s, preamble(t))

	if got := s.AudioInSampleRate(); got != 8000 {
		t.Errorf("AudioInSampleRate = %d, want 8000", got)
	}
}

func TestATextMessageThatIsNotAnObjectIsIgnored(t *testing.T) {
	t.Parallel()
	s := setUp(t, Config{})

	if f := deserialize(t, s, text("[1, 2, 3]")); f != nil {
		t.Errorf("frame = %T %+v, want none", f, f)
	}
	if got := s.AudioInSampleRate(); got != 0 {
		t.Errorf("AudioInSampleRate = %d, want none", got)
	}
}

func TestTheWholePreambleIsAvailable(t *testing.T) {
	t.Parallel()
	s := connected(t, Config{})

	if got := s.CallMeta()["sipReason"]; got != "OK" {
		t.Errorf("CallMeta()[sipReason] = %v, want OK", got)
	}
	s.CallMeta()["sipReason"] = "edited"
	if got := s.CallMeta()["sipReason"]; got != "OK" {
		t.Errorf("CallMeta()[sipReason] after editing a copy = %v, want OK", got)
	}
}

func TestOutgoingAudioBeforeThePreambleIsDropped(t *testing.T) {
	t.Parallel()
	s := setUp(t, Config{})

	if m := serialize(t, s, frames.NewOutputAudioRawFrame(audio(960), pipelineRate, 1)); !m.Empty() {
		t.Errorf("Serialize = %d bytes, want nothing", len(m.Data))
	}
}

// botAudio is 20 ms at the pipeline rate.
func botAudio() *frames.OutputAudioRawFrame {
	return frames.NewOutputAudioRawFrame(audio(960), pipelineRate, 1)
}

func TestAudioIsSentAsRawBytes(t *testing.T) {
	t.Parallel()
	s := connected(t, Config{})

	got, written := 0, 0
	for range pump {
		m := serialize(t, s, botAudio())
		if m.Empty() {
			continue
		}
		if !m.Binary {
			t.Errorf("audio sent as text, want binary")
		}
		written++
		got += len(m.Data)
	}

	if written == 0 {
		t.Fatalf("no audio sent, want some")
	}
	assertAbout(t, "bytes sent", got, pump*960*jambonzRate/pipelineRate)
}

func TestInterruptionBecomesKillAudio(t *testing.T) {
	t.Parallel()
	s := connected(t, Config{})

	got := jsonOf(t, serialize(t, s, frames.NewInterruptionFrame()))

	if !maps.Equal(got, map[string]any{"type": "killAudio"}) {
		t.Errorf("Serialize(InterruptionFrame) = %v, want {\"type\":\"killAudio\"}", got)
	}
}

func TestTransportMessagesAreForwardedAsJSON(t *testing.T) {
	t.Parallel()
	s := connected(t, Config{})

	got := jsonOf(t, serialize(t, s, frames.NewOutputTransportMessageFrame(map[string]any{"type": "custom", "value": 1})))

	if !maps.Equal(got, map[string]any{"type": "custom", "value": float64(1)}) {
		t.Errorf("Serialize = %v, want {\"type\":\"custom\",\"value\":1}", got)
	}
}

func TestRTVIMessagesAreNotForwarded(t *testing.T) {
	t.Parallel()
	s := connected(t, Config{})

	m := serialize(t, s, frames.NewOutputTransportMessageFrame(map[string]any{"label": "rtvi-ai", "type": "bot-ready"}))

	if !m.Empty() {
		t.Errorf("Serialize = %q, want nothing", m.Data)
	}
}

func TestAnUnhandledFrameProducesNothing(t *testing.T) {
	t.Parallel()
	s := connected(t, Config{})

	if m := serialize(t, s, frames.NewTTSStartedFrame()); !m.Empty() {
		t.Errorf("Serialize = %q, want nothing", m.Data)
	}
}

func TestAudioKeepsFlowingAfterKillAudio(t *testing.T) {
	t.Parallel()
	s := connected(t, Config{})

	serialize(t, s, frames.NewInterruptionFrame())

	for range pump {
		if !serialize(t, s, botAudio()).Empty() {
			return
		}
	}
	t.Errorf("no audio sent after killAudio, want some")
}

// chunk is 20 ms at the pipeline rate, in samples.
const chunk = 480

func tone() *frames.OutputAudioRawFrame {
	b := make([]byte, 0, chunk*2)
	for n := range chunk {
		sample := int16(8000 * math.Sin(2*math.Pi*440*float64(n)/pipelineRate))
		b = binary.LittleEndian.AppendUint16(b, uint16(sample))
	}
	return frames.NewOutputAudioRawFrame(b, pipelineRate, 1)
}

func silence() *frames.OutputAudioRawFrame {
	return frames.NewOutputAudioRawFrame(make([]byte, chunk*2), pipelineRate, 1)
}

// assertSilent checks written holds samples, and none of them loud.
func assertSilent(t *testing.T, written []byte) {
	t.Helper()
	if len(written) < 2 {
		t.Fatalf("nothing written, want silence")
	}
	peak := 0
	for i := 0; i+1 < len(written); i += 2 {
		v := int(int16(binary.LittleEndian.Uint16(written[i:])))
		peak = max(peak, v, -v)
	}
	if peak >= 100 {
		t.Errorf("peak = %d, want under 100", peak)
	}
}

func TestPreviousUtteranceDoesNotLeakIntoTheNext(t *testing.T) {
	t.Parallel()
	s := connected(t, Config{})

	for range pump {
		serialize(t, s, tone())
	}
	// The silence the output transport ends an utterance with.
	serialize(t, s, silence())

	var written []byte
	for range pump {
		written = append(written, serialize(t, s, silence()).Data...)
	}

	assertSilent(t, written)
}

func TestAnInterruptionDiscardsTheCutOffSpeech(t *testing.T) {
	t.Parallel()
	s := connected(t, Config{})

	for range pump {
		serialize(t, s, tone())
	}

	serialize(t, s, frames.NewInterruptionFrame())

	var written []byte
	for range pump {
		written = append(written, serialize(t, s, silence()).Data...)
	}

	assertSilent(t, written)
}

// returnRateChunks is how many chunks the return rate tests send.
const returnRateChunks = pump * 3

func sentSamples(t *testing.T, cfg Config) (*Serializer, int) {
	t.Helper()
	s := connected(t, cfg)
	sent := 0
	for range returnRateChunks {
		sent += len(serialize(t, s, botAudio()).Data)
	}
	return s, sent / 2
}

func TestAudioGoesOutAtThePreambleRateByDefault(t *testing.T) {
	t.Parallel()
	s, samples := sentSamples(t, Config{})

	if got := s.AudioOutSampleRate(); got != jambonzRate {
		t.Errorf("AudioOutSampleRate = %d, want %d", got, jambonzRate)
	}
	assertAbout(t, "samples sent", samples, returnRateChunks*480*jambonzRate/pipelineRate)
}

func TestAConfiguredReturnRateIsUsed(t *testing.T) {
	t.Parallel()
	s, samples := sentSamples(t, Config{Audio: wsserver.AudioConfig{AudioOutSampleRate: 8000}})

	if got := s.AudioOutSampleRate(); got != 8000 {
		t.Errorf("AudioOutSampleRate = %d, want 8000", got)
	}
	assertAbout(t, "samples sent", samples, returnRateChunks*480*8000/pipelineRate)
}

func TestAnUnusableMixTypeIsReportedOnceAtWarning(t *testing.T) {
	var logs strings.Builder
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	defer slog.SetDefault(previous)
	s := mixTypeSerializer(t, "stereo")

	receivedAudio(t, s)

	if got := strings.Count(logs.String(), "level=WARN"); got != 1 {
		t.Errorf("logged %d warnings, want 1: %s", got, logs.String())
	}
	if !strings.Contains(logs.String(), "interleaves two channels") {
		t.Errorf("logged %q, want the reason stereo is refused", logs.String())
	}
}
