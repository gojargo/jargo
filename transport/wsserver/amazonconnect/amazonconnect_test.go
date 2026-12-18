package amazonconnect

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"reflect"
	"sync"
	"testing"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
)

func assertEqual[T any](t *testing.T, what string, got, want T) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%s = %#v, want %#v", what, got, want)
	}
}

func near(t *testing.T, what string, got, want, tolerance int) {
	t.Helper()
	if got < want-tolerance || got > want+tolerance {
		t.Errorf("%s = %d, want %d ± %d", what, got, want, tolerance)
	}
}

// recorder collects what an event's handlers saw.
type recorder[T any] struct {
	mu   sync.Mutex
	seen []T
}

func record[T any](s *Serializer, name string) *recorder[T] {
	r := &recorder[T]{}
	event.On(s.Events(), name, func(_ context.Context, v T) {
		r.mu.Lock()
		r.seen = append(r.seen, v)
		r.mu.Unlock()
	})
	return r
}

// got waits for the serializer's event handlers to finish and returns what
// they saw.
func (r *recorder[T]) got(t *testing.T, s *Serializer) []T {
	t.Helper()
	s.Events().Cleanup(t.Context())
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]T(nil), r.seen...)
}

// replyMessage is the agent message a protocol reply carries.
func replyMessage(t *testing.T, f frames.Frame) map[string]any {
	t.Helper()
	return obj(obj(unmarshal(t, raw(f))["result"])["message"])
}

// --------------------------------------------------------------- session init

func TestInitRepliesWithTheRequestID(t *testing.T) {
	t.Parallel()
	_, reply := started(t, voiceInit(), 16000, Config{})
	message := unmarshal(t, raw(reply))
	assertEqual(t, "id", message["id"], any("1"))
	body := obj(obj(message["result"])["message"])
	assertEqual(t, "event", obj(body["metadata"])[eventTypeKey], any("INIT_SESSION_RESPONSE"))
	assertEqual(t, "extensions", body["extensions"], any([]any{ExtensionURI}))
	response := obj(obj(list(body["parts"])[0])["data"])["initSessionResponse"]
	assertEqual(t, "initSessionResponse", response, any(map[string]any{"statusCode": "200"}))
}

func TestInitRecordsSessionDetails(t *testing.T) {
	t.Parallel()
	s := voice(t)
	assertEqual(t, "ContextID", s.ContextID(), "ctx-1")
	assertEqual(t, "ContactARN", s.ContactARN(), "arn:contact")
	assertEqual(t, "SupportedFinishTypes", s.SupportedFinishTypes(), []string{"COMPLETE", "ESCALATE"})
	assertEqual(t, "IsAudioSession", s.IsAudioSession(), true)
}

func TestAudioRatesAreTakenFromTheProposal(t *testing.T) {
	t.Parallel()
	s := voice(t)
	assertEqual(t, "AudioInSampleRate", s.AudioInSampleRate(), 8000)
	assertEqual(t, "AudioOutSampleRate", s.AudioOutSampleRate(), 16000)
}

func TestPreferredOutputRateCounterProposesTheFullConfig(t *testing.T) {
	t.Parallel()
	s, reply := started(t, voiceInit(), 16000, Config{PreferredOutputRate: 24000})
	response := obj(obj(obj(list(replyMessage(t, reply)["parts"])[0])["data"])["initSessionResponse"])
	want := map[string]any{
		"encoding": "LINEAR_PCM", "sampleRateHertz": float64(24000),
		"sampleSizeBits": float64(16), "channelCount": float64(1),
	}
	assertEqual(t, "audioOutputConfiguration", response["audioOutputConfiguration"], any(want))
	assertEqual(t, "AudioOutSampleRate", s.AudioOutSampleRate(), 24000)
}

func TestUnsupportedRateIsRejected(t *testing.T) {
	t.Parallel()
	s := newSerializer(t, Config{PreferredOutputRate: 44100})
	_, err := s.Deserialize(request(t, "INIT_SESSION", voiceInit()))
	if !errors.Is(err, ErrUnsupportedSampleRate) {
		t.Errorf("Deserialize error = %v, want ErrUnsupportedSampleRate", err)
	}
}

func TestChatSessionHasNoAudioAndKeepsHistory(t *testing.T) {
	t.Parallel()
	s := chat(t)
	assertEqual(t, "IsAudioSession", s.IsAudioSession(), false)
	assertEqual(t, "history text", obj(list(s.History()[0]["parts"])[0])["text"], any("hi"))
}

func TestReinitResetsReadiness(t *testing.T) {
	t.Parallel()
	s := voice(t)
	markReady(t, s)
	assertEqual(t, "IsReady", s.IsReady(), true)
	first(t, s, request(t, "INIT_SESSION", voiceInit()))
	assertEqual(t, "IsReady after INIT_SESSION", s.IsReady(), false)
}

func TestReadyEventHandlerFires(t *testing.T) {
	t.Parallel()
	s := voice(t)
	fired := 0
	var mu sync.Mutex
	event.OnSignal(s.Events(), EventReady, func(context.Context) {
		mu.Lock()
		fired++
		mu.Unlock()
	})
	markReady(t, s)
	s.Events().Cleanup(t.Context())
	mu.Lock()
	defer mu.Unlock()
	assertEqual(t, "on_ready firings", fired, 1)
}

// -------------------------------------------------------------------- inbound

func TestAudioIsResampledToThePipelineRate(t *testing.T) {
	t.Parallel()
	s, _ := started(t, voiceInit(), 16000, Config{})
	pcm := make([]byte, 320) // 20 ms at 8 kHz
	for i := 0; i < len(pcm); i += 2 {
		pcm[i] = 1
	}
	f := first(t, s, request(t, "", nil, audioPart(base64.StdEncoding.EncodeToString(pcm))))
	in, ok := f.(*frames.InputAudioRawFrame)
	if !ok {
		t.Fatalf("frame = %T, want *frames.InputAudioRawFrame", f)
	}
	assertEqual(t, "SampleRate", in.SampleRate, 16000)
	near(t, "len(Audio)", len(in.Audio), 640, 64)
}

func TestChatMessageBecomesAUserMessageThatRunsTheLLM(t *testing.T) {
	t.Parallel()
	s := chat(t)
	f := first(t, s, request(t, "", nil, textPart("my bill")))
	appended, ok := f.(*frames.LLMMessagesAppendFrame)
	if !ok {
		t.Fatalf("frame = %T, want *frames.LLMMessagesAppendFrame", f)
	}
	assertEqual(t, "Messages", appended.Messages, []frames.Message{{Role: frames.RoleUser, Text: "my bill"}})
	assertEqual(t, "RunLLM", appended.RunLLM, true)
}

func TestSilenceBecomesTheConfiguredUserMessage(t *testing.T) {
	t.Parallel()
	s := newSerializer(t, Config{SilenceMessage: "(still there?)"})
	if _, err := s.Deserialize(request(t, "INIT_SESSION", chatInit())); err != nil {
		t.Fatalf("Deserialize: %v", err)
	}
	f := first(t, s, request(t, "", nil, textPart(emptyUserInput)))
	assertEqual(t, "Messages", appended(t, f).Messages,
		[]frames.Message{{Role: frames.RoleUser, Text: "(still there?)"}})
}

func TestTextEventHandlerFiresForMessagesAndSilence(t *testing.T) {
	t.Parallel()
	s := chat(t)
	events := record[Text](s, EventText)
	for _, text := range []string{"my bill", emptyUserInput} {
		first(t, s, request(t, "", nil, textPart(text)))
	}
	assertEqual(t, "on_text", events.got(t, s), []Text{{Text: "my bill"}, {Text: emptyUserInput, Silence: true}})
}

func TestAKeypadEntryBecomesOneDTMFFramePerKey(t *testing.T) {
	t.Parallel()
	s := voice(t)
	fs, err := s.Deserialize(request(t, "DTMF_INPUT_COMPLETE", map[string]any{
		"dtmfInputComplete": map[string]any{"inputString": "12#*", "terminationReason": "END_CHARACTER"},
	}))
	if err != nil {
		t.Fatalf("Deserialize: %v", err)
	}
	var buttons []frames.KeypadEntry
	for _, f := range fs {
		dtmf, ok := f.(*frames.InputDTMFFrame)
		if !ok {
			t.Fatalf("frame = %T, want *frames.InputDTMFFrame", f)
		}
		buttons = append(buttons, dtmf.Button)
	}
	assertEqual(t, "buttons", buttons, []frames.KeypadEntry{
		frames.KeypadOne, frames.KeypadTwo, frames.KeypadPound, frames.KeypadStar,
	})
}

func fragment(t *testing.T, id string, number, total int, payload string) []byte {
	t.Helper()
	return request(t, "FRAGMENT", map[string]any{"fragment": map[string]any{
		"fragmentId": id, "partNumber": number, "totalParts": total, "payload": payload, "encoding": "base64",
	}})
}

func TestFragmentsAreReassembled(t *testing.T) {
	t.Parallel()
	s := chat(t)
	inner := request(t, "", nil, textPart("split across frames"))
	payload := base64.StdEncoding.EncodeToString(inner)
	halves := []string{payload[:len(payload)/2], payload[len(payload)/2:]}

	if f := first(t, s, fragment(t, "f-1", 1, 2, halves[1])); f != nil {
		t.Fatalf("first fragment gave %v, want no frame", f)
	}
	f := first(t, s, fragment(t, "f-1", 0, 2, halves[0]))
	assertEqual(t, "content", appended(t, f).Messages[0].Text, "split across frames")
}

func TestMalformedFrameGetsAJSONRPCError(t *testing.T) {
	t.Parallel()
	s := chat(t)
	reply := unmarshal(t, raw(first(t, s, []byte("not json"))))
	assertEqual(t, "code", obj(reply["error"])["code"], any(float64(-32700)))
	assertEqual(t, "domain", obj(list(obj(reply["error"])["data"])[0])["domain"], any("a2a-protocol.org"))
}

func TestUnknownMethodGetsAJSONRPCError(t *testing.T) {
	t.Parallel()
	s := chat(t)
	f := first(t, s, []byte(`{"jsonrpc": "2.0", "id": "9", "method": "GetTask"}`))
	reply := unmarshal(t, raw(f))
	assertEqual(t, "id", reply["id"], any("9"))
	assertEqual(t, "code", obj(reply["error"])["code"], any(float64(-32601)))
}

// --------------------------------------------------------------- voice output

func TestAudioIsHeldUntilTheChannelIsReady(t *testing.T) {
	t.Parallel()
	s := voice(t)
	assertEqual(t, "results", len(send(t, s, audio(320))), 0)
}

func TestResponseIsOneArtifactThenTraceThenStatus(t *testing.T) {
	t.Parallel()
	s := voice(t)
	markReady(t, s)
	out := send(t, s, userTurn("hello"), audio(320), audio(320), ttsText("hi"), ttsText("there"), stop())
	assertEqual(t, "events", eventsOf(t, out), []string{
		"AUDIO_RESPONSE_CHUNK", "AUDIO_RESPONSE_CHUNK", "AUDIO_RESPONSE_CHUNK", "TRACING_SPAN", "TASK_STATE_COMPLETED",
	})
	var appends, lasts []any
	artifacts := map[any]bool{}
	for _, r := range out[:3] {
		chunk := obj(r["artifactUpdate"])
		appends = append(appends, chunk["append"])
		lasts = append(lasts, chunk["lastChunk"])
		artifacts[obj(chunk["artifact"])["artifactId"]] = true
	}
	assertEqual(t, "append", appends, []any{false, true, true})
	assertEqual(t, "lastChunk", lasts, []any{false, false, true})
	assertEqual(t, "artifacts", len(artifacts), 1)
	tasks := map[any]bool{}
	for _, r := range out {
		tasks[taskOf(r)] = true
	}
	assertEqual(t, "tasks", len(tasks), 1)
	assertEqual(t, "trace", traceContents(t, out), []string{"hello", "hi there"})
}

// chunkAudio is the audio an artifact chunk carries.
func chunkAudio(t *testing.T, result map[string]any) []byte {
	t.Helper()
	part := obj(list(obj(obj(result["artifactUpdate"])["artifact"])["parts"])[0])
	b, err := base64.StdEncoding.DecodeString(str(part["raw"]))
	if err != nil {
		t.Fatalf("decode chunk: %v", err)
	}
	return b
}

func TestOutputAudioIsResampledToTheWireRate(t *testing.T) {
	t.Parallel()
	s, _ := started(t, voiceInit(), 16000, Config{PreferredOutputRate: 8000})
	markReady(t, s)
	out := send(t, s, audio(640))
	near(t, "len(raw)", len(chunkAudio(t, out[0])), 640, 64)
}

func TestLargeAudioIsSplitIntoIndependentChunks(t *testing.T) {
	t.Parallel()
	s, _ := started(t, voiceInit(), 16000, Config{MaxAudioChunkBytes: 1000})
	markReady(t, s)
	out := send(t, s, audio(1500))
	largest := 0
	for _, r := range out {
		largest = max(largest, len(chunkAudio(t, r)))
	}
	if largest > 1000 || len(out) < 3 {
		t.Errorf("%d chunks of at most %d bytes, want at least 3 of at most 1000", len(out), largest)
	}
}

func TestTraceCarriesRequiredFields(t *testing.T) {
	t.Parallel()
	s, _ := started(t, voiceInit(), 16000, Config{AgentName: "bot", Model: "m"})
	s.SetTraceContext("00-550e8400e29b41d4a716446655440000-6ba7b8109dad11d1-01")
	markReady(t, s)
	out := send(t, s, userTurn("q"), audio(320), ttsText("a"), stop())
	var trace map[string]any
	for _, r := range out {
		if _, ok := r["artifactUpdate"]; ok && eventOf(t, r) == "TRACING_SPAN" {
			trace = r
			break
		}
	}
	assertEqual(t, "trace task", taskOf(trace), taskOf(out[0]))
	span := spansOf(t, out)[0]
	assertEqual(t, "traceId", span["traceId"], any("550e8400e29b41d4a716446655440000"))
	assertEqual(t, "parentSpanId", span["parentSpanId"], any("6ba7b8109dad11d1"))
	assertEqual(t, "name", span["name"], any("invoke_agent bot"))
	assertSpanTimes(t, span)
	assertEqual(t, "trace", traceContents(t, out), []string{"q", "a"})
	assertEqual(t, "model", attrs(span)["gen_ai.request.model"], "m")
}

// assertSpanTimes checks that a span ends no earlier than it starts, and starts
// after the epoch.
func assertSpanTimes(t *testing.T, span map[string]any) {
	t.Helper()
	start, end := json.Number(str(span["startTimeUnixNano"])), json.Number(str(span["endTimeUnixNano"]))
	s, err1 := start.Int64()
	e, err2 := end.Int64()
	if err1 != nil || err2 != nil || s <= 0 || e < s {
		t.Errorf("span times start=%v end=%v, want 0 < start <= end", start, end)
	}
}

func TestInterruptionFlushesPlaybackAndClosesTheTaskWithoutLastChunk(t *testing.T) {
	t.Parallel()
	s := voice(t)
	markReady(t, s)
	send(t, s, audio(320))
	out := send(t, s, frames.NewInterruptionFrame())
	assertEqual(t, "events", eventsOf(t, out), []string{"INTERRUPTION", "TRACING_SPAN", "TASK_STATE_COMPLETED"})
}

func TestIdleInterruptionSendsNothing(t *testing.T) {
	t.Parallel()
	s := voice(t)
	markReady(t, s)
	assertEqual(t, "results", len(send(t, s, frames.NewInterruptionFrame())), 0)
}

func TestTheEndOfTheLLMResponseDoesNotCloseAVoiceResponse(t *testing.T) {
	t.Parallel()
	s := voice(t)
	markReady(t, s)
	out := send(t, s, audio(320), ttsText("Hi"), responseEnd())
	assertEqual(t, "events", eventsOf(t, out), []string{"AUDIO_RESPONSE_CHUNK"})
}

func TestASpeechStopWithNoOpenResponseSendsNothing(t *testing.T) {
	t.Parallel()
	s := voice(t)
	markReady(t, s)
	assertEqual(t, "results", len(send(t, s, stop())), 0)
}

func TestAnInterruptedResponseDoesNotLeakItsTextIntoTheNextTrace(t *testing.T) {
	t.Parallel()
	s := voice(t)
	markReady(t, s)
	send(t, s, audio(320), ttsText("cut off"), frames.NewInterruptionFrame())
	out := send(t, s, audio(320), ttsText("fresh"), stop())
	contents := traceContents(t, out)
	assertEqual(t, "agent text", contents[len(contents)-1], "fresh")
}

// ---------------------------------------------------------------- chat output

func TestTextResponseMarksOnlyTheFinalChunkLast(t *testing.T) {
	t.Parallel()
	s := chat(t)
	markReady(t, s)
	first(t, s, request(t, "", nil, textPart("why")))
	out := send(t, s, responseStart(), llmText("Your bill "), llmText("went up "), llmText("by $4."), responseEnd())
	assertEqual(t, "events", eventsOf(t, out), []string{
		"TEXT_RESPONSE_CHUNK", "TEXT_RESPONSE_CHUNK", "TEXT_RESPONSE_CHUNK", "TRACING_SPAN", "TASK_STATE_COMPLETED",
	})
	var text string
	var appends, lasts []any
	for _, r := range out[:3] {
		chunk := obj(r["artifactUpdate"])
		text += str(obj(list(obj(chunk["artifact"])["parts"])[0])["text"])
		appends = append(appends, chunk["append"])
		lasts = append(lasts, chunk["lastChunk"])
	}
	assertEqual(t, "text", text, "Your bill went up by $4.")
	assertEqual(t, "lastChunk", lasts, []any{false, false, true})
	assertEqual(t, "append", appends, []any{false, true, true})
	assertEqual(t, "trace", traceContents(t, out), []string{"why", "Your bill went up by $4."})
}

func TestTextIsHeldUntilTheChannelIsReady(t *testing.T) {
	t.Parallel()
	s := chat(t)
	assertEqual(t, "results", len(send(t, s, llmText("hi"))), 0)
}

func TestAudioFramesAreIgnoredInAChatSession(t *testing.T) {
	t.Parallel()
	s := chat(t)
	markReady(t, s)
	assertEqual(t, "results", len(send(t, s, audio(320))), 0)
}

func TestTheSilenceMarkerIsNotRecordedAsCustomerText(t *testing.T) {
	t.Parallel()
	s := chat(t)
	markReady(t, s)
	first(t, s, request(t, "", nil, textPart(emptyUserInput)))
	out := send(t, s, llmText("Still there?"), responseEnd())
	assertEqual(t, "trace", traceContents(t, out), []string{noTranscript, "Still there?"})
}

// --------------------------------------------------------- finish and failure

// statusMessage is the message a status update carries.
func statusMessage(result map[string]any) map[string]any {
	return obj(obj(obj(result["statusUpdate"])["status"])["message"])
}

func statusData(result map[string]any) map[string]any {
	return obj(obj(list(statusMessage(result)["parts"])[0])["data"])
}

func TestFinishCarriesTypeAndReasonThenSilencesTheSession(t *testing.T) {
	t.Parallel()
	s := voice(t)
	markReady(t, s)
	out := send(t, s, FinishMessage(FinishEscalate, "wants a person"))
	last := out[len(out)-1]
	assertEqual(t, "state", obj(obj(last["statusUpdate"])["status"])["state"], any("TASK_STATE_COMPLETED"))
	assertEqual(t, "event", obj(statusMessage(last)["metadata"])[eventTypeKey], any("FINISH"))
	assertEqual(t, "finish", statusData(last)["finish"],
		any(map[string]any{"type": "ESCALATE", "reason": "wants a person"}))
	assertEqual(t, "results after finish", len(send(t, s, audio(320))), 0)
}

func TestFinishTypeMustBeSupported(t *testing.T) {
	t.Parallel()
	s := chat(t) // supports COMPLETE only
	markReady(t, s)
	assertEqual(t, "results", len(send(t, s, FinishMessage(FinishEscalate, "x"))), 0)
}

func TestFinishClosesAnOpenResponseFirst(t *testing.T) {
	t.Parallel()
	s := voice(t)
	markReady(t, s)
	out := send(t, s, audio(320), FinishMessage(FinishComplete, "done"))
	assertEqual(t, "events", eventsOf(t, out), []string{
		"AUDIO_RESPONSE_CHUNK", "AUDIO_RESPONSE_CHUNK", "TRACING_SPAN", "TASK_STATE_COMPLETED",
	})
	assertEqual(t, "finish", statusData(out[len(out)-1])["finish"],
		any(map[string]any{"type": "COMPLETE", "reason": "done"}))
	tasks := map[any]bool{}
	for _, r := range out {
		tasks[taskOf(r)] = true
	}
	assertEqual(t, "tasks", len(tasks), 1)
}

func TestFailureSendsAStructuredErrorAndEndsTheSession(t *testing.T) {
	t.Parallel()
	s := voice(t)
	markReady(t, s)
	out := send(t, s, ErrorMessage(424, "lookup timed out", ErrorCategoryDependencyFailure))
	last := out[len(out)-1]
	assertEqual(t, "state", obj(obj(last["statusUpdate"])["status"])["state"], any("TASK_STATE_FAILED"))
	assertEqual(t, "error", statusData(last)["error"], any(map[string]any{
		"errorCode": float64(424), "errorReason": "lookup timed out", "errorCategory": "DEPENDENCY_FAILURE",
	}))
	assertEqual(t, "results after failure", len(send(t, s, audio(320))), 0)
}

func TestAFailedTurnIsTracedWithTheErrorBeforeTheStatus(t *testing.T) {
	t.Parallel()
	s := voice(t)
	markReady(t, s)
	out := send(t, s, ErrorMessage(424, "lookup timed out", ErrorCategoryDependencyFailure))
	assertEqual(t, "events", eventsOf(t, out), []string{"TRACING_SPAN", "TASK_STATE_FAILED"})
	root := spansOf(t, out)[0]
	assertEqual(t, "status", root["status"], any(map[string]any{"code": float64(2), "message": "lookup timed out"}))
	assertEqual(t, "error type", attrs(root)["aws.connect.error.type"], "DEPENDENCY_FAILURE")
}
