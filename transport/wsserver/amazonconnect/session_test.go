package amazonconnect

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/frames"
)

// ----------------------------------------------------------------- tool spans

// respond sends one voice response that makes the tool calls given.
func respond(t *testing.T, toolCalls ...[]frames.Frame) []map[string]any {
	t.Helper()
	s := voice(t)
	markReady(t, s)
	fs := []frames.Frame{audio(320), ttsText("a")}
	for _, call := range toolCalls {
		fs = append(fs, call...)
	}
	return send(t, s, append(fs, stop())...)
}

func TestEachToolCallIsAChildSpanWithInputAndResult(t *testing.T) {
	t.Parallel()
	spans := spansOf(t, respond(t, toolCall("lookup", "call-1", nil)))
	if len(spans) != 2 {
		t.Fatalf("%d spans, want 2", len(spans))
	}
	root, tool := spans[0], spans[1]
	assertEqual(t, "name", tool["name"], any("execute_tool lookup"))
	assertEqual(t, "parentSpanId", tool["parentSpanId"], root["spanId"])
	assertEqual(t, "traceId", tool["traceId"], root["traceId"])
	assertSpanTimes(t, tool)
	assertEqual(t, "tool_id", attrs(tool)["aws.connect.span.message.tool_id"], "call-1")
	assertEqual(t, "tool name", attrs(tool)["gen_ai.tool.name"], "lookup")
	assertEqual(t, "status", tool["status"], any(map[string]any{"code": float64(1)}))
	roles := map[string]map[string]string{}
	for _, e := range list(tool["events"]) {
		a := attrs(obj(e))
		roles[a["aws.connect.span.message.role"]] = a
	}
	var input map[string]any
	if err := json.Unmarshal([]byte(roles["input"]["aws.connect.span.message.content"]), &input); err != nil {
		t.Fatalf("input content: %v", err)
	}
	assertEqual(t, "input", input, map[string]any{"order": float64(7)})
	assertEqual(t, "output", roles["output"]["aws.connect.span.message.content"], "ok")
}

func TestAFailedToolCallMarksItsSpanAsAnError(t *testing.T) {
	t.Parallel()
	spans := spansOf(t, respond(t, toolCall("lookup", "call-1", func(r *frames.FunctionCallResultFrame) {
		r.Error = "timed out"
	})))
	assertEqual(t, "status", spans[1]["status"], any(map[string]any{"code": float64(2), "message": "timed out"}))
	assertEqual(t, "error type", attrs(spans[1])["aws.connect.error.type"], "TOOL_ERROR")
}

func TestAResponseWithoutToolCallsHasOnlyTheRootSpan(t *testing.T) {
	t.Parallel()
	assertEqual(t, "spans", len(spansOf(t, respond(t))), 1)
}

func TestAResultWithoutItsStartStillProducesASpan(t *testing.T) {
	t.Parallel()
	s := voice(t)
	markReady(t, s)
	out := send(t, s, audio(320), result("lookup", "c1", "{}", "ok"), stop())
	assertEqual(t, "name", spansOf(t, out)[1]["name"], any("execute_tool lookup"))
}

func TestChatResponsesCarryToolSpansToo(t *testing.T) {
	t.Parallel()
	s := chat(t)
	markReady(t, s)
	call := toolCall("lookup", "call-1", func(r *frames.FunctionCallResultFrame) { r.RunLLM = new(false) })
	out := send(t, s, with(append([]frames.Frame{llmText("hi")}, call...), responseEnd())...)
	assertEqual(t, "spans", len(spansOf(t, out)), 2)
}

func TestFinishIsTracedBeforeItsStatus(t *testing.T) {
	t.Parallel()
	s := voice(t)
	markReady(t, s)
	call := toolCall("end_call", "c9", func(r *frames.FunctionCallResultFrame) {
		r.Result = `{"status": "handing back"}`
		r.RunLLM = new(false)
	})
	out := send(t, s, with(append([]frames.Frame{userTurn("bye")}, call...), FinishMessage(FinishComplete, "done"))...)
	assertEqual(t, "events", eventsOf(t, out), []string{"TRACING_SPAN", "TASK_STATE_COMPLETED"})
	assertEqual(t, "task", taskOf(out[0]), taskOf(out[1]))
	assertEqual(t, "tool span", spansOf(t, out)[1]["name"], any("execute_tool end_call"))
	assertEqual(t, "user text", traceContents(t, out)[0], "bye")
}

func TestACancelledToolCallIsNotTraced(t *testing.T) {
	t.Parallel()
	spans := spansOf(t, respond(t, []frames.Frame{inProgress("slow", "c1", "{}"), cancel("slow", "c1", false)}))
	assertEqual(t, "spans", len(spans), 1)
}

func TestAnIntermediateAsyncResultIsNotAFinishedCall(t *testing.T) {
	t.Parallel()
	intermediate := result("slow", "c1", "{}", "working")
	intermediate.Properties = &frames.FunctionCallResultProperties{IsFinal: new(false)}
	spans := spansOf(t, respond(t, []frames.Frame{inProgress("slow", "c1", "{}"), intermediate}))
	assertEqual(t, "spans", len(spans), 1)
}

// ---------------------------------------------------------- tool call follow-up

func TestChatResponseStaysOpenForTheAnswerAfterAToolCall(t *testing.T) {
	t.Parallel()
	s := chat(t)
	markReady(t, s)
	answer := result("weather", "c1", `{"city": "Seattle"}`, "sunny")
	answer.RunLLM = new(true)
	out := send(t, s,
		responseStart(),
		llmText("Checking."),
		callsStarted(call("weather", "c1")),
		inProgress("weather", "c1", `{"city": "Seattle"}`),
		responseEnd(),
		answer,
		responseStart(),
		llmText("It is sunny."),
		responseEnd(),
	)
	assertEqual(t, "statuses", statuses(out), []string{"TASK_STATE_COMPLETED"})
	contents := traceContents(t, out)
	assertEqual(t, "agent text", contents[len(contents)-1], "Checking. It is sunny.")
	var names []any
	for _, span := range spansOf(t, out) {
		names = append(names, span["name"])
	}
	assertEqual(t, "spans", names, []any{"invoke_agent " + DefaultAgentName, "execute_tool weather"})
}

func TestChatResponseClosesWhenTheToolResultNeedsNoAnswer(t *testing.T) {
	t.Parallel()
	s := chat(t)
	markReady(t, s)
	out := send(t, s, llmText("Bye."), callsStarted(call("end_call", "c1")),
		inProgress("end_call", "c1", "{}"), responseEnd())
	assertEqual(t, "statuses", len(statuses(out)), 0)

	done := result("end_call", "c1", "{}", "ok")
	done.RunLLM = new(false)
	out = send(t, s, done)
	assertEqual(t, "events", eventsOf(t, out), []string{"TEXT_RESPONSE_CHUNK", "TRACING_SPAN", "TASK_STATE_COMPLETED"})
	contents := traceContents(t, out)
	assertEqual(t, "agent text", contents[len(contents)-1], "Bye. ")
}

// ------------------------------------------------------------------ user text

// closeWith sends a voice response saying agentText and returns what its trace
// reports the customer said.
func closeWith(t *testing.T, s *Serializer, agentText string) string {
	t.Helper()
	return traceContents(t, send(t, s, audio(320), ttsText(agentText), stop()))[0]
}

func TestTheTraceRecordsTheLatestUserTurn(t *testing.T) {
	t.Parallel()
	s := voice(t)
	markReady(t, s)
	send(t, s, userTurn("first"))
	send(t, s, userTurn("what is my balance"))
	assertEqual(t, "user text", closeWith(t, s, "Ten dollars."), "what is my balance")
}

func TestARepeatedMessageIsReportedEveryTime(t *testing.T) {
	t.Parallel()
	s := voice(t)
	markReady(t, s)
	send(t, s, userTurn("yes"))
	assertEqual(t, "first user text", closeWith(t, s, "Done."), "yes")
	send(t, s, userTurn("yes"))
	assertEqual(t, "second user text", closeWith(t, s, "Again."), "yes")
}

func TestWithoutATurnThereIsNoTranscript(t *testing.T) {
	t.Parallel()
	s := voice(t)
	markReady(t, s)
	assertEqual(t, "user text", closeWith(t, s, "Hello."), noTranscript)
}

func TestTheAnswerToAToolResultReportsTheCustomersLastMessage(t *testing.T) {
	t.Parallel()
	s := voice(t)
	markReady(t, s)

	firstOut := send(t, s, with(append([]frames.Frame{userTurn("weather in Seattle"), audio(320)},
		toolCall("weather", "c1", nil)...), ttsText("Checking."), stop())...)
	assertEqual(t, "first user text", traceContents(t, firstOut)[0], "weather in Seattle")

	second := send(t, s, audio(320), ttsText("Sunny."), stop())
	assertEqual(t, "second user text", traceContents(t, second)[0], "weather in Seattle")

	third := send(t, s, audio(320), ttsText("Anything else?"), stop())
	assertEqual(t, "third user text", traceContents(t, third)[0], noTranscript)
}

// --------------------------------------------------------- response bookkeeping

func TestATimedOutToolCallKeepsTheAnswerInTheSameResponse(t *testing.T) {
	t.Parallel()
	s := chat(t)
	markReady(t, s)
	out := send(t, s,
		responseStart(),
		llmText("Checking."),
		callsStarted(call("slow", "c1")),
		inProgress("slow", "c1", "{}"),
		responseEnd(),
		cancel("slow", "c1", true),
		responseStart(),
		llmText("It timed out."),
		responseEnd(),
	)
	assertEqual(t, "statuses", statuses(out), []string{"TASK_STATE_COMPLETED"})
	toolSpan := spansOf(t, out)[1]
	assertEqual(t, "name", toolSpan["name"], any("execute_tool slow"))
	assertEqual(t, "status code", obj(toolSpan["status"])["code"], any(float64(2)))
	contents := traceContents(t, out)
	assertEqual(t, "agent text", contents[len(contents)-1], "Checking. It timed out.")
}

func TestAKeypadEntryIsTheUserTextOfTheNextTrace(t *testing.T) {
	t.Parallel()
	s := voice(t)
	markReady(t, s)
	send(t, s, userTurn("my account number"))
	send(t, s, audio(320), stop())
	if _, err := s.Deserialize(request(t, "DTMF_INPUT_COMPLETE",
		map[string]any{"dtmfInputComplete": map[string]any{"inputString": "1234"}})); err != nil {
		t.Fatalf("Deserialize: %v", err)
	}
	out := send(t, s, audio(320), ttsText("Thanks."), stop())
	assertEqual(t, "user text", traceContents(t, out)[0], "1234")
}

func TestTextWrittenBeforeReadyIsNotReportedAfterIt(t *testing.T) {
	t.Parallel()
	s := chat(t)
	send(t, s, llmText("Too early."), responseEnd())
	markReady(t, s)
	out := send(t, s, llmText("Hello."), responseEnd())
	assertEqual(t, "agent text", traceContents(t, out)[1], "Hello.")
}

func TestACancelledToolCallLetsTheDeferredResponseEnd(t *testing.T) {
	t.Parallel()
	s := chat(t)
	markReady(t, s)
	out := send(t, s, responseStart(), llmText("Checking."), callsStarted(call("slow", "c1")),
		inProgress("slow", "c1", "{}"), responseEnd())
	assertEqual(t, "statuses", len(statuses(out)), 0)

	out = send(t, s, cancel("slow", "c1", false))
	assertEqual(t, "events", eventsOf(t, out), []string{"TEXT_RESPONSE_CHUNK", "TRACING_SPAN", "TASK_STATE_COMPLETED"})

	later := send(t, s, responseStart(), llmText("Hi."), responseEnd())
	assertEqual(t, "last event", eventOf(t, later[len(later)-1]), "TASK_STATE_COMPLETED")
}

func TestWordsThatTrailTheEndOfTheSpeechDoNotReachTheNextTrace(t *testing.T) {
	t.Parallel()
	s := voice(t)
	markReady(t, s)
	firstOut := send(t, s, audio(320), ttsText("Hello"), stop(), ttsText("there."))
	assertEqual(t, "first agent text", traceContents(t, firstOut)[1], "Hello")

	second := send(t, s, audio(320), ttsText("Bye."), stop())
	assertEqual(t, "second agent text", traceContents(t, second)[1], "Bye.")
}

// ---------------------------------------------------------- delegated session

func TestTheModeIsReadFromInitSession(t *testing.T) {
	t.Parallel()
	delegated, _ := started(t, delegateInit(), 16000, Config{})
	handoffInit := map[string]any{"initSession": map[string]any{"interactionMode": "HANDOFF"}}
	handedOff, _ := started(t, handoffInit, 16000, Config{})
	unspecified := chat(t)

	assertEqual(t, "delegated IsDelegated", delegated.IsDelegated(), true)
	assertEqual(t, "delegated InteractionMode", delegated.InteractionMode(), InteractionDelegate)
	assertEqual(t, "handed off IsDelegated", handedOff.IsDelegated(), false)
	assertEqual(t, "handed off InteractionMode", handedOff.InteractionMode(), InteractionHandoff)
	assertEqual(t, "unspecified InteractionMode", unspecified.InteractionMode(), InteractionHandoff)
}

func TestADelegatedSessionNeedsNoReadyEvent(t *testing.T) {
	t.Parallel()
	s, _ := started(t, delegateInit(), 16000, Config{})
	assertEqual(t, "IsReady", s.IsReady(), true)

	out := send(t, s, llmText("Approved."), responseEnd())
	assertEqual(t, "events", eventsOf(t, out), []string{"TEXT_RESPONSE_CHUNK", "TRACING_SPAN", "TASK_STATE_COMPLETED"})
	contents := traceContents(t, out)
	assertEqual(t, "agent text", contents[len(contents)-1], "Approved.")
}

func TestAHandoffSessionStillWaitsForReady(t *testing.T) {
	t.Parallel()
	s, _ := started(t, map[string]any{"initSession": map[string]any{"interactionMode": "HANDOFF"}}, 16000, Config{})
	assertEqual(t, "IsReady", s.IsReady(), false)
	assertEqual(t, "results", len(send(t, s, llmText("Early."), responseEnd())), 0)
}

func TestTheRequestTextReachesThePipeline(t *testing.T) {
	t.Parallel()
	s, _ := started(t, delegateInit(), 16000, Config{})
	f := first(t, s, request(t, "", nil, map[string]any{"text": "12345"}))
	appended, ok := f.(*frames.LLMMessagesAppendFrame)
	if !ok {
		t.Fatalf("frame = %T, want *frames.LLMMessagesAppendFrame", f)
	}
	assertEqual(t, "content", appended.Messages[0].Text, "12345")
}

func TestFinishIsNotSent(t *testing.T) {
	t.Parallel()
	s, _ := started(t, delegateInit(), 16000, Config{})
	assertEqual(t, "results", len(send(t, s, FinishMessage(FinishComplete, "done"))), 0)
}

func TestANewInitSessionChangesTheMode(t *testing.T) {
	t.Parallel()
	s, _ := started(t, delegateInit(), 16000, Config{})
	first(t, s, request(t, "INIT_SESSION", map[string]any{"initSession": map[string]any{}}))
	assertEqual(t, "IsDelegated", s.IsDelegated(), false)
	assertEqual(t, "IsReady", s.IsReady(), false)
}

// ---------------------------------------------------------- session accessors

func TestInitDetailsAreExposed(t *testing.T) {
	t.Parallel()
	init := voiceInit()
	session := obj(init["initSession"])
	session["contactContext"] = map[string]any{"channel": "VOICE"}
	session["history"] = []any{map[string]any{
		"messageId": "h", "role": "ROLE_USER", "parts": []any{map[string]any{"text": "hi"}},
	}}
	s, _ := started(t, init, 16000, Config{})

	assertEqual(t, "InstanceARN", s.InstanceARN(), "arn:instance")
	assertEqual(t, "ContactContext", s.ContactContext(), map[string]any{"channel": "VOICE"})
	assertEqual(t, "history id", s.History()[0]["messageId"], any("h"))
}

// -------------------------------------------------------- inbound edge cases

func TestInterruptionAndErrorEventsReachTheirHandlers(t *testing.T) {
	t.Parallel()
	s := voice(t)
	interruptions := record[map[string]any](s, EventInterruption)
	errs := record[map[string]any](s, EventError)

	first(t, s, request(t, "INTERRUPTION",
		map[string]any{"interruption": map[string]any{"type": "DTMF_INPUT", "reason": "keypress"}}))
	first(t, s, request(t, "ERROR", map[string]any{"error": map[string]any{"errorCode": 408, "errorCategory": "TIMEOUT"}}))

	gotInterruptions := interruptions.got(t, s)
	gotErrors := errs.got(t, s)
	if len(gotInterruptions) != 1 || len(gotErrors) != 1 {
		t.Fatalf("%d interruptions and %d errors, want one each", len(gotInterruptions), len(gotErrors))
	}
	assertEqual(t, "interruption type", gotInterruptions[0]["type"], any("DTMF_INPUT"))
	assertEqual(t, "error code", obj(gotErrors[0]["error"])["errorCode"], any(json.Number("408")))
}

func TestAJSONValueThatIsNotAnObjectGetsAParseError(t *testing.T) {
	t.Parallel()
	s := chat(t)
	reply := unmarshal(t, raw(first(t, s, []byte("[1, 2]"))))
	assertEqual(t, "code", obj(reply["error"])["code"], any(float64(-32700)))
}

func TestAJSONRPCErrorFromConnectIsNotAnswered(t *testing.T) {
	t.Parallel()
	s := chat(t)
	f := first(t, s, []byte(`{"jsonrpc": "2.0", "id": "1", "error": {"code": -1, "message": "x"}}`))
	if f != nil {
		t.Errorf("frame = %v, want none", f)
	}
}

func TestAMessageWithoutContentIsIgnored(t *testing.T) {
	t.Parallel()
	s := chat(t)
	if f := first(t, s, request(t, "", nil, map[string]any{"mediaType": "x"})); f != nil {
		t.Errorf("frame = %v, want none", f)
	}
}

func TestEmptyCallerAudioProducesNoFrame(t *testing.T) {
	t.Parallel()
	s := voice(t)
	if f := first(t, s, request(t, "", nil, audioPart(""))); f != nil {
		t.Errorf("frame = %v, want none", f)
	}
}

func TestTakeRawReplyIgnoresOtherFrames(t *testing.T) {
	t.Parallel()
	assertEqual(t, "no frames", TakeRawReply(nil), "")
	assertEqual(t, "interruption", TakeRawReply([]frames.Frame{frames.NewInterruptionFrame()}), "")
}

// ------------------------------------------------------- outbound edge cases

func TestUnrelatedTransportMessagesProduceNothing(t *testing.T) {
	t.Parallel()
	s := voice(t)
	markReady(t, s)
	assertEqual(t, "object", len(send(t, s, frames.NewOutputTransportMessageFrame(map[string]any{"x": 1}))), 0)
	assertEqual(t, "text", len(send(t, s, frames.NewOutputTransportMessageFrame("text"))), 0)
}

func TestProtocolRepliesPassThroughEvenAfterAFinish(t *testing.T) {
	t.Parallel()
	s := voice(t)
	markReady(t, s)
	send(t, s, FinishMessage(FinishComplete, "done"))
	payloads, err := s.Serialize(frames.NewOutputTransportMessageFrame(map[string]any{"connect_a2a_raw": "{}"}))
	if err != nil {
		t.Fatalf("Serialize: %v", err)
	}
	if len(payloads) != 1 || string(payloads[0].Data) != "{}" || payloads[0].Binary {
		t.Errorf("payloads = %v, want the reply as text", payloads)
	}
}

func TestAFrameThatBecomesSeveralMessagesReturnsThemInOrder(t *testing.T) {
	t.Parallel()
	s := voice(t)
	markReady(t, s)
	payloads, err := s.Serialize(audio(20000))
	if err != nil {
		t.Fatalf("Serialize: %v", err)
	}
	if len(payloads) <= 1 {
		t.Errorf("%d payloads, want several", len(payloads))
	}
}

func TestSilentAudioAfterAResampleToNothingIsDropped(t *testing.T) {
	t.Parallel()
	s := voice(t)
	markReady(t, s)
	assertEqual(t, "results", len(send(t, s, frames.NewOutputAudioRawFrame(nil, 16000, 1))), 0)
}

func TestOtherFramesAreIgnored(t *testing.T) {
	t.Parallel()
	s := voice(t)
	assertEqual(t, "results", len(send(t, s, frames.NewInputAudioRawFrame([]byte{0, 0}, 16000, 1))), 0)
}

// ------------------------------------------------------------ review findings

func TestTheAudioChunkLimitMustBeAPositiveEvenNumber(t *testing.T) {
	t.Parallel()
	for _, size := range []int{-2, 3} {
		if _, err := New(Config{MaxAudioChunkBytes: size}); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("New(MaxAudioChunkBytes: %d) error = %v, want ErrInvalidConfig", size, err)
		}
	}
	// Zero is the default rather than a size.
	s, err := New(Config{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	assertEqual(t, "default MaxAudioChunkBytes", s.cfg.MaxAudioChunkBytes, DefaultMaxAudioChunkBytes)
}

func TestASplitAudioWriteKeepsItsOrder(t *testing.T) {
	t.Parallel()
	s, _ := started(t, voiceInit(), 16000, Config{MaxAudioChunkBytes: 4})
	markReady(t, s)
	pcm := make([]byte, 16)
	for i := range pcm {
		pcm[i] = byte(i + 1)
	}
	out := send(t, s, frames.NewOutputAudioRawFrame(pcm, 16000, 1))
	var joined []byte
	for i, r := range out {
		chunk := obj(r["artifactUpdate"])
		assertEqual(t, "append", chunk["append"], any(i > 0))
		part := chunkAudio(t, r)
		assertEqual(t, "chunk size", len(part), 4)
		joined = append(joined, part...)
	}
	if !bytes.Equal(joined, pcm) {
		t.Errorf("chunks = %v, want %v", joined, pcm)
	}
}

func TestSessionsDoNotShareNegotiatedRates(t *testing.T) {
	t.Parallel()
	cfg := Config{}
	firstSession, second := newSerializer(t, cfg), newSerializer(t, cfg)
	if _, err := firstSession.Deserialize(request(t, "INIT_SESSION", voiceInit())); err != nil {
		t.Fatalf("Deserialize: %v", err)
	}
	other := voiceInit()
	obj(other["initSession"])["audioInputConfiguration"] = audioConfig(16000)
	if _, err := second.Deserialize(request(t, "INIT_SESSION", other)); err != nil {
		t.Fatalf("Deserialize: %v", err)
	}
	assertEqual(t, "first AudioInSampleRate", firstSession.AudioInSampleRate(), 8000)
	assertEqual(t, "second AudioInSampleRate", second.AudioInSampleRate(), 16000)
	assertEqual(t, "config AudioInSampleRate", cfg.Audio.AudioInSampleRate, 0)
}

func TestAChatResponseClosesWhenTheToolResultRunsNoInference(t *testing.T) {
	t.Parallel()
	noResult := result("lookup", "c1", "{}", "")
	noInference := result("lookup", "c1", "{}", "ok")
	noInference.Properties = &frames.FunctionCallResultProperties{RunLLM: new(false)}
	for name, answer := range map[string]*frames.FunctionCallResultFrame{
		"no result": noResult, "no inference": noInference,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := chat(t)
			markReady(t, s)
			out := send(t, s,
				responseStart(),
				llmText("Checking."),
				callsStarted(call("lookup", "c1")),
				inProgress("lookup", "c1", "{}"),
				responseEnd(),
				answer,
			)
			assertEqual(t, "statuses", statuses(out), []string{"TASK_STATE_COMPLETED"})
		})
	}
}

func TestSilenceAfterAToolTurnHasNoTranscript(t *testing.T) {
	t.Parallel()
	s := chat(t)
	markReady(t, s)
	send(t, s, userTurn("order status?"))
	noResult := toolCall("lookup", "call-1", func(r *frames.FunctionCallResultFrame) { r.Result = "" })
	send(t, s, with([]frames.Frame{llmText("Checking.")}, noResult...)...)
	send(t, s, responseEnd())
	first(t, s, request(t, "", nil, textPart(emptyUserInput)))
	out := send(t, s, llmText("Still there?"), responseEnd())
	assertEqual(t, "user text", traceContents(t, out)[0], noTranscript)
}

func TestAMalformedRequestIsAnsweredAndTheNextOneIsHandled(t *testing.T) {
	t.Parallel()
	s := chat(t)
	markReady(t, s)
	fs, err := s.Deserialize([]byte(`{"jsonrpc": "2.0", "id": 3, "method": "SendMessage", "params": [1]}`))
	if err != nil {
		t.Fatalf("Deserialize: %v", err)
	}
	assertEqual(t, "reason", errorReason(t, fs), "INVALID_PARAMS")
	f := first(t, s, request(t, "", nil, map[string]any{"text": "hi"}))
	assertEqual(t, "content", appended(t, f).Messages[0].Text, "hi")
}

func TestANewInputRateAfterReinitializationConvertsAudio(t *testing.T) {
	t.Parallel()
	s, _ := started(t, voiceInit(), 16000, Config{})
	chunk := request(t, "", nil, audioPart(base64.StdEncoding.EncodeToString(make([]byte, 320))))
	if fs, err := s.Deserialize(chunk); err != nil || len(fs) == 0 {
		t.Fatalf("Deserialize at 8 kHz = %v, %v; want audio", fs, err)
	}
	other := voiceInit()
	obj(other["initSession"])["audioInputConfiguration"] = audioConfig(24000)
	if _, err := s.Deserialize(request(t, "INIT_SESSION", other)); err != nil {
		t.Fatalf("Deserialize: %v", err)
	}
	if fs, err := s.Deserialize(chunk); err != nil || len(fs) == 0 {
		t.Fatalf("Deserialize at 24 kHz = %v, %v; want audio", fs, err)
	}
}

func TestAReassembledRequestIsCheckedLikeADirectOne(t *testing.T) {
	t.Parallel()
	s := chat(t)
	inner := []byte(`{"jsonrpc": "2.0", "id": 5, "method": "GetTask", "params": {}}`)
	fs, err := s.Deserialize(fragment(t, "f", 0, 1, base64.StdEncoding.EncodeToString(inner)))
	if err != nil {
		t.Fatalf("Deserialize: %v", err)
	}
	assertEqual(t, "reassembled reason", errorReason(t, fs), "METHOD_NOT_FOUND")
	fs, err = s.Deserialize(fragment(t, "g", 0, 1, "***"))
	if err != nil {
		t.Fatalf("Deserialize: %v", err)
	}
	assertEqual(t, "broken reason", errorReason(t, fs), "PARSE_ERROR")
}

func TestARequestIDOfZeroIsEchoed(t *testing.T) {
	t.Parallel()
	s := newSerializer(t, Config{})
	reply := first(t, s, requestWithID(t, 0, "INIT_SESSION", chatInit()))
	assertEqual(t, "id", unmarshal(t, raw(reply))["id"], any(float64(0)))
}

func TestMalformedAudioPaddingIsAnsweredWithInvalidParams(t *testing.T) {
	t.Parallel()
	s := voice(t)
	markReady(t, s)
	fs, err := s.Deserialize(request(t, "", nil, audioPart("abc")))
	if err != nil {
		t.Fatalf("Deserialize: %v", err)
	}
	assertEqual(t, "reason", errorReason(t, fs), "INVALID_PARAMS")
}

func TestNonASCIIAudioIsAnsweredWithInvalidParamsAndTheNextFrameWorks(t *testing.T) {
	t.Parallel()
	s := voice(t)
	markReady(t, s)
	fs, err := s.Deserialize(request(t, "", nil, audioPart("é")))
	if err != nil {
		t.Fatalf("Deserialize: %v", err)
	}
	assertEqual(t, "reason", errorReason(t, fs), "INVALID_PARAMS")
	good := request(t, "", nil, audioPart(base64.StdEncoding.EncodeToString(make([]byte, 320))))
	if f, ok := first(t, s, good).(*frames.InputAudioRawFrame); !ok {
		t.Errorf("frame = %T, want *frames.InputAudioRawFrame", f)
	}
}

func TestAWithdrawnEagerTurnIsNotReportedAsTheCustomerInput(t *testing.T) {
	t.Parallel()
	s := chat(t)
	markReady(t, s)
	send(t, s, userTurn("speculative words"), frames.NewUserTurnResponseCancelFrame())
	out := send(t, s, llmText("Still there?"), responseEnd())
	assertEqual(t, "user text", traceContents(t, out)[0], noTranscript)
}

func speculation(text string) *frames.LLMContextUserTurnFrame {
	f := userTurn(text)
	f.Speculation = true
	return f
}

func TestAnEagerTurnWrittenAfterItsCancelIsNotReported(t *testing.T) {
	t.Parallel()
	s := chat(t)
	markReady(t, s)
	// The cancel overtakes the eager turn that waits in the output queue.
	eager := speculation("speculative words")
	withdrawing := frames.NewUserTurnResponseCancelFrame()
	send(t, s, withdrawing, eager)
	out := send(t, s, llmText("Still there?"), responseEnd())
	assertEqual(t, "withdrawn user text", traceContents(t, out)[0], noTranscript)

	// A turn that follows the cancel is reported.
	send(t, s, speculation("real words"))
	out = send(t, s, llmText("Hello"), responseEnd())
	assertEqual(t, "later user text", traceContents(t, out)[0], "real words")
}

func TestAnInterruptedResponseTraceKeepsTheCustomerInput(t *testing.T) {
	t.Parallel()
	s := voice(t)
	markReady(t, s)
	send(t, s, userTurn("my bill"), audio(320))
	out := send(t, s, frames.NewInterruptionFrame())
	assertEqual(t, "user text", traceContents(t, out)[0], "my bill")
	// The input belongs to the interrupted turn only.
	send(t, s, audio(320))
	out = send(t, s, frames.NewInterruptionFrame())
	assertEqual(t, "next user text", traceContents(t, out)[0], noTranscript)
}

func TestAChatTurnOfToolCallsWithoutTextGetsATraceAndStatus(t *testing.T) {
	t.Parallel()
	s := chat(t)
	markReady(t, s)
	done := result("end_call", "c1", "{}", "ok")
	done.RunLLM = new(false)
	out := send(t, s,
		userTurn("hang up"),
		responseStart(),
		callsStarted(call("end_call", "c1")),
		inProgress("end_call", "c1", "{}"),
		responseEnd(),
		done,
	)
	assertEqual(t, "events", eventsOf(t, out), []string{"TRACING_SPAN", "TASK_STATE_COMPLETED"})
	assertEqual(t, "tool span", spansOf(t, out)[1]["name"], any("execute_tool end_call"))
}

// ------------------------------------------------------------------- playback

// The playback tests run on a fake clock, which moves only when they sleep.

func TestInterruptionFlushesAudioStillPlayingAfterTheTaskClosed(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s := voice(t)
		markReady(t, s)
		send(t, s, audio(320), stop()) // 20 ms of audio
		time.Sleep(10 * time.Millisecond)
		out := send(t, s, frames.NewInterruptionFrame())
		assertEqual(t, "events while playing", eventsOf(t, out), []string{"INTERRUPTION"})

		send(t, s, audio(320), stop())
		time.Sleep(50 * time.Millisecond) // The audio has finished playing.
		assertEqual(t, "results once played", len(send(t, s, frames.NewInterruptionFrame())), 0)
	})
}

func TestALateBargeInInterruptsAudioStillQueuedForPlayback(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s := voice(t)
		markReady(t, s)
		send(t, s, audio(32000), stop())    // 2 s of audio, sent at once
		time.Sleep(1500 * time.Millisecond) // Past a fixed one-second window, before the audio has played.
		out := send(t, s, frames.NewInterruptionFrame())
		assertEqual(t, "events while playing", eventsOf(t, out), []string{"INTERRUPTION"})
		send(t, s, audio(32000), stop())
		time.Sleep(2500 * time.Millisecond) // The audio has finished playing.
		assertEqual(t, "results once played", len(send(t, s, frames.NewInterruptionFrame())), 0)
	})
}

// -------------------------------------------------------------------- helpers

func TestHistoryIsConvertedToLLMMessages(t *testing.T) {
	t.Parallel()
	history := []map[string]any{
		{"role": "ROLE_USER", "parts": []any{map[string]any{"text": "hi "}, map[string]any{"text": "there"}}},
		{"role": "ROLE_AGENT", "parts": []any{map[string]any{"text": "hello"}}},
		{"role": "ROLE_AGENT", "parts": []any{map[string]any{"data": map[string]any{}}}},
	}
	assertEqual(t, "messages", HistoryToMessages(history), []frames.Message{
		{Role: frames.RoleUser, Text: "hi there"},
		{Role: frames.RoleAssistant, Text: "hello"},
	})
}

func initMessage(parts []any, eventType string) map[string]any {
	return map[string]any{
		"method": "SendMessage",
		"params": map[string]any{"message": map[string]any{
			"parts": parts, "metadata": map[string]any{eventTypeKey: eventType},
		}},
	}
}

func TestACompleteInitSessionIsRecognized(t *testing.T) {
	t.Parallel()
	parts := []any{map[string]any{"data": map[string]any{"initSession": map[string]any{}}}}
	assertEqual(t, "IsInitSession", IsInitSession(initMessage(parts, "INIT_SESSION")), true)
}

func TestOtherMessagesAreNot(t *testing.T) {
	t.Parallel()
	for _, message := range []map[string]any{
		{},
		{"method": "SendMessage", "params": map[string]any{}},
		{"method": "GetTask", "params": map[string]any{
			"message": map[string]any{"parts": []any{}, "metadata": map[string]any{}},
		}},
	} {
		assertEqual(t, "IsInitSession", IsInitSession(message), false)
	}
}

func TestAnIncompleteInitSessionIsNot(t *testing.T) {
	t.Parallel()
	for _, parts := range [][]any{
		{},
		{map[string]any{}},
		{map[string]any{"data": map[string]any{}}},
		{map[string]any{"data": map[string]any{"initSession": 1}}},
	} {
		assertEqual(t, "IsInitSession", IsInitSession(initMessage(parts, "INIT_SESSION")), false)
	}
}

func TestAnotherEventIsNot(t *testing.T) {
	t.Parallel()
	parts := []any{map[string]any{"data": map[string]any{"initSession": map[string]any{}}}}
	assertEqual(t, "IsInitSession", IsInitSession(initMessage(parts, "CHANNEL_STATE")), false)
}
