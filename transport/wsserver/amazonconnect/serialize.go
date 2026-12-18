package amazonconnect

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/transport/wsserver"
)

// The task states of a status update.
const (
	stateCompleted = "TASK_STATE_COMPLETED"
	stateFailed    = "TASK_STATE_FAILED"
)

// The artifact kinds of a response, named in its artifact id.
const (
	kindAudio  = "audio"
	kindText   = "text"
	kindFinish = "finish"
	kindError  = "error"
	kindTools  = "tools"
)

// noTranscript stands in for the content of a trace message with no text.
const noTranscript = "(no transcript)"

// tool is one tool call a response's trace reports.
type tool struct {
	id        string
	name      string
	arguments json.RawMessage
	// result is nil for a call that has none.
	result  *string
	err     string
	startNs int64
	endNs   int64
}

// response is one agent response: the A2A task that carries it and what its
// trace reports.
//
// It is created with the first frame of a response and dropped when the
// response ends, is interrupted or fails, so nothing of it outlives the
// response.
type response struct {
	taskID          string
	artifactID      string
	artifactStarted bool
	startedNs       int64
	// pendingText is the newest text chunk, held back so the final one can
	// carry lastChunk without being empty; hasPendingText reports there is one.
	pendingText    string
	hasPendingText bool
	llmText        []string
	ttsText        []string
	tools          []*tool
	pendingCalls   map[string]bool
	followupExpect bool
	endDeferred    bool
}

// isOpen reports whether the response has started its task.
func (r *response) isOpen() bool { return r.taskID != "" }

// open starts the task if it has not started.
func (r *response) open(kind string) {
	if r.taskID == "" {
		r.taskID = "task-" + shortID(8)
		r.artifactID = "resp-" + shortID(8) + "-" + kind
		r.startedNs = time.Now().UnixNano()
	}
}

// agentText is what the agent said: the LLM's text, or the spoken words when no
// LLM wrote it.
func (r *response) agentText() string {
	if text := strings.Join(r.llmText, ""); text != "" {
		return text
	}
	return strings.Join(r.ttsText, " ")
}

// outbox collects the A2A frames one call to Serialize sends, in order.
type outbox struct {
	frames []string
	err    error
}

// add appends a frame built by a builder, keeping the first error.
func (o *outbox) add(frame string, err error) {
	if o.err == nil && err != nil {
		o.err = err
	}
	if err == nil {
		o.frames = append(o.frames, frame)
	}
}

// ------------------------------------------------------------------ outbound

// Serialize converts a frame to the A2A JSON-RPC frames to send, in order. One
// frame can produce several, and most produce none.
//
// The serializer follows each response from the frames the transport writes: it
// opens a task with the first audio or text, closes it when the speech or the
// LLM response ends, and adds the tracing span and the terminal status. A
// FinishMessage or an ErrorMessage closes the session's last task; a protocol
// reply that Deserialize produced is sent as it is. It fails with
// ErrMalformedMessage on a serializer command that is not shaped as
// FinishMessage and ErrorMessage build it.
func (s *Serializer) Serialize(f frames.Frame) ([]wsserver.Message, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.observe(f)
	var out outbox
	if err := s.serialize(f, &out); err != nil {
		return nil, err
	}
	if out.err != nil {
		return nil, out.err
	}
	messages := make([]wsserver.Message, 0, len(out.frames))
	for _, frame := range out.frames {
		messages = append(messages, wsserver.Message{Data: []byte(frame)})
	}
	return messages, nil
}

// serialize is Serialize with mu held, writing to out.
func (s *Serializer) serialize(f frames.Frame, out *outbox) error {
	if m, ok := f.(frames.OutputTransportMessage); ok {
		return s.serializeCommand(m.TransportMessage(), out)
	}
	if s.finished {
		return nil
	}
	switch fr := f.(type) {
	case frames.OutputAudioFrame:
		return s.serializeAudio(fr.AudioData(), out)
	case *frames.InterruptionFrame:
		if s.audioSession {
			s.codec.ResetOut()
			s.interrupt(out)
		}
	case *frames.TTSTextFrame:
		// Words are written on the transport's clock, so those that trail the
		// end of the speech belong to a response that is already closed.
		if s.response != nil && s.response.isOpen() {
			s.response.ttsText = append(s.response.ttsText, fr.Text)
		}
	case *frames.TTSStoppedFrame:
		if s.audioSession {
			s.close(out, stateCompleted, nil, nil)
		}
	default:
		s.serializeLLM(f, out)
	}
	return nil
}

// serializeLLM follows a response from the LLM's frames: its text, the tool
// calls it makes, and where it starts and ends.
func (s *Serializer) serializeLLM(f frames.Frame, out *outbox) {
	switch fr := f.(type) {
	case frames.AnyLLMTextFrame:
		text := fr.LLMText().Text
		if s.ready {
			r := s.current()
			r.llmText = append(r.llmText, text)
		}
		if !s.audioSession {
			s.text(text, out)
		}
	case *frames.FunctionCallsStartedFrame:
		r := s.current()
		for _, call := range fr.FunctionCalls {
			r.pendingCalls[call.ToolCallID] = true
		}
	case frames.AnyLLMFullResponseStartFrame:
		if s.response != nil {
			s.response.followupExpect, s.response.endDeferred = false, false
		}
	case frames.AnyLLMFullResponseEndFrame:
		if !s.audioSession {
			s.endTextResponse(out)
		}
	case *frames.FunctionCallResultFrame, *frames.FunctionCallCancelFrame:
		s.closeIfSettled(out)
	}
}

// serializeCommand handles a transport message: a protocol reply, which goes
// out as it is, or a finish or failure command. Any other message is dropped.
func (s *Serializer) serializeCommand(message any, out *outbox) error {
	m, ok := message.(map[string]any)
	if !ok {
		return nil
	}
	if raw, ok := m[keyRaw]; ok {
		switch r := raw.(type) {
		case string:
			out.add(r, nil)
		case []byte:
			out.add(string(r), nil)
		default:
			return fmt.Errorf("%w: protocol reply is a %T, not text", ErrMalformedMessage, raw)
		}
		return nil
	}
	if s.finished {
		return nil
	}
	if fail, ok := m[keyFail]; ok {
		spec, ok := fail.(map[string]any)
		if !ok {
			return fmt.Errorf("%w: error is a %T, not an object", ErrMalformedMessage, fail)
		}
		s.close(out, stateFailed, nil, spec)
		s.finished = true // A failed task ends the collaboration.
		return nil
	}
	if finish, ok := m[keyFinish]; ok {
		return s.finish(finish, out)
	}
	return nil
}

// current returns the response being written, starting one when there is none.
func (s *Serializer) current() *response {
	if s.response == nil {
		s.response = &response{pendingCalls: map[string]bool{}}
	}
	return s.response
}

// endTextResponse closes a text response at the end of its LLM response, unless
// the LLM is to answer again in it.
func (s *Serializer) endTextResponse(out *outbox) {
	r := s.response
	if r != nil && (len(r.pendingCalls) > 0 || r.followupExpect) {
		// The LLM answers again once its tool calls return, and that answer
		// belongs to this response: Connect ends the conversation turn when the
		// response closes.
		r.endDeferred = true
		if len(r.llmText) > 0 {
			r.llmText = append(r.llmText, " ")
			s.text(" ", out)
		}
		return
	}
	s.close(out, stateCompleted, nil, nil)
}

// closeIfSettled closes a response whose end waited for tool calls that no
// longer have an answer.
func (s *Serializer) closeIfSettled(out *outbox) {
	r := s.response
	if r != nil && r.endDeferred && len(r.pendingCalls) == 0 && !r.followupExpect {
		s.close(out, stateCompleted, nil, nil)
	}
}

// observe records the customer's words and the tool calls that the response's
// trace reports.
func (s *Serializer) observe(f frames.Frame) {
	switch fr := f.(type) {
	case *frames.LLMContextUserTurnFrame:
		// The cancel frame is a system frame and can be written before the
		// eager turn it withdraws; frame ids grow in creation order, so an
		// older turn is withdrawn.
		if !fr.Speculation || fr.ID() >= s.cancelledThrough {
			// A later turn replaces an eager one that was answered
			// speculatively.
			s.userText = fr.Text
		}
	case *frames.UserTurnResponseCancelFrame:
		s.userText = "" // The eager turn it came from was withdrawn.
		s.cancelledThrough = fr.ID()
	case *frames.FunctionCallInProgressFrame:
		s.runningTools[fr.ToolCallID] = &tool{
			id:        fr.ToolCallID,
			name:      fr.FunctionName,
			arguments: fr.Arguments,
			startNs:   time.Now().UnixNano(),
		}
	case *frames.FunctionCallCancelFrame:
		s.observeCancel(fr)
	case *frames.FunctionCallResultFrame:
		s.observeResult(fr)
	}
}

// observeCancel records a tool call that was canceled.
func (s *Serializer) observeCancel(fr *frames.FunctionCallCancelFrame) {
	t, running := s.runningTools[fr.ToolCallID]
	delete(s.runningTools, fr.ToolCallID)
	if s.response != nil {
		delete(s.response.pendingCalls, fr.ToolCallID)
	}
	if fr.RunLLM && s.ready {
		// The call timed out: its trace reports the timeout, and the LLM
		// answers in this response.
		r := s.current()
		r.followupExpect = true
		if running {
			t.result, t.err, t.endNs = nil, "Tool call timed out", time.Now().UnixNano()
			r.tools = append(r.tools, t)
		}
	}
}

// observeResult records the final result of a tool call.
func (s *Serializer) observeResult(fr *frames.FunctionCallResultFrame) {
	if !fr.Properties.Final() {
		return // An intermediate update of an asynchronous call.
	}
	now := time.Now().UnixNano()
	t, running := s.runningTools[fr.ToolCallID]
	delete(s.runningTools, fr.ToolCallID)
	if !running {
		t = &tool{id: fr.ToolCallID, name: fr.FunctionName, arguments: fr.Arguments, startNs: now}
	}
	t.result, t.err, t.endNs = nil, fr.Error, now
	if fr.Result != "" {
		result := fr.Result
		t.result = &result
	}
	r := s.current()
	if s.ready {
		r.tools = append(r.tools, t)
	}
	delete(r.pendingCalls, fr.ToolCallID)
	r.followupExpect = r.followupExpect || runsLLM(fr)
}

// runsLLM reports whether the assistant aggregator answers this tool result with
// another inference.
func runsLLM(fr *frames.FunctionCallResultFrame) bool {
	if fr.Result == "" {
		return false // Completes the call without running the LLM.
	}
	if fr.Properties != nil && fr.Properties.RunLLM != nil {
		return *fr.Properties.RunLLM
	}
	return fr.RunLLM == nil || *fr.RunLLM
}

// serializeAudio sends outgoing audio at the wire rate, in chunks of at most
// MaxAudioChunkBytes, opening the response's task with the first of them.
func (s *Serializer) serializeAudio(a *frames.AudioRawData, out *outbox) error {
	if !s.ready || !s.audioSession {
		return nil
	}
	data, err := s.codec.Encode(a.Audio, a.SampleRate, wsserver.EncodingLinear)
	if err != nil {
		return err
	}
	if len(data) == 0 {
		return nil
	}
	s.current().open(kindAudio)
	// Audio is sent faster than it plays; the caller hears it until all of it
	// has played.
	var duration time.Duration
	if rate := s.codec.AudioOutSampleRate(); rate > 0 {
		duration = time.Duration(len(data)) * time.Second / time.Duration(2*rate)
	}
	now := time.Now()
	if s.playbackEnd.After(now) {
		now = s.playbackEnd
	}
	s.playbackEnd = now.Add(duration)
	size := s.cfg.MaxAudioChunkBytes
	for chunk := range slices.Chunk(data, size) {
		out.add(s.audioChunk(chunk))
	}
	return nil
}

// text sends a text chunk of the response, holding the newest one back.
func (s *Serializer) text(text string, out *outbox) {
	if !s.ready || text == "" {
		return
	}
	r := s.current()
	r.open(kindText)
	// Hold the newest chunk back so the final one can carry lastChunk without
	// being empty.
	previous, hadPrevious := r.pendingText, r.hasPendingText
	r.pendingText, r.hasPendingText = text, true
	if hadPrevious {
		out.add(s.textChunk(previous, false))
	}
}

// audioChunk builds an artifact chunk carrying audio.
func (s *Serializer) audioChunk(pcm []byte) (string, error) {
	return s.chunk([]any{map[string]any{"raw": pcm, fieldMediaType: "audio/lpcm"}}, "AUDIO_RESPONSE_CHUNK", false)
}

// textChunk builds an artifact chunk carrying text.
func (s *Serializer) textChunk(text string, last bool) (string, error) {
	return s.chunk([]any{map[string]any{"text": text, fieldMediaType: "text/plain"}}, "TEXT_RESPONSE_CHUNK", last)
}

// chunk builds a chunk of the response's artifact, appending to it after the
// first.
func (s *Serializer) chunk(parts []any, eventType string, last bool) (string, error) {
	r := s.current()
	appendTo := r.artifactStarted
	r.artifactStarted = true
	return s.artifact(parts, eventType, appendTo, last, "")
}

// close ends the response: its last chunk, its trace, then the terminal status.
// finish is the FINISH a finish closes it with, and errSpec the error a failure
// closes it with; each is nil otherwise.
func (s *Serializer) close(out *outbox, state string, finish map[string]any, errSpec map[string]any) {
	r := s.closing(finish, errSpec)
	if r == nil {
		return
	}
	if errSpec == nil {
		switch {
		case s.audioSession && r.artifactStarted:
			out.add(s.artifact([]any{map[string]any{"raw": "", fieldMediaType: "audio/lpcm"}},
				"AUDIO_RESPONSE_CHUNK", true, true, ""))
		case r.hasPendingText:
			out.add(s.textChunk(r.pendingText, true))
		}
	}
	// Traces follow the response and precede the terminal status.
	out.add(s.trace(s.userText, r.agentText(), r.startedNs, r.tools, errSpec))
	out.add(s.status(state, finish, errSpec))
	if len(r.tools) == 0 && len(r.pendingCalls) == 0 {
		// The answer to a tool result reports the customer's last message; any
		// other response ends the turn it answered.
		s.userText = ""
	}
	s.response = nil
}

// closing returns the response close ends, opening its task when nothing was
// sent for it yet but a finish, a failure or tool calls need one to carry
// their trace and status. It returns nil, dropping the response, when there is
// nothing to close.
func (s *Serializer) closing(finish, errSpec map[string]any) *response {
	r := s.response
	if r != nil && r.isOpen() {
		return r
	}
	if finish == nil && errSpec == nil && (r == nil || len(r.tools) == 0) {
		s.response = nil // Nothing was sent for it.
		return nil
	}
	r = s.current()
	switch {
	case len(finish) > 0:
		r.open(kindFinish)
	case len(errSpec) > 0:
		r.open(kindError)
	default:
		r.open(kindTools)
	}
	return r
}

// interrupt flushes what the caller still hears and closes the interrupted
// response.
func (s *Serializer) interrupt(out *outbox) {
	playing := time.Now().Before(s.playbackEnd)
	r := s.response
	if r != nil {
		r.llmText, r.ttsText = nil, nil
	}
	if (r == nil || !r.isOpen()) && !playing {
		return
	}
	// Connect flushes buffered playback on this event, including audio from a
	// response whose task already closed.
	out.add(s.rpcResult(map[string]any{
		fieldMessage: s.message(map[string]any{
			"interruption": map[string]any{fieldType: "USER_AUDIO_INPUT", fieldReason: "user_speech"},
		}, "INTERRUPTION"),
	}, nil))
	s.playbackEnd = time.Time{}
	if r == nil || !r.isOpen() {
		return
	}
	// The interrupted artifact is left without a final chunk, as the protocol
	// requires.
	out.add(s.trace(s.userText, "", r.startedNs, r.tools, nil))
	out.add(s.status(stateCompleted, nil, nil))
	s.userText = ""
	s.response = nil
}

// finish hands the conversation back to the orchestrator, when the session
// supports the finish type, and ends the session.
func (s *Serializer) finish(v any, out *outbox) error {
	spec, ok := v.(map[string]any)
	if !ok {
		return fmt.Errorf("%w: finish is a %T, not an object", ErrMalformedMessage, v)
	}
	finishType, ok := spec[fieldType]
	if !ok {
		return fmt.Errorf("%w: finish has no type", ErrMalformedMessage)
	}
	reason, ok := spec[fieldReason]
	if !ok {
		return fmt.Errorf("%w: finish has no reason", ErrMalformedMessage)
	}
	if s.isDelegated() {
		slog.Warn("amazonconnect: FINISH is not used when handling actions behind the scenes")
		return nil
	}
	name, _ := finishType.(string)
	if len(s.supportedFinishTypes) > 0 && !slices.Contains(s.supportedFinishTypes, name) {
		slog.Warn(fmt.Sprintf("amazonconnect: FINISH %v is not in supported types %v",
			finishType, s.supportedFinishTypes))
		return nil
	}
	s.close(out, stateCompleted, map[string]any{fieldType: finishType, fieldReason: reason}, nil)
	s.finished = true // No further messages after FINISH.
	return nil
}

// ------------------------------------------------------------- frame builders

// rpcResult builds a JSON-RPC result, with the id given or a random one.
func (s *Serializer) rpcResult(result map[string]any, rpcID any) (string, error) {
	if rpcID == nil {
		rpcID = shortID(8)
	}
	return marshal(map[string]any{"jsonrpc": "2.0", "id": rpcID, "result": result})
}

// message builds an agent message carrying data, for the event named.
func (s *Serializer) message(data map[string]any, eventType string) map[string]any {
	return map[string]any{
		"messageId":    "m-" + shortID(8),
		fieldContextID: s.contextID,
		"role":         "ROLE_AGENT",
		fieldParts:     []any{map[string]any{fieldData: data, fieldMediaType: mediaTypeJSON}},
		"extensions":   []any{ExtensionURI},
		fieldMetadata:  map[string]any{eventTypeKey: eventType},
	}
}

// artifact builds an artifact update of the response's task. artifactID names
// the artifact, the response's own when empty.
func (s *Serializer) artifact(parts []any, eventType string, appendTo, last bool, artifactID string) (string, error) {
	r := s.current()
	if artifactID == "" {
		artifactID = r.artifactID
	}
	return s.rpcResult(map[string]any{
		"artifactUpdate": map[string]any{
			"taskId":       r.taskID,
			fieldContextID: s.contextID,
			"artifact": map[string]any{
				"artifactId":  artifactID,
				fieldParts:    parts,
				fieldMetadata: map[string]any{eventTypeKey: eventType},
			},
			"append":    appendTo,
			"lastChunk": last,
		},
	}, nil)
}

// status builds the status update that ends the response's task, carrying the
// FINISH or the error when there is one.
func (s *Serializer) status(state string, finish, errSpec map[string]any) (string, error) {
	status := map[string]any{
		"state":     state,
		"timestamp": time.Now().UTC().Format("2006-01-02T15:04:05.000Z"),
	}
	if len(finish) > 0 || len(errSpec) > 0 {
		data, eventType := map[string]any{"finish": finish}, "FINISH"
		if len(finish) == 0 {
			data, eventType = map[string]any{"error": errSpec}, "ERROR"
		}
		status[fieldMessage] = map[string]any{
			"messageId":   "m-" + shortID(8),
			"role":        "ROLE_AGENT",
			fieldParts:    []any{map[string]any{fieldData: data, fieldMediaType: mediaTypeJSON}},
			fieldMetadata: map[string]any{eventTypeKey: eventType},
		}
	}
	return s.rpcResult(map[string]any{
		"statusUpdate": map[string]any{
			"taskId":       s.current().taskID,
			fieldContextID: s.contextID,
			fieldStatus:    status,
		},
	}, nil)
}

// attr builds a span attribute holding a string.
func attr(key, value string) map[string]any {
	return map[string]any{"key": key, "value": map[string]any{"stringValue": value}}
}

// messageEvent builds a message event of a tracing span.
func messageEvent(role, messageType, participant, text string, timestamp int64, toolID string) map[string]any {
	if text == "" {
		text = noTranscript
	}
	attributes := []any{
		attr("aws.connect.span.message.role", role),
		attr("aws.connect.span.message.type", messageType),
		attr("aws.connect.span.message.participant", participant),
		attr("aws.connect.span.message.content", text),
	}
	if toolID != "" {
		attributes = append(attributes, attr("aws.connect.span.message.tool_id", toolID))
	}
	return map[string]any{
		fieldName:       "aws.connect.span.message",
		"timeUnixNano":  fmt.Sprint(timestamp),
		fieldAttributes: attributes,
	}
}

// jsonText is a tool call's arguments or result as the trace reports them: the
// JSON text as it is, null for none.
func jsonText(raw []byte) string {
	if len(raw) == 0 {
		return "null"
	}
	return string(raw)
}

// toolSpan builds a child span for one tool call, carrying its input and its
// result.
func toolSpan(t *tool, traceID, parentSpanID string) map[string]any {
	attributes := []any{
		attr("gen_ai.operation.name", "execute_tool"),
		attr("gen_ai.tool.name", t.name),
		attr("aws.connect.span.message.tool_id", t.id),
		attr("aws.connect.span.message.tool_type", "function"),
	}
	status := map[string]any{fieldCode: 1}
	if t.err != "" {
		attributes = append(attributes, attr("aws.connect.error.type", "TOOL_ERROR"))
		status = map[string]any{fieldCode: 2, fieldMessage: t.err}
	}
	result := "null"
	if t.result != nil {
		result = *t.result
	}
	return map[string]any{
		"traceId":           traceID,
		"spanId":            shortID(16),
		"parentSpanId":      parentSpanID,
		fieldName:           "execute_tool " + t.name,
		"kind":              3,
		"startTimeUnixNano": fmt.Sprint(t.startNs),
		"endTimeUnixNano":   fmt.Sprint(t.endNs),
		fieldAttributes:     attributes,
		"events": []any{
			messageEvent("input", "TOOL_USE", "assistant", jsonText(t.arguments), t.startNs, t.id),
			messageEvent("output", "TOOL_RESULT", "tool", result, t.endNs, t.id),
		},
		fieldStatus: status,
	}
}

// trace builds the tracing span artifact of a response, with a child span for
// each of its tool calls, reporting errSpec when the response failed.
func (s *Serializer) trace(
	userText, agentText string, startNs int64, tools []*tool, errSpec map[string]any,
) (string, error) {
	endNs := time.Now().UnixNano()
	traceID, parentSpanID := shortID(32), ""
	if s.traceparent != "" {
		if fields := strings.Split(s.traceparent, "-"); len(fields) >= 3 {
			traceID, parentSpanID = fields[1], fields[2]
		}
	}

	attributes := []any{
		attr("gen_ai.agent.name", s.cfg.AgentName),
		attr("gen_ai.operation.name", "invoke_agent"),
	}
	if s.cfg.Model != "" {
		attributes = append(attributes, attr("gen_ai.request.model", s.cfg.Model))
	}
	status := map[string]any{fieldCode: 1}
	if len(errSpec) > 0 {
		attributes = append(attributes, attr("aws.connect.error.type", valueText(errSpec["errorCategory"])))
		status = map[string]any{fieldCode: 2, fieldMessage: valueText(errSpec["errorReason"])}
	}
	spanID := shortID(16)
	span := map[string]any{
		"traceId":           traceID,
		"spanId":            spanID,
		fieldName:           "invoke_agent " + s.cfg.AgentName,
		"kind":              2,
		"startTimeUnixNano": fmt.Sprint(startNs),
		"endTimeUnixNano":   fmt.Sprint(endNs),
		fieldAttributes:     attributes,
		"events": []any{
			messageEvent("input", "TEXT_MESSAGE", "user", userText, startNs, ""),
			messageEvent("output", "TEXT_MESSAGE", "assistant", agentText, endNs, ""),
		},
		fieldStatus: status,
	}
	if parentSpanID != "" {
		span["parentSpanId"] = parentSpanID
	}
	spans := []any{span}
	for _, t := range tools {
		spans = append(spans, toolSpan(t, traceID, spanID))
	}
	tracingSpan := map[string]any{
		"otlp": map[string]any{
			"resourceSpans": []any{map[string]any{
				"resource": map[string]any{
					fieldAttributes: []any{attr("service.name", s.cfg.AgentName)},
				},
				"scopeSpans": []any{map[string]any{
					"scope": map[string]any{fieldName: traceScope, "version": "1"},
					"spans": spans,
				}},
			}},
		},
	}
	return s.artifact(
		[]any{map[string]any{fieldData: map[string]any{"tracingSpan": tracingSpan}, fieldMediaType: mediaTypeJSON}},
		"TRACING_SPAN", false, true, "trace-"+shortID(6))
}
