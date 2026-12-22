package realtime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"runtime/debug"
	"slices"
	"strings"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo"
	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/provider/meta/realtime/protocol"
	"github.com/gojargo/jargo/service/llm/adapter"
	"github.com/gojargo/jargo/tasks"
)

var errNotObject = errors.New("not a JSON object")

// jsonUnmarshalObject decodes raw into v, which only a JSON object does.
func jsonUnmarshalObject(raw string, v *map[string]any) error {
	if t := bytes.TrimSpace([]byte(raw)); len(t) == 0 || t[0] != '{' {
		return errNotObject
	}
	return json.Unmarshal([]byte(raw), v)
}

// sessionDelegation is the delegation a session gets, given the
// conversation's functions, or nil for none.
func (s *Service) sessionDelegation(ctx context.Context, tools []any) Delegation {
	switch d := s.cfg.Delegation.(type) {
	case nil:
		// Not given: Meta's backend, on the server's default model, for the
		// functions.
		if len(tools) > 0 {
			return &ResponsesDelegation{}
		}
		return nil
	case NoDelegation, *NoDelegation:
		if len(tools) > 0 && !s.warnedFunctionsUnused {
			s.warnedFunctionsUnused = true
			slog.WarnContext(ctx, "delegation is off, so the context's functions are unused: the voice model "+
				"calls functions only through a delegation backend", "service", s.Name())
		}
		return nil
	default:
		return d
	}
}

// sessionDelegationInstructions are the delegation instructions set, if the
// session delegates.
func (s *Service) sessionDelegationInstructions(ctx context.Context, delegation Delegation) string {
	instructions := s.live.DelegationInstructions.Or("")
	if delegation == nil && instructions != "" {
		if !s.warnedDelegationInstructionsUnused {
			s.warnedDelegationInstructionsUnused = true
			slog.WarnContext(ctx, "the session has no delegation, so delegation_instructions is unused",
				"service", s.Name())
		}
		return ""
	}
	return instructions
}

// delegationConfig is the delegation as the handshake carries it.
func delegationConfig(delegation Delegation, tools []any) *protocol.Delegation {
	switch d := delegation.(type) {
	case *ClientDelegation:
		return &protocol.Delegation{Type: protocol.DelegationClient}
	case *ResponsesDelegation:
		backendTools := append([]any(nil), tools...)
		if d.WebSearch {
			backendTools = append(backendTools, map[string]any{typeKey: "web_search"})
		}
		responses := &protocol.ResponsesDelegation{
			Model:                 d.Model,
			Instructions:          d.Instructions,
			Tools:                 backendTools,
			ParallelToolCalls:     d.ParallelToolCalls,
			MaxToolCallsPerAnswer: d.MaxToolCallsPerAnswer,
		}
		if len(backendTools) == 0 {
			responses.Tools = nil
		}
		if d.ReasoningEffort != "" {
			responses.Reasoning = &protocol.Reasoning{Effort: d.ReasoningEffort}
		}
		if responses.Model == "" && responses.Instructions == "" && responses.Tools == nil &&
			responses.ParallelToolCalls == nil && responses.MaxToolCallsPerAnswer == nil && responses.Reasoning == nil {
			responses = nil
		}
		return &protocol.Delegation{Type: protocol.DelegationResponses, Responses: responses}
	default:
		return nil
	}
}

// optional is v's value as a pointer, or nil when it holds none.
func optional[T any](v T, ok bool) *T {
	if !ok {
		return nil
	}
	return &v
}

// buildHandshake is the handshake that opens a session for the current
// conversation and settings.
func (s *Service) buildHandshake(ctx context.Context) (*protocol.HandshakeRequest, error) {
	convo := s.contextSync.CurrentContext()
	if convo == nil {
		convo = frames.NewLLMContext("")
	}
	params, err := s.adapter.LLMInvocationParams(ctx, convo,
		adapter.Options{SystemInstruction: s.SystemInstruction()})
	if err != nil {
		return nil, err
	}
	delegation := s.sessionDelegation(ctx, params.Tools)
	vad := protocol.VADSettings{Type: protocol.VADNative, EndpointingDelayMs: optional(s.live.EndpointingDelayMs.Value())}
	if s.manual {
		vad = protocol.VADSettings{Type: protocol.VADManualEndpointing}
	}
	// With locally driven turns, the service asks for each reply.
	createResponse := !s.manual
	instructions := params.SystemInstruction
	if instructions == "" {
		// A session needs instructions (see DefaultInstructions).
		instructions = DefaultInstructions
	}
	model := s.live.Model.Or("")
	if model == "" {
		model = DefaultModel
	}
	return &protocol.HandshakeRequest{
		Model: model,
		Session: protocol.SessionConfig{
			Audio: protocol.AudioConfig{
				Input: protocol.AudioInput{TurnDetection: protocol.TurnDetection{
					CreateResponse: &createResponse,
					VADSettings:    vad,
				}},
				Output: protocol.AudioOutput{Voice: s.live.Voice.Or("")},
			},
			Instructions:           instructions,
			DelegationInstructions: s.sessionDelegationInstructions(ctx, delegation),
			MaxOutputTokens:        optional(s.live.MaxTokens.Value()),
			Delegation:             delegationConfig(delegation, params.Tools),
			PreseededHistory:       params.PreseededHistory,
		},
		Authorization: protocol.Authorization{AccessToken: bareKey(s.cfg.APIKey)},
	}, nil
}

// sessionKey is what a session is opened with, apart from its history and its
// credential: a change to it needs a new session.
func sessionKey(h *protocol.HandshakeRequest) string {
	key := *h
	key.Authorization = protocol.Authorization{}
	key.Session.PreseededHistory = nil
	b, _ := key.ToWire()
	return string(b)
}

// sessionOutdated reports whether the conversation or settings now need a
// session other than the one the handshake opens.
func (s *Service) sessionOutdated(ctx context.Context, h *protocol.HandshakeRequest) bool {
	current, err := s.buildHandshake(ctx)
	if err != nil {
		return false
	}
	return sessionKey(current) != sessionKey(h)
}

// updateSession opens a new session if the conversation or settings changed
// what the open one needs. Changes to the conversation alone do not, since the
// session keeps its own.
func (s *Service) updateSession(ctx context.Context) {
	if s.conn == nil || s.sessionHandshake == nil {
		// A session that is opening is checked once it opens.
		return
	}
	if !s.sessionOutdated(ctx, s.sessionHandshake) {
		return
	}
	slog.InfoContext(ctx, "the session's configuration changed; opening a new session", "service", s.Name())
	s.reconnect(ctx)
}

// startSession starts opening a session after delay, unless one is open or
// opening, or no conversation has arrived yet. It reports whether a session is
// open or opening.
func (s *Service) startSession(ctx context.Context, delay time.Duration) bool {
	if s.conn != nil || s.connectTask != nil {
		return true
	}
	if s.contextSync.RecordedContext() == nil || s.closing || s.disconnecting || !s.Usable() {
		return false
	}
	s.connectTask = s.CreateTask(context.WithoutCancel(ctx), "connect", func(ctx context.Context) {
		s.connectTaskHandler(ctx, delay)
	})
	return true
}

func (s *Service) retryDelay() time.Duration { return s.backoff(s.sessionFailures.Count()) }

// connectTaskHandler opens a session, retrying with backoff until one opens
// or the service gives up.
func (s *Service) connectTaskHandler(ctx context.Context, delay time.Duration) {
	self := tasks.Current()
	defer func() {
		if s.connectTask == self {
			s.connectTask = nil
		}
	}()
	for {
		if delay > 0 && tasks.Sleep(ctx, delay) != nil {
			return
		}
		handshake, err := s.buildHandshake(ctx)
		if err != nil {
			s.reportError(ctx, "meta realtime: converting the conversation", err)
			return
		}
		conn, failure := s.openSession(ctx, handshake)
		if ctx.Err() != nil {
			return
		}
		if failure != nil {
			retryDelay, retrying := s.reportSessionFailure(ctx, failure)
			if !retrying {
				return
			}
			delay = retryDelay
			continue
		}
		if s.sessionOutdated(ctx, handshake) {
			// The conversation or settings changed while the session opened.
			closeQuietly(conn)
			delay = 0
			continue
		}
		s.startReceiving(ctx, conn, handshake)
		return
	}
}

// reportSessionFailure reports a session that did not open, and says how long
// to wait before trying again, or that the service stops trying.
func (s *Service) reportSessionFailure(ctx context.Context, f *sessionFailure) (time.Duration, bool) {
	opts := func(permanent bool) []processor.ErrorOption {
		var opts []processor.ErrorOption
		if f.category != errclass.Unset {
			opts = append(opts, processor.WithErrorCategory(f.category))
		}
		if permanent {
			opts = append(opts, processor.ForceTreatAsPermanent())
		}
		return opts
	}
	if f.refused {
		s.reportError(ctx, f.message, f.err, opts(true)...)
		return 0, false
	}
	if result := s.sessionFailures.Record(0); result.GiveUp {
		s.reportError(ctx, fmt.Sprintf("%s (giving up after %d failures in a row)", f.message,
			s.sessionFailures.Count()), f.err, opts(true)...)
		return 0, false
	}
	s.reportError(ctx, f.message, f.err, opts(false)...)
	if !s.Usable() {
		// The error's category is a permanent one (an HTTP 401, say).
		return 0, false
	}
	delay := s.retryDelay()
	slog.WarnContext(ctx, fmt.Sprintf("opening a Muse Realtime Voice session in %.1fs", delay.Seconds()),
		"service", s.Name())
	return delay, true
}

// openSession connects and sends the handshake, returning the connection once
// the session is open, or why it did not open.
func (s *Service) openSession(ctx context.Context, handshake *protocol.HandshakeRequest) (Conn, *sessionFailure) {
	header := http.Header{}
	header.Set("User-Agent", "Meta/1.0 (integration="+jargo.UserAgent()+")")
	var (
		conn Conn
		err  error
	)
	tasks.Await(func() { conn, err = s.dial(ctx, s.cfg.URL, header) })
	if err != nil {
		return nil, &sessionFailure{message: "Unable to connect to Muse Realtime Voice: " + err.Error(), err: err}
	}
	wire, err := handshake.ToWire()
	if err != nil {
		closeQuietly(conn)
		return nil, &sessionFailure{message: "Muse Realtime Voice didn't open the session: " + err.Error(), err: err}
	}
	// The key travels in the handshake, so a rejected key is answered with an
	// error event instead of a refused HTTP upgrade.
	var first []byte
	tasks.Await(func() {
		if err = conn.Write(ctx, websocket.MessageText, wire); err != nil {
			return
		}
		readCtx, cancel := context.WithTimeout(ctx, handshakeTimeout)
		defer cancel()
		var typ websocket.MessageType
		typ, first, err = conn.Read(readCtx)
		if err == nil && typ != websocket.MessageText {
			first = nil
		}
	})
	if ctx.Err() != nil {
		closeQuietly(conn)
		return nil, &sessionFailure{message: "canceled", err: ctx.Err()}
	}
	if err != nil {
		switch code := websocket.CloseStatus(err); {
		case code == protocol.ClosePolicyViolation:
			return nil, &sessionFailure{
				message: "Muse Realtime Voice refused the session: " + err.Error(), err: err,
				category: errclass.Authentication, refused: true,
			}
		case code != -1:
			return nil, &sessionFailure{message: "Muse Realtime Voice closed the connection: " + err.Error(), err: err}
		default:
			closeQuietly(conn)
			return nil, &sessionFailure{message: "Muse Realtime Voice didn't open the session: " + err.Error(), err: err}
		}
	}
	event, err := protocol.ParseServerEvent(first)
	if err != nil {
		closeQuietly(conn)
		return nil, &sessionFailure{message: "Muse Realtime Voice didn't open the session: " + err.Error(), err: err}
	}
	if _, ok := event.(*protocol.SessionCreatedEvent); !ok {
		closeQuietly(conn)
		return nil, sessionRefusal(event)
	}
	return conn, nil
}

// sessionRefusal says why the server answered the handshake with something
// other than session.created.
func sessionRefusal(first protocol.ServerEvent) *sessionFailure {
	refusal, ok := first.(*protocol.ErrorEvent)
	if !ok {
		what := "an unrecognized frame"
		if first != nil {
			what = first.Header().Type
		}
		return &sessionFailure{
			message:  "Muse Realtime Voice answered the handshake with " + what,
			category: errclass.Server,
		}
	}
	e := refusal.Error
	message := fmt.Sprintf("Muse Realtime Voice refused the session (%s: %s)", e.Type, e.Message)
	switch {
	case strings.HasPrefix(e.Param, "authorization"):
		return &sessionFailure{message: message, category: errclass.Authentication, refused: true}
	case e.Type == "invalid_request_error":
		return &sessionFailure{message: message, category: errclass.InvalidRequest, refused: true}
	default:
		return &sessionFailure{message: message, category: errclass.Server}
	}
}

// startReceiving makes an open session the service's, and sends what waited
// for it.
func (s *Service) startReceiving(ctx context.Context, conn Conn, handshake *protocol.HandshakeRequest) {
	s.conn = conn
	s.sessionHandshake = handshake
	// The handshake's preseeded history set the conversation up.
	s.contextSync.ConversationSetUp()
	s.sessionOpenedAt = time.Now()
	// The whole history is preseeded. The delegation backend answers only a
	// user turn that is new in the session, so a preseeded last user turn
	// cannot be delegated: the voice model answers it on its own, or says it
	// could not.
	history := handshake.Session.PreseededHistory
	if s.sessionOpensConversation {
		s.sessionOpensConversation = false
		// The bot opens the conversation when it ends with something to answer.
		if n := len(history); n > 0 &&
			(history[n-1].Role == protocol.HistoryRoleUser || history[n-1].Role == protocol.HistoryRoleDeveloper) {
			s.responsePending = true
		}
	}
	s.receiveTask = s.CreateTask(context.WithoutCancel(ctx), "receive", func(ctx context.Context) {
		s.receiveTaskHandler(ctx, conn)
	})
	s.attachBackend(ctx)
	s.lastUserAudioAt = time.Now()
	s.idleTask = s.CreateTask(context.WithoutCancel(ctx), "idle-silence", func(ctx context.Context) {
		s.idleTaskHandler(ctx, conn)
	})
	slog.DebugContext(ctx, "connected to Muse Realtime Voice", "service", s.Name())

	if s.responsePending {
		s.responsePending = false
		s.createResponse(ctx)
	}
	// Audio arriving meanwhile queues behind what is held (see sendUserAudio).
	for len(s.pendingAudio) > 0 && s.conn == conn {
		n := min(maxAppendBytes, len(s.pendingAudio))
		chunk := append([]byte(nil), s.pendingAudio[:n]...)
		s.appendAudio(ctx, chunk)
		s.pendingAudio = s.pendingAudio[n:]
	}
}

func closeQuietly(conn Conn) {
	if conn != nil {
		tasks.Await(func() { _ = conn.Close(websocket.StatusNormalClosure, "") })
	}
}

func (s *Service) disconnect(ctx context.Context) {
	s.disconnecting = true
	defer func() {
		s.resetSessionState()
		s.abandonDelegations(ctx)
		if s.closing {
			s.pendingAudio = nil
			s.responsePending = false
		}
		s.disconnecting = false
	}()
	s.StopAllMetrics(ctx)
	if task := s.connectTask; task != nil {
		s.connectTask = nil
		_ = s.CancelTask(ctx, task, processor.DefaultCancelTaskTimeout)
	}
	conn := s.conn
	s.conn = nil
	s.stopIdleSilence(ctx)
	closeQuietly(conn)
	if task := s.receiveTask; task != nil {
		s.receiveTask = nil
		_ = s.CancelTask(ctx, task, processor.DefaultCancelTaskTimeout)
	}
}

// reconnect closes the session and starts opening a new one, with the
// conversation so far.
func (s *Service) reconnect(ctx context.Context) {
	s.endResponse(ctx)
	s.disconnect(ctx)
	s.startSession(ctx, 0)
}

// resetSessionState forgets what only the session that ended knew.
func (s *Service) resetSessionState() {
	s.contextSync.SessionEnded()
	s.sessionHandshake = nil
	s.userTurnOpen = false
	s.replyOnTranscript = false
	s.responseActive = false
	s.responseRequested = false
	s.responseID = ""
	s.responseOwed = false
	s.cancelNextResponse = false
	clear(s.interruptedResponseIDs)
	s.cancelEventIDs = nil
	clear(s.callDelegations)
	clear(s.announcingDelegations)
	clear(s.answeredDelegations)
	clear(s.heldResults)
	clear(s.callNumbers)
}

// closedError reports whether a send failed because the connection is closed,
// which the receive loop sees and answers with a new session.
func closedError(conn Conn, err error) bool {
	if c, ok := conn.(interface{ Closed() bool }); ok && c.Closed() {
		return true
	}
	return websocket.CloseStatus(err) != -1 || errors.Is(err, net.ErrClosed) || errors.Is(err, io.EOF)
}

func (s *Service) send(ctx context.Context, event protocol.ClientEvent) {
	conn := s.conn
	if conn == nil || s.disconnecting {
		return
	}
	data, err := protocol.ToWire(event)
	if err == nil {
		tasks.Await(func() { err = conn.Write(ctx, websocket.MessageText, data) })
	}
	if err == nil || closedError(conn, err) || ctx.Err() != nil {
		return
	}
	s.reportError(ctx, "Muse Realtime Voice send failed: "+err.Error(), err)
}

func (s *Service) receiveTaskHandler(ctx context.Context, conn Conn) {
	var readErr error
	for {
		var (
			typ  websocket.MessageType
			data []byte
		)
		tasks.Await(func() { typ, data, readErr = conn.Read(ctx) })
		if readErr != nil {
			break
		}
		if typ != websocket.MessageText {
			continue
		}
		event, err := protocol.ParseServerEvent(data)
		if malformed, ok := errors.AsType[*protocol.MalformedEventError](err); ok {
			// The event and error types only: the values can be transcript text.
			slog.WarnContext(ctx, fmt.Sprintf("ignoring a malformed %s event (%s)", malformed.EventType,
				malformed.ErrorType), "service", s.Name())
			continue
		}
		if event == nil {
			continue
		}
		s.handleServerEventSafely(ctx, event)
	}
	if ctx.Err() != nil {
		return
	}
	if conn == s.conn && !s.disconnecting {
		s.handleSessionClosed(ctx, readErr)
	}
}

// handleServerEventSafely handles one event. One event going wrong does not
// end the session: the panic is logged with its type, and the stack, which can
// show the event's values, at debug level.
func (s *Service) handleServerEventSafely(ctx context.Context, event protocol.ServerEvent) {
	defer func() {
		if r := recover(); r != nil {
			typ := event.Header().Type
			slog.ErrorContext(ctx, fmt.Sprintf("error handling a %s event (%T)", typ, r), "service", s.Name())
			slog.DebugContext(ctx, typ+" handler traceback", "service", s.Name(), "panic", fmt.Sprintf("%T", r),
				"stack", string(debug.Stack()))
		}
	}()
	s.handleServerEvent(ctx, event)
}

// handleSessionClosed replaces a session that the server closed.
func (s *Service) handleSessionClosed(ctx context.Context, err error) {
	s.conn = nil
	s.receiveTask = nil
	s.stopIdleSilence(ctx)
	s.endResponse(ctx)
	s.StopAllMetrics(ctx)
	s.resetSessionState()
	s.abandonDelegations(ctx)

	closed := closeDescription(err)
	result := s.sessionFailures.Record(time.Since(s.sessionOpenedAt))
	if result.GiveUp {
		s.reportError(ctx, fmt.Sprintf("Muse Realtime Voice closed %d sessions in a row right after opening them (%s)",
			s.sessionFailures.Count(), closed), err,
			processor.WithErrorCategory(errclass.Server), processor.ForceTreatAsPermanent())
		return
	}
	var delay time.Duration
	if result.QuickFailure {
		delay = s.retryDelay()
	}
	message := "Muse Realtime Voice closed the session (" + closed + "); opening a new one"
	if delay > 0 {
		message += fmt.Sprintf(" in %.1fs", delay.Seconds())
	}
	slog.WarnContext(ctx, message, "service", s.Name())
	s.startSession(ctx, delay)
}

// closeDescription is the close code and reason a read ended with.
func closeDescription(err error) string {
	if ce, ok := errors.AsType[websocket.CloseError](err); ok {
		return strings.TrimSpace(fmt.Sprintf("%d %s", int(ce.Code), ce.Reason))
	}
	if err == nil {
		return ""
	}
	return err.Error()
}

//
// server events
//

//nolint:cyclop // one case per event the API documents
func (s *Service) handleServerEvent(ctx context.Context, event protocol.ServerEvent) {
	switch ev := event.(type) {
	case *protocol.InputAudioBufferSpeechStartedEvent:
		s.userTurnOpen = true
		if !s.manual {
			_ = s.BroadcastFrame(ctx, func() frames.Frame { return frames.NewProposedUserStartedSpeakingFrame() })
		}
	case *protocol.InputAudioBufferSpeechStoppedEvent:
		if !s.manual {
			s.StartTTFBMetrics(time.Time{})
			s.StartProcessingMetrics(time.Time{})
			_ = s.BroadcastFrame(ctx, func() frames.Frame { return frames.NewProposedUserStoppedSpeakingFrame() })
		}
	case *protocol.InputAudioTranscriptionDeltaEvent:
		if ev.Delta != "" {
			s.rememberFragment(frames.RoleUser, ev.Delta)
			f := frames.NewInterimTranscriptionFrame(ev.Delta, "", frames.NowTimestamp())
			f.Result = ev
			_ = s.PushFrame(ctx, f, processor.Upstream)
		}
	case *protocol.InputAudioTranscriptionCompletedEvent:
		// The server pads the transcript with spaces.
		if transcript := strings.TrimSpace(ev.Transcript); transcript != "" {
			f := frames.NewTranscriptionFrame(transcript, "", frames.NowTimestamp())
			f.Result = ev
			_ = s.PushFrame(ctx, f, processor.Upstream)
		}
		if s.replyOnTranscript {
			s.replyOnTranscript = false
			s.createResponse(ctx)
		}
	case *protocol.InputAudioTranscriptionFailedEvent:
		// A reply would answer a turn the server did not hear.
		s.replyOnTranscript = false
		details := ev.Error.Message
		if details == "" {
			details = noDetails
		}
		slog.WarnContext(ctx, "the server couldn't transcribe the user's turn: "+details, "service", s.Name())
	case *protocol.ResponseCreatedEvent:
		s.handleResponseCreated(ctx, ev)
	case *protocol.ResponseOutputAudioDeltaEvent:
		s.handleAudioDelta(ctx, ev)
	case *protocol.ResponseOutputAudioTranscriptDeltaEvent:
		if ev.Delta != "" && !s.interrupted(ev.ResponseID) {
			s.rememberFragment(frames.RoleAssistant, ev.Delta)
			s.pushOutputTranscript(ctx, ev.Delta)
		}
	case *protocol.ResponseDoneEvent:
		s.handleResponseDone(ctx, ev)
	case *protocol.DelegationToolCallEvent:
		s.handleDelegationToolCall(ctx, ev)
	case *protocol.ConversationDelegationCreatedEvent:
		s.handleDelegationCreated(ctx, ev)
	case *protocol.DelegationResponseDoneEvent:
		s.handleDelegationResponseDone(ctx, ev)
	case *protocol.SafetyViolationEvent:
		slog.WarnContext(ctx, "a Muse Realtime Voice safety check blocked the "+ev.ViolationType, "service", s.Name())
	case *protocol.ErrorEvent:
		s.handleErrorEvent(ctx, ev)
	}
}

func (s *Service) handleResponseCreated(ctx context.Context, ev *protocol.ResponseCreatedEvent) {
	s.responseActive = true
	s.responseRequested = false
	s.responseID = ev.Response.ID
	// The reply takes in everything appended before it.
	s.contextSync.ResponseStarted()
	if s.cancelNextResponse {
		// The reply an interruption canceled before it started. The cancel may
		// have reached the server before the reply did, so it goes again.
		s.cancelNextResponse = false
		if ev.Response.ID != "" {
			s.interruptedResponseIDs[ev.Response.ID] = true
			s.sendCancel(ctx, ev.Response.ID)
		}
		return
	}
	s.pushResponseStart(ctx)
}

// interrupted reports whether an event belongs to a reply that an
// interruption canceled.
func (s *Service) interrupted(responseID string) bool {
	if responseID == "" {
		responseID = s.responseID
	}
	return responseID != "" && s.interruptedResponseIDs[responseID]
}

func (s *Service) handleAudioDelta(ctx context.Context, ev *protocol.ResponseOutputAudioDeltaEvent) {
	if s.interrupted(ev.ResponseID) {
		return
	}
	audio := ev.Audio()
	if len(audio) == 0 {
		return
	}
	s.StopTTFBMetrics(ctx, time.Time{})
	s.pushResponseStart(ctx)
	if !s.ttsStarted {
		s.ttsStarted = true
		_ = s.PushFrame(ctx, frames.NewTTSStartedFrame(), processor.Downstream)
	}
	_ = s.PushFrame(ctx, frames.NewTTSAudioRawFrame(audio, protocol.SampleRate, 1), processor.Downstream)
}

// pushOutputTranscript pushes the transcript of the spoken reply. RTVI's
// bot-llm-text event reads LLMTextFrames; this one is not appended to the
// conversation, where the TTSTextFrame puts the reply.
func (s *Service) pushOutputTranscript(ctx context.Context, text string) {
	llmText := frames.NewLLMTextFrame(text)
	llmText.AppendToContext = false
	_ = s.PushFrame(ctx, llmText, processor.Downstream)
	ttsText := frames.NewTTSTextFrame(text, frames.TextTypeSentence)
	ttsText.IncludesInterFrameSpaces = true
	_ = s.PushFrame(ctx, ttsText, processor.Downstream)
}

func (s *Service) handleResponseDone(ctx context.Context, ev *protocol.ResponseDoneEvent) {
	response := ev.Response
	s.responseActive = false
	s.responseID = ""
	if response.ID != "" {
		delete(s.interruptedResponseIDs, response.ID)
	}
	if u := response.Usage; u != nil && u.TotalTokens != nil && *u.TotalTokens != 0 {
		s.StartLLMUsageMetrics(ctx, frames.LLMTokenUsage{
			PromptTokens:     int64(valueOr(u.InputTokens)),
			CompletionTokens: int64(valueOr(u.OutputTokens)),
			TotalTokens:      int64(*u.TotalTokens),
		})
	}
	s.StopProcessingMetrics(ctx, time.Time{})
	s.endResponse(ctx)
	if response.Status == "failed" {
		details := noDetails
		if d := response.StatusDetails; d != nil && d.Error != nil {
			details = d.Error.Message
		}
		s.reportError(ctx, "Muse Realtime Voice reply failed: "+details, nil)
	}
	if s.responseOwed {
		s.responseOwed = false
		s.createResponse(ctx)
	}
}

func valueOr(p *int) int {
	if p == nil {
		return 0
	}
	return *p
}

// refusesCancel reports whether an error answers a response.cancel sent after
// the reply ended.
func (s *Service) refusesCancel(e protocol.RealtimeError) bool {
	if e.EventID != "" {
		return slices.Contains(s.cancelEventIDs, e.EventID)
	}
	// The server does not always name the event an error is about.
	return len(s.cancelEventIDs) > 0 && strings.Contains(strings.ToLower(e.Message), "cancel")
}

func (s *Service) handleErrorEvent(ctx context.Context, ev *protocol.ErrorEvent) {
	e := ev.Error
	if s.refusesCancel(e) {
		// The reply had already ended when the cancel arrived.
		slog.DebugContext(ctx, e.Message, "service", s.Name())
		return
	}
	if s.responseRequested {
		// The server refused the reply asked for, so none is coming: close the
		// frames opened for it, and stop holding replies behind it.
		s.responseRequested = false
		s.responseActive = false
		s.responseOwed = false
		s.cancelNextResponse = false
		s.StopAllMetrics(ctx)
		s.endResponse(ctx)
	}
	s.reportError(ctx, fmt.Sprintf("Muse Realtime Voice error (%s): %s", e.Type, e.Message), nil)
}
