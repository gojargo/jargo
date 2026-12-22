package realtime

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/audio/resample"
	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline/jobcontext"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/turns"
	"github.com/gojargo/jargo/provider/meta/realtime/protocol"
	"github.com/gojargo/jargo/retry"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/service/wsutil"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/workers"
	"github.com/gojargo/jargo/workers/llmworker"
)

// Conn is the connection a session runs over. *wsutil.Conn satisfies it.
type Conn interface {
	Read(ctx context.Context) (websocket.MessageType, []byte, error)
	Write(ctx context.Context, typ websocket.MessageType, p []byte) error
	Close(code websocket.StatusCode, reason string) error
}

// serviceTypeName is the service's type name, which its processor name starts
// with.
const serviceTypeName = "MetaRealtimeLLMService"

// errNoRunner is what Setup reports for client delegation in a pipeline not
// run under a workers.Runner.
var errNoRunner = errors.New("meta realtime: client delegation needs the pipeline to run under a workers.Runner")

// errNotGenerator is what Generate reports: the service generates
// continuously and is never asked to answer a conversation.
var errNotGenerator = errors.New("meta realtime: the service generates continuously")

// sessionFailure says why a session did not open.
type sessionFailure struct {
	message  string
	err      error
	category errclass.Category
	// refused says the server refused the session's key or settings, which a
	// retry cannot change.
	refused bool
}

// delegationInProgress is a client delegation the backend is working on.
type delegationInProgress struct {
	// id is the delegation's id, which its results name.
	id string
	// answered says the backend has sent a spoken output for it.
	answered bool
	// timeoutTask abandons it if the backend takes too long.
	timeoutTask *tasks.Task
}

// queuedDelegation is a client delegation waiting its turn, with its request.
type queuedDelegation struct{ id, request string }

// heldResult is a function's result held until its delegation's step runs.
type heldResult struct {
	delegationID string
	output       protocol.FunctionCallOutput
}

// fragment is a piece of the conversation's transcript.
type fragment struct {
	role    frames.Role
	content string
}

// workerHost is the pipeline worker as the service needs it for client
// delegation: one that asks other workers for jobs, and adopts the backend.
type workerHost interface {
	jobcontext.Requester
	AddWorkers(ctx context.Context, children ...workers.Worker)
}

// Service is Meta's Muse Realtime Voice speech-to-speech service.
//
// The model answers from the server's own conversation, so the service applies an
// LLMMessagesAppendFrame, an LLMMessagesUpdateFrame or an
// LLMMessagesTransformFrame there as well as to the conversation. See the
// package documentation for what the server takes.
//
// Its state belongs to the session's loop: frames, its tasks and the event
// handlers it raises all run there, one at a time.
type Service struct {
	*llm.Base
	adapter Adapter
	cfg     Config
	live    *Settings
	manual  bool

	audioPaused atomic.Bool
	resampler   *resample.Resampler
	resampleIn  int
	// contextSync carries appended messages and function call results to the
	// session as their frames pass, and says when the assistant aggregator
	// wants a reply. It asks the service to act through its handlers.
	contextSync *llm.RealtimeContextSync

	conn        Conn
	receiveTask *tasks.Task
	connectTask *tasks.Task
	// idleTask sends silence while no user audio flows (see idleSilenceAfter).
	idleTask        *tasks.Task
	lastUserAudioAt time.Time
	// sessionHandshake is the handshake the open session was opened with.
	sessionHandshake *protocol.HandshakeRequest
	// sessionOpensConversation says the next session to open starts the
	// conversation from the context (see startReceiving): the first one, or
	// one ResetConversation opens.
	sessionOpensConversation bool
	sessionOpenedAt          time.Time
	sessionFailures          *retry.QuickFailureTracker
	disconnecting            bool
	// closing is set once the pipeline ends: no more sessions open.
	closing bool

	// pendingAudio and responsePending are held until a session opens.
	pendingAudio    []byte
	responsePending bool

	// responseActive runs from response.create, or response.created, until
	// response.done.
	responseActive bool
	// responseRequested runs from response.create until response.created: an
	// error meanwhile refuses the reply.
	responseRequested bool
	responseID        string
	// userTurnOpen says the server has heard speech since the last
	// push-to-talk commit: a turn to commit.
	userTurnOpen bool
	// replyOnTranscript says a committed push-to-talk turn awaits its final
	// transcript: the server takes a response.create for the turn only after
	// it.
	replyOnTranscript bool
	// responseOwed says a reply was asked for while one was running.
	responseOwed        bool
	responseStartPushed bool
	ttsStarted          bool
	// interruptedResponseIDs are the replies an interruption canceled, whose
	// audio still arriving is dropped.
	interruptedResponseIDs map[string]bool
	cancelNextResponse     bool
	// cancelEventIDs are the response.cancel events sent, so the error the
	// server answers one with when its reply had already ended can be told
	// apart.
	cancelEventIDs []string
	// The warnings that the conversation's functions, or the delegation
	// instructions, go unused without delegation are logged once each.
	warnedFunctionsUnused              bool
	warnedDelegationInstructionsUnused bool
	warnedAudioDropped                 bool

	// Client delegation: the conversation not yet sent to the backend,
	// whether the backend has had a delegation before, the session with it,
	// the delegation it is working on and the ones waiting their turn.
	transcriptFragments []fragment
	delegatedBefore     bool
	backendSession      *llmworker.BackendSession
	backendSessionTask  *tasks.Task
	// backendAttached is set while the session with the backend is open, so
	// a delegation that starts just after attaching waits for it.
	backendAttached   tasks.Event
	currentDelegation *delegationInProgress
	queuedDelegations []queuedDelegation

	// Responses delegation: each unanswered call's delegation, the
	// delegations whose step is still announcing calls (until its
	// delegation.response.done), the delegations with results since the last
	// delegation.response.create, and those results with their delegations.
	// Results are held until the step runs, then go back together in the
	// order of the calls (callNumbers).
	callDelegations       map[string]string
	announcingDelegations map[string]bool
	answeredDelegations   map[string]bool
	heldResults           map[string]heldResult
	callNumbers           map[string]int
	callsMade             int

	// dial opens a connection; tests replace it.
	dial func(ctx context.Context, url string, header http.Header) (Conn, error)
	// backoff is how long to wait before the attempt after count failures in
	// a row; tests replace it.
	backoff func(count int) time.Duration
	// reportError reports an error; tests replace it.
	reportError func(ctx context.Context, msg string, err error, opts ...processor.ErrorOption)
}

// New builds a Muse Realtime Voice service. It reports an error for a
// configuration Validate refuses.
func New(cfg Config) (*Service, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	live, err := newSettings(cfg)
	if err != nil {
		return nil, err
	}
	if cfg.URL == "" {
		cfg.URL = DefaultURL
	}
	s := &Service{
		cfg:                    cfg,
		live:                   live,
		manual:                 cfg.TurnDetection == TurnDetectionManualEndpointing,
		sessionFailures:        retry.NewQuickFailureTracker(retry.QuickFailureConfig{}),
		interruptedResponseIDs: map[string]bool{},
		callDelegations:        map[string]string{},
		announcingDelegations:  map[string]bool{},
		answeredDelegations:    map[string]bool{},
		heldResults:            map[string]heldResult{},
		callNumbers:            map[string]int{},
	}
	s.dial = func(ctx context.Context, url string, header http.Header) (Conn, error) {
		return wsutil.Dial(ctx, url, header, readLimit)
	}
	s.backoff = func(count int) time.Duration {
		return retry.ExponentialBackoffTime(count, retryMinWait, retryMaxWait, retry.DefaultMultiplier)
	}
	// A model service generating continuously: it keeps the tool registry and
	// the machinery that runs what the backend calls, and its replies are
	// traced from the frames it pushes.
	s.Base = llm.New(serviceTypeName, s, llm.WithContinuousGeneration(), llm.WithRealtimeTracing())
	// The delegation backend answers a function call's result by itself. The
	// server takes developer instructions during a session, and no user or
	// assistant text.
	s.contextSync = llm.NewRealtimeContextSync(llm.RealtimeContextSyncConfig{
		ServiceName:                        s.Name(),
		FunctionCallResultsTriggerResponse: true,
		CannotAddRoles:                     []frames.Role{frames.RoleUser, frames.RoleAssistant},
		OnSeedSession:                      s.seedSession,
		OnAppendMessages:                   s.appendMessages,
		OnRequestResponse:                  s.requestResponse,
		OnSendFunctionCallResult:           s.sendFunctionCallResult,
		OnCancelFunctionCall:               s.cancelFunctionCall,
	})
	s.reportError = s.PushError
	s.SetModel(live.Model.Or(DefaultModel))
	s.SetSystemInstruction(live.SystemInstruction.Or(""))
	s.audioPaused.Store(cfg.StartAudioPaused)
	s.Events().Register(EventDelegationCreated, false)
	return s, nil
}

// Generate is never called: the service generates continuously from the audio
// it is sent, and says so with llm.WithContinuousGeneration.
func (s *Service) Generate(context.Context, *frames.LLMContext, llm.Emit) error {
	return errNotGenerator
}

// CanGenerateMetrics reports that the service reports usage metrics.
func (s *Service) CanGenerateMetrics() bool { return true }

// AcceptsIntermediateFunctionCallResults reports false: the server takes one
// result per delegated call, so intermediate results are dropped.
func (s *Service) AcceptsIntermediateFunctionCallResults() bool { return false }

// BackendRoleObjection declines both roles of an LLMWithBackend pairing: this
// service is a frontend with a backend of its own.
func (s *Service) BackendRoleObjection(role llm.BackendRole) string {
	return fmt.Sprintf("%s cannot be an LLMWithBackend %s: it is already a frontend with a backend of "+
		"its own. Give it a delegation instead: realtime.ClientDelegation for a backend worker, or "+
		"realtime.ResponsesDelegation for Meta's own.", serviceTypeName, role)
}

// LLMAdapter returns the adapter the service converts through, so the base
// can add the tools it implements itself to what the session carries.
func (s *Service) LLMAdapter() llm.BuiltinToolHolder { return &s.adapter }

// Settings returns the store a settings update is merged into.
func (s *Service) Settings() any { return s.live }

// ServiceMetadataFrame describes the service as a realtime one, recommending
// external turn strategies when the server detects turns.
func (s *Service) ServiceMetadataFrame() frames.ServiceMetadata {
	emitsTurnFrames := !s.manual
	s.WarnIfRealtimeServiceEmitsNoTurnFrames(emitsTurnFrames)
	f := frames.NewLLMServiceMetadataFrame(s.Name())
	f.Kind = frames.LLMServiceKindRealtime
	if emitsTurnFrames {
		f.UserTurnStrategies = turns.ExternalStrategies(turns.ExternalStrategiesConfig{})
	}
	return f
}

// SetAudioInputPaused sets whether the user's audio is sent to the server.
func (s *Service) SetAudioInputPaused(paused bool) { s.audioPaused.Store(paused) }

// ResetConversation replaces the session with a new one, seeded from the
// conversation.
//
// The server holds the conversation for the life of a session; the new
// session starts with the conversation's turns as its history, so clear the
// conversation first to start over. The bot speaks first in the new session
// when the conversation ends with a user turn or a developer message. The
// reset runs on the session's loop, and the call returns once it has.
func (s *Service) ResetConversation(ctx context.Context) {
	task := s.CreateTask(context.WithoutCancel(ctx), "reset_conversation", func(ctx context.Context) {
		slog.DebugContext(ctx, "resetting the conversation", "service", s.Name())
		s.sessionFailures.Reset()
		s.sessionOpensConversation = true
		s.reconnect(ctx)
	})
	tasks.Wait(ctx, 0, task)
}

//
// lifecycle
//

// Setup sets the service up and adds a client-delegation backend worker as a
// child of the pipeline worker, which ends and cancels it with itself.
func (s *Service) Setup(ctx context.Context, setup processor.Setup) error {
	if err := s.Base.Setup(ctx, setup); err != nil {
		return err
	}
	if client, ok := s.cfg.Delegation.(*ClientDelegation); ok && client.Backend != nil {
		host, ok := setup.PipelineWorker.(workerHost)
		if !ok {
			return errNoRunner
		}
		host.AddWorkers(ctx, client.Backend)
	}
	return nil
}

// Stop closes the session when the pipeline ends. It implements llm.Stopper.
func (s *Service) Stop(ctx context.Context, _ *frames.EndFrame) {
	s.closing = true
	s.disconnect(ctx)
}

// Cancel closes the session when the pipeline is canceled. It implements
// llm.Canceler.
func (s *Service) Cancel(ctx context.Context, _ *frames.CancelFrame) {
	s.closing = true
	s.disconnect(ctx)
}

// Cleanup releases the service's resources at teardown.
func (s *Service) Cleanup(ctx context.Context) error {
	err := s.Base.Cleanup(ctx)
	s.closing = true
	s.disconnect(ctx)
	s.detachBackend(ctx)
	if s.resampler != nil {
		s.resampler.Close()
		s.resampler = nil
	}
	return err
}

// DeferSettingsUpdate applies a settings update, opening a new session if the
// session's settings changed. An update with a value the server would refuse
// is ignored, with an error. It implements llm.SettingsUpdateDeferrer.
func (s *Service) DeferSettingsUpdate(ctx context.Context, f *frames.LLMUpdateSettingsFrame) {
	if err := validateSettings(f.Delta); err != nil {
		s.reportError(ctx, "Ignoring the settings update: "+err.Error(), err,
			processor.WithErrorCategory(errclass.Application))
		return
	}
	changed, err := s.ApplySettingsUpdate(ctx, f)
	if err != nil {
		s.reportError(ctx, "llm: settings update", err)
		return
	}
	if len(changed) > 0 {
		// New settings get a fresh set of attempts.
		s.sessionFailures.Reset()
	}
	if slices.ContainsFunc(sessionFields, changed.Has) {
		s.updateSession(ctx)
	}
	s.WarnUnhandledUpdatedSettings(ctx, changed.Except(sessionFields...))
}

//
// frame processing
//

// ProcessFrame processes the frames the session acts on, then pushes every
// frame on.
func (s *Service) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := s.ProcessServiceFrame(ctx, f, dir); err != nil {
		return err
	}
	s.contextSync.HandleFrame(ctx, f, dir)
	switch fr := f.(type) {
	case *frames.LLMContextFrame:
		// The conversation may bring a change to the session's configuration.
		s.updateSession(ctx)
	case frames.InputAudioFrame:
		if !s.audioPaused.Load() {
			s.sendUserAudio(ctx, fr.AudioData())
		}
	case *frames.InterruptionFrame:
		s.interruptResponse(ctx)
	case *frames.UserStoppedSpeakingFrame:
		s.commitUserTurn(ctx)
	case *frames.LLMSetToolsFrame:
		// A realtime session gets no conversation frame per turn, so the
		// registered handlers follow the new tools here.
		s.SyncToolHandlers(ctx, fr.Tools)
		s.updateSession(ctx)
	}
	return s.PushFrame(ctx, f, dir)
}

// PushFrame pushes a frame, sending function call outcomes to the server on
// the way. Function call results and cancellations are broadcast by the base;
// the downstream copy is observed here and sent to the server.
func (s *Service) PushFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if !s.keepsFromContextSync(ctx, f, dir) {
		s.contextSync.HandlePushedFrame(ctx, f, dir)
	}
	return s.Base.PushFrame(ctx, f, dir)
}

// keepsFromContextSync reports whether a function call's frame stays out of its
// delegation. An intermediate result is dropped: the server takes one result per
// delegated call.
func (s *Service) keepsFromContextSync(ctx context.Context, f frames.Frame, dir processor.Direction) bool {
	result, ok := f.(*frames.FunctionCallResultFrame)
	if !ok || dir != processor.Downstream || result.Properties.Final() {
		return false
	}
	slog.WarnContext(ctx, "the server takes one result per delegated call; dropping the intermediate result",
		"service", s.Name(), "function", result.FunctionName)
	return true
}

// seedSession opens the first session from its first context.
func (s *Service) seedSession(ctx context.Context) {
	s.sessionOpensConversation = true
	s.startSession(ctx, 0)
}

// requestResponse asks for the reply the context sync asks for.
//
// The conversation frame that asks may bring a change to the session's
// configuration, which needs a new session before the reply.
func (s *Service) requestResponse(ctx context.Context) {
	s.updateSession(ctx)
	s.createResponse(ctx)
}

func (s *Service) sendUserAudio(ctx context.Context, data *frames.AudioRawData) {
	if !s.startSession(ctx, 0) {
		if s.contextSync.RecordedContext() == nil && !s.warnedAudioDropped {
			s.warnedAudioDropped = true
			slog.DebugContext(ctx, "dropping input audio until the first conversation arrives", "service", s.Name())
		}
		return
	}
	audio := data.Audio
	if data.SampleRate != protocol.SampleRate {
		audio = s.resample(ctx, audio, data.SampleRate)
	}
	if len(audio) == 0 {
		return
	}
	s.lastUserAudioAt = time.Now()
	if s.conn == nil {
		// Held until the session opens.
		s.pendingAudio = append(s.pendingAudio, audio...)
		if over := len(s.pendingAudio) - pendingAudioBytes; over > 0 {
			s.pendingAudio = slices.Clone(s.pendingAudio[over:])
		}
		return
	}
	if len(s.pendingAudio) > 0 {
		// Queued behind the held audio still being sent, so it all reaches the
		// server in order.
		s.pendingAudio = append(s.pendingAudio, audio...)
		return
	}
	s.appendAudio(ctx, audio)
}

// resample converts audio to the session's rate with a stream resampler kept
// for the input's rate.
func (s *Service) resample(ctx context.Context, audio []byte, rate int) []byte {
	if s.resampler == nil || s.resampleIn != rate {
		if s.resampler != nil {
			s.resampler.Close()
		}
		r, err := resample.New(rate, protocol.SampleRate, 1)
		if err != nil {
			slog.ErrorContext(ctx, "resampling the input audio failed", "service", s.Name(), "err", err)
			s.resampler = nil
			return nil
		}
		s.resampler, s.resampleIn = r, rate
	}
	out, err := s.resampler.Process(audio)
	if err != nil {
		slog.ErrorContext(ctx, "resampling the input audio failed", "service", s.Name(), "err", err)
		return nil
	}
	return out
}

func (s *Service) appendAudio(ctx context.Context, audio []byte) {
	for start := 0; start < len(audio); start += maxAppendBytes {
		end := min(start+maxAppendBytes, len(audio))
		s.send(ctx, protocol.InputAudioBufferAppendEvent{Audio: base64.StdEncoding.EncodeToString(audio[start:end])})
	}
}

// idleTaskHandler sends silence in real time while the session gets no user
// audio. Silence holds no speech, so it starts no turn: with push-to-talk, a
// turn is committed only once the server has heard speech in it.
func (s *Service) idleTaskHandler(ctx context.Context, conn Conn) {
	silence := make([]byte, 2*protocol.SampleRate*int(silenceChunk/time.Millisecond)/1000)
	chunk := base64.StdEncoding.EncodeToString(silence)
	for s.conn == conn {
		idle := time.Since(s.lastUserAudioAt)
		if idle < idleSilenceAfter {
			if tasks.Sleep(ctx, max(silenceChunk, idleSilenceAfter-idle)) != nil {
				return
			}
			continue
		}
		s.send(ctx, protocol.InputAudioBufferAppendEvent{Audio: chunk})
		if tasks.Sleep(ctx, silenceChunk) != nil {
			return
		}
	}
}

func (s *Service) stopIdleSilence(ctx context.Context) {
	if s.idleTask != nil {
		task := s.idleTask
		s.idleTask = nil
		_ = s.CancelTask(ctx, task, processor.DefaultCancelTaskTimeout)
	}
}

func (s *Service) interruptResponse(ctx context.Context) {
	// Whatever the interrupted reply was going to say is moot, and so is a
	// reply owed behind it: the user's turn makes one of its own.
	s.responseOwed = false
	if s.responseActive {
		if s.responseID != "" {
			s.interruptedResponseIDs[s.responseID] = true
		} else {
			// Asked for, but not started yet.
			s.cancelNextResponse = true
		}
		s.sendCancel(ctx, s.responseID)
	}
	s.StopAllMetrics(ctx)
	s.endResponse(ctx)
}

func (s *Service) sendCancel(ctx context.Context, responseID string) {
	cancel := protocol.ResponseCancelEvent{EventID: protocol.NewEventID(), ResponseID: responseID}
	s.cancelEventIDs = append(s.cancelEventIDs, cancel.EventID)
	if len(s.cancelEventIDs) > maxCancelEventIDs {
		s.cancelEventIDs = s.cancelEventIDs[len(s.cancelEventIDs)-maxCancelEventIDs:]
	}
	s.send(ctx, cancel)
}

func (s *Service) commitUserTurn(ctx context.Context) {
	// With native_vad the server ends turns itself.
	if !s.manual || s.conn == nil {
		return
	}
	if !s.userTurnOpen {
		// The server takes a commit only after speech_started for the turn.
		slog.DebugContext(ctx, "the server heard no speech in the user's turn; not committing it", "service", s.Name())
		return
	}
	s.userTurnOpen = false
	s.replyOnTranscript = true
	s.send(ctx, protocol.InputAudioBufferCommitEvent{})
}

// appendMessages sends messages to the session as developer instructions.
//
// While a session is open, the context sync hands the service system and
// developer messages only. With no session open, nothing is sent: the next
// session's preseeded history comes from the context sync's current context,
// which holds the messages.
func (s *Service) appendMessages(ctx context.Context, messages []*frames.Message, _ bool) {
	for _, m := range messages {
		if text := s.itemText(ctx, m.StandardText()); text != "" {
			s.sendItem(ctx, protocol.InstructionItem(text))
		}
	}
}

func (s *Service) sendItem(ctx context.Context, item protocol.ConversationItem) {
	if s.conn == nil {
		return
	}
	s.send(ctx, protocol.ConversationItemCreateEvent{Item: item})
}

// itemText is the text, cut to what one conversation item takes (the server
// allows 1,024 tokens).
func (s *Service) itemText(ctx context.Context, text string) string {
	runes := []rune(text)
	if len(runes) <= protocol.MaxItemTextChars {
		return text
	}
	slog.WarnContext(ctx, fmt.Sprintf("cutting a %d-character message to the %d characters a conversation item takes",
		len(runes), protocol.MaxItemTextChars), "service", s.Name())
	return string(runes[:protocol.MaxItemTextChars])
}

func (s *Service) createResponse(ctx context.Context) {
	if s.conn == nil {
		s.responsePending = s.startSession(ctx, 0)
		return
	}
	if s.responseActive {
		// The server refuses a reply asked for while another is running.
		s.responseOwed = true
		return
	}
	s.responseActive = true
	s.responseRequested = true
	s.send(ctx, protocol.ResponseCreateEvent{})
	s.pushResponseStart(ctx)
	s.StartProcessingMetrics(time.Time{})
	s.StartTTFBMetrics(time.Time{})
}

func (s *Service) pushResponseStart(ctx context.Context) {
	if !s.responseStartPushed {
		s.responseStartPushed = true
		_ = s.PushFrame(ctx, frames.NewLLMFullResponseStartFrame(), processor.Downstream)
	}
}

// endResponse closes the reply frames that are open.
func (s *Service) endResponse(ctx context.Context) {
	if s.ttsStarted {
		s.ttsStarted = false
		_ = s.PushFrame(ctx, frames.NewTTSStoppedFrame(), processor.Downstream)
	}
	if s.responseStartPushed {
		s.responseStartPushed = false
		_ = s.PushFrame(ctx, frames.NewLLMFullResponseEndFrame(), processor.Downstream)
	}
}

//
// function calls
//

// sendFunctionCallResult gives the Responses backend a function call's result.
func (s *Service) sendFunctionCallResult(ctx context.Context, callID, result string, _, _ bool) {
	s.answerCall(ctx, callID, result)
}

// cancelFunctionCall answers a canceled call with the cancellation marker.
func (s *Service) cancelFunctionCall(ctx context.Context, callID string, _ bool) {
	s.answerCall(ctx, callID, frames.ToolResultCanceled)
}

// answerCall gives the Responses backend a function call's result. The
// backend takes every result of a step and answers once it has them all (see
// stepDelegations).
func (s *Service) answerCall(ctx context.Context, callID, text string) {
	delegationID, ok := s.callDelegations[callID]
	if !ok {
		// The session or delegation the call came from has ended.
		slog.DebugContext(ctx, "no open delegation for the call", "service", s.Name(), "call_id", callID)
		return
	}
	delete(s.callDelegations, callID)
	s.heldResults[callID] = heldResult{
		delegationID: delegationID,
		output:       protocol.FunctionCallOutput{CallID: callID, Output: protocol.TextValue{Value: text}},
	}
	s.answeredDelegations[delegationID] = true
	s.stepDelegations(ctx)
}

// stepDelegations runs the backend's next step once the delegations it steps
// have all their results.
//
// delegation.response.create steps every delegation with a result since the
// last one and gives each of their unanswered calls a placeholder, so it waits
// until those delegations' calls are all announced and answered.
func (s *Service) stepDelegations(ctx context.Context) {
	if len(s.answeredDelegations) == 0 {
		return
	}
	for id := range s.answeredDelegations {
		if s.announcingDelegations[id] {
			return
		}
		for _, owner := range s.callDelegations {
			if owner == id {
				return
			}
		}
	}
	clear(s.answeredDelegations)
	// The server pairs outputs with calls in the order they arrive, so they go
	// in call order.
	callIDs := make([]string, 0, len(s.heldResults))
	for id := range s.heldResults {
		callIDs = append(callIDs, id)
	}
	slices.SortStableFunc(callIDs, func(a, b string) int { return s.callNumbers[a] - s.callNumbers[b] })
	held := s.heldResults
	s.heldResults = map[string]heldResult{}
	for _, id := range callIDs {
		delete(s.callNumbers, id)
		s.send(ctx, protocol.DelegationItemCreateEvent{Item: held[id].output})
	}
	s.send(ctx, protocol.DelegationResponseCreateEvent{})
}

func (s *Service) runDelegatedCall(ctx context.Context, callID, name string, arguments json.RawMessage) {
	call := frames.FunctionCallFromLLM{
		FunctionName: name, ToolCallID: callID, Arguments: arguments, Context: s.contextSync.RecordedContext(),
	}
	if err := s.RunFunctionCalls(ctx, []frames.FunctionCallFromLLM{call}); err != nil {
		slog.ErrorContext(ctx, "running a delegated function call failed", "service", s.Name(),
			"function", name, "err", err)
	}
}
