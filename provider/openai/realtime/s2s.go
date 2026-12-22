package realtime

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/audio/resample"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/turns"
	"github.com/gojargo/jargo/provider/openai/realtime/protocol"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/service/llm/adapter"
	"github.com/gojargo/jargo/service/wsutil"
	"github.com/gojargo/jargo/tasks"
)

// LLMService is the Realtime speech-to-speech processor.
//
// The model answers from the API's own conversation, so the service applies a
// frames.LLMMessagesAppendFrame, a frames.LLMMessagesUpdateFrame or a
// frames.LLMMessagesTransformFrame there as well as to the frames.LLMContext.
type LLMService struct {
	// adapter converts the conversation into what a session takes from it.
	adapter Adapter
	*llm.Base
	cfg Config

	mu      sync.Mutex
	conn    *wsutil.Conn
	connCtx context.Context //nolint:containedctx // the session's lifetime, which ends its writes
	cancel  context.CancelFunc
	// receiveTask reads the server's events for as long as the session is
	// open. Guarded by mu.
	receiveTask *tasks.Task

	// live is what the service holds of its configuration while the pipeline
	// runs, which the session is configured from.
	live *Settings
	// reasoningWarned keeps the report of reasoning stripped for a model that
	// cannot take it to one.
	reasoningWarned atomic.Bool
	// sessionReady says the server has applied the session's configuration.
	// Guarded by mu.
	sessionReady bool
	// runWhenReady says a response was asked for before the session was ready,
	// and is created once it is. Guarded by mu.
	runWhenReady bool
	// needsConversationSetup says the session has not been seeded with the
	// conversation yet; the first response does it. Guarded by mu.
	needsConversationSetup bool
	// addedManually are the items this service put into the conversation,
	// whose echo from the server is not the model's doing. Guarded by mu.
	addedManually map[string]bool
	// audioPaused stops user audio reaching the session.
	audioPaused atomic.Bool
	// preroll holds the most recent user audio at the session's rate, while the
	// server's turn detection is off, to put back after an interruption clears
	// the input buffer. prerollSecs is how much it holds, and prerollPinned says
	// Config.UserAudioPrerollSecs set it. Guarded by mu.
	preroll       []byte
	prerollSecs   float64
	prerollPinned bool
	// assistantResponding says an assistant message is being produced, which an
	// interruption closes. Guarded by mu.
	assistantResponding bool
	// retrievals are the callers waiting on a conversation item, by item id.
	// Guarded by mu.
	retrievals map[string][]*pendingRetrieval

	// contextSync keeps the API's conversation in sync with appended messages,
	// context edits and function call results as their frames pass, and says when
	// the assistant aggregator wants a response. It asks this service to act
	// through the onContextSync handlers. It is used from the session's tasks
	// only, and never with mu held.
	contextSync *llm.RealtimeContextSync
	// pendingCalls are the tool calls the model has announced but not finished
	// naming the arguments for, by call id. Guarded by mu.
	pendingCalls map[string]string
	// openCalls are the calls the session is waiting on, by call id: only these
	// can be answered with a function_call_output. Cleared on disconnect, since
	// the model made none of the calls a new session's conversation is set up
	// with. Guarded by mu.
	openCalls map[string]bool
	// responseCreateOwed says a response was asked for while one was already
	// running, and is owed once that one is done. Guarded by mu.
	responseCreateOwed bool
	// responseActive says a response is running. Guarded by mu.
	responseActive bool

	// audioResp is the assistant audio item currently being played, which an
	// interruption truncates on the server so the conversation the model keeps
	// holds what the caller actually heard. Nil when nothing is playing.
	// Guarded by mu.
	audioResp *audioResponse

	connector Connector
	// write, when set, stands in for the socket: tests capture what the service
	// sends through it.
	write func(v any) error

	// inRS converts input audio to the session's fixed 24 kHz, and inRate and
	// inChannels are the format it was built for: it is rebuilt when the input
	// format changes. Guarded by inMu.
	inMu       sync.Mutex
	inRS       *resample.Resampler
	inRate     int
	inChannels int
}

// audioResponse tracks the assistant audio item the session is playing: which
// item it is, when it started, and how much audio has arrived. An interruption
// reads it to say how much of the item the caller heard.
type audioResponse struct {
	itemID       string
	contentIndex int
	responseID   string
	started      time.Time
	total        int
}

// Connector customizes how the session is addressed and authorized, so a
// deployment with a different endpoint or auth scheme (Azure OpenAI, which
// addresses a model deployment per resource and authorizes with an api-key
// header) can reuse this implementation.
type Connector interface {
	// Endpoint returns the WebSocket URL to dial and the headers to dial it
	// with. It takes a context because a scheme may have to mint a credential
	// first.
	Endpoint(ctx context.Context) (string, http.Header, error)
}

// bearerConnector is the standard OpenAI Realtime addressing: the model travels
// as a query parameter and the key as a bearer token.
type bearerConnector struct {
	baseURL string
	model   string
	apiKey  string
}

func (c bearerConnector) Endpoint(context.Context) (string, http.Header, error) {
	header := http.Header{}
	header.Set("Authorization", "Bearer "+c.apiKey)
	return c.baseURL + "?model=" + url.QueryEscape(c.model), header, nil
}

// New builds a Realtime service.
func New(cfg Config) *LLMService {
	if cfg.BaseURL == "" {
		cfg.BaseURL = defaultBaseURL
	}
	if cfg.Model == "" {
		cfg.Model = defaultModel
	}
	return NewWithConnector("OpenAIRealtime", bearerConnector{
		baseURL: cfg.BaseURL,
		model:   cfg.Model,
		apiKey:  cfg.APIKey,
	}, cfg)
}

// NewWithConnector builds a Realtime service that dials through conn. It is the
// base for deployments that do not use OpenAI's own endpoint or bearer auth;
// name is the processor label.
func NewWithConnector(name string, conn Connector, cfg Config, opts ...llm.Option) *LLMService {
	if cfg.Model == "" {
		cfg.Model = defaultModel
	}
	prerollSecs := defaultPrerollSecs
	if cfg.UserAudioPrerollSecs != nil {
		prerollSecs = *cfg.UserAudioPrerollSecs
	}
	s := &LLMService{
		prerollSecs:            prerollSecs,
		prerollPinned:          cfg.UserAudioPrerollSecs != nil,
		cfg:                    cfg,
		live:                   newSettings(cfg),
		connector:              conn,
		pendingCalls:           map[string]string{},
		addedManually:          map[string]bool{},
		retrievals:             map[string][]*pendingRetrieval{},
		needsConversationSetup: true,
		openCalls:              map[string]bool{},
	}
	// A model service, so it keeps the tool registry and the machinery that runs
	// what the model calls. It generates continuously rather than being run by a
	// conversation arriving, which is what the first option says. Its replies
	// and function calls are traced from the frames it pushes.
	s.Base = llm.New(name, s, append([]llm.Option{llm.WithContinuousGeneration(), llm.WithRealtimeTracing()}, opts...)...)
	s.contextSync = llm.NewRealtimeContextSync(llm.RealtimeContextSyncConfig{
		ServiceName:              s.Name(),
		OnSeedSession:            s.onContextSyncSeedSession,
		OnAppendMessages:         s.onContextSyncAppendMessages,
		OnSendFunctionCallResult: s.onContextSyncSendFunctionCallResult,
		OnCancelFunctionCall:     s.onContextSyncCancelFunctionCall,
		OnRequestResponse:        s.onContextSyncRequestResponse,
		OnDeleteProviderItem:     s.onContextSyncDeleteProviderItem,
		OnInsertMessage:          s.onContextSyncInsertMessage,
	})
	s.SetModel(cfg.Model)
	s.audioPaused.Store(cfg.StartAudioPaused)
	s.Events().Register(EventConversationItemCreated, false)
	s.Events().Register(EventConversationItemUpdated, false)
	return s
}

// Generate is never called: this service generates continuously from the audio
// it is sent, and says so with llm.WithContinuousGeneration, so the base never
// asks it to answer a conversation. It exists because the base identifies the
// service it belongs to by the generator it was built with.
func (s *LLMService) Generate(context.Context, *frames.LLMContext, llm.Emit) error {
	return errNotGenerator
}

// ProcessFrame hands every frame to the LLM base first, extensions included,
// and to the context sync next, which acts on the ones that change the
// conversation. It then sends input audio up to the model, answers the frames
// that steer the session, and tears the session down when the pipeline ends.
// Every frame travels on afterwards.
//
//nolint:cyclop // one case per frame the session answers
func (s *LLMService) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := s.ProcessServiceFrame(ctx, f, dir); err != nil {
		return err
	}
	s.contextSync.HandleFrame(ctx, f, dir)
	switch fr := f.(type) {
	case frames.InputAudioFrame:
		if dir == processor.Downstream && !s.audioPaused.Load() {
			if err := s.sendAudio(ctx, *fr.AudioData()); err != nil {
				return err
			}
		}
	case *frames.InterruptionFrame:
		// Before the interruption travels on, so what closes the response in
		// progress reaches the processors after this one ahead of it.
		s.handleInterruption(ctx)
	case *frames.UserStoppedSpeakingFrame:
		s.handleUserStoppedSpeaking(ctx)
	case *frames.BotStoppedSpeakingFrame:
		// The audio has played out, so there is no longer an item an
		// interruption would cut back.
		s.mu.Lock()
		s.audioResp = nil
		s.mu.Unlock()
	case *frames.SpeechControlParamsFrame:
		s.handleSpeechControlParams(fr)
	case *frames.LLMSetToolsFrame:
		// The toolset changed mid-conversation. A text LLM would pick this up on
		// its next run; this model is generating continuously, so the session is
		// updated now, with the toolset the conversation holds. The handlers the
		// new tools carry are registered here for the same reason: the base does
		// that when a conversation arrives, and this service does not get one per
		// turn.
		s.SyncToolHandlers(ctx, fr.Tools)
		s.sendSessionUpdate(ctx)
	case *frames.EndFrame, *frames.CancelFrame:
		s.disconnect(ctx)
	}
	return s.PushFrame(ctx, f, dir)
}

// Cleanup tears down the session and stops the receive task.
func (s *LLMService) Cleanup(ctx context.Context) error {
	// The base first, so the tool resources are released while the session is
	// still there for them.
	err := s.Base.Cleanup(ctx)
	s.disconnect(ctx)
	s.closeResampler()
	return err
}

// Setup sets the service up and opens the session, ahead of the pipeline
// starting. A session that cannot be opened is reported as an error.
func (s *LLMService) Setup(ctx context.Context, setup processor.Setup) error {
	if err := s.Base.Setup(ctx, setup); err != nil {
		return err
	}
	if err := s.connect(ctx); err != nil {
		s.PushError(ctx, "openai realtime: error connecting", err)
	}
	return nil
}

// connect dials the Realtime WebSocket and starts the receive task. The session
// is configured once the server reports it created. The dial lets the other
// tasks of the session run.
func (s *LLMService) connect(ctx context.Context) error {
	var (
		endpoint string
		header   http.Header
		conn     *wsutil.Conn
		err      error
	)
	tasks.Await(func() {
		endpoint, header, err = s.connector.Endpoint(ctx)
		if err != nil {
			return
		}
		conn, err = wsutil.Dial(ctx, endpoint, header, readLimit)
	})
	if err != nil {
		return err
	}

	connCtx, cancel := context.WithCancel(context.Background())
	s.mu.Lock()
	s.conn = conn
	s.connCtx = connCtx
	s.cancel = cancel
	s.receiveTask = s.CreateTask(connCtx, "receive", func(ctx context.Context) {
		s.receiveTaskHandler(ctx, conn)
	})
	s.mu.Unlock()
	return nil
}

// sendSessionUpdate configures the session from the properties the service
// holds, on a copy so the stored ones are left as they are.
//
// With a conversation, the adapter settles the instruction and the tools: the
// instruction the service holds wins over the conversation's prompt, and the
// conversation's tools win over the configured ones, the built-in tools riding
// along either way. Without one, the session carries the configured tools and
// the built-in ones.
func (s *LLMService) sendSessionUpdate(ctx context.Context) {
	_ = s.updateSession(ctx)
}

// updateSession sends the session update sendSessionUpdate describes, and
// returns the failure to convert the conversation for it, which it has already
// reported.
func (s *LLMService) updateSession(ctx context.Context) error {
	sp := s.sessionProperties().Copy()
	if convo := s.contextSync.CurrentContext(); convo != nil {
		params, err := s.adapter.LLMInvocationParams(ctx, convo, adapter.Options{
			SystemInstruction: s.SystemInstruction(),
			ServiceTools:      sp.Tools,
		})
		if err != nil {
			s.PushError(ctx, "openai realtime: converting the conversation", err)
			return err
		}
		if params.SystemInstruction != "" {
			sp.Instructions = params.SystemInstruction
		}
		sp.WireTools = params.Tools
	} else {
		sp.WireTools = adapter.FromStandardTools(&s.adapter, sp.Tools)
	}
	s.sendEvent(ctx, protocol.NewSessionUpdateEvent(s.stripUnsupportedReasoning(sp)))
	return nil
}

// PushFrame pushes a frame, delivering function call outcomes to the session on
// the way.
//
// Function call results and cancellations are broadcast by the base; the
// downstream copy is observed here and sent to the session as it is produced,
// intermediate results included. The frames travel on to the assistant
// aggregator, which records them in the conversation and decides when the
// model should answer.
func (s *LLMService) PushFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if !s.keepsFromContextSync(f) {
		s.contextSync.HandlePushedFrame(ctx, f, dir)
	}
	return s.Base.PushFrame(ctx, f, dir)
}

// keepsFromContextSync reports whether a function call's frame stays out of the
// API's conversation: the API hears of a cancellation only for a call it is
// waiting on.
func (s *LLMService) keepsFromContextSync(f frames.Frame) bool {
	fr, ok := f.(*frames.FunctionCallCancelFrame)
	return ok && !s.callOpen(fr.ToolCallID)
}

// callOpen reports whether the API is waiting on a call's result.
func (s *LLMService) callOpen(toolCallID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.openCalls[toolCallID]
}

// onContextSyncSeedSession starts the session from its first context. The
// response creates the conversation from the context on its way.
func (s *LLMService) onContextSyncSeedSession(ctx context.Context) { s.createResponse(ctx) }

// onContextSyncRequestResponse creates the response the context sync asks for.
func (s *LLMService) onContextSyncRequestResponse(ctx context.Context) { s.createResponse(ctx) }

// onContextSyncAppendMessages puts messages into the conversation as items.
//
// Before the session's conversation is set up, nothing is sent: the setup sends
// the context sync's current context, which holds the messages.
func (s *LLMService) onContextSyncAppendMessages(ctx context.Context, messages []*frames.Message, _ bool) {
	if !s.contextSync.ConversationIsSetUp() {
		return
	}
	for _, m := range messages {
		s.sendMessage(ctx, m, "")
	}
}

// onContextSyncDeleteProviderItem deletes an item from the conversation.
func (s *LLMService) onContextSyncDeleteProviderItem(ctx context.Context, itemID string) {
	s.sendEvent(ctx, protocol.NewConversationItemDeleteEvent(itemID))
}

// onContextSyncInsertMessage puts a message into the conversation after an item.
func (s *LLMService) onContextSyncInsertMessage(ctx context.Context, m *frames.Message, previousItemID string) {
	if previousItemID == "" {
		previousItemID = conversationRoot
	}
	s.sendMessage(ctx, m, previousItemID)
}

// sendMessage puts a context message into the conversation as the items that
// carry it.
//
// The items go after the one named, each after the one before it, or at the end
// when none is named. The adapter decides the items: one for the message's text,
// one for each function call it makes, one for a function call's result.
func (s *LLMService) sendMessage(ctx context.Context, m *frames.Message, previousItemID string) {
	for _, item := range s.adapter.ToConversationItems(*m) {
		s.sendContextItem(ctx, item, m, previousItemID)
		if previousItemID != "" {
			previousItemID = item.ID
		}
	}
}

// sendContextItem puts an item that carries a context message into the
// conversation.
//
// The item goes after the one named, or at the end when none is. The context
// sync is told which message, or which function call, the item stands for.
func (s *LLMService) sendContextItem(
	ctx context.Context, item protocol.ConversationItem, m *frames.Message, previousItemID string,
) {
	s.noteAddedManually(item.ID)
	ev := protocol.NewConversationItemCreateEvent(item)
	ev.PreviousItemID = previousItemID
	s.sendEvent(ctx, ev)
	if item.CallID != "" {
		s.contextSync.RecordFunctionCallProviderItem(item.ID, item.CallID)
	} else {
		s.contextSync.RecordProviderItem(item.ID, m)
	}
}

// noteAddedManually notes an item the service is about to add. The API reports
// the item back as added, and that echo is not the model starting a response or
// calling a function.
func (s *LLMService) noteAddedManually(itemID string) {
	s.mu.Lock()
	s.addedManually[itemID] = true
	s.mu.Unlock()
}

// sendToolResult hands one call's result to the session.
func (s *LLMService) sendToolResult(ctx context.Context, toolCallID, result string) {
	slog.DebugContext(ctx, "sending a tool result to the realtime session",
		"service", s.Name(), "tool_call_id", toolCallID)
	s.mu.Lock()
	delete(s.openCalls, toolCallID)
	s.mu.Unlock()
	item := protocol.NewConversationItem(protocol.ItemFunctionCallOutput)
	item.CallID, item.Output = toolCallID, &result
	s.sendEvent(ctx, protocol.NewConversationItemCreateEvent(item))
	s.contextSync.RecordFunctionCallProviderItem(item.ID, toolCallID)
}

// onContextSyncSendFunctionCallResult sends one function call result to the
// session.
//
// An intermediate result cannot go through the tool-result channel, which
// takes one output per call, so it goes in as a message carrying the same
// envelope a text LLM reads from the conversation. A final result answers the
// call, unless the API is not waiting on it, as after a reconnect, in which case
// it goes in as a message too.
func (s *LLMService) onContextSyncSendFunctionCallResult(
	ctx context.Context, toolCallID, result string, final, _ bool,
) {
	switch {
	case !final:
		s.sendFunctionCallMessage(ctx, toolCallID, frames.NewAsyncToolIntermediateMessage(toolCallID, result))
	case s.callOpen(toolCallID):
		s.sendToolResult(ctx, toolCallID, result)
	default:
		s.sendFunctionCallMessage(ctx, toolCallID, frames.NewAsyncToolFinalMessage(toolCallID, result))
	}
}

// sendFunctionCallMessage puts a message about a function call into the
// conversation, as one of the call's items.
func (s *LLMService) sendFunctionCallMessage(ctx context.Context, toolCallID string, m frames.Message) {
	item := s.adapter.MessageItem(m.Text, frames.RoleSystem)
	s.noteAddedManually(item.ID)
	s.sendEvent(ctx, protocol.NewConversationItemCreateEvent(item))
	s.contextSync.RecordFunctionCallProviderItem(item.ID, toolCallID)
}

// onContextSyncCancelFunctionCall answers a canceled call as canceled. The
// answer closes the call, so the session is not left waiting on it.
func (s *LLMService) onContextSyncCancelFunctionCall(ctx context.Context, toolCallID string, _ bool) {
	s.sendToolResult(ctx, toolCallID, frames.ToolResultCanceled)
}

// createResponse asks the model to respond.
//
// Before the session is ready, the response waits for it. The session refuses a
// second response while one is running, so one asked for then is held until
// that one is done rather than lost to the error. The first response seeds the
// session with the conversation, and configures it again now that the
// conversation's instruction and tools are known.
func (s *LLMService) createResponse(ctx context.Context) {
	s.mu.Lock()
	if !s.sessionReady {
		s.runWhenReady = true
		s.mu.Unlock()
		return
	}
	if s.responseActive {
		s.responseCreateOwed = true
		s.mu.Unlock()
		slog.DebugContext(ctx, "a response is already running, holding the next one until it is done",
			"service", s.Name())
		return
	}
	setup := s.needsConversationSetup
	s.mu.Unlock()

	if setup {
		convo := s.contextSync.CurrentContext()
		if convo == nil {
			// Only a context asks for a response, so there is always one here.
			return
		}
		s.LogLLMConversationSetup(ctx, convo)
		if !s.sendContextItems(ctx, convo) {
			return
		}
		s.sendSessionUpdate(ctx)
		s.mu.Lock()
		s.needsConversationSetup = false
		s.mu.Unlock()
	}

	// Active from the moment the request is sent, not from response.created: a
	// second request in between would be refused.
	s.mu.Lock()
	s.responseActive = true
	s.mu.Unlock()
	slog.DebugContext(ctx, "creating a response", "service", s.Name())
	_ = s.PushFrame(ctx, frames.NewLLMFullResponseStartFrame(), processor.Downstream)
	s.StartProcessingMetrics(time.Time{})
	s.StartTTFBMetrics(time.Time{})
	s.sendEvent(ctx, protocol.NewResponseCreateEvent(&protocol.ResponseProperties{
		OutputModalities: s.enabledModalities(),
	}))
}

// sendContextItems sets the conversation up with an item for each of a context's
// messages, reporting whether it could convert them. The context sync is told
// which message, or which function call, each item stands for.
func (s *LLMService) sendContextItems(ctx context.Context, convo *frames.LLMContext) bool {
	params, err := s.adapter.LLMInvocationParams(ctx, convo, adapter.Options{})
	if err != nil {
		s.PushError(ctx, "openai realtime: converting the conversation", err)
		return false
	}
	slog.DebugContext(ctx, "setting the realtime conversation up", "service", s.Name(),
		"items", len(params.Messages))
	for i, item := range params.Messages {
		s.sendContextItem(ctx, item, params.ItemMessages[i], "")
	}
	s.contextSync.ConversationSetUp()
	return true
}

// enabledModalities is what a response is made of: audio when the session
// responds with it, text otherwise. The API takes one modality per response.
func (s *LLMService) enabledModalities() []protocol.Modality {
	modalities := s.sessionProperties().OutputModalities
	if len(modalities) == 0 || slices.Contains(modalities, protocol.ModalityAudio) {
		return []protocol.Modality{protocol.ModalityAudio}
	}
	return []protocol.Modality{protocol.ModalityText}
}

// ResetConversation starts the conversation over: the session is closed and
// opened again, and seeded afresh from the conversation on the next response.
// It must not be called from the receive task.
func (s *LLMService) ResetConversation(ctx context.Context) error {
	slog.DebugContext(ctx, "resetting the realtime conversation", "service", s.Name())
	s.disconnect(ctx)
	s.mu.Lock()
	s.needsConversationSetup = true
	s.mu.Unlock()
	return s.connect(ctx)
}

// retrieval is the outcome of retrieving a conversation item.
type retrieval struct {
	item *protocol.ConversationItem
	err  error
}

// pendingRetrieval is one caller's wait for a conversation item: the outcome,
// and the event set once it is known.
type pendingRetrieval struct {
	done tasks.Event
	r    retrieval
}

// errRetrieve reports an item the server could not retrieve.
var errRetrieve = errors.New("openairealtime: retrieving a conversation item")

// RetrieveConversationItem asks the server for a conversation item and waits
// for it. Callers asking for the same item share one request.
func (s *LLMService) RetrieveConversationItem(ctx context.Context, itemID string) (*protocol.ConversationItem, error) {
	p := &pendingRetrieval{}
	s.mu.Lock()
	inFlight := len(s.retrievals[itemID]) > 0
	s.retrievals[itemID] = append(s.retrievals[itemID], p)
	s.mu.Unlock()
	if !inFlight {
		ev := protocol.NewConversationItemRetrieveEvent(itemID)
		// The id names the item, so a failed retrieval can be traced back to it.
		ev.EventID = "rci_" + itemID
		s.sendEvent(ctx, ev)
	}
	// Woken by the task reading the answer, in the loop's next turn.
	if !p.done.Wait(ctx, tasks.Current()) {
		return nil, ctx.Err()
	}
	return p.r.item, p.r.err
}

// resolveRetrieval hands a retrieved item, or the error retrieving it, to the
// callers waiting on it.
func (s *LLMService) resolveRetrieval(itemID string, r retrieval) {
	s.mu.Lock()
	waiting := s.retrievals[itemID]
	delete(s.retrievals, itemID)
	s.mu.Unlock()
	for _, p := range waiting {
		p.r = r
		p.done.Set()
	}
}

// sendAudio appends a chunk of input PCM to the model's input buffer. The
// session's input format is PCM at a fixed 24 kHz, so audio at any other rate
// is resampled first, and audio that cannot be resampled is an error.
func (s *LLMService) sendAudio(ctx context.Context, audio frames.AudioRawData) error {
	pcm, err := s.toSessionRate(audio)
	if err != nil {
		return err
	}
	if len(pcm) == 0 {
		return nil
	}
	s.sendEvent(ctx, protocol.NewInputAudioBufferAppendEvent(base64.StdEncoding.EncodeToString(pcm)))

	// With the server's turn detection off, the most recent audio is kept, so
	// an interruption that clears the input buffer can put back the speech that
	// started the user's turn. The server's own detection never clears it.
	if !s.turnDetectionDisabled() {
		return nil
	}
	channels := max(audio.NumChannels, 1)
	s.mu.Lock()
	defer s.mu.Unlock()
	keep := int(float64(sampleRate*channels*2) * s.prerollSecs)
	s.preroll = append(s.preroll, pcm...)
	if len(s.preroll) > keep {
		s.preroll = s.preroll[len(s.preroll)-keep:]
	}
	return nil
}

// turnDetectionDisabled reports whether the server's turn detection is off, so
// the pipeline's own turn detection drives the session.
func (s *LLMService) turnDetectionDisabled() bool {
	return s.sessionProperties().TurnDetectionDisabled()
}

// replayPreroll appends the audio kept before the turn to the input buffer
// again, right after a clear, so the speech that started the turn survives it.
// The audio is kept: it is a rolling window, and a later interruption can put
// it back again.
func (s *LLMService) replayPreroll(ctx context.Context) {
	s.mu.Lock()
	pcm := append([]byte(nil), s.preroll...)
	s.mu.Unlock()
	if len(pcm) == 0 {
		return
	}
	s.sendEvent(ctx, protocol.NewInputAudioBufferAppendEvent(base64.StdEncoding.EncodeToString(pcm)))
}

// handleUserStoppedSpeaking commits the user's turn and asks for a response,
// when the pipeline's own turn detection drives the session.
func (s *LLMService) handleUserStoppedSpeaking(ctx context.Context) {
	if !s.turnDetectionDisabled() {
		return
	}
	s.sendEvent(ctx, protocol.NewInputAudioBufferCommitEvent())
	s.sendEvent(ctx, protocol.NewResponseCreateEvent(nil))
}

// handleSpeechControlParams sizes the pre-roll from the start delay of the
// pipeline's voice activity detection, which is the speech its turn detection
// takes in before confirming a turn, plus a margin. A pre-roll pinned in the
// Config is left as it is. It is harmless with the server's detection on: the
// pre-roll is then not kept.
func (s *LLMService) handleSpeechControlParams(f *frames.SpeechControlParamsFrame) {
	if f.VADParams == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.prerollPinned {
		return
	}
	s.prerollSecs = f.VADParams.StartSecs + prerollMarginSecs
}

// SetAudioInputPaused stops, or resumes, user audio reaching the session.
func (s *LLMService) SetAudioInputPaused(paused bool) { s.audioPaused.Store(paused) }

// toSessionRate converts input audio to the session's rate. Audio that is not
// a whole number of frames fails with resample.ErrPartialFrame.
func (s *LLMService) toSessionRate(audio frames.AudioRawData) ([]byte, error) {
	if audio.SampleRate == sampleRate || audio.SampleRate <= 0 {
		return audio.Audio, nil
	}
	channels := max(audio.NumChannels, 1)
	s.inMu.Lock()
	defer s.inMu.Unlock()
	if s.inRS == nil || s.inRate != audio.SampleRate || s.inChannels != channels {
		if s.inRS != nil {
			s.inRS.Close()
		}
		rs, err := resample.New(audio.SampleRate, sampleRate, channels)
		if err != nil {
			s.inRS = nil
			return nil, nil //nolint:nilerr // a rate the resampler cannot take sends nothing
		}
		s.inRS, s.inRate, s.inChannels = rs, audio.SampleRate, channels
	}
	return s.inRS.Process(audio.Audio)
}

// closeResampler releases the input resampler.
func (s *LLMService) closeResampler() {
	s.inMu.Lock()
	defer s.inMu.Unlock()
	if s.inRS != nil {
		s.inRS.Close()
		s.inRS = nil
	}
}

// send marshals v and writes it as a text frame. The connection sends writes
// in the order they were made, and lets the other tasks of the session run
// while one waits.
func (s *LLMService) send(v any) error {
	if s.write != nil {
		return s.write(v)
	}
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	s.mu.Lock()
	conn, connCtx := s.conn, s.connCtx
	s.mu.Unlock()
	if conn == nil {
		return errNotConnected
	}
	return conn.Write(connCtx, websocket.MessageText, data)
}

// sendEvent sends a client event. A send failing while the session is open is
// rare between servers and hard to recover from cleanly, so it is reported as
// an error rather than retried; one failing because the session is closed is
// expected and ignored.
func (s *LLMService) sendEvent(ctx context.Context, ev any) {
	err := s.send(ev)
	if err == nil || errors.Is(err, errNotConnected) {
		return
	}
	s.mu.Lock()
	open := s.conn != nil
	s.mu.Unlock()
	if open {
		s.PushError(ctx, "openai realtime: error sending client event", err)
	}
}

// disconnect cancels the session context, closes the socket, and waits for the
// receive task to exit. It is safe to call more than once.
func (s *LLMService) disconnect(ctx context.Context) {
	s.StopAllMetrics(context.Background())
	s.mu.Lock()
	conn, cancel, receive := s.conn, s.cancel, s.receiveTask
	s.conn, s.cancel, s.connCtx, s.receiveTask = nil, nil, nil, nil
	s.audioResp = nil
	s.sessionReady = false
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if conn != nil {
		tasks.Await(func() { _ = conn.Close(websocket.StatusNormalClosure, "") })
	}
	if receive != nil {
		_ = s.CancelTask(ctx, receive, processor.DefaultCancelTaskTimeout)
	}
	s.contextSync.SessionEnded()
	// A new session is waiting on none of the old calls, and no response is
	// running in it.
	s.mu.Lock()
	s.openCalls = map[string]bool{}
	s.responseActive = false
	s.responseCreateOwed = false
	s.mu.Unlock()
}

// tokenUsage converts the wire accounting into the framework's usage shape.
func tokenUsage(u *protocol.Usage) frames.LLMTokenUsage {
	out := frames.LLMTokenUsage{
		PromptTokens:     valueOr(u.InputTokens),
		CompletionTokens: valueOr(u.OutputTokens),
		TotalTokens:      valueOr(u.TotalTokens),
	}
	if d := u.InputTokenDetails; d != nil {
		out.CacheReadTokens = d.CachedTokens
		out.InputAudioTokens = d.AudioTokens
		out.InputTextTokens = d.TextTokens
		if c := d.CachedTokensDetails; c != nil {
			out.CacheReadAudioTokens = c.AudioTokens
		}
	}
	if d := u.OutputTokenDetails; d != nil {
		out.OutputAudioTokens = d.AudioTokens
		out.OutputTextTokens = d.TextTokens
	}
	return out
}

// valueOr is the count p points to, or zero when the server reported none.
func valueOr(p *int64) int64 {
	if p == nil {
		return 0
	}
	return *p
}

// receiveTaskHandler reads server events until the connection is closed or
// the task is canceled. Each read lets the other tasks of the session run;
// each event is handled holding the loop.
func (s *LLMService) receiveTaskHandler(ctx context.Context, conn *wsutil.Conn) {
	for {
		var (
			data []byte
			err  error
		)
		tasks.Await(func() { _, data, err = conn.Read(ctx) })
		if err != nil {
			if ctx.Err() == nil {
				slog.Debug("openai realtime read ended", "err", err)
			}
			return
		}
		ev, err := protocol.ParseServerEvent(data)
		if err != nil {
			s.PushError(ctx, "openai realtime: reading a server event", err)
			return
		}
		if ev == nil {
			continue
		}
		if stop := s.handleEvent(ctx, ev); stop {
			return
		}
	}
}

// handleEvent maps a server event onto pipeline frames, reporting whether the
// session has failed in a way that ends the read loop.
func (s *LLMService) handleEvent(ctx context.Context, ev *protocol.ServerEvent) bool {
	switch {
	case s.handleTurnEvent(ctx, ev):
		return false
	case s.handleResponseEvent(ctx, ev):
		return false
	case s.handleTranscriptEvent(ctx, ev):
		return false
	case ev.Type == "session.created":
		// The session exists, so it is configured now.
		s.traceSetup(ctx, s.updateSession)
	case ev.Type == "session.updated":
		s.mu.Lock()
		s.sessionReady = true
		run := s.runWhenReady
		s.runWhenReady = false
		s.mu.Unlock()
		if run {
			s.createResponse(ctx)
		}
	case ev.Type == "conversation.item.retrieved":
		if ev.Item != nil {
			s.resolveRetrieval(ev.Item.ID, retrieval{item: ev.Item})
		}
	case ev.Type == "conversation.item.added":
		s.handleItemAdded(ctx, ev.Item)
	case ev.Type == "conversation.item.done":
		if ev.Item != nil {
			s.Events().Call(ctx, EventConversationItemUpdated, s, ConversationItemEvent{ItemID: ev.Item.ID, Item: ev.Item})
		}
	case ev.Type == "response.function_call_arguments.done":
		s.runToolCall(ctx, ev)
	case ev.Type == "error":
		return s.handleServerError(ctx, ev)
	}
	return false
}

// handleTurnEvent takes the boundaries the session's own VAD reports, saying
// whether it took the event.
//
// A boundary is proposed rather than announced: the external turn strategies the
// service recommends decide the turn from it and broadcast the interruption,
// which comes back here as the frame that truncates what the model believes it
// said.
func (s *LLMService) handleTurnEvent(ctx context.Context, ev *protocol.ServerEvent) bool {
	switch ev.Type {
	case "input_audio_buffer.speech_started":
		// The model has stopped speaking as far as the caller is concerned, so
		// its record of the turn is cut back to what was heard, and a response
		// owed behind the one it was giving is moot.
		s.mu.Lock()
		s.responseCreateOwed = false
		s.mu.Unlock()
		s.truncateAudioResponse(ctx)
		_ = s.BroadcastFrame(ctx, func() frames.Frame { return frames.NewProposedUserStartedSpeakingFrame() })
	case "input_audio_buffer.speech_stopped":
		s.StartTTFBMetrics(time.Time{})
		s.StartProcessingMetrics(time.Time{})
		_ = s.BroadcastFrame(ctx, func() frames.Frame { return frames.NewProposedUserStoppedSpeakingFrame() })
	default:
		return false
	}
	return true
}

// handleResponseEvent takes the events that make up the model's answer: its
// audio, the transcript of that audio, the same answer in text from a session
// answering in that modality, and the end of the response. It reports whether it
// took the event.
func (s *LLMService) handleResponseEvent(ctx context.Context, ev *protocol.ServerEvent) bool {
	switch ev.Type {
	case "response.created":
		// The response takes in everything delivered before it.
		s.mu.Lock()
		s.responseActive = true
		s.mu.Unlock()
		s.contextSync.ResponseStarted()
	case "response.output_audio.delta":
		s.handleAudioDelta(ctx, ev)
	case "response.output_audio_transcript.delta":
		// The transcript of the spoken answer: kept out of the conversation as
		// LLM text, which RTVI reports, and recorded by the assistant aggregator
		// as the words spoken.
		if ev.Delta != "" {
			llmText := frames.NewLLMTextFrame(ev.Delta)
			llmText.AppendToContext = false
			llmText.LLMProviderItemID = ev.ItemID
			_ = s.PushFrame(ctx, llmText, processor.Downstream)
			ttsText := frames.NewTTSTextFrame(ev.Delta, frames.TextTypeSentence)
			ttsText.IncludesInterFrameSpaces = true
			ttsText.LLMProviderItemID = ev.ItemID
			_ = s.PushFrame(ctx, ttsText, processor.Downstream)
		}
	case "response.output_text.delta":
		// The answer itself, in the text modality.
		if ev.Delta != "" {
			text := frames.NewLLMTextFrame(ev.Delta)
			text.LLMProviderItemID = ev.ItemID
			_ = s.PushFrame(ctx, text, processor.Downstream)
		}
	case "response.done":
		s.handleResponseDone(ctx, ev)
	default:
		return false
	}
	return true
}

// handleAudioDelta plays a chunk of the model's audio. The first chunk of a
// response opens the spoken answer; a chunk of the next output item of the same
// response continues it, the item being tracked anew so an interruption cuts
// back the item the caller was hearing.
func (s *LLMService) handleAudioDelta(ctx context.Context, ev *protocol.ServerEvent) {
	s.StopTTFBMetrics(ctx, time.Time{})
	s.mu.Lock()
	started := false
	switch {
	case s.audioResp == nil:
		s.audioResp = &audioResponse{
			itemID: ev.ItemID, contentIndex: ev.ContentIndex, responseID: ev.ResponseID, started: time.Now(),
		}
		started = true
	case s.audioResp.itemID != ev.ItemID:
		slog.DebugContext(ctx, "advancing to the next audio output item", "service", s.Name(),
			"prev_item_id", s.audioResp.itemID, "item_id", ev.ItemID, "response_id", ev.ResponseID)
		*s.audioResp = audioResponse{
			itemID: ev.ItemID, contentIndex: ev.ContentIndex, responseID: ev.ResponseID, started: time.Now(),
		}
	}
	s.mu.Unlock()
	if started {
		_ = s.PushFrame(ctx, frames.NewTTSStartedFrame(), processor.Downstream)
	}
	pcm, err := base64.StdEncoding.DecodeString(ev.Delta)
	if err != nil {
		return
	}
	s.mu.Lock()
	if s.audioResp != nil {
		s.audioResp.total += len(pcm)
	}
	s.mu.Unlock()
	_ = s.PushFrame(ctx, frames.NewTTSAudioRawFrame(pcm, sampleRate, 1), processor.Downstream)
}

// handleResponseDone closes the response: its usage is reported, a spoken
// answer is closed with a TTS stop and the response with its end, a response
// owed behind it is created, and one that failed is reported as an error.
func (s *LLMService) handleResponseDone(ctx context.Context, ev *protocol.ServerEvent) {
	s.reportUsage(ctx, ev)
	s.StopProcessingMetrics(ctx, time.Time{})
	s.mu.Lock()
	spoken := s.audioResp != nil
	s.assistantResponding = false
	s.responseActive = false
	owed := s.responseCreateOwed
	s.responseCreateOwed = false
	s.mu.Unlock()
	// Closed once for the whole response, however many output items it held.
	if spoken {
		_ = s.PushFrame(ctx, frames.NewTTSStoppedFrame(), processor.Downstream)
	}
	_ = s.PushFrame(ctx, frames.NewLLMFullResponseEndFrame(), processor.Downstream)
	// A response asked for while this one was running is owed now, unless this
	// one took in what it was for.
	if owed && s.contextSync.HasUnansweredContent() {
		s.createResponse(ctx)
	}
	if ev.Response == nil {
		return
	}
	if ev.Response.Status == "failed" {
		message := "Response failed"
		if e, ok := ev.Response.StatusDetails["error"].(map[string]any); ok {
			if m, ok := e["message"].(string); ok && m != "" {
				message = m
			}
		}
		s.PushError(ctx, message, fmt.Errorf("%w: %s", errServer, message))
		return
	}
	for i := range ev.Response.Output {
		item := &ev.Response.Output[i]
		s.Events().Call(ctx, EventConversationItemUpdated, s, ConversationItemEvent{ItemID: item.ID, Item: item})
	}
}

// handleInterruption puts right what the interruption makes moot: the
// session's record of the response being played is cut back to what the caller
// heard, the response's timing ends, a response owed behind it is dropped (the
// user's turn makes one of its own), and a response in progress is closed.
func (s *LLMService) handleInterruption(ctx context.Context) {
	if s.turnDetectionDisabled() {
		// The pipeline detected the turn, so the session is told: what it has
		// buffered is cleared, the speech that started the turn is put back, and
		// the response is canceled.
		s.sendEvent(ctx, protocol.NewInputAudioBufferClearEvent())
		s.replayPreroll(ctx)
		s.sendEvent(ctx, protocol.NewResponseCancelEvent())
	}
	s.truncateAudioResponse(ctx)
	s.StopAllMetrics(ctx)
	s.mu.Lock()
	s.responseCreateOwed = false
	responding := s.assistantResponding
	s.mu.Unlock()
	if responding {
		_ = s.PushFrame(ctx, frames.NewLLMFullResponseEndFrame(), processor.Downstream)
		if slices.Contains(s.outputModalities(), protocol.ModalityAudio) {
			_ = s.PushFrame(ctx, frames.NewTTSStoppedFrame(), processor.Downstream)
		}
	}
}

// outputModalities are what the session responds with: audio and text unless
// the session properties say otherwise.
func (s *LLMService) outputModalities() []protocol.Modality {
	if m := s.sessionProperties().OutputModalities; len(m) > 0 {
		return m
	}
	return []protocol.Modality{protocol.ModalityAudio, protocol.ModalityText}
}

// handleTranscriptEvent takes what the session heard the user say, reporting
// whether it took the event.
//
// A transcript travels upstream, where the user aggregator is: it is the user's
// message, and everything downstream of this service is the reply to it.
func (s *LLMService) handleTranscriptEvent(ctx context.Context, ev *protocol.ServerEvent) bool {
	switch ev.Type {
	case "conversation.item.input_audio_transcription.delta":
		_ = s.PushFrame(ctx, frames.NewInterimTranscriptionFrame(ev.Delta, "", frames.NowTimestamp()),
			processor.Upstream)
	case "conversation.item.input_audio_transcription.completed":
		s.Events().Call(ctx, EventConversationItemUpdated, s, ConversationItemEvent{ItemID: ev.ItemID})
		f := frames.NewTranscriptionFrame(ev.Transcript, "", frames.NowTimestamp())
		f.LLMProviderItemID = ev.ItemID
		_ = s.PushFrame(ctx, f, processor.Upstream)
	default:
		return false
	}
	return true
}

// handleServerError reports an error event, saying whether it ends the session.
//
// Canceling a response the session had already finished is a race the
// interruption path runs into by design: it says the model had stopped, which is
// what was wanted. So is asking for a response while one is running. Both are
// logged and the session carries on, as it does when the API refuses one change
// to the conversation. Anything else is reported and ends the read loop, since the
// session cannot be relied on afterwards.
func (s *LLMService) handleServerError(ctx context.Context, ev *protocol.ServerEvent) bool {
	if ev.Error == nil {
		return false
	}
	if ev.Error.Code == "item_retrieve_invalid_item_id" {
		// A retrieval failed: the event id names the item.
		_, itemID, _ := strings.Cut(ev.Error.EventID, "_")
		s.resolveRetrieval(itemID, retrieval{err: fmt.Errorf("%w: %s", errRetrieve, ev.Error.Message)})
		return false
	}
	switch ev.Error.Code {
	case "response_cancel_not_active", "conversation_already_has_active_response":
		slog.DebugContext(ctx, "the realtime session reported a benign error",
			"service", s.Name(), "code", ev.Error.Code, "message", ev.Error.Message)
		return false
	case "item_delete_invalid_item_id", "item_create_invalid_previous_item_id":
		// The API refused one change to the conversation, and the session
		// carries on.
		slog.WarnContext(ctx, "the realtime session refused a change to the conversation",
			"service", s.Name(), "code", ev.Error.Code, "message", ev.Error.Message)
		return false
	}
	s.PushError(ctx, "openai realtime error: "+ev.Error.Message,
		fmt.Errorf("%w: %s", errServer, ev.Error.Message))
	return true
}

// truncateAudioResponse cuts the item being played back to what the caller
// actually heard, so the conversation the model keeps matches it. Without this
// the model believes it said a whole answer the user cut off after a word.
//
// The cut is the shorter of the time since playback started and the audio that
// arrived, since either can be the smaller: a response can arrive faster than it
// plays, and playback can outlast a response that stopped arriving.
func (s *LLMService) truncateAudioResponse(ctx context.Context) {
	s.mu.Lock()
	resp := s.audioResp
	s.audioResp = nil
	s.mu.Unlock()
	if resp == nil {
		return
	}
	// 16-bit mono PCM, so two bytes to the sample.
	audioMS := int64(resp.total) * 1000 / int64(2*sampleRate)
	elapsedMS := time.Since(resp.started).Milliseconds()
	endMS := max(0, min(elapsedMS, audioMS))
	slog.DebugContext(ctx, "truncating the interrupted response", "service", s.Name(),
		"item_id", resp.itemID, "audio_ms", audioMS, "elapsed_ms", elapsedMS, "end_ms", endMS)
	s.sendEvent(ctx, protocol.NewConversationItemTruncateEvent(resp.itemID, resp.contentIndex, int(endMS)))
}

// handleItemAdded takes an item added to the session's conversation: a tool
// call the model announced is tracked, the echo of an item this service put in is
// recognized as such, and an item for what the user said is recorded.
func (s *LLMService) handleItemAdded(ctx context.Context, item *protocol.ConversationItem) {
	if item == nil {
		return
	}
	s.mu.Lock()
	manual := s.addedManually[item.ID]
	s.mu.Unlock()
	// A function call the model makes. One the service set the conversation up
	// with is recorded there.
	if item.Type == protocol.ItemFunctionCall && !manual {
		s.contextSync.RecordFunctionCallProviderItem(item.ID, item.CallID)
		s.trackToolCall(item)
	}
	s.Events().Call(ctx, EventConversationItemCreated, s, ConversationItemEvent{ItemID: item.ID, Item: item})
	if manual {
		s.mu.Lock()
		delete(s.addedManually, item.ID)
		s.mu.Unlock()
		return
	}
	switch item.Role {
	case roleAssistant:
		s.mu.Lock()
		s.assistantResponding = true
		s.mu.Unlock()
		_ = s.PushFrame(ctx, frames.NewLLMFullResponseStartFrame(), processor.Downstream)
	case roleUser:
		// What the user said. An update that arrives before an aggregator writes
		// the turn to the context deletes this item too.
		s.contextSync.RecordUserSpeechProviderItem(item.ID)
	}
}

// trackToolCall records a tool call the model has announced. The call is named
// here and its arguments finish arriving later, so the name has to be kept until
// they do.
func (s *LLMService) trackToolCall(item *protocol.ConversationItem) {
	if item.CallID == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, tracked := s.pendingCalls[item.CallID]; tracked {
		slog.Warn("the realtime session announced a tool call it had already announced",
			"service", s.Name(), "tool_call_id", item.CallID)
		return
	}
	s.pendingCalls[item.CallID] = item.Name
}

// runToolCall runs a call whose arguments the model has finished writing.
//
// It runs on the arguments rather than waiting for the response to complete,
// because a response that only calls a tool may never report itself done.
func (s *LLMService) runToolCall(ctx context.Context, ev *protocol.ServerEvent) {
	s.mu.Lock()
	name, tracked := s.pendingCalls[ev.CallID]
	// Taken out first, so a repeated event cannot run the same call twice.
	delete(s.pendingCalls, ev.CallID)
	if tracked {
		// The session is waiting on this call now, so its id can be answered
		// with a function_call_output.
		s.openCalls[ev.CallID] = true
	}
	s.mu.Unlock()

	if !tracked {
		slog.WarnContext(ctx, "the realtime session finished a tool call it never announced",
			"service", s.Name(), "tool_call_id", ev.CallID)
		return
	}
	convo := s.contextSync.RecordedContext()
	if convo == nil {
		// A call's result is written into the conversation, so without one there
		// is nowhere for the answer to go.
		slog.ErrorContext(ctx, "the model called a tool before any conversation reached the service",
			"service", s.Name(), "function", name)
		return
	}

	args := json.RawMessage(ev.Arguments)
	if len(args) == 0 {
		args = json.RawMessage("{}")
	}
	call := frames.FunctionCallFromLLM{FunctionName: name, ToolCallID: ev.CallID, Arguments: args, Context: convo}
	if err := s.RunFunctionCalls(ctx, []frames.FunctionCallFromLLM{call}); err != nil {
		slog.ErrorContext(ctx, "running a tool call failed", "service", s.Name(),
			"function", name, "err", err)
	}
}

// reportUsage reports the token accounting the completed response was billed
// on. It arrives with the response it belongs to and is reported before the
// response is closed.
func (s *LLMService) reportUsage(ctx context.Context, ev *protocol.ServerEvent) {
	if ev.Response == nil || ev.Response.Usage == nil {
		return
	}
	s.StartLLMUsageMetrics(ctx, tokenUsage(ev.Response.Usage))
}

// CanGenerateMetrics reports that this service times the conversation and reports
// the result, so the pipeline counts it when it collects the processors that
// report metrics.
func (s *LLMService) CanGenerateMetrics() bool { return true }

// LLMAdapter returns the adapter this service converts through, so the base can
// add the tools it implements itself to what every request advertises. It
// implements llm.AdapterHolder.
func (s *LLMService) LLMAdapter() llm.BuiltinToolHolder { return &s.adapter }

// ServiceMetadataFrame describes this service to the pipeline as a realtime one.
// The user aggregator reads that and stops holding turns open for transcripts,
// which this service is not answering from, and writes the user's message when
// the answer starts rather than when the turn ends, because the transcript for
// what the user said arrives late.
func (s *LLMService) ServiceMetadataFrame() frames.ServiceMetadata {
	f := frames.NewLLMServiceMetadataFrame(s.Name())
	f.Kind = frames.LLMServiceKindRealtime
	// With its turn detection on, the session detects the turns and proposes
	// each boundary; the strategies resolve a proposal into the turn frames and
	// the interruption. With it off, the server reports no turns, so there is
	// nothing for them to resolve.
	emitsTurnFrames := !s.turnDetectionDisabled()
	s.WarnIfRealtimeServiceEmitsNoTurnFrames(emitsTurnFrames)
	if emitsTurnFrames {
		f.UserTurnStrategies = turns.ExternalStrategies(turns.ExternalStrategiesConfig{})
	}
	return f
}

// The events the service raises about the session's conversation items, each
// with a ConversationItemEvent.
//
//	protocol.On(svc.Events(), realtime.EventConversationItemUpdated,
//	    func(ctx context.Context, e realtime.ConversationItemEvent) { … })
const (
	// EventConversationItemCreated fires when an item is added to the
	// conversation, whoever added it.
	EventConversationItemCreated = "on_conversation_item_created"
	// EventConversationItemUpdated fires when an item is complete, and when the
	// transcription of the user's audio item is (with no item).
	EventConversationItemUpdated = "on_conversation_item_updated"
)

// ConversationItemEvent names a conversation item, and carries it when known.
type ConversationItemEvent struct {
	ItemID string
	Item   *protocol.ConversationItem
}

// MessagesForLogging renders the conversation as the session receives it. It
// implements llm.TraceRenderer.
func (s *LLMService) MessagesForLogging(convo *frames.LLMContext) []map[string]any {
	return s.adapter.MessagesForLogging(convo)
}

// ToolsForLogging renders the toolset as the session receives it. It implements
// llm.TraceRenderer.
func (s *LLMService) ToolsForLogging(schema frames.ToolsSchema) []any {
	return adapter.ToolsForLogging(&s.adapter, schema)
}
