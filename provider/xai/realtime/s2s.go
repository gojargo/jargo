package realtime

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/turns"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/service/llm/adapter"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/wsutil"
	"github.com/gojargo/jargo/tasks"
)

// LLMService is the xAI Realtime speech-to-speech processor.
//
// The model answers from the API's own conversation, so the service applies a
// frames.LLMMessagesAppendFrame, a frames.LLMMessagesUpdateFrame or a
// frames.LLMMessagesTransformFrame there as well as to the frames.LLMContext.
// An update or a transform that removes anything but the conversation's last
// messages, or adds a message ahead of every other one, changes the
// frames.LLMContext only.
type LLMService struct {
	// adapter converts the conversation into what a session takes from it.
	adapter Adapter
	*llm.Base
	cfg Config
	// live is what the service holds of its configuration while the pipeline
	// runs, which the session is configured from.
	live *Settings

	mu      sync.Mutex
	conn    *wsutil.Conn
	connCtx context.Context //nolint:containedctx // the session's lifetime, which ends its writes
	cancel  context.CancelFunc
	// receiveTask reads the server's events for as long as the session is
	// open. Guarded by mu.
	receiveTask *tasks.Task

	// audioInputPaused stops user audio reaching the session.
	audioInputPaused atomic.Bool
	// sessionReady reports whether the server has acknowledged the session
	// configuration. The sample rate the session runs at is settled at that
	// point, so audio sent earlier would be read at the wrong rate. Guarded by
	// mu.
	sessionReady bool
	// runLLMWhenSessionReady records that a response was asked for before the
	// session was ready, to be asked for again once it is. Guarded by mu.
	runLLMWhenSessionReady bool
	// loggedAudioDrop records that audio arriving before the session was ready
	// has been reported once, so a talking caller does not fill the log.
	// Guarded by mu.
	loggedAudioDrop bool
	// needsConversationSetup says the session has not been seeded with the
	// conversation yet; the first response does it. Guarded by mu.
	needsConversationSetup bool
	// addedManually are the items this service put into the conversation,
	// whose echo from the server is not the model's doing. Guarded by mu.
	addedManually map[string]bool
	// assistantResponse is the assistant item being produced, which an
	// interruption closes. Nil between responses. Guarded by mu.
	assistantResponse *ConversationItem
	// audioResp is the assistant audio item currently being played, which an
	// interruption truncates on the server so the conversation the model keeps
	// holds what the caller actually heard. Nil when nothing is playing: it is
	// cleared once the bot has stopped speaking, not when the response ends,
	// since playback outlasts the response. Guarded by mu.
	audioResp *audioResponse

	// contextSync keeps the API's conversation in sync with appended messages,
	// context edits and function call results as their frames pass, and says when
	// the assistant aggregator wants a response. It asks this service to act
	// through the onContextSync handlers. It is used from the session's tasks
	// only, and never with mu held.
	contextSync *llm.RealtimeContextSync
	// pendingCalls are the tool calls the model has announced but not finished
	// naming the arguments for, by call id. Guarded by mu.
	pendingCalls map[string]*ConversationItem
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

	// sessionID, conversationID and currentResponseID are the ids the server
	// gave the session, its conversation and the response running. Guarded by
	// mu.
	sessionID         string
	conversationID    string
	currentResponseID string

	// write, when set, stands in for the socket: tests capture what the service
	// sends through it.
	write func(v any) error
}

// audioResponse tracks the assistant audio item the session is playing: which
// item it is, when it started, and how much audio has arrived. An interruption
// reads it to say how much of the item the caller heard.
type audioResponse struct {
	itemID       string
	contentIndex int
	started      time.Time
	total        int
}

// The events the service raises.
//
//	event.On(svc.Events(), realtime.EventConversationItemUpdated,
//	    func(ctx context.Context, e realtime.ConversationItemEvent) { … })
const (
	// EventConversationItemCreated fires with a ConversationItemEvent when an
	// item is added to the conversation, whoever added it.
	EventConversationItemCreated = "on_conversation_item_created"
	// EventConversationItemUpdated fires with a ConversationItemEvent for each
	// item of a completed response, and when the transcription of the user's
	// audio item is complete (with no item).
	EventConversationItemUpdated = "on_conversation_item_updated"
	// EventConversationItemDeleted fires with a ConversationItemEvent (no item)
	// when the server confirms an item was deleted.
	EventConversationItemDeleted = "on_conversation_item_deleted"
	// EventConversationItemTruncated fires with a
	// ConversationItemTruncatedEvent when the server confirms an item was
	// truncated.
	EventConversationItemTruncated = "on_conversation_item_truncated"
	// EventIdleTimeout fires with an IdleTimeoutEvent when the idle timeout of
	// the turn detection runs out and the server starts a check-in response.
	EventIdleTimeout = "on_idle_timeout"
	// EventDTMFReceived fires with the frames.KeypadEntry of a DTMF tone the
	// server detected on a SIP session.
	EventDTMFReceived = "on_dtmf_received"
	// EventMCPEvent fires with an MCPEvent for each MCP tool discovery or call
	// event.
	EventMCPEvent = "on_mcp_event"
)

// ConversationItemEvent names a conversation item, and carries it when known.
type ConversationItemEvent struct {
	ItemID string
	Item   *ConversationItem
}

// ConversationItemTruncatedEvent is the server's confirmation of a truncation.
type ConversationItemTruncatedEvent struct {
	ItemID       string
	ContentIndex *int
	AudioEndMs   *int
}

// IdleTimeoutEvent is the idle timeout running out.
type IdleTimeoutEvent struct {
	ItemID string
}

// MCPEvent is an MCP tool discovery or call event, by its type.
type MCPEvent struct {
	Type  string
	Event *ServerEvent
}

// New builds an xAI Realtime service.
func New(cfg Config) *LLMService {
	if cfg.BaseURL == "" {
		cfg.BaseURL = defaultBaseURL
	}
	s := &LLMService{
		cfg:                    cfg,
		live:                   newSettings(cfg),
		needsConversationSetup: true,
		addedManually:          map[string]bool{},
		pendingCalls:           map[string]*ConversationItem{},
		openCalls:              map[string]bool{},
	}
	// A model service, so it keeps the tool registry and the machinery that runs
	// what the model calls. It generates continuously rather than being run by a
	// conversation arriving, which is what the first option says. Its replies
	// and function calls are traced from the frames it pushes.
	s.Base = llm.New("XAIRealtime", s, llm.WithContinuousGeneration(), llm.WithRealtimeTracing())
	s.contextSync = llm.NewRealtimeContextSync(llm.RealtimeContextSyncConfig{
		ServiceName: s.Name(),
		// When a deletion leaves two items of the same role next to each other,
		// the API merges them into one item without reporting it, so items are
		// removed from the end of the conversation only.
		RemovesFromEndOnly:       true,
		InsertsAfterAnItemOnly:   true,
		OnSeedSession:            s.onContextSyncSeedSession,
		OnAppendMessages:         s.onContextSyncAppendMessages,
		OnSendFunctionCallResult: s.onContextSyncSendFunctionCallResult,
		OnCancelFunctionCall:     s.onContextSyncCancelFunctionCall,
		OnRequestResponse:        s.onContextSyncRequestResponse,
		OnDeleteProviderItem:     s.onContextSyncDeleteProviderItem,
		OnInsertMessage:          s.onContextSyncInsertMessage,
	})
	s.SetModel(s.model())
	s.SetSystemInstruction(s.live.SystemInstruction.Or(""))
	s.audioInputPaused.Store(cfg.StartAudioPaused)
	for _, name := range []string{
		EventConversationItemCreated, EventConversationItemUpdated, EventConversationItemDeleted,
		EventConversationItemTruncated, EventIdleTimeout, EventDTMFReceived, EventMCPEvent,
	} {
		s.Events().Register(name, false)
	}
	return s
}

// Generate is never called: this service generates continuously from the audio
// it is sent, and says so with llm.WithContinuousGeneration, so the base never
// asks it to answer a conversation. It exists because the base identifies the
// service it belongs to by the generator it was built with.
func (s *LLMService) Generate(context.Context, *frames.LLMContext, llm.Emit) error {
	return errNotGenerator
}

// CanGenerateMetrics reports that this service times the conversation and reports
// the result, so the pipeline counts it when it collects the processors that
// report metrics.
func (s *LLMService) CanGenerateMetrics() bool { return true }

// SetAudioInputPaused stops, or resumes, user audio reaching the session.
func (s *LLMService) SetAudioInputPaused(paused bool) { s.audioInputPaused.Store(paused) }

// configuredSampleRate is the rate of the input or output audio format the
// properties configure: the PCM rate, 8000 for G.711, or 0 when there is none.
func configuredSampleRate(sp SessionProperties, input bool) int {
	if sp.Audio == nil {
		return 0
	}
	var format *AudioFormat
	switch {
	case input && sp.Audio.Input != nil:
		format = sp.Audio.Input.Format
	case !input && sp.Audio.Output != nil:
		format = sp.Audio.Output.Format
	}
	if format == nil {
		return 0
	}
	switch format.Type {
	case FormatPCM:
		if format.Rate == 0 {
			return defaultPCMRate
		}
		return format.Rate
	case FormatPCMU, FormatPCMA:
		return g711SampleRate
	}
	return 0
}

// outputSampleRate is the rate of the model's audio. The output format is
// filled in at setup, so it is known from then on; 0 means it is not.
func (s *LLMService) outputSampleRate() int {
	return configuredSampleRate(s.sessionProperties(), false)
}

// turnDetectionEnabled reports whether server VAD drives the turns.
func (s *LLMService) turnDetectionEnabled() bool { return s.sessionProperties().TurnDetectionEnabled() }

// LLMAdapter returns the adapter this service converts through, so the base can
// add the tools it implements itself to what the session carries. It
// implements llm.AdapterHolder.
func (s *LLMService) LLMAdapter() llm.BuiltinToolHolder { return &s.adapter }

// ServiceMetadataFrame describes this service to the pipeline as a realtime one.
// The user aggregator reads that and stops holding turns open for transcripts,
// which this service is not answering from, and writes the user's message when
// the answer starts rather than when the turn ends, because the transcript for
// what the user said arrives late.
//
// With server VAD on, the session detects the turns and proposes each boundary;
// the external strategies it recommends resolve a proposal into the turn frames
// and the interruption. With it off the service emits no turn frames, which is
// reported once.
func (s *LLMService) ServiceMetadataFrame() frames.ServiceMetadata {
	emitsTurnFrames := s.turnDetectionEnabled()
	s.WarnIfRealtimeServiceEmitsNoTurnFrames(emitsTurnFrames)
	f := frames.NewLLMServiceMetadataFrame(s.Name())
	f.Kind = frames.LLMServiceKindRealtime
	if emitsTurnFrames {
		f.UserTurnStrategies = turns.ExternalStrategies(turns.ExternalStrategiesConfig{})
	}
	return f
}

// handleInterruption stops the model on the wire when the pipeline reports an
// interruption, and closes the response in progress.
//
// The response is always canceled, so the model stops speaking promptly. The
// input buffer is only cleared under manual turn detection, which owns what goes
// into it: with server VAD on the buffer holds the speech that interrupted, and
// clearing it would throw the user's words away. The session's record of the
// response being played is cut back to what the caller heard, the response's
// timing ends, and a response owed behind it is dropped (the user's turn makes
// one of its own).
func (s *LLMService) handleInterruption(ctx context.Context) {
	if !s.turnDetectionEnabled() {
		s.SendClientEvent(ctx, NewInputAudioBufferClearEvent())
	}
	s.SendClientEvent(ctx, NewResponseCancelEvent())
	s.truncateCurrentAudioResponse(ctx)
	s.StopAllMetrics(ctx)
	s.mu.Lock()
	s.responseCreateOwed = false
	responding := s.assistantResponse != nil
	s.mu.Unlock()
	if responding {
		_ = s.PushFrame(ctx, frames.NewLLMFullResponseEndFrame(), processor.Downstream)
		_ = s.PushFrame(ctx, frames.NewTTSStoppedFrame(), processor.Downstream)
	}
}

// handleUserStoppedSpeaking closes a turn the pipeline detected itself: the
// input buffer is committed and a response asked for. With server VAD on the
// session commits and answers on its own, so this does nothing.
func (s *LLMService) handleUserStoppedSpeaking(ctx context.Context) {
	if s.turnDetectionEnabled() {
		return
	}
	s.SendClientEvent(ctx, NewInputAudioBufferCommitEvent())
	s.SendClientEvent(ctx, NewResponseCreateEvent(nil))
}

// calculateAudioDurationMs is how long total bytes of 16-bit mono audio at the
// output rate play for.
func calculateAudioDurationMs(total, sampleRate int) int {
	const bytesPerSample = 2
	return int(float64(total) / bytesPerSample / float64(sampleRate) * 1000)
}

// truncateCurrentAudioResponse cuts the item being played back to what the
// caller actually heard, so the conversation the model keeps matches it.
//
// The cut is the shorter of the time since playback started and the audio that
// arrived, since either can be the smaller: a response can arrive faster than it
// plays, and playback can outlast a response that stopped arriving. A failure is
// not fatal: the response has been canceled either way.
func (s *LLMService) truncateCurrentAudioResponse(ctx context.Context) {
	s.mu.Lock()
	current := s.audioResp
	s.audioResp = nil
	s.mu.Unlock()
	if current == nil {
		return
	}
	rate := s.outputSampleRate()
	if rate == 0 {
		slog.WarnContext(ctx, "audio truncation failed (non-fatal): output sample rate not configured",
			"service", s.Name())
		return
	}
	audioMs := calculateAudioDurationMs(current.total, rate)
	elapsedMs := int(time.Since(current.started).Milliseconds())
	truncateMs := max(0, min(elapsedMs, audioMs))
	slog.Log(ctx, slog.LevelDebug-4, "truncating audio", "service", s.Name(),
		"duration_ms", audioMs, "elapsed_ms", elapsedMs, "truncate_ms", truncateMs)
	s.SendClientEvent(ctx, NewConversationItemTruncateEvent(current.itemID, current.contentIndex, truncateMs))
}

// DeleteConversationItem removes an item from the conversation the session
// keeps, by the id the session gave it.
func (s *LLMService) DeleteConversationItem(ctx context.Context, itemID string) {
	s.SendClientEvent(ctx, NewConversationItemDeleteEvent(itemID))
}

// ForceMessage speaks text verbatim, without the model writing it. The server
// plays it and runs the response itself, so nothing else is asked for.
func (s *LLMService) ForceMessage(ctx context.Context, text string) {
	item := NewConversationItem(ItemForceMessage)
	item.Role = string(frames.RoleAssistant)
	item.Content = []ItemContent{{Type: "text", Text: text}}
	s.SendClientEvent(ctx, NewConversationItemCreateEvent(item))
}

// ensureAudioConfig fills in the audio configuration the session properties
// leave unset: PCM at the given rates, input and output.
func (s *LLMService) ensureAudioConfig(inputSampleRate, outputSampleRate int) {
	sp := s.sessionProperties()
	audio := AudioConfiguration{}
	if sp.Audio != nil {
		audio = *sp.Audio
	}
	if audio.Input == nil {
		audio.Input = &AudioInput{Format: PCMAudioFormat(inputSampleRate)}
	}
	if audio.Output == nil {
		audio.Output = &AudioOutput{Format: PCMAudioFormat(outputSampleRate)}
	}
	sp.Audio = &audio
	s.live.SessionProperties = settings.Set(sp)
}

// Setup sets the service up, fills in the audio formats left unset at the
// pipeline's rates, and opens the session, ahead of the pipeline starting.
func (s *LLMService) Setup(ctx context.Context, setup processor.Setup) error {
	if err := s.Base.Setup(ctx, setup); err != nil {
		return err
	}
	s.ensureAudioConfig(setup.AudioInSampleRate, setup.AudioOutSampleRate)
	s.connect(ctx)
	return nil
}

// Stop closes the session when the pipeline ends. It implements llm.Stopper.
func (s *LLMService) Stop(ctx context.Context, _ *frames.EndFrame) { s.disconnect(ctx) }

// Cancel closes the session when the pipeline is canceled. It implements
// llm.Canceler.
func (s *LLMService) Cancel(ctx context.Context, _ *frames.CancelFrame) { s.disconnect(ctx) }

// Cleanup tears down the session, for a teardown with no end frame, and stops
// the receive task.
func (s *LLMService) Cleanup(ctx context.Context) error {
	// The base first, so the tool resources are released while the session is
	// still there for them.
	err := s.Base.Cleanup(ctx)
	s.disconnect(ctx)
	return err
}

// ProcessFrame hands every frame to the LLM base first, extensions included,
// and to the context sync next, which acts on the ones that seed the session or
// change its conversation. It then answers the other frames the session acts on:
// input audio goes up to the model, and the pipeline's turns and interruptions
// reach the session. The session is opened at
// setup and closed by Stop or Cancel, which the base calls on the end and cancel
// frames. Every frame travels on afterwards.
//
//nolint:cyclop // one case per frame the session answers
func (s *LLMService) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := s.ProcessServiceFrame(ctx, f, dir); err != nil {
		return err
	}
	s.contextSync.HandleFrame(ctx, f, dir)
	switch fr := f.(type) {
	case *frames.BotStoppedSpeakingFrame:
		// The audio has played out, so there is no longer an item an
		// interruption would cut back.
		s.mu.Lock()
		s.audioResp = nil
		s.mu.Unlock()
	case frames.InputAudioFrame:
		if dir == processor.Downstream && !s.audioInputPaused.Load() {
			s.sendUserAudio(ctx, fr.AudioData().Audio)
		}
	case *frames.InterruptionFrame:
		s.handleInterruption(ctx)
	case *frames.UserStoppedSpeakingFrame:
		// Under manual turn detection the pipeline decides where the turn ends,
		// so the input buffer is committed and a response asked for here. With
		// server VAD on the session does both for itself.
		s.handleUserStoppedSpeaking(ctx)
	case *frames.LLMSetToolsFrame:
		// The model generates continuously, so there is no conversation per turn
		// to register the new tools' handlers from: they are registered here, and
		// the session told now.
		s.SyncToolHandlers(ctx, fr.Tools)
		s.sendSessionUpdate(ctx)
	}
	return s.PushFrame(ctx, f, dir)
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
	s.DeleteConversationItem(ctx, itemID)
}

// onContextSyncInsertMessage puts a message into the conversation after an item,
// or at the end when none is named, which is when the conversation holds none.
func (s *LLMService) onContextSyncInsertMessage(ctx context.Context, m *frames.Message, previousItemID string) {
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
	ctx context.Context, item ConversationItem, m *frames.Message, previousItemID string,
) {
	s.noteAddedManually(item.ID)
	ev := NewConversationItemCreateEvent(item)
	ev.PreviousItemID = previousItemID
	s.SendClientEvent(ctx, ev)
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

// The roles of the message items the service writes.
const (
	roleUser      = string(frames.RoleUser)
	roleAssistant = string(frames.RoleAssistant)
)

// SendClientEvent sends a client event to the session. A send is reported as an
// error when it fails while the session is open; nothing is sent, and nothing
// reported, while it is not.
func (s *LLMService) SendClientEvent(ctx context.Context, event any) {
	s.wsSend(ctx, event)
}

// connect dials the Realtime WebSocket and starts the receive task, unless the
// session is already open. The session is configured once the server opens the
// conversation, not here. A failure is reported as an error.
func (s *LLMService) connect(ctx context.Context) {
	s.mu.Lock()
	connected := s.conn != nil
	s.mu.Unlock()
	if connected {
		return
	}
	header := http.Header{}
	header.Set("Authorization", "Bearer "+s.cfg.APIKey)
	// The model is selected on the handshake; xAI does not take it on a
	// session update.
	endpoint := s.cfg.BaseURL + "?model=" + url.QueryEscape(s.model())
	var (
		conn *wsutil.Conn
		err  error
	)
	tasks.Await(func() { conn, err = wsutil.Dial(ctx, endpoint, header, readLimit) })
	if err != nil {
		s.PushError(ctx, "Error connecting to Grok: "+err.Error(), err)
		return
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
}

// disconnect cancels the session context, closes the socket, and waits for the
// receive task to exit. It is safe to call more than once.
func (s *LLMService) disconnect(ctx context.Context) {
	s.mu.Lock()
	conn, cancel, receive := s.conn, s.cancel, s.receiveTask
	// Cleared first, so nothing is sent, or reported failing to send, while
	// the session closes.
	s.conn, s.cancel, s.connCtx, s.receiveTask = nil, nil, nil, nil
	s.sessionReady = false
	s.loggedAudioDrop = false
	s.mu.Unlock()
	s.StopAllMetrics(ctx)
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

// wsSend marshals v and writes it as a text frame. The connection sends writes
// in the order they were made, and lets the other tasks of the session run
// while one waits.
func (s *LLMService) wsSend(ctx context.Context, v any) {
	if s.write != nil {
		_ = s.write(v)
		return
	}
	s.mu.Lock()
	conn, connCtx := s.conn, s.connCtx
	s.mu.Unlock()
	if conn == nil {
		return
	}
	data, err := json.Marshal(v)
	if err == nil {
		err = conn.Write(connCtx, websocket.MessageText, data)
	}
	if err == nil {
		return
	}
	s.mu.Lock()
	open := s.conn != nil
	s.mu.Unlock()
	if open {
		s.PushError(ctx, "Error sending client event: "+err.Error(), err)
	}
}

// sendSessionUpdate configures the session from the properties the service
// holds, on a copy so the stored ones are left as they are.
//
// With a conversation, the adapter settles the instruction and the tools: the
// system instruction the service holds wins over the conversation's prompt, and
// the conversation's tools win over the service's, the built-in tools riding
// along either way. Without one, the session carries the service's tools, with
// the built-in ones.
func (s *LLMService) sendSessionUpdate(ctx context.Context) {
	sp := s.sessionProperties()
	if convo := s.contextSync.CurrentContext(); convo != nil {
		params, err := s.adapter.LLMInvocationParams(ctx, convo, adapter.Options{
			SystemInstruction:    s.SystemInstruction(),
			ServiceTools:         sp.Tools,
			ServiceProviderTools: sp.ProviderTools,
		})
		if err != nil {
			s.PushError(ctx, "xai realtime: converting the conversation", err)
			return
		}
		if params.SystemInstruction != "" {
			sp.Instructions = params.SystemInstruction
		}
		sp.ProviderTools = params.Tools
	} else {
		sp.ProviderTools = s.adapter.FromStandardTools(sp.Tools, sp.ProviderTools)
	}
	sp.Tools = frames.ToolsSchema{}
	s.SendClientEvent(ctx, NewSessionUpdateEvent(sp))
}

// receiveTaskHandler reads server events until the connection is closed or
// the task is canceled. Each read lets the other tasks of the session run;
// each event is handled holding the loop.
//
// The session closing normally, or being closed here, ends the loop quietly.
// Any other end of the connection is unexpected and logged as an error.
func (s *LLMService) receiveTaskHandler(ctx context.Context, conn *wsutil.Conn) {
	task := tasks.Current()
	for {
		var (
			data []byte
			err  error
		)
		tasks.Await(func() { _, data, err = conn.Read(ctx) })
		if err != nil {
			// The task manager reports a task that panics, but has no way for
			// one to end in an error, so the unexpected end is reported here in
			// the form it uses.
			if ctx.Err() == nil && !normalClosure(err) {
				slog.Error(task.Name()+" unexpected exception", "err", err)
			}
			return
		}
		ev, err := ParseServerEvent(data)
		if err != nil {
			slog.Warn("failed to parse server event", "service", s.Name(), "err", err)
			continue
		}
		if stop := s.handleEvent(ctx, ev); stop {
			return
		}
	}
}

// normalClosure reports whether err is the peer closing the connection
// gracefully, with a normal closure or going away.
func normalClosure(err error) bool {
	switch websocket.CloseStatus(err) {
	case websocket.StatusNormalClosure, websocket.StatusGoingAway:
		return true
	default:
		return false
	}
}

// handleEvent maps a server event onto pipeline frames, reporting whether the
// session has failed in a way that ends the read loop.
//
//nolint:cyclop,gocyclo // one case per event type the API documents
func (s *LLMService) handleEvent(ctx context.Context, ev *ServerEvent) bool {
	switch ev.Type {
	case "ping":
		// Keep-alive.
	case "session.created":
		s.handleEvtSessionCreated(ev)
	case "conversation.created":
		s.handleEvtConversationCreated(ctx, ev)
	case "session.updated":
		s.handleEvtSessionUpdated(ctx, ev)
	case "response.created":
		s.handleEvtResponseCreated(ev)
	case "response.output_audio.delta":
		s.handleEvtAudioDelta(ctx, ev)
	case "response.output_audio.done":
		s.handleEvtAudioDone(ctx)
	case "response.content_part.added", "response.content_part.done":
	case "response.output_item.added", "conversation.item.added":
		s.handleEvtConversationItemAdded(ctx, ev)
	case "response.output_item.done":
	case "conversation.item.deleted":
		s.Events().Call(ctx, EventConversationItemDeleted, s, ConversationItemEvent{ItemID: ev.ItemID})
	case "conversation.item.truncated":
		s.Events().Call(ctx, EventConversationItemTruncated, s, ConversationItemTruncatedEvent{
			ItemID: ev.ItemID, ContentIndex: ev.ContentIndex, AudioEndMs: ev.AudioEndMs,
		})
	case "conversation.item.input_audio_transcription.updated":
		s.handleEvtInputAudioTranscriptionUpdated(ctx, ev)
	case "conversation.item.input_audio_transcription.completed":
		s.handleEvtInputAudioTranscriptionCompleted(ctx, ev)
	case "response.done":
		s.handleEvtResponseDone(ctx, ev)
	case "input_audio_buffer.speech_started":
		s.handleEvtSpeechStarted(ctx)
	case "input_audio_buffer.speech_stopped":
		s.handleEvtSpeechStopped(ctx)
	case "input_audio_buffer.committed", "input_audio_buffer.cleared":
	case "input_audio_buffer.timeout_triggered":
		s.handleEvtTimeoutTriggered(ctx, ev)
	case "input_audio_buffer.dtmf_event_received":
		s.handleEvtDTMFReceived(ctx, ev)
	case "response.output_audio_transcript.delta":
		s.handleEvtAudioTranscriptDelta(ctx, ev)
	case "response.output_audio_transcript.done":
	case "response.output_text.delta", "response.text.delta":
		if ev.Delta != "" {
			text := frames.NewLLMTextFrame(ev.Delta)
			text.LLMProviderItemID = ev.ItemID
			_ = s.PushFrame(ctx, text, processor.Downstream)
		}
	case "response.function_call_arguments.delta":
		// The arguments are taken whole, from the done event.
	case "response.function_call_arguments.done":
		s.handleEvtFunctionCallArgumentsDone(ctx, ev)
	case "error":
		return s.handleEvtServerError(ctx, ev)
	default:
		if strings.HasPrefix(ev.Type, "mcp_list_tools.") || strings.HasPrefix(ev.Type, "response.mcp_call") {
			s.handleEvtMCP(ctx, ev)
		}
	}
	return false
}

// handleEvtSessionCreated records the session's id; the session is configured
// once the conversation is created.
func (s *LLMService) handleEvtSessionCreated(ev *ServerEvent) {
	if ev.Session == nil || ev.Session.ID == "" {
		return
	}
	s.mu.Lock()
	s.sessionID = ev.Session.ID
	s.mu.Unlock()
}

// handleEvtConversationCreated records the conversation's id and configures the
// session, which xAI accepts from this point on.
func (s *LLMService) handleEvtConversationCreated(ctx context.Context, ev *ServerEvent) {
	s.mu.Lock()
	if ev.Conversation != nil {
		s.conversationID = ev.Conversation.ID
	}
	s.mu.Unlock()
	s.sendSessionUpdate(ctx)
}

// handleEvtResponseCreated records the response that started, which takes in
// everything delivered before it.
func (s *LLMService) handleEvtResponseCreated(ev *ServerEvent) {
	s.mu.Lock()
	s.currentResponseID = ""
	if ev.Response != nil {
		s.currentResponseID = ev.Response.ID
	}
	s.responseActive = true
	s.mu.Unlock()
	s.contextSync.ResponseStarted()
}

// handleEvtSessionUpdated records that the server has taken the session
// configuration, which is the point from which it reads audio at the configured
// rate. A response asked for while it was still settling is asked for now.
func (s *LLMService) handleEvtSessionUpdated(ctx context.Context, ev *ServerEvent) {
	s.mu.Lock()
	if ev.Session != nil && ev.Session.ID != "" {
		s.sessionID = ev.Session.ID
	}
	s.sessionReady = true
	run := s.runLLMWhenSessionReady
	s.runLLMWhenSessionReady = false
	s.mu.Unlock()
	if run {
		s.createResponse(ctx)
	}
}

// handleEvtTimeoutTriggered takes the idle timeout running out: the server
// starts a check-in response, which is timed from here.
func (s *LLMService) handleEvtTimeoutTriggered(ctx context.Context, ev *ServerEvent) {
	slog.DebugContext(ctx, "idle timeout triggered; the server will check in", "service", s.Name())
	s.Events().Call(ctx, EventIdleTimeout, s, IdleTimeoutEvent{ItemID: ev.ItemID})
	s.StartTTFBMetrics(time.Time{})
	s.StartProcessingMetrics(time.Time{})
}

// handleEvtDTMFReceived pushes a DTMF digit detected on a SIP session upstream
// as an InputDTMFFrame, as a transport reports a keypress.
func (s *LLMService) handleEvtDTMFReceived(ctx context.Context, ev *ServerEvent) {
	if ev.Digit == "" {
		return
	}
	button := frames.KeypadEntry(ev.Digit)
	if !button.Valid() {
		slog.WarnContext(ctx, "ignoring unsupported DTMF digit", "service", s.Name(), "digit", ev.Digit)
		return
	}
	s.Events().Call(ctx, EventDTMFReceived, s, button)
	_ = s.PushFrame(ctx, frames.NewInputDTMFFrame(button), processor.Upstream)
}

// handleEvtMCP reports an MCP discovery or call event, and a failed one as an
// error.
func (s *LLMService) handleEvtMCP(ctx context.Context, ev *ServerEvent) {
	s.Events().Call(ctx, EventMCPEvent, s, MCPEvent{Type: ev.Type, Event: ev})
	if strings.HasSuffix(ev.Type, ".failed") {
		s.PushError(ctx, "Grok Realtime MCP failure: "+ev.Type, fmt.Errorf("%w: %s", errServer, ev.Type))
	}
}

// handleEvtAudioDelta plays a chunk of the model's audio. The first output of a
// response ends its time to first byte. The first chunk of an audio response
// opens the spoken answer and starts the clock an interruption reads to say how
// much of it the caller heard; the rest only add to its size.
func (s *LLMService) handleEvtAudioDelta(ctx context.Context, ev *ServerEvent) {
	s.StopTTFBMetrics(ctx, time.Time{})
	s.mu.Lock()
	started := s.audioResp == nil
	if started {
		contentIndex := 0
		if ev.ContentIndex != nil {
			contentIndex = *ev.ContentIndex
		}
		s.audioResp = &audioResponse{itemID: ev.ItemID, contentIndex: contentIndex, started: time.Now()}
	}
	s.mu.Unlock()
	if started {
		_ = s.PushFrame(ctx, frames.NewTTSStartedFrame(), processor.Downstream)
	}
	pcm, err := base64.StdEncoding.DecodeString(ev.Delta)
	if err != nil {
		slog.ErrorContext(ctx, "decoding the model's audio failed", "service", s.Name(), "err", err)
		return
	}
	s.mu.Lock()
	if s.audioResp != nil {
		s.audioResp.total += len(pcm)
	}
	s.mu.Unlock()
	_ = s.PushFrame(ctx, frames.NewTTSAudioRawFrame(pcm, s.outputSampleRate(), 1), processor.Downstream)
}

// handleEvtAudioDone closes the spoken answer.
func (s *LLMService) handleEvtAudioDone(ctx context.Context) {
	s.mu.Lock()
	spoken := s.audioResp != nil
	s.mu.Unlock()
	if spoken {
		_ = s.PushFrame(ctx, frames.NewTTSStoppedFrame(), processor.Downstream)
	}
}

// handleEvtConversationItemAdded takes an item added to the session's
// conversation, which xAI reports both as a response output and as a
// conversation item: a tool call the model announced is tracked, the item is
// reported, the echo of an item this service put in is recognized as such, an
// assistant item opens the response it belongs to, and an item for what the user
// said is recorded.
func (s *LLMService) handleEvtConversationItemAdded(ctx context.Context, ev *ServerEvent) {
	item := ev.Item
	if item == nil {
		return
	}
	s.mu.Lock()
	manual := s.addedManually[item.ID]
	s.mu.Unlock()
	// A function call the model makes. One the service set the conversation up
	// with is recorded there.
	if item.Type == ItemFunctionCall && !manual {
		s.contextSync.RecordFunctionCallProviderItem(item.ID, item.CallID)
		s.trackFunctionCall(ctx, item)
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
		s.assistantResponse = item
		s.mu.Unlock()
		_ = s.PushFrame(ctx, frames.NewLLMFullResponseStartFrame(), processor.Downstream)
	case roleUser:
		// What the user said. An update that arrives before an aggregator writes
		// the turn to the context deletes this item too.
		s.contextSync.RecordUserSpeechProviderItem(item.ID)
	}
}

// trackFunctionCall records a call the model has announced, whose arguments
// finish arriving later. xAI can announce the same call more than once.
func (s *LLMService) trackFunctionCall(ctx context.Context, item *ConversationItem) {
	s.mu.Lock()
	_, tracked := s.pendingCalls[item.CallID]
	if !tracked {
		s.pendingCalls[item.CallID] = item
	}
	s.mu.Unlock()
	if tracked {
		slog.DebugContext(ctx, "function call already tracked, skipping",
			"service", s.Name(), "tool_call_id", item.CallID)
	}
}

// handleEvtInputAudioTranscriptionUpdated reports the transcript of the
// user's turn so far, which grok-transcribe streams cumulatively.
//
// A transcript travels upstream, where the user aggregator is: it is the user's
// message, and everything downstream of this service is the reply to it.
func (s *LLMService) handleEvtInputAudioTranscriptionUpdated(ctx context.Context, ev *ServerEvent) {
	transcript := strings.TrimSpace(ev.Transcript)
	if transcript == "" {
		return
	}
	f := frames.NewInterimTranscriptionFrame(transcript, "", frames.NowTimestamp())
	f.Result = ev
	_ = s.PushFrame(ctx, f, processor.Upstream)
}

// handleEvtInputAudioTranscriptionCompleted reports the whole transcript of the
// user's turn, upstream, when it has any text.
func (s *LLMService) handleEvtInputAudioTranscriptionCompleted(ctx context.Context, ev *ServerEvent) {
	s.Events().Call(ctx, EventConversationItemUpdated, s, ConversationItemEvent{ItemID: ev.ItemID})
	transcript := strings.TrimSpace(ev.Transcript)
	if transcript == "" {
		return
	}
	f := frames.NewTranscriptionFrame(transcript, "", frames.NowTimestamp())
	f.Result = ev
	f.LLMProviderItemID = ev.ItemID
	_ = s.PushFrame(ctx, f, processor.Upstream)
}

// handleEvtResponseDone closes out a completed response: a response owed behind
// it is created, its token accounting and timing are reported, the response is
// closed with its end, one the model failed to produce is reported as an
// error, and the items of one it produced are reported.
func (s *LLMService) handleEvtResponseDone(ctx context.Context, ev *ServerEvent) {
	s.mu.Lock()
	s.responseActive = false
	owed := s.responseCreateOwed
	s.responseCreateOwed = false
	s.mu.Unlock()
	// A response asked for while this one was running is owed now, unless this
	// one took in what it was for.
	if owed && s.contextSync.HasUnansweredContent() {
		s.createResponse(ctx)
	}

	usage := ev.Usage
	if usage == nil && ev.Response != nil {
		usage = ev.Response.Usage
	}
	if usage != nil && valueOr(usage.TotalTokens) != 0 {
		s.StartLLMUsageMetrics(ctx, frames.LLMTokenUsage{
			PromptTokens:     valueOr(usage.InputTokens),
			CompletionTokens: valueOr(usage.OutputTokens),
			TotalTokens:      valueOr(usage.TotalTokens),
		})
	}

	s.StopProcessingMetrics(ctx, time.Time{})
	_ = s.PushFrame(ctx, frames.NewLLMFullResponseEndFrame(), processor.Downstream)
	s.mu.Lock()
	s.assistantResponse = nil
	s.currentResponseID = ""
	s.mu.Unlock()

	if ev.Response == nil {
		return
	}
	if ev.Response.Status == "failed" {
		message := "Response failed"
		if d := ev.Response.StatusDetails; d != nil {
			if raw, err := json.Marshal(d); err == nil {
				message = string(raw)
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

// valueOr is the count p points to, or zero when the server reported none.
func valueOr(p *int64) int64 {
	if p == nil {
		return 0
	}
	return *p
}

// handleEvtAudioTranscriptDelta pushes the transcript of the spoken answer. A
// speech-to-speech service has no TTS after it, so the LLM text would go no
// further than RTVI, which reports it; it is kept out of the conversation,
// which the assistant aggregator writes from the TTS text instead.
func (s *LLMService) handleEvtAudioTranscriptDelta(ctx context.Context, ev *ServerEvent) {
	if ev.Delta == "" {
		return
	}
	llmText := frames.NewLLMTextFrame(ev.Delta)
	llmText.AppendToContext = false
	llmText.LLMProviderItemID = ev.ItemID
	_ = s.PushFrame(ctx, llmText, processor.Downstream)
	ttsText := frames.NewTTSTextFrame(ev.Delta, frames.TextTypeSentence)
	ttsText.IncludesInterFrameSpaces = true
	ttsText.LLMProviderItemID = ev.ItemID
	_ = s.PushFrame(ctx, ttsText, processor.Downstream)
}

// handleEvtFunctionCallArgumentsDone runs a call whose arguments the model has
// finished writing. The session names the function on this event, so only the
// call has to have been announced.
//
// Arguments that are not JSON are reported and the call is not run. It runs on
// the arguments rather than waiting for the response to complete, because a
// response that only calls a tool may never report itself done.
func (s *LLMService) handleEvtFunctionCallArgumentsDone(ctx context.Context, ev *ServerEvent) {
	if !json.Valid([]byte(ev.Arguments)) {
		slog.ErrorContext(ctx, "failed to process function call arguments: they are not JSON",
			"service", s.Name(), "tool_call_id", ev.CallID)
		return
	}
	s.mu.Lock()
	_, tracked := s.pendingCalls[ev.CallID]
	if tracked {
		delete(s.pendingCalls, ev.CallID)
		// The session is waiting on this call now, so its id can be answered
		// with a function_call_output.
		s.openCalls[ev.CallID] = true
	}
	s.mu.Unlock()
	if !tracked {
		slog.WarnContext(ctx, "no tracked function call found", "service", s.Name(), "tool_call_id", ev.CallID)
		return
	}

	call := frames.FunctionCallFromLLM{
		FunctionName: ev.Name, ToolCallID: ev.CallID, Arguments: json.RawMessage(ev.Arguments),
		Context: s.contextSync.RecordedContext(),
	}
	if err := s.RunFunctionCalls(ctx, []frames.FunctionCallFromLLM{call}); err != nil {
		slog.ErrorContext(ctx, "failed to process function call arguments", "service", s.Name(),
			"function", ev.Name, "err", err)
		return
	}
	slog.DebugContext(ctx, "processed function call", "service", s.Name(), "function", ev.Name)
}

// handleEvtSpeechStarted takes the session's report that the user has begun
// speaking.
//
// The boundary is proposed rather than announced: the external turn strategies
// the service recommends decide the turn from it and broadcast the interruption,
// which comes back here and stops the model on the wire. Under manual turn
// detection the pipeline owns the boundary and the session's opinion is ignored.
func (s *LLMService) handleEvtSpeechStarted(ctx context.Context) {
	if !s.turnDetectionEnabled() {
		return
	}
	// The model has stopped speaking as far as the caller is concerned, so its
	// record of the turn is cut back to what was heard before the interruption
	// the strategies are about to broadcast arrives, and a response owed behind
	// the one it was giving is moot.
	s.mu.Lock()
	s.responseCreateOwed = false
	s.mu.Unlock()
	s.truncateCurrentAudioResponse(ctx)
	_ = s.BroadcastFrame(ctx, func() frames.Frame { return frames.NewProposedUserStartedSpeakingFrame() })
}

// handleEvtSpeechStopped takes the session's report that the user has stopped
// speaking, proposing the end of the turn for the strategies to resolve.
func (s *LLMService) handleEvtSpeechStopped(ctx context.Context) {
	if !s.turnDetectionEnabled() {
		return
	}
	// The response the session is about to make is timed from here.
	s.StartTTFBMetrics(time.Time{})
	s.StartProcessingMetrics(time.Time{})
	_ = s.BroadcastFrame(ctx, func() frames.Frame { return frames.NewProposedUserStoppedSpeakingFrame() })
}

// handleEvtServerError reports an error event, saying whether it ends the
// session.
//
// A canceled response that had already finished, and a truncation of an item
// that is no longer playing, are races the interruption path runs into by
// design: they say the model had already stopped, which is what was wanted. They
// are logged and the session carries on, as it does when the API refuses one
// change to the conversation. Anything else is reported and ends the read loop,
// since the session cannot be relied on afterwards.
func (s *LLMService) handleEvtServerError(ctx context.Context, ev *ServerEvent) bool {
	e := ev.Error
	if e == nil {
		// An error event must carry its error; one that does not is malformed,
		// and skipped like any event that does not parse.
		slog.WarnContext(ctx, "Failed to parse server event: error event without an error", "service", s.Name())
		return false
	}
	if benignSessionError(e) {
		slog.DebugContext(ctx, e.Message, "service", s.Name())
		return false
	}
	if strings.Contains(strings.ToLower(e.Message), "item not found") {
		// The API refused one change to the conversation, and the session
		// carries on.
		slog.WarnContext(ctx, e.Message, "service", s.Name())
		return false
	}
	s.PushError(ctx, "Grok Realtime Error: "+e.Message, fmt.Errorf("%w: %s", errServer, e.Message))
	return true
}

// benignSessionError reports whether an error event is one of the races the
// interruption path expects. xAI's codes for these differ from the ones the
// Realtime protocol documents elsewhere, so the message is matched as well.
func benignSessionError(e *Error) bool {
	switch e.Code {
	case "response_cancel_not_active", "conversation_already_has_active_response":
		return true
	}
	msg := strings.ToLower(e.Message)
	return strings.Contains(msg, "no active response") ||
		strings.Contains(msg, "already has an active response") ||
		strings.Contains(msg, "truncat")
}

// ResetConversation starts the conversation over: the session is closed and
// opened again, and seeded afresh from the conversation on the next response.
// It must not be called from the receive task.
func (s *LLMService) ResetConversation(ctx context.Context) {
	slog.DebugContext(ctx, "resetting the realtime conversation", "service", s.Name())
	s.disconnect(ctx)
	s.mu.Lock()
	s.needsConversationSetup = true
	s.mu.Unlock()
	s.connect(ctx)
}

// createResponse asks the model to respond.
//
// Before the session is ready, the response waits for it. The session refuses a
// second response while one is running, so one asked for then is held until
// that one is done rather than lost to the error. The first response seeds the
// session with the conversation, and configures it again now that the
// conversation's instruction is known.
func (s *LLMService) createResponse(ctx context.Context) {
	s.mu.Lock()
	if !s.sessionReady {
		s.runLLMWhenSessionReady = true
		s.mu.Unlock()
		return
	}
	if s.responseActive {
		// The API refuses a second response while one is running. Hold this
		// one for response.done rather than losing it to that error.
		s.responseCreateOwed = true
		s.mu.Unlock()
		slog.DebugContext(ctx, "response already active, holding the next one until it is done",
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

	slog.DebugContext(ctx, "creating Grok response", "service", s.Name())
	// Active from the moment the request is sent, not from response.created: a
	// second request in between would be refused.
	s.mu.Lock()
	s.responseActive = true
	s.mu.Unlock()
	_ = s.PushFrame(ctx, frames.NewLLMFullResponseStartFrame(), processor.Downstream)
	s.StartProcessingMetrics(time.Time{})
	s.StartTTFBMetrics(time.Time{})
	s.SendClientEvent(ctx, NewResponseCreateEvent(&ResponseProperties{
		Modalities: []string{ModalityText, ModalityAudio},
	}))
}

// sendContextItems sets the conversation up with an item for each of a context's
// messages, reporting whether it could convert them. The context sync is told
// which message, or which function call, each item stands for.
func (s *LLMService) sendContextItems(ctx context.Context, convo *frames.LLMContext) bool {
	params, err := s.adapter.LLMInvocationParams(ctx, convo, adapter.Options{})
	if err != nil {
		s.PushError(ctx, "xai realtime: converting the conversation", err)
		return false
	}
	for i, item := range params.Messages {
		s.sendContextItem(ctx, item, params.ItemMessages[i], "")
	}
	s.contextSync.ConversationSetUp()
	return true
}

// sendUserAudio appends a chunk of input audio to the model's input buffer.
//
// Audio arriving before the server has acknowledged the session is dropped: the
// rate the session reads it at is only settled then. Seeding the conversation is
// another matter, so audio flows in a pipeline that never asks for a response.
// The drop is reported once per session, since a caller already talking
// produces a chunk every few milliseconds.
func (s *LLMService) sendUserAudio(ctx context.Context, pcm []byte) {
	s.mu.Lock()
	ready, logged := s.sessionReady, s.loggedAudioDrop
	if !ready {
		s.loggedAudioDrop = true
	}
	s.mu.Unlock()
	if !ready {
		if !logged {
			slog.DebugContext(ctx, "dropping user audio; realtime session is not ready yet "+
				"(waiting for session.updated)", "service", s.Name())
		}
		return
	}
	s.SendClientEvent(ctx, NewInputAudioBufferAppendEvent(base64.StdEncoding.EncodeToString(pcm)))
}

// sendToolResult hands one call's result to the session.
func (s *LLMService) sendToolResult(ctx context.Context, toolCallID, result string) {
	slog.DebugContext(ctx, "sending tool result to Grok Realtime", "service", s.Name(), "tool_call_id", toolCallID)
	s.mu.Lock()
	delete(s.openCalls, toolCallID)
	s.mu.Unlock()
	item := NewConversationItem(ItemFunctionCallOutput)
	item.CallID = toolCallID
	item.Output = &result
	s.SendClientEvent(ctx, NewConversationItemCreateEvent(item))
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
	item := s.adapter.MessageItem(m.Text, frames.RoleUser)
	s.noteAddedManually(item.ID)
	s.SendClientEvent(ctx, NewConversationItemCreateEvent(item))
	s.contextSync.RecordFunctionCallProviderItem(item.ID, toolCallID)
}

// onContextSyncCancelFunctionCall answers a canceled call as canceled. The
// answer closes the call, so the session is not left waiting on it.
func (s *LLMService) onContextSyncCancelFunctionCall(ctx context.Context, toolCallID string, _ bool) {
	s.sendToolResult(ctx, toolCallID, frames.ToolResultCanceled)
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
