package realtime

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gojargo/jargo/audio/resample"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/turns"
	"github.com/gojargo/jargo/provider/rime/internal/rimepcm"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/tasks"
	"github.com/google/uuid"
)

// errNotGenerator is returned by the generation entry point this service does
// not use: it generates continuously rather than answering a conversation.
//
//nolint:gochecknoglobals // sentinel error
var errNotGenerator = errors.New("rime realtime: the model generates continuously")

// operation is one piece of work for the session, done in the order it was
// asked for.
type operation struct {
	// appendItems are written at the end of the history.
	appendItems []historyItem
	// insertItem is written after the item insertAfter names, which is
	// historyRoot for the start of the history.
	insertItem  *historyItem
	insertAfter string
	// deleteItem is the id of a history item to remove.
	deleteItem string
	// tools is the conversation's toolset, when the operation carries one.
	tools *frames.ToolsSchema
	// toolChoice is the tool selection, when the operation carries one.
	toolChoice *frames.ToolChoice
	// delta is a settings update to apply.
	delta         *frames.LLMUpdateSettingsFrame
	runLLM        bool
	audioResponse bool
	// tool is a call whose result is written.
	tool       *tool
	toolOutput string
	toolFinal  bool
	// toolMessage is the async-tool message written beside the call: progress
	// while the call is open, or the message that settles it after progress
	// was written.
	toolMessage *historyItem
	// answerable says the operation is content a reply can answer: appended
	// messages, a tool update, or the end of a context update or transform,
	// whose removals and insertions are operations queued ahead of it.
	answerable bool
	// answersContent says the reply answers earlier content, and is skipped if
	// none was written since the last reply.
	answersContent bool
}

// historyRoot is Prism's name for the start of the history.
const historyRoot = "root"

// LLMService is the Rime Prism speech-to-speech processor: one Prism conversation
// driven by the standard conversation aggregators and transports.
//
// The model answers from Prism's own history, so the service applies an
// LLMMessagesAppendFrame, an LLMMessagesUpdateFrame or an
// LLMMessagesTransformFrame there as well as to the conversation. See the
// package documentation.
type LLMService struct {
	*llm.Base
	cfg     Config
	adapter prismAdapter
	// live is the settings store updates are merged into.
	live *Settings
	// cfgErr is why the configuration cannot be used, reported when the
	// conversation would open.
	cfgErr       error
	playbackMode string
	timeouts     Timeouts
	// shutdownTimeout bounds the drain of a graceful stop.
	shutdownTimeout time.Duration

	// lifeCtx is the lifetime of the work the service owns, canceled when it
	// closes.
	lifeCtx context.Context
	cancel  context.CancelFunc
	// owned are the tasks the service started and that have not finished,
	// which closing cancels. Guarded by mu.
	owned map[*tasks.Task]struct{}
	// controls carries the operations to the control task that does them.
	controls        *tasks.Queue[operation]
	controlsPending atomic.Int64
	// ready is set once the opening has finished, one way or the other.
	ready tasks.Event
	// closing is set by the first close, and closed once it is done, which a
	// later close waits for.
	closing atomic.Bool
	closed  tasks.Event
	// replyLock serializes the replies asked for.
	replyLock lock
	// inputResampler converts audio at a rate Prism does not take. It is the
	// audio loop's alone.
	inputResampler     *resample.Resampler
	convertedInputRate int

	// audioMu guards the audio waiting to be sent.
	audioMu    sync.Mutex
	audioQueue []frames.AudioRawData
	// audioWake is set when audio is queued, for the audio task to wake on.
	audioWake         tasks.Event
	pendingAudioBytes int
	audioPending      atomic.Int64

	// contextSync carries appended messages, tool results, and the removals and
	// insertions of an update or a transform to Prism as their frames pass, and
	// says when the assistant aggregator wants a reply. It asks the service to
	// act through its handlers, which take mu themselves, so it is never called
	// with mu held.
	contextSync *llm.RealtimeContextSync

	// mu guards everything below.
	mu           sync.Mutex
	conversation *conversation
	playback     *discardPlayback
	toolChoice   frames.ToolChoice
	// owedAudioResponse says whether the reply the assistant aggregator asks
	// for next is spoken.
	owedAudioResponse bool
	// contentQueued counts the answerable operations still waiting in the
	// queue.
	contentQueued int
	// contentSinceReply says answerable content has gone through the queue
	// since the last reply was asked for.
	contentSinceReply bool
	// owedCalls are the calls whose final results were written since the last
	// reply.
	owedCalls        []*tool
	interruptEpoch   int
	replyEpoch       int
	responseSeen     tasks.Event
	requestPending   bool
	admittedResponse *response
	requests         int
	failure          error
	session          *session
	opening          bool
	// prismInstructions and prismTools are what Prism last accepted.
	prismInstructions  *string
	prismTools         []toolDefinition
	history            *ledger
	transcripts        map[string]string
	replyAudioResponse bool
	// playing are the audio outputs in the order the transport plays them; the
	// first is playing.
	playing []*output
	// skipTTS is the output configuration in effect.
	skipTTS bool
	// serviceTools are the tools the settings hold, for the base to register the
	// handlers of.
	serviceTools frames.ToolsSchema
}

var (
	_ llm.SettingsHolder         = (*LLMService)(nil)
	_ llm.SettingsUpdateDeferrer = (*LLMService)(nil)
	_ llm.ServiceToolsHolder     = (*LLMService)(nil)
	_ llm.AdapterHolder          = (*LLMService)(nil)
)

// New builds a Prism service. A configuration Validate refuses is reported as
// an error when the conversation would open, and leaves the service unusable.
func New(cfg Config) *LLMService {
	if cfg.Playback == "" {
		cfg.Playback = PlaybackEstimated
	}
	s := &LLMService{
		cfg:                cfg,
		playbackMode:       cfg.Playback,
		timeouts:           cfg.Timeouts.withDefaults(),
		shutdownTimeout:    defaultShutdownTimeout,
		owned:              map[*tasks.Task]struct{}{},
		controls:           tasks.NewQueue[operation](),
		replyLock:          newLock(),
		conversation:       newConversation(),
		toolChoice:         frames.ToolChoiceAuto,
		owedAudioResponse:  true,
		transcripts:        map[string]string{},
		replyAudioResponse: true,
	}
	s.cfgErr = cfg.Validate()
	live, err := newSettings(cfg)
	if err != nil {
		live = defaultSettings()
	}
	s.live = live
	s.serviceTools, _ = live.Tools.Value()
	s.lifeCtx, s.cancel = context.WithCancel(context.Background())
	s.Base = llm.New("RimeRealtime", s, llm.WithContinuousGeneration())
	s.contextSync = llm.NewRealtimeContextSync(llm.RealtimeContextSyncConfig{
		ServiceName:              s.Name(),
		OnSeedSession:            s.seedSession,
		OnAppendMessages:         s.appendMessages,
		OnSendFunctionCallResult: s.sendFunctionCallResult,
		OnCancelFunctionCall:     s.cancelFunctionCall,
		OnRequestResponse:        s.requestResponse,
		OnDeleteProviderItem:     s.deleteProviderItem,
		OnInsertMessage:          s.insertMessage,
	})
	s.SetModel(modelPrism)
	s.Events().Register(EventSessionUpdated, false)
	s.Events().Register(EventRimeEvent, false)
	return s
}

// Generate is never called: this service generates continuously from the audio
// it is sent, and says so with llm.WithContinuousGeneration. It exists because
// the base identifies the service it belongs to by the generator it was built
// with.
func (s *LLMService) Generate(context.Context, *frames.LLMContext, llm.Emit) error {
	return errNotGenerator
}

// Settings returns the store a settings update is merged into.
func (s *LLMService) Settings() any { return s.live }

// ServiceTools returns the tools the settings hold, which the base registers
// the handlers of while the conversation advertises none.
func (s *LLMService) ServiceTools() frames.ToolsSchema {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.serviceTools
}

// LLMAdapter returns the adapter the service converts through, so the base can
// add the tools the service implements itself to it.
func (s *LLMService) LLMAdapter() llm.BuiltinToolHolder { return &s.adapter }

// SessionInfo returns the session information Prism acknowledged, the
// provider's request id included. It reports false before the conversation
// opens.
func (s *LLMService) SessionInfo() (SessionInfo, bool) {
	s.mu.Lock()
	sess := s.session
	s.mu.Unlock()
	if sess == nil {
		return SessionInfo{}, false
	}
	info, err := sess.sessionInfo()
	return info, err == nil
}

// AcceptsIntermediateFunctionCallResults reports that intermediate results
// reach Prism, as history messages beside the open call. Prism keeps one
// result per call, so only the final result answers it.
func (s *LLMService) AcceptsIntermediateFunctionCallResults() bool { return true }

// CanGenerateMetrics reports that the service times the turn to its first
// output and counts its tokens.
func (s *LLMService) CanGenerateMetrics() bool { return true }

// ServiceMetadataFrame describes the service to the pipeline as a realtime one,
// and recommends the external turn strategies that resolve the turn boundaries
// Prism proposes.
func (s *LLMService) ServiceMetadataFrame() frames.ServiceMetadata {
	f := frames.NewLLMServiceMetadataFrame(s.Name())
	f.Kind = frames.LLMServiceKindRealtime
	f.UserTurnStrategies = turns.ExternalStrategies(turns.ExternalStrategiesConfig{})
	return f
}

// usable reports whether the service can still be given work.
func (s *LLMService) usable() bool { return !s.closing.Load() && s.Usable() }

// start starts the tasks that do the session's work, apart from one another so
// audio and control never hold each other up.
func (s *LLMService) start() {
	s.spawn("control_loop", s.controlLoop)
	s.spawn("audio_loop", s.audioLoop)
}

// spawn starts fn as a task the service owns, which closing cancels. Nothing is
// started once the service is closing.
func (s *LLMService) spawn(name string, fn func(ctx context.Context)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing.Load() {
		return
	}
	var task *tasks.Task
	task = s.CreateTask(s.lifeCtx, name, func(ctx context.Context) {
		defer func() {
			s.mu.Lock()
			delete(s.owned, task)
			s.mu.Unlock()
		}()
		fn(ctx)
	})
	s.owned[task] = struct{}{}
}

// enqueue queues an operation behind the earlier ones.
func (s *LLMService) enqueue(op operation) {
	if !s.usable() {
		return
	}
	if s.controls.Len() >= maxPendingOperations {
		s.fail(&failureError{message: "Prism pending operation limit exceeded"})
		return
	}
	s.controlsPending.Add(1)
	s.controls.Put(op)
}

// ProcessFrame queues the session's work without holding up audio and control
// frames.
//
// The LLM base, extensions included, processes every frame first. Every frame
// then travels on but the conversation, an image (reported as unsupported), and
// a settings update meant for this service.
func (s *LLMService) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	switch f.(type) {
	case *frames.EndFrame:
		// Before the frame travels on, so what the drain produces precedes it.
		s.stop(ctx)
	case *frames.CancelFrame:
		s.close(ctx)
	}
	if err := s.ProcessServiceFrame(ctx, f, dir); err != nil {
		return err
	}
	if err := s.handleFrame(ctx, f, dir); err != nil {
		s.operationError(err)
	}
	switch fr := f.(type) {
	case *frames.LLMContextFrame:
		// The session takes the conversation in; nothing past it acts on it.
		return nil
	case *frames.LLMUpdateSettingsFrame:
		// The base queued an update meant for this service behind the earlier
		// operations, and the service keeps it. One meant for another service
		// travels on.
		if fr.TargetsService(s.Self()) {
			return nil
		}
	case frames.InputImageFrame:
		s.PushError(ctx, "Prism does not support images or video", nil)
		return nil
	}
	return s.PushFrame(ctx, f, dir)
}

// handleFrame does the session's side of a frame.
func (s *LLMService) handleFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	switch fr := f.(type) {
	case *frames.LLMContextFrame:
		return s.handleContext(ctx, fr, dir)
	case *frames.LLMMessagesUpdateFrame:
		s.handleMessagesEdit(ctx, fr, fr.RealtimePatch, dir)
		return nil
	case *frames.LLMMessagesTransformFrame:
		s.handleMessagesEdit(ctx, fr, fr.RealtimePatch, dir)
		return nil
	}
	s.contextSync.HandleFrame(ctx, f, dir)
	switch fr := f.(type) {
	case *frames.StartFrame:
		s.start()
	case *frames.LLMSetToolChoiceFrame:
		choice := fr.ToolChoice
		s.enqueue(operation{toolChoice: &choice})
	case *frames.LLMSetToolsFrame:
		s.enqueue(operation{delta: toolsDelta(fr.Tools)})
	case *frames.LLMConfigureOutputFrame:
		s.mu.Lock()
		s.skipTTS = fr.SkipTTS
		s.mu.Unlock()
	case *frames.BotStoppedSpeakingFrame:
		s.handleBotStoppedSpeaking()
	case *frames.InterruptionFrame:
		s.handleInterruption()
	case frames.InputAudioFrame:
		s.handleInputAudio(*fr.AudioData())
	}
	return nil
}

// toolsDelta is the settings update that replaces the tools.
func toolsDelta(tools frames.ToolsSchema) *frames.LLMUpdateSettingsFrame {
	return frames.NewLLMUpdateSettingsFrame(&Settings{Tools: settings.Set(tools)})
}

// DeferSettingsUpdate queues a settings update behind the earlier operations.
// It is applied once they have been written, and nothing has changed until
// then.
func (s *LLMService) DeferSettingsUpdate(_ context.Context, f *frames.LLMUpdateSettingsFrame) {
	s.enqueue(operation{delta: f})
}

func (s *LLMService) handleInputAudio(audio frames.AudioRawData) {
	if !s.usable() {
		return
	}
	s.audioMu.Lock()
	if s.pendingAudioBytes+len(audio.Audio) > maxInputAudioBytes {
		s.audioMu.Unlock()
		s.fail(&failureError{message: "Prism microphone buffer limit exceeded"})
		return
	}
	s.pendingAudioBytes += len(audio.Audio)
	s.audioQueue = append(s.audioQueue, audio)
	s.audioPending.Add(1)
	s.audioMu.Unlock()
	s.audioWake.Set()
}

// handleBotStoppedSpeaking takes a stop of the bot's speech. Stops name no
// output but arrive in playback order, one to an output. A stop while the
// oldest output still streams is a pause in it.
func (s *LLMService) handleBotStoppedSpeaking() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.playing) > 0 && s.playing[0].closed {
		s.playing = s.playing[1:]
		if len(s.playing) > 0 {
			s.playing[0].startedAt = time.Now()
		}
	}
}

func (s *LLMService) handleInterruption() {
	s.mu.Lock()
	s.interruptEpoch++
	var playing *output
	if len(s.playing) > 0 {
		playing = s.playing[0]
	}
	s.playing = nil
	s.mu.Unlock()
	s.spawnRequest(func(ctx context.Context) error { return s.interrupt(ctx, playing) })
}

// openOnce opens the Prism conversation the first time.
func (s *LLMService) openOnce() {
	s.mu.Lock()
	open := !s.opening
	s.opening = true
	s.mu.Unlock()
	if open {
		s.spawn("open", s.open)
	}
}

// handleContext takes a conversation frame. The first one opens the Prism
// conversation; a later one traveling upstream is the assistant aggregator
// asking for a reply.
func (s *LLMService) handleContext(ctx context.Context, f *frames.LLMContextFrame, dir processor.Direction) error {
	convo := f.Context
	if convo == nil {
		return nil
	}
	if recorded := s.contextSync.RecordedContext(); recorded != nil && recorded != convo {
		return settingsError("A Prism conversation requires one shared LLMContext")
	}
	s.openOnce()
	tools, choice := convo.ToolsSchema(), convo.ToolChoice()
	op := operation{tools: &tools}
	// A conversation that gave no choice leaves the session's selection as it
	// stands rather than resetting it.
	if !choice.IsZero() {
		op.toolChoice = &choice
	}
	// The conversation's tools reach Prism ahead of whatever the frame starts.
	s.enqueue(op)
	s.contextSync.HandleFrame(ctx, f, dir)
	return nil
}

// seedSession opens the conversation with the context's messages, which become
// Prism's history, and has Prism reply to them.
func (s *LLMService) seedSession(context.Context) {
	convo := s.contextSync.CurrentContext()
	messages := convo.MessagePointers()
	s.adapter.warnIfHistoryOpensWithSystemMessage(convo.System(), messages)
	if items, ok := s.historyItemsOf(messages); ok {
		if system := convo.System(); system != "" {
			items = slices.Insert(items, 0, historyItem{kind: itemMessage, role: string(frames.RoleSystem), text: system})
		}
		s.mu.Lock()
		audioResponse := !s.skipTTS
		s.mu.Unlock()
		s.enqueue(operation{appendItems: items, runLLM: true, audioResponse: audioResponse})
	}
	s.contextSync.ConversationSetUp()
}

// newItemID is a new identity for a history item, at most the 32 characters
// Prism takes.
func newItemID() string { return strings.ReplaceAll(uuid.NewString(), "-", "") }

// historyItemsOf converts messages to history items and tells the context sync
// which are which.
//
// Each item gets its id here, so the context sync knows the item from the
// moment its write is queued. A message's text is one item and each function
// call it makes is another. A function call's result has no record of its own:
// Prism removes it with its call.
//
// It reports false when Prism's history cannot hold the messages, which is
// reported as a rejected history update.
func (s *LLMService) historyItemsOf(messages []*frames.Message) ([]historyItem, bool) {
	converted, err := messageHistoryItems(messages)
	if err != nil {
		s.operationError(&HistoryUpdateError{Status: historyRejected, Err: err})
		return nil, false
	}
	items := make([]historyItem, 0, len(converted))
	for _, c := range converted {
		item := c.item
		switch item.kind {
		case itemMessage:
			item.id = newItemID()
			s.contextSync.RecordProviderItem(item.id, c.message)
		case itemFunctionCall:
			item.id = newItemID()
			s.contextSync.RecordFunctionCallProviderItem(item.id, item.callID)
		}
		items = append(items, item)
	}
	return items, true
}

// requestResponse asks Prism for the reply the context sync asks for.
func (s *LLMService) requestResponse(context.Context) {
	s.mu.Lock()
	audioResponse := s.owedAudioResponse
	s.mu.Unlock()
	s.enqueue(operation{runLLM: true, audioResponse: audioResponse, answersContent: true})
}

// appendMessages adds messages to Prism's history.
//
// Before the opening conversation arrives, nothing is written: the opening
// writes the context sync's current context, which holds the messages.
func (s *LLMService) appendMessages(_ context.Context, messages []*frames.Message, _ bool) {
	if s.contextSync.RecordedContext() == nil {
		return
	}
	if items, ok := s.historyItemsOf(messages); ok {
		s.enqueueContent(operation{appendItems: items})
	}
}

// enqueueContent queues content a reply can answer. The output settings apply
// to the reply as of now.
func (s *LLMService) enqueueContent(op operation) {
	op.answerable = true
	s.mu.Lock()
	// Counted before the write is queued, which the control loop may do at
	// once.
	s.contentQueued++
	s.owedAudioResponse = !s.skipTTS
	s.mu.Unlock()
	s.enqueue(op)
}

// handleMessagesEdit has the context sync make an update's or a transform's
// changes in Prism's history.
//
// The context sync asks for each removal and insertion through its handlers,
// which queue them. The edit is content a reply can answer, so it is queued as
// such behind them, and a reply it asks for takes its turn behind the
// operations queued ahead of it.
func (s *LLMService) handleMessagesEdit(
	ctx context.Context, f frames.Frame, patch *frames.LLMContextRealtimePatch, dir processor.Direction,
) {
	if patch != nil {
		// Handled on an earlier pass through the service.
		return
	}
	s.contextSync.HandleFrame(ctx, f, dir)
	if s.contextSync.RecordedContext() == nil {
		// The opening writes the context sync's current context, which holds
		// the edit, and Prism replies to it.
		return
	}
	s.enqueueContent(operation{})
}

// deleteProviderItem queues an item's removal from Prism's history.
func (s *LLMService) deleteProviderItem(_ context.Context, itemID string) {
	s.enqueue(operation{deleteItem: itemID})
}

// insertMessage queues a message for a place inside Prism's history.
//
// The message's text becomes one item, after the item named or first in the
// history, and each function call it makes becomes another, after that. A
// function call's result names no place: Prism keeps a result directly after
// its call, and removes it with its call. A message with no text and no
// function call gets no item.
func (s *LLMService) insertMessage(_ context.Context, m *frames.Message, previousItemID string) {
	if m.IsLLMSpecific() {
		return
	}
	if len(m.ToolResults) > 0 {
		for _, result := range m.ToolResults {
			s.enqueue(operation{appendItems: []historyItem{
				{kind: itemFunctionOut, callID: result.ID, output: result.Content},
			}})
		}
		return
	}
	var items []historyItem
	if text := m.StandardText(); text != "" {
		role := m.Role
		if role != frames.RoleUser && role != frames.RoleAssistant {
			role = frames.RoleSystem
		}
		item := historyItem{kind: itemMessage, id: newItemID(), role: string(role), text: text}
		s.contextSync.RecordProviderItem(item.id, m)
		items = append(items, item)
	}
	for _, call := range m.ToolCalls {
		item := functionCallItem(call)
		item.id = newItemID()
		s.contextSync.RecordFunctionCallProviderItem(item.id, call.ID)
		items = append(items, item)
	}
	insertAfter := previousItemID
	if insertAfter == "" {
		insertAfter = historyRoot
	}
	for _, item := range items {
		s.enqueue(operation{insertItem: &item, insertAfter: insertAfter})
		insertAfter = item.id
	}
}

// sdkTools is the tools the settings advertise as the session takes them, with
// their fillers.
func (s *LLMService) sdkTools(live *Settings) ([]toolDefinition, error) {
	schema, _ := live.Tools.Value()
	tools, err := s.adapter.tools(schema)
	if err != nil {
		return nil, err
	}
	fillers, _ := live.ToolFillers.Value()
	for i := range tools {
		if filler, ok := fillers[tools[i].name]; ok {
			if err := filler.validate(); err != nil {
				return nil, settingsError("%s", err.Error())
			}
			tools[i].filler = &filler
		}
	}
	return tools, nil
}

// snapshot copies the settings store.
func (s *LLMService) snapshot() *Settings {
	var live Settings
	s.ReadSettings(func() { live = *s.live })
	return &live
}

// prismView is the instructions and the tools Prism should hold. The
// instructions are the system instruction in force, as the settings hold it,
// nil when none is composed, and the tools include the ones the service
// implements itself, such as cancel tools.
func (s *LLMService) prismView() (*string, []toolDefinition, error) {
	live := s.snapshot()
	tools, err := s.sdkTools(live)
	instructions, ok := live.SystemInstruction.Value()
	if !ok {
		return nil, tools, err
	}
	return &instructions, tools, err
}

// sameInstructions reports whether two instructions are the same, nil
// included.
func sameInstructions(a, b *string) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

// openingTurnDetection is the turn settings the conversation opens with: the
// ones configured, with the interruption rules the settings hold.
func (s *LLMService) openingTurnDetection(live *Settings) (*TurnDetection, error) {
	rules, err := interruptionRulesOf(live, interruptionRules)
	if err != nil {
		return nil, err
	}
	if rules.InterruptMinWords == nil && rules.InterruptPhrases == nil && rules.AcknowledgmentPhrases == nil {
		return s.cfg.TurnDetection, nil
	}
	detection := TurnDetection{}
	if s.cfg.TurnDetection != nil {
		detection = *s.cfg.TurnDetection
	}
	if rules.InterruptMinWords != nil {
		detection.InterruptMinWords = rules.InterruptMinWords
	}
	if rules.InterruptPhrases != nil {
		detection.InterruptPhrases = rules.InterruptPhrases
	}
	if rules.AcknowledgmentPhrases != nil {
		detection.AcknowledgmentPhrases = rules.AcknowledgmentPhrases
	}
	return &detection, nil
}

// connectOptions is what the conversation opens with.
func (s *LLMService) connectOptions() (connectOptions, error) {
	live := s.snapshot()
	schema, _ := live.Tools.Value()
	s.SyncToolHandlers(s.lifeCtx, schema)
	instructions, tools, err := s.prismView()
	if err != nil {
		return connectOptions{}, err
	}
	detection, err := s.openingTurnDetection(live)
	if err != nil {
		return connectOptions{}, err
	}
	options := connectOptions{
		apiKey:            s.cfg.APIKey,
		endpoint:          s.cfg.Endpoint,
		voice:             live.Voice.Ptr(),
		instructions:      instructions,
		tools:             tools,
		interruptOnSpeech: live.InterruptOnSpeech.Or(true),
		turnDetection:     detection,
		speed:             live.Speed.Ptr(),
		timeouts:          s.timeouts,
		requestID:         s.cfg.RequestID,
		truncation:        live.Truncation.Ptr(),
	}
	if labels, ok := live.ResponseMetadata.Value(); ok && labels != nil {
		options.responseMetadata = labels
	}
	return options, nil
}

// open opens the Prism conversation.
func (s *LLMService) open(context.Context) {
	defer s.ready.Set()
	if s.cfgErr != nil {
		s.fail(s.cfgErr)
		return
	}
	options, err := s.connectOptions()
	if err != nil {
		s.fail(err)
		return
	}
	sess, err := connectWithRetry(s.lifeCtx, s.cfg.Startup, options)
	if err != nil {
		if s.lifeCtx.Err() == nil {
			s.fail(err)
		}
		return
	}
	s.mu.Lock()
	s.session = sess
	s.prismInstructions, s.prismTools = options.instructions, options.tools
	s.history = newLedger(sess)
	if s.playbackMode == PlaybackDiscard {
		s.playback = newDiscardPlayback(sess)
	}
	s.mu.Unlock()
	s.spawn("event_loop", func(context.Context) { s.eventLoop(sess) })
	if info, err := sess.sessionInfo(); err == nil {
		s.Events().Call(s.lifeCtx, EventSessionUpdated, s, info)
	}
}

// sess is the open session.
func (s *LLMService) sess() (*session, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.session == nil {
		return nil, &failureError{message: "Prism session is not open"}
	}
	return s.session, nil
}

// controlLoop does the operations queued, one at a time and in order.
func (s *LLMService) controlLoop(ctx context.Context) {
	t := tasks.Current()
	for {
		op, ok := s.controls.Get(ctx, t)
		if !ok {
			return
		}
		s.runOperation(ctx, op)
		s.controlsPending.Add(-1)
	}
}

// runOperation does one operation, once the conversation has opened.
func (s *LLMService) runOperation(ctx context.Context, op operation) {
	queued := op.answerable
	dequeued := func() {
		if queued {
			queued = false
			s.mu.Lock()
			s.contentQueued--
			s.mu.Unlock()
		}
	}
	defer dequeued()
	if !s.ready.Wait(ctx, tasks.Current()) {
		return
	}
	if !s.usable() {
		return
	}
	if err := s.operate(op, dequeued); err != nil {
		s.operationError(err)
	}
}

// operate carries an operation out: the tool selection, the change to the
// history, the settings and the reply, in that order. It calls dequeued once
// the operation's own content is written.
func (s *LLMService) operate(op operation, dequeued func()) error {
	if op.toolChoice != nil {
		if err := s.selectTools(*op.toolChoice); err != nil {
			return err
		}
	}
	if err := s.write(op, dequeued); err != nil {
		return err
	}
	if op.answerable {
		s.mu.Lock()
		s.contentSinceReply = true
		s.mu.Unlock()
	}
	if op.tools != nil && !op.tools.Empty() {
		held, _ := s.snapshot().Tools.Value()
		if !sameTools(*op.tools, held) {
			if err := s.settingsOperation(toolsDelta(*op.tools)); err != nil {
				return err
			}
		}
	}
	if op.delta != nil {
		if err := s.settingsOperation(op.delta); err != nil {
			return err
		}
	}
	if op.runLLM {
		s.startReply(op)
	}
	return nil
}

// selectTools takes the tool selection: automatic or disabled, the zero choice
// meaning automatic. Prism cannot require a tool or be told which one to call,
// so a required or named choice is refused.
func (s *LLMService) selectTools(choice frames.ToolChoice) error {
	if choice != frames.ToolChoiceAuto && choice != frames.ToolChoiceNone && !choice.IsZero() {
		return settingsError("Prism supports automatic or disabled tool selection")
	}
	if choice.IsZero() {
		choice = frames.ToolChoiceAuto
	}
	s.mu.Lock()
	s.toolChoice = choice
	s.mu.Unlock()
	return nil
}

// write makes an operation's changes to the history: the removal, the
// insertion, then the content it appends, after which it calls dequeued.
func (s *LLMService) write(op operation, dequeued func()) error {
	if op.deleteItem != "" {
		history, err := s.ledger()
		if err != nil {
			return err
		}
		if err := history.delete(s.lifeCtx, op.deleteItem); err != nil {
			return err
		}
	}
	if op.insertItem != nil {
		history, err := s.ledger()
		if err != nil {
			return err
		}
		if err := history.insert(s.lifeCtx, *op.insertItem, op.insertAfter); err != nil {
			return err
		}
	}
	if op.tool == nil && len(op.appendItems) == 0 {
		return nil
	}
	defer dequeued()
	if op.tool != nil {
		return s.writeToolUpdate(op.tool, op.toolOutput, op.toolFinal, op.toolMessage)
	}
	return s.appendHistory(op.appendItems...)
}

// ledger is the history of the open conversation.
func (s *LLMService) ledger() (*ledger, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.history == nil {
		return nil, &failureError{message: "Prism history is not initialized"}
	}
	return s.history, nil
}

// appendHistory writes items to the end of the history.
func (s *LLMService) appendHistory(items ...historyItem) error {
	history, err := s.ledger()
	if err != nil {
		return err
	}
	return history.append(s.lifeCtx, items)
}

// startReply asks for the reply an operation runs, unless it answers content
// and none was written since the last reply.
func (s *LLMService) startReply(op operation) {
	s.mu.Lock()
	if op.answersContent && !s.contentSinceReply {
		s.mu.Unlock()
		return
	}
	var parent *ResponseRef
	var call *ToolCallRef
	if op.answersContent {
		s.contentSinceReply = false
		var covered bool
		parent, call, covered = s.toolReplyTargetLocked()
		if covered {
			s.mu.Unlock()
			return
		}
	}
	disableTools := s.toolChoice == frames.ToolChoiceNone
	s.mu.Unlock()
	s.spawnRequest(func(ctx context.Context) error {
		return s.reply(ctx, op.audioResponse, call, nil, disableTools, parent)
	})
}

// toolReplyTargetLocked chooses how a reply answers the tool results written
// since the last one. It returns the tool round to continue and the call to
// report, or reports that a continuation already asked for covers them.
func (s *LLMService) toolReplyTargetLocked() (parent *ResponseRef, call *ToolCallRef, covered bool) {
	calls := slices.Clone(s.owedCalls)
	if len(calls) == 0 {
		return nil, nil, false
	}
	latest := calls[len(calls)-1].event.Call
	value, ok := s.conversation.responses[latest.ResponseID]
	if ok {
		// The reply holds the reference while it reports the call.
		value.operations++
	}
	s.settleOwedCallsLocked()
	if !ok || value.stopped || calls[len(calls)-1].superseded {
		// The call's round is closed, and Prism mentions its result only when a
		// reply names the call.
		return nil, &latest, false
	}
	sameRound := !slices.ContainsFunc(calls, func(t *tool) bool {
		return t.event.Call.ResponseID != latest.ResponseID
	})
	if value.continuing && sameRound {
		// Prism's continuation waits for every result in the round.
		value.operations--
		s.conversation.release(value)
		return nil, nil, true
	}
	openCalls := false
	for _, t := range s.conversation.calls {
		if !t.submitted && t.event.Call.ResponseID == latest.ResponseID {
			openCalls = true
		}
	}
	if value.continued || openCalls {
		return nil, &latest, false
	}
	value.continued, value.continuing = true, true
	ref := value.ref
	return &ref, &latest, false
}

// settleOwedCallsLocked lets go of the references held for results that need
// no reply of their own.
func (s *LLMService) settleOwedCallsLocked() {
	calls := s.owedCalls
	s.owedCalls = nil
	for _, t := range calls {
		if value, ok := s.conversation.responses[t.event.Call.ResponseID]; ok {
			value.operations--
			s.conversation.release(value)
		}
	}
}

// spawnRequest runs a request to Prism in the background, bounded in number.
func (s *LLMService) spawnRequest(work func(ctx context.Context) error) {
	if !s.usable() {
		return
	}
	s.mu.Lock()
	if s.requests >= maxPendingOperations {
		s.mu.Unlock()
		s.spawn("fail", func(context.Context) { s.fail(&failureError{message: "Prism request limit exceeded"}) })
		return
	}
	s.requests++
	s.mu.Unlock()
	s.spawn("request", func(context.Context) {
		defer func() {
			s.mu.Lock()
			s.requests--
			s.mu.Unlock()
		}()
		if err := work(s.lifeCtx); err != nil && !errors.Is(err, context.Canceled) {
			s.operationError(err)
		}
	})
}

// reply asks Prism for a reply, and lets go of the response it answers once
// the request has settled.
func (s *LLMService) reply(
	ctx context.Context, audioResponse bool, call *ToolCallRef, instruction *string, disableTools bool,
	parent *ResponseRef,
) error {
	defer func() {
		held := ""
		switch {
		case parent != nil:
			held = parent.ResponseID
		case call != nil:
			held = call.ResponseID
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		if value, ok := s.conversation.responses[held]; ok {
			value.continuing = false
			value.operations--
			s.conversation.release(value)
		}
	}()
	return s.lockedReply(ctx, audioResponse, call, instruction, disableTools, parent)
}

// interrupted reports whether the user interrupted since epoch.
func (s *LLMService) interrupted(epoch int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return epoch != s.interruptEpoch
}

// lockedReply asks for one reply at a time. A reply the user interrupted
// before it was asked for is dropped.
func (s *LLMService) lockedReply(
	ctx context.Context, audioResponse bool, call *ToolCallRef, instruction *string, disableTools bool,
	parent *ResponseRef,
) error {
	s.mu.Lock()
	epoch := s.interruptEpoch
	s.mu.Unlock()
	if err := s.replyLock.acquire(ctx); err != nil {
		return err
	}
	defer s.replyLock.release()
	if s.interrupted(epoch) {
		return nil
	}
	if err := s.settlePlayback(ctx); err != nil {
		return err
	}
	if s.interrupted(epoch) {
		return nil
	}
	s.mu.Lock()
	s.replyEpoch, s.replyAudioResponse = epoch, audioResponse
	s.mu.Unlock()
	s.StartTTFBMetrics(time.Time{})
	if !disableTools {
		return s.requestReply(ctx, call, instruction, parent)
	}
	return s.replyWithoutTools(ctx, call, instruction, parent)
}

// replyWithoutTools asks for a reply with the tools withdrawn for its length,
// and puts them back.
func (s *LLMService) replyWithoutTools(
	ctx context.Context, call *ToolCallRef, instruction *string, parent *ResponseRef,
) (err error) {
	sess, err := s.sess()
	if err != nil {
		return err
	}
	if lockErr := s.conversation.settingsLock.acquire(ctx); lockErr != nil {
		return lockErr
	}
	defer s.conversation.settingsLock.release()
	s.mu.Lock()
	s.conversation.suppressingTools = true
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		failed := s.failure != nil
		s.mu.Unlock()
		if !s.closing.Load() && !failed {
			s.restoreTools(sess)
		}
		s.mu.Lock()
		s.conversation.suppressingTools = false
		s.mu.Unlock()
	}()
	none := []toolDefinition{}
	info, err := sess.update(ctx, sessionPatch{tools: &none})
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.conversation.suppress(info)
	s.mu.Unlock()
	return s.requestReply(ctx, call, instruction, parent)
}

// restoreTools puts the tools back after a reply that ran without them. A
// session left without its tools cannot go on.
func (s *LLMService) restoreTools(sess *session) {
	tools, err := s.sdkTools(s.snapshot())
	if err == nil {
		_, err = sess.update(context.WithoutCancel(s.lifeCtx), sessionPatch{tools: &tools})
	}
	if err != nil {
		s.fail(err)
		return
	}
	s.mu.Lock()
	s.prismTools = tools
	s.mu.Unlock()
}

// requestReply asks for a reply and lets go of the response Prism admitted for
// the request once it has settled.
func (s *LLMService) requestReply(
	ctx context.Context, call *ToolCallRef, instruction *string, parent *ResponseRef,
) error {
	s.mu.Lock()
	s.requestPending = true
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.requestPending = false
		if s.admittedResponse != nil {
			s.admittedResponse.operations--
			s.conversation.release(s.admittedResponse)
			s.admittedResponse = nil
		}
	}()
	return s.createReply(ctx, call, instruction, parent)
}

// continuationUnavailable reports whether a continuation failed in a way a
// requested reply can stand in for.
func continuationUnavailable(err error) bool {
	if failure, ok := errors.AsType[*Error](err); ok {
		return failure.Kind == KindInput
	}
	if refusal, ok := errors.AsType[*FaultError](err); ok {
		return refusal.Fault.Scope == scopeEvent && refusal.Fault.Code == "tool_continuation_unavailable"
	}
	return false
}

// createReply continues the tool round when there is one to continue, and
// otherwise asks for a reply, reporting the call's result when one is named.
func (s *LLMService) createReply(
	ctx context.Context, call *ToolCallRef, instruction *string, parent *ResponseRef,
) error {
	sess, err := s.sess()
	if err != nil {
		return err
	}
	if parent != nil {
		ref, continueErr := sess.continueReply(ctx, *parent)
		if continueErr == nil {
			continueErr = s.createdReply(ctx, sess, ref)
		}
		if continueErr == nil || !continuationUnavailable(continueErr) {
			return continueErr
		}
	}
	if call != nil && instruction == nil {
		text := toolReportInstruction
		instruction = &text
	}
	ref, err := sess.requestReply(ctx, instruction, call)
	if err != nil {
		return err
	}
	return s.createdReply(ctx, sess, ref)
}

// createdReply waits for the reply's start to be handled, and cancels a reply
// that was stopped before it started.
func (s *LLMService) createdReply(ctx context.Context, sess *session, ref ResponseRef) error {
	for {
		s.mu.Lock()
		value, ok := s.conversation.responses[ref.ResponseID]
		if ok {
			stopped := value.stopped
			s.mu.Unlock()
			if stopped {
				return sess.cancel(ctx, ref)
			}
			return nil
		}
		s.responseSeen.Clear()
		s.mu.Unlock()
		if !s.responseSeen.Wait(ctx, tasks.Current()) {
			return ctx.Err()
		}
	}
}

// settingsOperation applies a settings update, one at a time.
func (s *LLMService) settingsOperation(delta *frames.LLMUpdateSettingsFrame) error {
	if err := s.conversation.settingsLock.acquire(s.lifeCtx); err != nil {
		return err
	}
	defer s.conversation.settingsLock.release()
	return s.applySettings(delta)
}

// requiredSettings are the settings an update cannot clear, which Prism would
// read as keeping the value.
func requiredSettings() []string {
	return slices.Concat([]string{settingSystemInstruction}, sessionFields, interruptionRules)
}

// proposal validates an update against the settings it would produce, and
// returns it as a delta of the service's own kind with what it gives.
func (s *LLMService) proposal(f *frames.LLMUpdateSettingsFrame) (*Settings, map[string]any, error) {
	live := s.snapshot()
	given, ok, err := settings.Resolve(&f.ServiceUpdateSettingsFrame, live)
	if err != nil || !ok {
		return nil, nil, err
	}
	supplied, err := settings.Given(given)
	if err != nil {
		return nil, nil, err
	}
	delta := &Settings{}
	if err := settings.FromMap(delta, supplied); err != nil {
		return nil, nil, err
	}
	if _, err := settings.Apply(live, delta); err != nil {
		return nil, nil, err
	}
	if err := validateSettings(live); err != nil {
		return nil, nil, err
	}
	// Refuses invalid tools or fillers.
	if _, err := s.sdkTools(live); err != nil {
		return nil, nil, err
	}
	for _, name := range requiredSettings() {
		if _, given := supplied[name]; given && !hasValue(live, name) {
			return nil, nil, settingsError("Prism cannot reset %s to None", name)
		}
	}
	return delta, supplied, nil
}

// applySettings applies a settings update, keeping the local settings matched
// to Prism's.
//
// The base applies the update and recomposes the system instruction and the
// tools, and Prism is sent whatever then differs from what it holds. Prism can
// refuse an update, so a refusal restores the previous settings.
func (s *LLMService) applySettings(f *frames.LLMUpdateSettingsFrame) error {
	delta, supplied, err := s.proposal(f)
	if err != nil || delta == nil {
		return err
	}
	sess, err := s.sess()
	if err != nil {
		return err
	}
	// The labels are sent apart from the session update, below.
	sessionDelta := *delta
	sessionDelta.ResponseMetadata = settings.Opt[map[string]string]{}
	previous := s.SettingsState()
	changed, instructions, tools, updated, err := s.updateSession(sess, &sessionDelta)
	if err != nil {
		s.RestoreSettingsState(previous)
		s.syncTools(changed.Has(settingTools))
		return err
	}
	if updated {
		s.mu.Lock()
		s.prismInstructions, s.prismTools = instructions, tools
		s.mu.Unlock()
		s.sessionUpdated(sess)
	}
	labels, given := supplied[settingResponseMetadata]
	if !given {
		return nil
	}
	metadata, _ := labels.(map[string]string)
	if err := sess.setResponseMetadata(s.lifeCtx, metadata); err != nil {
		return err
	}
	labelsOnly := &Settings{ResponseMetadata: delta.ResponseMetadata}
	if _, err := s.ApplySettingsUpdate(s.lifeCtx, frames.NewLLMUpdateSettingsFrame(labelsOnly)); err != nil {
		return err
	}
	s.sessionUpdated(sess)
	return nil
}

func (s *LLMService) sessionUpdated(sess *session) {
	if info, err := sess.sessionInfo(); err == nil {
		s.Events().Call(s.lifeCtx, EventSessionUpdated, s, info)
	}
}

// syncTools brings the handlers, and the conversation when the tools changed,
// into line with the tools the settings hold.
func (s *LLMService) syncTools(toolsChanged bool) {
	schema, _ := s.snapshot().Tools.Value()
	s.mu.Lock()
	s.serviceTools = schema
	s.mu.Unlock()
	// The base syncs the handlers to the conversation's tools on every
	// conversation frame, so the conversation changes with the handlers.
	if convo := s.contextSync.RecordedContext(); convo != nil && toolsChanged {
		convo.SetToolsSchema(schema)
	}
	s.SyncToolHandlers(s.lifeCtx, schema)
}

// updateSession applies a settings update locally and sends Prism what then
// differs from what it holds. It reports what changed, what Prism should now
// hold, and whether anything was sent.
func (s *LLMService) updateSession(sess *session, delta *Settings) (
	changed settings.Changed, instructions *string, tools []toolDefinition, updated bool, err error,
) {
	changed, err = s.ApplySettingsUpdate(s.lifeCtx, frames.NewLLMUpdateSettingsFrame(delta))
	if err != nil {
		return changed, nil, nil, false, err
	}
	s.syncTools(changed.Has(settingTools))
	instructions, tools, err = s.prismView()
	if err != nil {
		return changed, nil, nil, false, err
	}
	live := s.snapshot()
	patch := sessionPatch{}
	if changed.Has(settingVoice) {
		patch.voice = live.Voice.Ptr()
	}
	if changed.Has(settingInterruptOnSpeech) {
		patch.interruptOnSpeech = live.InterruptOnSpeech.Ptr()
	}
	if changed.Has(settingTruncation) {
		patch.truncation = live.Truncation.Ptr()
	}
	if changed.Has(settingSpeed) {
		patch.speed = live.Speed.Ptr()
	}
	s.mu.Lock()
	if !sameInstructions(instructions, s.prismInstructions) {
		text := ""
		if instructions != nil {
			text = *instructions
		}
		patch.instructions = &text
	}
	if !reflect.DeepEqual(tools, s.prismTools) {
		patch.tools = &tools
	}
	s.mu.Unlock()
	if names := slices.DeleteFunc(slices.Clone(interruptionRules), func(name string) bool {
		return !changed.Has(name)
	}); len(names) > 0 {
		rules, rulesErr := interruptionRulesOf(live, names)
		if rulesErr != nil {
			return changed, nil, nil, false, rulesErr
		}
		patch.turnDetection = &rules
	}
	if patch.empty() {
		return changed, instructions, tools, false, nil
	}
	_, err = sess.update(s.lifeCtx, patch)
	return changed, instructions, tools, err == nil, err
}

// audioLoop sends the audio queued, in order.
func (s *LLMService) audioLoop(ctx context.Context) {
	t := tasks.Current()
	for {
		s.audioMu.Lock()
		if len(s.audioQueue) == 0 {
			// Cleared before the lock is let go, so audio queued after the
			// check sets it again.
			s.audioWake.Clear()
			s.audioMu.Unlock()
			if !s.audioWake.Wait(ctx, t) {
				return
			}
			continue
		}
		audio := s.audioQueue[0]
		s.audioQueue = s.audioQueue[1:]
		s.audioMu.Unlock()
		s.sendQueuedAudio(ctx, audio)
		s.audioMu.Lock()
		s.pendingAudioBytes -= len(audio.Audio)
		s.audioMu.Unlock()
		s.audioPending.Add(-1)
	}
}

func (s *LLMService) sendQueuedAudio(ctx context.Context, audio frames.AudioRawData) {
	if !s.ready.Wait(ctx, tasks.Current()) {
		return
	}
	if !s.usable() {
		return
	}
	if err := s.sendAudio(audio); err != nil {
		s.fail(err)
	}
}

// downmix averages the channels of interleaved PCM into one.
func downmix(pcm []byte, channels int) []byte {
	out := make([]byte, 0, len(pcm)/channels)
	for i := 0; i+channels*2 <= len(pcm); i += channels * 2 {
		sum := 0
		for c := range channels {
			sum += int(int16(uint16(pcm[i+2*c]) | uint16(pcm[i+2*c+1])<<8))
		}
		mean := int16(sum / channels)
		out = append(out, byte(mean), byte(mean>>8))
	}
	return out
}

// standardRate reports whether Prism takes audio at rate as it is.
func standardRate(rate int) bool {
	return slices.Contains([]int{8000, 16000, 24000, 48000}, rate)
}

// sendAudio sends one frame of input audio. Audio with more than two channels
// is mixed down, and audio at a rate Prism does not take is resampled to
// 16 kHz mono.
func (s *LLMService) sendAudio(audio frames.AudioRawData) error {
	sess, err := s.sess()
	if err != nil {
		return err
	}
	pcm, rate, channels := audio.Audio, audio.SampleRate, audio.NumChannels
	if channels < 1 || channels > 32 || rate < 8000 || rate > 192000 || len(pcm)%(channels*2) != 0 {
		return settingsError("Prism input requires complete PCM16 frames, 1 to 32 channels, and 8 to 192 kHz")
	}
	if channels > 2 || (!standardRate(rate) && channels > 1) {
		pcm, channels = downmix(pcm, channels), 1
	}
	pcm, rate, err = s.convertRate(sess, pcm, rate)
	if err != nil {
		return err
	}
	size := maxAudioChunk - maxAudioChunk%(channels*2)
	for offset := 0; offset < len(pcm); offset += size {
		chunk := audioChunk{
			data:   pcm[offset:min(offset+size, len(pcm))],
			format: rimepcm.Format{SampleRate: rate, Channels: channels},
		}
		if err := sess.sendAudio(chunk); err != nil {
			return err
		}
	}
	return nil
}

// convertRate resamples mono audio at a rate Prism does not take to 16 kHz,
// sending what the resampler held at the previous rate first when the rate
// changed. It returns the audio and its rate.
func (s *LLMService) convertRate(sess *session, pcm []byte, rate int) ([]byte, int, error) {
	if s.convertedInputRate != 0 && rate != s.convertedInputRate {
		if err := s.flushResampler(sess); err != nil {
			return nil, 0, err
		}
	}
	if standardRate(rate) {
		return pcm, rate, nil
	}
	if s.inputResampler == nil {
		resampler, err := resample.New(rate, rimepcm.WireRate, 1)
		if err != nil {
			return nil, 0, err
		}
		s.inputResampler = resampler
	}
	s.convertedInputRate = rate
	converted, err := s.inputResampler.Process(pcm)
	if err != nil {
		return nil, 0, err
	}
	return converted, rimepcm.WireRate, nil
}

// flushResampler sends the audio the resampler still holds, and lets it go.
func (s *LLMService) flushResampler(sess *session) error {
	resampler := s.inputResampler
	s.inputResampler, s.convertedInputRate = nil, 0
	if resampler == nil {
		return nil
	}
	if tail := resampler.Flush(); len(tail) > 0 {
		return sess.sendAudio(audioChunk{data: tail, format: defaultFormat()})
	}
	return nil
}

// eventLoop handles the session's events until it ends.
func (s *LLMService) eventLoop(sess *session) {
	var err error
	for err == nil {
		var event *Event
		event, err = sess.next(s.lifeCtx)
		if err != nil {
			break
		}
		s.mu.Lock()
		failed := s.failure != nil
		s.mu.Unlock()
		if s.closing.Load() || failed {
			return
		}
		err = s.handleEvent(sess, event)
	}
	if s.closing.Load() || s.lifeCtx.Err() != nil {
		return
	}
	if errors.Is(err, io.EOF) {
		err = &failureError{message: "Prism event stream ended"}
	}
	s.mu.Lock()
	history := s.history
	s.mu.Unlock()
	// A session that ended during a history write leaves the history
	// uncertain. The write may already have given its lock back by now: it
	// reports the failure itself, and nothing orders that report against this
	// one, so the write's own error is recognized too, and the history is
	// reported uncertain whichever of the two comes first.
	if history != nil && (history.lock.locked() || history.failedWith(err)) {
		err = &HistoryUpdateError{Status: historyUncertain, Err: err}
	}
	s.fail(err)
}

func (s *LLMService) push(f frames.Frame) {
	_ = s.PushFrame(s.lifeCtx, f, processor.Downstream)
}

// handleEvent maps one session event onto pipeline frames.
func (s *LLMService) handleEvent(sess *session, event *Event) error {
	s.Events().Call(s.lifeCtx, EventRimeEvent, s, event)
	switch payload := event.Payload.(type) {
	case SpeechStarted:
		return s.BroadcastFrame(s.lifeCtx, func() frames.Frame { return frames.NewProposedUserStartedSpeakingFrame() })
	case SpeechStopped:
		// What the user said. An update that arrives before an aggregator
		// writes the turn to the conversation deletes this item too.
		s.contextSync.RecordUserSpeechProviderItem(payload.ItemID)
		s.StartTTFBMetrics(time.Time{})
		return s.BroadcastFrame(s.lifeCtx, func() frames.Frame { return frames.NewProposedUserStoppedSpeakingFrame() })
	case TranscriptDelta:
		return s.handleTranscript(payload.ItemID, payload.Delta, payload.Transcript, false)
	case TranscriptFinal:
		return s.handleTranscript(payload.ItemID, payload.Text, nil, true)
	case TranscriptFailed:
		s.mu.Lock()
		delete(s.transcripts, payload.ItemID)
		s.mu.Unlock()
		failure := &FaultError{Fault: payload.Error}
		s.PushError(s.lifeCtx, failure.Error(), failure)
	case ResponseStarted:
		return s.handleResponseStarted(sess, payload)
	case ResponseAbandoned:
		s.mu.Lock()
		value, ok := s.conversation.responses[payload.Response.ResponseID]
		if ok {
			value.stopped = true
		}
		s.mu.Unlock()
		if !ok {
			return unknownResponse()
		}
		return s.BroadcastInterruption(s.lifeCtx)
	case MessageStarted:
		return s.handleMessageStarted(payload)
	case TextDelta, TextDone, AudioDelta, AudioDone:
		return s.handleOutput(event.Payload)
	case ToolCall:
		return s.handleToolCall(payload)
	case ResponseEnded:
		return s.handleResponseEnded(payload)
	case FaultEvent:
		s.handleFault(payload.Error)
	}
	return nil
}

func unknownResponse() error {
	return &failureError{message: "Prism event refers to an unknown response"}
}

// handleTranscript pushes what Prism heard the user say, in both directions.
func (s *LLMService) handleTranscript(itemID, text string, full *string, final bool) error {
	s.mu.Lock()
	switch {
	case final:
	case full != nil:
		// A full transcript replaces the partial text, revisions included.
		text = *full
	default:
		text = s.transcripts[itemID] + text
	}
	if len(text) > maxRetainedText || len(s.transcripts) >= retentionLimit {
		s.mu.Unlock()
		return &failureError{message: "Prism transcript retention limit exceeded"}
	}
	if final {
		delete(s.transcripts, itemID)
	} else {
		s.transcripts[itemID] = text
	}
	s.mu.Unlock()
	timestamp := frames.NowTimestamp()
	return s.BroadcastFrame(s.lifeCtx, func() frames.Frame {
		if final {
			transcription := frames.NewTranscriptionFrame(text, "", timestamp)
			transcription.LLMProviderItemID = itemID
			return transcription
		}
		transcription := frames.NewInterimTranscriptionFrame(text, "", timestamp)
		transcription.LLMProviderItemID = itemID
		return transcription
	})
}

// supersedeOpenCallsLocked closes the round of every call still running that
// another reply made.
func (s *LLMService) supersedeOpenCallsLocked(responseID string) {
	for _, t := range s.conversation.calls {
		if !t.final && t.event.Call.ResponseID != responseID {
			t.superseded = true
		}
	}
}

// answersContentLocked reports whether a reply that starts now answers all the
// content there is. One that starts while answerable content is still queued may
// not take it in, so that content stays unanswered.
func (s *LLMService) answersContentLocked() bool { return s.contentQueued == 0 }

// startResponseLocked takes a reply that started into the conversation.
func (s *LLMService) startResponseLocked(sess *session, payload ResponseStarted) (*response, error) {
	value, err := s.conversation.start(sess, payload)
	if err != nil {
		return nil, err
	}
	s.supersedeOpenCallsLocked(payload.Response.ResponseID)
	if s.answersContentLocked() {
		s.contentSinceReply = false
		s.settleOwedCallsLocked()
	}
	if s.requestPending && (payload.Cause == causeProactive || payload.Cause == causeTools) {
		if s.admittedResponse != nil {
			return nil, &failureError{message: "Prism created multiple responses for one request"}
		}
		value.operations++
		s.admittedResponse = value
	}
	if s.playback != nil {
		if err := s.playback.start(payload.Response); err != nil {
			return nil, err
		}
	}
	if payload.Cause == causeProactive {
		value.audioResponse = s.replyAudioResponse
		value.stopped = s.replyEpoch != s.interruptEpoch
	}
	if payload.Parent != nil {
		parent, ok := s.conversation.responses[payload.Parent.ResponseID]
		value.stopped = ok && parent.stopped
		if ok {
			value.audioResponse = parent.audioResponse
		}
	}
	if s.playbackMode == PlaybackDiscard {
		value.audioResponse = false
	}
	s.responseSeen.Set()
	return value, nil
}

func (s *LLMService) handleResponseStarted(sess *session, payload ResponseStarted) error {
	s.mu.Lock()
	value, err := s.startResponseLocked(sess, payload)
	if err != nil {
		s.mu.Unlock()
		return err
	}
	stopped, ref, inputIDs := value.stopped, value.ref, value.inputIDs
	answersContent := s.answersContentLocked()
	s.mu.Unlock()
	if answersContent {
		s.contextSync.ResponseStarted()
	}

	started := frames.NewLLMFullResponseStartFrame()
	info, _ := sess.sessionInfo()
	var revision any
	if payload.SettingsRevision != nil {
		revision = *payload.SettingsRevision
	}
	started.Metadata()["rime"] = map[string]any{
		"provider_request_id": info.RequestID,
		"response_id":         payload.Response.ResponseID,
		"input_item_ids":      inputIDs,
		"settings_revision":   revision,
		"response_metadata":   payload.Metadata,
		"instruction_item_id": payload.InstructionItemID,
	}
	s.push(started)
	if stopped {
		s.spawnRequest(func(ctx context.Context) error { return sess.cancel(ctx, ref) })
	}
	return nil
}

func (s *LLMService) handleMessageStarted(payload MessageStarted) error {
	s.mu.Lock()
	value, ok := s.conversation.responses[payload.Output.Response.ResponseID]
	if !ok {
		s.mu.Unlock()
		return unknownResponse()
	}
	if len(value.outputs) >= retentionLimit {
		s.mu.Unlock()
		return &failureError{message: "Prism output retention limit exceeded"}
	}
	out := newOutput(payload.Output)
	value.outputs[payload.Output.ItemID] = out
	value.outputOrder = append(value.outputOrder, payload.Output.ItemID)
	stopped := value.stopped
	s.mu.Unlock()
	if !stopped {
		started := frames.NewTTSStartedFrame()
		started.ContextID = out.contextID
		s.push(started)
	}
	return nil
}

// outputOf is the output an output event is about, and the reply it belongs
// to.
func (s *LLMService) outputLocked(ref OutputRef) (*response, *output, error) {
	value, ok := s.conversation.responses[ref.Response.ResponseID]
	if !ok {
		return nil, nil, unknownResponse()
	}
	out, ok := value.outputs[ref.ItemID]
	if !ok {
		return nil, nil, &failureError{message: "Prism event refers to an unknown output"}
	}
	return value, out, nil
}

func outputRef(payload EventPayload) OutputRef {
	switch p := payload.(type) {
	case TextDelta:
		return p.Output
	case TextDone:
		return p.Output
	case AudioDelta:
		return p.Output
	case AudioDone:
		return p.Output
	default:
		return OutputRef{}
	}
}

// handleOutput takes the text and the audio of a message.
func (s *LLMService) handleOutput(payload EventPayload) error {
	s.mu.Lock()
	value, out, err := s.outputLocked(outputRef(payload))
	if err != nil || value.stopped || out.closed {
		s.mu.Unlock()
		return err
	}
	switch p := payload.(type) {
	case TextDelta:
		out.text += p.Delta
		tooLong := len(out.text) > maxRetainedText
		s.mu.Unlock()
		s.StopTTFBMetrics(s.lifeCtx, time.Time{})
		if tooLong {
			return &failureError{message: "Prism output text retention limit exceeded"}
		}
		text := frames.NewLLMTextFrame(p.Delta)
		text.AppendToContext = false
		text.LLMProviderItemID = p.Output.ItemID
		s.push(text)
	case TextDone:
		out.text = p.Text
		s.mu.Unlock()
		spoken := frames.NewTTSTextFrame(p.Text, frames.TextTypeSentence)
		spoken.LLMProviderItemID = p.Output.ItemID
		s.push(spoken)
	case AudioDelta:
		s.handleAudioLocked(value, out, p)
	default:
		s.mu.Unlock()
		s.endOutput(out)
	}
	return nil
}

// handleAudioLocked pushes a chunk of a message's audio, and counts it toward
// the estimate of how far the message has played. It lets go of the lock.
func (s *LLMService) handleAudioLocked(value *response, out *output, payload AudioDelta) {
	if !value.audioResponse {
		s.mu.Unlock()
		return
	}
	if len(s.playing) == 0 || s.playing[len(s.playing)-1] != out {
		s.playing = append(s.playing, out)
	}
	out.audioMS += float64(len(payload.Audio)) * 1000 / float64(payload.SampleRate*payload.Channels*2)
	if out.startedAt.IsZero() {
		out.startedAt = time.Now()
	}
	contextID := out.contextID
	s.mu.Unlock()
	audio := frames.NewTTSAudioRawFrame(payload.Audio, payload.SampleRate, payload.Channels)
	audio.ContextID = contextID
	s.StopTTFBMetrics(s.lifeCtx, time.Time{})
	s.push(audio)
}

// endOutput closes a message's speech, once.
func (s *LLMService) endOutput(out *output) {
	s.mu.Lock()
	closed := out.closed
	out.closed = true
	s.mu.Unlock()
	if !closed {
		stopped := frames.NewTTSStoppedFrame()
		stopped.ContextID = out.contextID
		s.push(stopped)
	}
}

func (s *LLMService) handleToolCall(payload ToolCall) error {
	s.mu.Lock()
	callID := payload.Call.CallID
	if _, ok := s.conversation.calls[callID]; ok {
		s.mu.Unlock()
		return nil
	}
	if len(s.conversation.calls) >= maxRetainedCalls {
		s.mu.Unlock()
		return &failureError{message: "Prism tool retention limit exceeded"}
	}
	value, ok := s.conversation.responses[payload.Call.ResponseID]
	if !ok || value.stopped {
		s.mu.Unlock()
		if !ok {
			return unknownResponse()
		}
		return nil
	}
	if value.toolsDisabled {
		s.mu.Unlock()
		return &failureError{message: "Prism emitted a tool call during a tool-disabled reply"}
	}
	s.conversation.calls[callID] = &tool{event: payload}
	value.calls[callID] = true
	s.mu.Unlock()
	s.contextSync.RecordFunctionCallProviderItem(payload.ItemID, callID)
	call := frames.FunctionCallFromLLM{
		FunctionName: payload.Name, ToolCallID: callID, Arguments: []byte(payload.raw),
		Context: s.contextSync.RecordedContext(),
	}
	return s.RunFunctionCalls(s.lifeCtx, []frames.FunctionCallFromLLM{call})
}

func (s *LLMService) handleResponseEnded(payload ResponseEnded) error {
	s.mu.Lock()
	value, ok := s.conversation.responses[payload.Response.ResponseID]
	if !ok {
		s.mu.Unlock()
		return unknownResponse()
	}
	value.ended = true
	outputs := make([]*output, 0, len(value.outputOrder))
	for _, id := range value.outputOrder {
		outputs = append(outputs, value.outputs[id])
	}
	s.mu.Unlock()
	for _, out := range outputs {
		s.endOutput(out)
	}
	if usage := payload.Usage; usage != nil {
		s.StartLLMUsageMetrics(s.lifeCtx, frames.LLMTokenUsage{
			PromptTokens:     int64(usage.InputTokens),
			CompletionTokens: int64(usage.OutputTokens),
			TotalTokens:      int64(usage.TotalTokens),
		})
	}
	s.mu.Lock()
	discarding := s.playback != nil
	if discarding {
		s.playback.end(payload.Response)
	}
	s.conversation.release(value)
	s.mu.Unlock()
	if discarding {
		s.spawnRequest(s.settlePlayback)
	}
	s.push(frames.NewLLMFullResponseEndFrame())
	return nil
}

// handleFault takes a failure Prism reported that answers no request.
func (s *LLMService) handleFault(fault Fault) {
	if fault.RequestID != "" {
		return
	}
	failure := &FaultError{Fault: fault}
	if fault.Scope == scopeSession {
		s.fail(failure)
		return
	}
	if fault.Code == "tool_result_timeout" && s.supersedeRunningLocked(fault.CallIDs) {
		// The application's tool is still running. Prism records its result
		// when it arrives, and a reply can still report it.
		slog.DebugContext(s.lifeCtx, "prism gave up waiting for a tool that is still running",
			"service", s.Name(), "err", failure)
		return
	}
	s.PushError(s.lifeCtx, failure.Error(), failure)
}

// supersedeRunningLocked closes the round of the calls named when one of them
// is still running, and reports whether one is. It takes the lock itself.
func (s *LLMService) supersedeRunningLocked(callIDs []string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	running := slices.ContainsFunc(callIDs, func(id string) bool {
		t, ok := s.conversation.calls[id]
		return ok && !t.final
	})
	if !running {
		return false
	}
	for _, id := range callIDs {
		if t, ok := s.conversation.calls[id]; ok {
			t.superseded = true
		}
	}
	return true
}

// interrupt stops what Prism is saying, and tells it how much of the output
// playing was heard.
func (s *LLMService) interrupt(ctx context.Context, playing *output) error {
	s.mu.Lock()
	sess := s.session
	var stopping []*response
	for _, key := range s.conversation.order {
		value := s.conversation.responses[key]
		other := playing == nil || playing.ref.Response.ResponseID != value.ref.ResponseID
		if value.stopped || (value.ended && len(value.calls) == 0 && other) {
			continue
		}
		stopping = append(stopping, value)
	}
	s.mu.Unlock()
	if sess == nil {
		return nil
	}
	for _, value := range stopping {
		if err := s.stopResponse(ctx, sess, value); err != nil {
			return err
		}
	}
	// The transports return neither the identity of what they play nor a
	// device clock. One estimate from the time elapsed is reported, for the
	// output playing now only.
	s.mu.Lock()
	report := playing != nil && !playing.startedAt.IsZero()
	var position playbackInterrupted
	if report {
		elapsed := float64(time.Since(playing.startedAt)) / float64(time.Millisecond)
		position = playbackInterrupted{output: playing.ref, audioEndMS: int(min(elapsed, playing.audioMS))}
	}
	s.mu.Unlock()
	if !report {
		return nil
	}
	return sess.reportInterrupted(ctx, position)
}

// stopResponse stops a reply: it is canceled unless it has ended, and its
// speech is closed.
func (s *LLMService) stopResponse(ctx context.Context, sess *session, value *response) error {
	s.mu.Lock()
	value.stopped = true
	ended := value.ended
	outputs := make([]*output, 0, len(value.outputOrder))
	for _, id := range value.outputOrder {
		outputs = append(outputs, value.outputs[id])
	}
	s.mu.Unlock()
	if !ended {
		if err := sess.cancel(ctx, value.ref); err != nil {
			return err
		}
	}
	for _, out := range outputs {
		s.endOutput(out)
	}
	return nil
}

// settlePlayback sends the receipts of the discarded replies that have ended,
// in the order the replies were created.
func (s *LLMService) settlePlayback(ctx context.Context) error {
	s.mu.Lock()
	playback := s.playback
	s.mu.Unlock()
	if playback == nil {
		return nil
	}
	if err := playback.lock.acquire(ctx); err != nil {
		return err
	}
	defer playback.lock.release()
	for {
		s.mu.Lock()
		if len(playback.order) == 0 {
			s.mu.Unlock()
			return nil
		}
		key := playback.order[0]
		entry := playback.pending[key]
		if !entry.ended {
			s.mu.Unlock()
			return nil
		}
		s.mu.Unlock()
		zero := 0.0
		err := playback.session.reportFinished(ctx, playbackFinished{response: entry.ref, playedMS: &zero})
		s.mu.Lock()
		if _, ok := playback.pending[key]; ok {
			delete(playback.pending, key)
			playback.order = slices.DeleteFunc(playback.order, func(id string) bool { return id == key })
		}
		s.mu.Unlock()
		entry.hold.release()
		if err != nil {
			return err
		}
	}
}

// PushFrame pushes a frame, writing each tool result to Prism as it is
// produced.
//
// The frames travel on to the assistant aggregator, which records them in the
// conversation and decides when Prism should reply.
func (s *LLMService) PushFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if !s.keepsFromContextSync(f) {
		s.contextSync.HandlePushedFrame(ctx, f, dir)
	}
	return s.Base.PushFrame(ctx, f, dir)
}

// keepsFromContextSync reports whether a function call's frame stays out of
// Prism's history: Prism hears of a result or a cancellation only for a call it
// still has open.
func (s *LLMService) keepsFromContextSync(f frames.Frame) bool {
	var callID string
	switch fr := f.(type) {
	case *frames.FunctionCallResultFrame:
		callID = fr.ToolCallID
	case *frames.FunctionCallCancelFrame:
		callID = fr.ToolCallID
	default:
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.conversation.calls[callID]
	return !ok || t.final
}

// callOf is the call Prism made under an id, nil when there is none.
func (s *LLMService) callOf(callID string) *tool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.conversation.calls[callID]
}

// sendFunctionCallResult queues one result of a call for Prism. A final result
// settles the call. An intermediate result goes into the history beside the
// call, which stays open.
func (s *LLMService) sendFunctionCallResult(_ context.Context, callID, result string, final, _ bool) {
	t := s.callOf(callID)
	if t == nil {
		return
	}
	if final {
		s.enqueueToolResult(t, result)
		return
	}
	message := s.functionCallHistoryMessage(t, frames.NewAsyncToolIntermediateMessage(callID, result))
	s.enqueueToolUpdate(t, "", message, false)
	s.mu.Lock()
	t.progress = true
	s.mu.Unlock()
}

// cancelFunctionCall queues the cancellation marker as a canceled call's
// result.
func (s *LLMService) cancelFunctionCall(_ context.Context, callID string, _ bool) {
	if t := s.callOf(callID); t != nil {
		s.enqueueToolResult(t, frames.ToolResultCanceled)
	}
}

// enqueueToolResult queues a call's final result, or the cancellation marker for
// a canceled call.
func (s *LLMService) enqueueToolResult(t *tool, result string) {
	s.mu.Lock()
	progress := t.progress
	s.mu.Unlock()
	var message *historyItem
	if progress {
		// Prism files the result beside its call, ahead of the progress written
		// since, so the result is stated again after that progress.
		callID := t.event.Call.CallID
		settling := frames.NewAsyncToolFinalMessage(callID, result)
		if result == frames.ToolResultCanceled {
			settling = frames.NewAsyncToolCanceledMessage(callID)
		}
		message = s.functionCallHistoryMessage(t, settling)
	}
	s.enqueueToolUpdate(t, result, message, true)
}

// functionCallHistoryMessage makes the history item for an async-tool message
// about a call. The context sync is told the item belongs to the call, so it
// goes when the call's messages are removed from the conversation.
func (s *LLMService) functionCallHistoryMessage(t *tool, m frames.Message) *historyItem {
	id := newItemID()
	s.contextSync.RecordFunctionCallProviderItem(id, t.event.Call.CallID)
	return &historyItem{kind: itemMessage, id: id, role: string(frames.RoleSystem), text: m.StandardText()}
}

// enqueueToolUpdate queues the write of a tool's progress or its final result.
func (s *LLMService) enqueueToolUpdate(t *tool, output string, message *historyItem, final bool) {
	s.mu.Lock()
	t.final = final
	// Counted before the write is queued, which the control loop may do at
	// once.
	s.contentQueued++
	s.owedAudioResponse = !s.skipTTS
	if value, ok := s.conversation.responses[t.event.Call.ResponseID]; ok {
		s.owedAudioResponse = value.audioResponse
	}
	s.mu.Unlock()
	s.enqueue(operation{tool: t, toolOutput: output, toolFinal: final, toolMessage: message, answerable: true})
}

// writeToolUpdate writes a tool's progress or its final result.
func (s *LLMService) writeToolUpdate(t *tool, output string, final bool, message *historyItem) error {
	if !final {
		// Prism keeps one result per call, so progress goes in beside the open
		// call.
		return s.appendHistory(*message)
	}
	if err := s.submitToolResult(t, output); err != nil {
		// An unsettled call leaves the conversation in an unknown state.
		s.fail(err)
		return err
	}
	s.mu.Lock()
	t.submitted = true
	call := t.event.Call
	if value, ok := s.conversation.responses[call.ResponseID]; ok {
		delete(value.calls, call.CallID)
		// A reply that reports the call needs the response reference.
		value.operations++
	}
	s.mu.Unlock()
	if message != nil {
		// Prism files the result beside its call, ahead of the progress written
		// since, so the result is stated again after that progress.
		if err := s.appendHistory(*message); err != nil {
			s.operationError(err)
		}
	}
	s.mu.Lock()
	s.owedCalls = append(s.owedCalls, t)
	s.mu.Unlock()
	return nil
}

// submitToolResult records a tool's result, serialized with the history
// writes.
func (s *LLMService) submitToolResult(t *tool, output string) error {
	s.mu.Lock()
	history, sess := s.history, s.session
	s.mu.Unlock()
	if history == nil || sess == nil {
		return &failureError{message: "Prism history is not initialized"}
	}
	if err := history.lock.acquire(s.lifeCtx); err != nil {
		return err
	}
	defer history.lock.release()
	return sess.submitToolResult(t.event.Call, output)
}

// operationError reports a failed operation. One the conversation survives is
// reported as an error; any other ends the conversation.
func (s *LLMService) operationError(err error) {
	if !recoverable(err) {
		s.fail(err)
		return
	}
	s.PushError(s.lifeCtx, err.Error(), err)
}

// recoverable reports whether the conversation survives a failed operation: a
// history write known to have been refused in whole or in part, a value the
// service or Prism refused, or a reply Prism did not admit in time.
func recoverable(err error) bool {
	if update, ok := errors.AsType[*HistoryUpdateError](err); ok {
		return update.Recoverable()
	}
	if _, ok := errors.AsType[*SettingsError](err); ok {
		return true
	}
	if _, ok := errors.AsType[*AdmissionTimeoutError](err); ok {
		return true
	}
	if failure, ok := errors.AsType[*Error](err); ok {
		return failure.Kind == KindInput
	}
	if refusal, ok := errors.AsType[*FaultError](err); ok {
		return refusal.Fault.Scope == scopeEvent
	}
	return errors.Is(err, settings.ErrType) || errors.Is(err, settings.ErrNotSettings)
}

// fail ends the conversation: the bot is interrupted, and the service is left
// unusable.
func (s *LLMService) fail(err error) {
	s.mu.Lock()
	if s.failure != nil {
		s.mu.Unlock()
		return
	}
	s.failure = err
	s.mu.Unlock()
	_ = s.BroadcastInterruption(s.lifeCtx)
	s.PushError(s.lifeCtx, err.Error(), err, processor.ForceTreatAsPermanent())
}

// queuesDrained reports whether the operations and the audio queued have all
// been done.
func (s *LLMService) queuesDrained() bool {
	return s.controlsPending.Load() == 0 && s.audioPending.Load() == 0
}

// drained reports whether nothing is left for a graceful stop to wait for: the
// requests asked for have settled and every reply has ended.
func (s *LLMService) drained() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.requests > 0 {
		return false
	}
	for _, value := range s.conversation.responses {
		if !value.ended {
			return false
		}
	}
	return true
}

// stop drains the requests queued, then closes the session, within the
// shutdown timeout.
func (s *LLMService) stop(ctx context.Context) {
	s.mu.Lock()
	opened := s.opening
	s.mu.Unlock()
	if opened && !s.drain(ctx, time.Now().Add(s.shutdownTimeout)) {
		slog.Warn("prism shutdown drain deadline expired", "service", s.Name())
	}
	s.close(ctx)
}

// drain waits until deadline for the operations and the audio queued to be
// done, sends the audio the resampler still holds, then waits for the requests
// to settle and every reply to end. It reports whether everything drained.
func (s *LLMService) drain(ctx context.Context, deadline time.Time) bool {
	wait := func(done func() bool) bool {
		for !done() {
			if time.Now().After(deadline) {
				return false
			}
			if tasks.Sleep(ctx, drainPollInterval) != nil {
				return false
			}
		}
		return true
	}
	if !wait(s.queuesDrained) {
		return false
	}
	// The audio loop is idle, so the audio the resampler holds is the stop's to
	// send.
	s.mu.Lock()
	sess := s.session
	s.mu.Unlock()
	if sess != nil && s.usable() {
		if err := s.flushResampler(sess); err != nil {
			slog.Warn("prism: sending the last input audio failed", "service", s.Name(), "err", err)
		}
	}
	return wait(s.drained)
}

// drainPollInterval is how often a graceful stop checks whether everything
// has drained.
const drainPollInterval = 5 * time.Millisecond

// close cancels the work the service owns, without waiting for playback to
// complete, and closes the session. A close while another is under way waits
// for that one.
func (s *LLMService) close(ctx context.Context) {
	if !s.closing.CompareAndSwap(false, true) {
		s.closed.Wait(ctx, tasks.Current())
		return
	}
	defer s.closed.Set()
	s.cancel()
	s.mu.Lock()
	sess := s.session
	s.mu.Unlock()
	if sess != nil {
		// Ends what the tasks are waiting on the session for.
		sess.close()
	}
	s.mu.Lock()
	owned := make([]*tasks.Task, 0, len(s.owned))
	for task := range s.owned {
		owned = append(owned, task)
	}
	s.mu.Unlock()
	current := tasks.Current()
	for _, task := range owned {
		if task != current {
			_ = s.CancelTask(ctx, task, processor.DefaultCancelTaskTimeout)
		}
	}
	s.mu.Lock()
	if s.playback != nil {
		s.playback.close()
	}
	s.conversation.close()
	s.mu.Unlock()
}

// Cleanup closes the session after a startup that failed or when the pipeline
// is torn down.
func (s *LLMService) Cleanup(ctx context.Context) error {
	s.close(ctx)
	return s.Base.Cleanup(ctx)
}
