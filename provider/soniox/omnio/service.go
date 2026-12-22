package omnio

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/pytext"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/turns"
	"github.com/gojargo/jargo/provider/soniox"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/service/llm/adapter"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/wsutil"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/text"
)

// serviceName is the service's name, as it reports itself.
const serviceName = "SonioxOmnioLLMService"

// errNotGenerator is what Generate returns: the service is never asked to
// generate.
var errNotGenerator = errors.New("omnio: the service generates continuously and is not run by a conversation")

// wsConn is the part of the WebSocket the service uses.
type wsConn interface {
	Read(ctx context.Context) (websocket.MessageType, []byte, error)
	Write(ctx context.Context, typ websocket.MessageType, p []byte) error
	Close(code websocket.StatusCode, reason string) error
	Closed() bool
}

// dialer opens the WebSocket.
type dialer func(ctx context.Context, url string, header http.Header) (wsConn, error)

// dialWebSocket opens the Interactions WebSocket.
func dialWebSocket(ctx context.Context, url string, header http.Header) (wsConn, error) {
	var (
		conn *wsutil.Conn
		err  error
	)
	tasks.Await(func() { conn, err = wsutil.Dial(ctx, url, header, readLimit) })
	if err != nil {
		return nil, err
	}
	return conn, nil
}

// typedText is a user_text sent to Omnio whose user_input is still to come.
type typedText struct {
	// text is the text sent.
	text string
	// inContext reports that the context already records it.
	inContext bool
}

// takeTexts removes the typed texts found in text from typed, and returns
// text without the typed texts the context already records.
func takeTexts(text string, typed *[]typedText) string {
	for _, item := range slices.Clone(*typed) {
		if strings.Contains(text, item.text) {
			if i := slices.Index(*typed, item); i >= 0 {
				*typed = slices.Delete(*typed, i, i+1)
			}
			if item.inContext {
				text = strings.Replace(text, item.text, "", 1)
			}
		}
	}
	return text
}

// outputStage is where an output is: each stage follows the one before, and
// any can be canceled.
type outputStage int

const (
	// stageSeen: a message about it arrived, but not its agent_output_start.
	stageSeen outputStage = iota
	// stageStarted: waiting for the outputs before it to play out.
	stageStarted
	// stageReleased: its frames go into the pipeline.
	stageReleased
	stageCancelled
)

// outputState is one of Omnio's outputs, from its first message until its
// done is sent.
type outputState struct {
	index int
	stage outputStage
	// ended reports that its agent_output_end arrived; it can arrive at any
	// stage.
	ended bool
	// buffered are the frames held back until the output is released.
	buffered []frames.Frame
	// text is the text shown so far.
	text string
	// partialWord is the unfinished word that ended the last audio chunk.
	partialWord string
	// audioS is the seconds of audio pushed.
	audioS float64
	// reportedS is the last position reported.
	reportedS float64
}

// Service is the Soniox Omnio speech-to-speech service.
//
// Omnio hears the user's audio itself, so the pipeline needs no VAD or STT. The
// interaction starts on the first LLMContextFrame, so queue an LLMRunFrame when
// the client connects; input audio before then is dropped. See the package
// documentation for how turns, typed text and function calls work.
type Service struct {
	*llm.Base

	cfg     Config
	live    *Settings
	adapter Adapter
	tracker *PlaybackTracker
	dial    dialer
	// now is monotonic time in seconds.
	now func() float64
	// lifeCtx is the lifetime of the work the service owns: its tasks, and the
	// writes on the socket, which a canceled write would close.
	lifeCtx    context.Context
	lifeCancel context.CancelFunc

	ws            wsConn
	connectTask   *tasks.Task
	receiveTask   *tasks.Task
	playbackTask  *tasks.Task
	disconnecting bool
	stopping      bool

	inSampleRate        int
	outSampleRate       int
	convo               *frames.LLMContext
	interactionID       string
	ready               bool
	ended               tasks.Event
	errorReceived       bool
	warnedAudioDropped  bool
	warnedPlaybackFrame bool
	userTurnOpen        bool
	// lastContextMessage is the context's last message when last seen, and
	// lastContextLen its position, to find messages added since.
	lastContextMessage *frames.Message
	lastContextLen     int
	// knownTexts are texts Omnio has that the context may still record:
	// transcripts pushed and messages appended past the user aggregator.
	knownTexts []string
	// typedTexts are the user texts sent, in order, whose user_input is still
	// to come.
	typedTexts []typedText
	// pendingEvents are messages from frames that arrived before the
	// interaction was ready.
	pendingEvents     []ClientEvent
	openFunctionCalls map[string]bool

	outputs map[int]*outputState
	// newestFinishedIndex marks messages about outputs up to it, once they are
	// gone, as stragglers.
	newestFinishedIndex int
	lastCancelAt        float64
	// outputLock keeps an output's frames in order while it is released from
	// another task.
	outputLock tasks.Mutex
}

// Compile-time checks that the service implements the optional interfaces.
var (
	_ llm.Stopper           = (*Service)(nil)
	_ llm.Canceler          = (*Service)(nil)
	_ llm.SettingsHolder    = (*Service)(nil)
	_ llm.SettingsUpdater   = (*Service)(nil)
	_ llm.ToolHandlerSyncer = (*Service)(nil)
)

// New builds an Omnio service.
func New(cfg Config) (*Service, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if cfg.BaseURL == "" {
		cfg.BaseURL = DefaultBaseURL
	}
	live, err := newSettings(cfg)
	if err != nil {
		return nil, err
	}
	start := time.Now()
	s := &Service{
		cfg:                 cfg,
		live:                live,
		dial:                dialWebSocket,
		now:                 func() float64 { return time.Since(start).Seconds() },
		openFunctionCalls:   map[string]bool{},
		outputs:             map[int]*outputState{},
		newestFinishedIndex: -1,
	}
	// A monotonic clock starting at zero would put the first cancel at the
	// start of time; any time long before now does instead.
	s.lastCancelAt = -1e9
	if cfg.AutoPlaybackReports == nil || *cfg.AutoPlaybackReports {
		delay := DefaultPlayoutDelay
		if cfg.PlayoutDelay != nil {
			delay = *cfg.PlayoutDelay
		}
		s.tracker = NewPlaybackTracker(delay.Seconds(), func() float64 { return s.now() })
	}
	s.lifeCtx, s.lifeCancel = context.WithCancel(context.Background())
	s.Base = llm.New(serviceName, s, llm.WithContinuousGeneration())
	s.SetModel(live.Model.Or(""))
	s.SetSystemInstruction(live.SystemInstruction.Or(""))
	s.Events().Register(EventInteractionReady, false)
	s.Events().Register(EventInteractionEnded, false)
	s.Events().Register(EventAgentOutputStart, false)
	return s, nil
}

// Generate is never called: the service generates continuously, and says so
// with llm.WithContinuousGeneration. It exists because the base identifies the
// service it belongs to by the generator it was built with.
func (s *Service) Generate(context.Context, *frames.LLMContext, llm.Emit) error {
	return errNotGenerator
}

// LLMAdapter returns the adapter the service converts through. It implements
// llm.AdapterHolder.
func (s *Service) LLMAdapter() llm.BuiltinToolHolder { return &s.adapter }

// AcceptsIntermediateFunctionCallResults reports false: Omnio takes one result
// per tool call.
func (s *Service) AcceptsIntermediateFunctionCallResults() bool { return false }

// BackendRoleObjection declines both roles: Omnio reads the whole context only
// when the interaction starts.
func (s *Service) BackendRoleObjection(role llm.BackendRole) string {
	return fmt.Sprintf("%s cannot be an LLMWithBackend %s: Omnio takes the "+
		"conversation only when the interaction starts, so assistant messages and tool "+
		"results added to the context later never reach it", serviceName, role)
}

// ServiceMetadataFrame recommends external turn strategies, resolved from
// Omnio's user turns.
//
// The stop strategy does not wait for a transcript: the transcript of a turn
// always comes before its proposed end, and a turn Omnio dropped has none.
//
// Kind is left as a cascade LLM's on purpose: for a realtime service the aggregators
// defer the user-message write until the assistant responds, and that would
// place tool calls ahead of the user message that caused them.
func (s *Service) ServiceMetadataFrame() frames.ServiceMetadata {
	no := false
	f := frames.NewLLMServiceMetadataFrame(s.Name())
	f.UserTurnStrategies = turns.UserTurnStrategies{
		Start: []turns.StartStrategy{turns.NewExternalStart(turns.ExternalStartConfig{EnableInterruptions: &no})},
		Stop:  []turns.StopStrategy{turns.NewExternalStop(turns.ExternalStopConfig{WaitForTranscript: &no})},
	}
	return f
}

//
// lifecycle
//

// Setup sets up the service. The connection waits for the first context.
func (s *Service) Setup(ctx context.Context, setup processor.Setup) error {
	if err := s.Base.Setup(ctx, setup); err != nil {
		return err
	}
	s.inSampleRate = setup.AudioInSampleRate
	s.outSampleRate = setup.AudioOutSampleRate
	return nil
}

// Stop sends stop, waits for interaction_ended, then closes. An output Omnio
// is still sending is cut off. It implements llm.Stopper.
func (s *Service) Stop(ctx context.Context, _ *frames.EndFrame) {
	if s.ready {
		s.stopping = true
		s.SendClientEvent(ctx, StopEvent{})
		if set, err := s.ended.WaitFor(ctx, tasks.Current(), stopTimeout); !set && err == nil {
			slog.Warn(s.Name() + ": timed out waiting for interaction_ended")
		}
	}
	s.disconnect(ctx)
}

// Cancel closes the connection at once. It implements llm.Canceler.
func (s *Service) Cancel(ctx context.Context, _ *frames.CancelFrame) {
	s.disconnect(ctx)
}

// Cleanup releases the tasks and the connection.
func (s *Service) Cleanup(ctx context.Context) error {
	err := s.Base.Cleanup(ctx)
	s.disconnect(ctx)
	s.lifeCancel()
	return err
}

// SyncToolHandlers registers the first context's tools only: Omnio keeps
// calling those. It implements llm.ToolHandlerSyncer.
func (s *Service) SyncToolHandlers(ctx context.Context, tools frames.ToolsSchema) {
	if s.convo == nil {
		s.Base.SyncToolHandlers(ctx, tools)
	}
}

//
// frame processing
//

// ProcessFrame routes pipeline frames to Omnio:
//
//   - the first LLMContextFrame connects and sends create; later ones send the
//     user, system and developer messages added since
//   - an InputAudioRawFrame goes as binary audio
//   - an InputTextRawFrame goes as user_text; the frame stops here
//   - an LLMMessagesAppendFrame sends user messages as user_text, the rest as
//     event
//   - a SonioxOmnioEventFrame or SonioxOmnioStateFrame goes as event or state
//   - an app InterruptionFrame sends stop_agent_output
//   - an LLMSetToolsFrame is warned about: the tools are fixed
//   - an upstream BotStartedSpeakingFrame or BotStoppedSpeakingFrame drives the
//     playback clock
//   - a SonioxOmnioPlaybackFrame goes as position, when the app reports
//     playback
//
//nolint:cyclop // one case per frame the service answers
func (s *Service) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := s.ProcessServiceFrame(ctx, f, dir); err != nil {
		return err
	}
	switch fr := f.(type) {
	case *frames.LLMContextFrame:
		s.handleContext(ctx, fr.Context)
	case frames.InputAudioFrame:
		s.sendUserAudio(ctx, fr.AudioData().Audio)
	case *frames.InputTextRawFrame:
		s.sendUserText(ctx, fr.Text, false)
		// Not pushed on: the assistant aggregator records any text frame but a
		// transcription, so it would record the typed text as the bot's.
		return nil
	case *frames.LLMMessagesAppendFrame:
		s.handleMessagesAppend(ctx, fr)
	case *SonioxOmnioEventFrame:
		s.sendEvent(ctx, fr)
	case *SonioxOmnioStateFrame:
		s.sendState(ctx, fr)
	case *frames.LLMSetToolsFrame:
		slog.Warn(s.Name() + ": ignoring new tools: Omnio fixes its tools at create")
	case *frames.BotStartedSpeakingFrame:
		if dir == processor.Upstream && s.tracker != nil {
			s.tracker.OnBotStartedSpeaking()
		}
	case *frames.BotStoppedSpeakingFrame:
		if dir == processor.Upstream && s.tracker != nil {
			s.tracker.OnBotStoppedSpeaking()
		}
	case *SonioxOmnioPlaybackFrame:
		s.handlePlaybackFrame(ctx, fr)
		return nil
	case *frames.InterruptionFrame:
		// Pushed first: the outputs dropped below have had their audio flushed
		// by it.
		if err := s.PushFrame(ctx, f, dir); err != nil {
			return err
		}
		s.handleInterruption(ctx)
		return nil
	}
	return s.PushFrame(ctx, f, dir)
}

// PushFrame pushes a frame, sending function call results and cancels on as
// tool_result.
//
// Function call results and cancellations are broadcast by the base; the
// downstream copy is answered to Omnio here, and goes on to the assistant
// aggregator, which records it in the context.
func (s *Service) PushFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if dir == processor.Downstream {
		switch fr := f.(type) {
		case *frames.FunctionCallResultFrame:
			s.handleFunctionCallResult(ctx, fr)
		case *frames.FunctionCallCancelFrame:
			s.handleFunctionCallCancel(ctx, fr)
		}
	}
	return s.Base.PushFrame(ctx, f, dir)
}

// handleContext opens the interaction from the first context, and sends the
// messages added to later ones.
//
// The connection opens in a task, so an interruption cannot cancel it half
// way and frames do not wait on the handshake. Omnio closes a connection that
// gets no create within 10 seconds, so it opens only now.
//
// The aggregators record appended messages, such as an RTVI client's
// send-text, instead of passing them on, so they are sent from here: user
// messages as user_text, system and developer messages as event. Messages
// Omnio already has are skipped. When the last message seen is gone, the
// context was trimmed or replaced: only its last message is sent, as Omnio
// keeps its own conversation.
func (s *Service) handleContext(ctx context.Context, convo *frames.LLMContext) {
	if convo == nil {
		return
	}
	first := s.convo == nil
	previous := s.convo
	s.convo = convo
	messages := convo.Messages()
	lastSeen, lastSeenLen := s.lastContextMessage, s.lastContextLen
	s.lastContextMessage, s.lastContextLen = nil, len(messages)
	if len(messages) > 0 {
		s.lastContextMessage = &messages[len(messages)-1]
	}
	if first {
		s.connectTask = s.CreateTask(s.lifeCtx, "connect", s.connect)
		return
	}
	newStart := 0
	if lastSeen != nil {
		var found bool
		newStart, found = findLastSeen(messages, *lastSeen, lastSeenLen, convo == previous)
		if !found {
			slog.Warn(s.Name() + ": context messages were removed or replaced: Omnio keeps its own " +
				"conversation and takes only the last message")
			newStart = len(messages) - 1
		}
	}
	for i, message := range messages[max(newStart, 0):] {
		index := max(newStart, 0) + i
		if message.IsLLMSpecific() {
			continue
		}
		if _, ok := frames.ParseAsyncToolMessage(message); ok {
			continue
		}
		content := pytext.Strip(message.StandardText())
		if content == "" || s.takeKnownText(content) {
			continue
		}
		switch {
		case message.Role == frames.RoleUser:
			s.sendUserText(ctx, content, true)
		case message.Role == frames.RoleDeveloper || (message.Role == frames.RoleSystem && !isInstructions(convo, index)):
			// A leading system message is the instructions, fixed at create.
			s.sendWhenReady(ctx, EventReportEvent{Content: content, Source: SourceSystem})
		}
	}
}

// findLastSeen finds the message after the last one seen, by its position
// then from the end. A context that is not the one seen before has none of its
// messages: they are other messages, however alike.
func findLastSeen(messages []frames.Message, lastSeen frames.Message, lastSeenLen int, sameContext bool) (int, bool) {
	if !sameContext {
		return 0, false
	}
	if lastSeenLen > 0 && lastSeenLen <= len(messages) && messagesEqual(messages[lastSeenLen-1], lastSeen) {
		return lastSeenLen, true
	}
	for i, m := range slices.Backward(messages) {
		if messagesEqual(m, lastSeen) {
			return i + 1, true
		}
	}
	return 0, false
}

// messagesEqual reports whether two messages are the same message.
func messagesEqual(a, b frames.Message) bool {
	ja, errA := json.Marshal(a)
	jb, errB := json.Marshal(b)
	return errA == nil && errB == nil && string(ja) == string(jb)
}

// isInstructions reports whether the message at index is the context's
// instructions: a system message it opens with, while it has no system field.
func isInstructions(convo *frames.LLMContext, index int) bool {
	return index == 0 && convo.System() == ""
}

// takeKnownText reports whether a context message holds only known texts,
// which are then forgotten.
func (s *Service) takeKnownText(content string) bool {
	for i, known := range s.knownTexts {
		content = strings.TrimLeftFunc(strings.TrimPrefix(content, known), pytext.IsSpace)
		if content == "" {
			s.knownTexts = slices.Delete(s.knownTexts, 0, i+1)
			return true
		}
	}
	return false
}

// sendUserAudio sends the user's audio as binary messages of at most 64 KiB.
func (s *Service) sendUserAudio(ctx context.Context, audio []byte) {
	if !s.ready {
		if !s.warnedAudioDropped {
			s.warnedAudioDropped = true
			slog.Debug(s.Name() + ": dropping input audio until the interaction is ready " +
				"(it starts on the first LLMContextFrame, such as from an LLMRunFrame)")
		}
		return
	}
	for chunk := range slices.Chunk(audio, maxAudioMessageBytes) {
		s.wsSend(ctx, websocket.MessageBinary, chunk)
	}
}

// handlePlaybackFrame reports the app's playback, unless the service reports
// by itself.
func (s *Service) handlePlaybackFrame(ctx context.Context, f *SonioxOmnioPlaybackFrame) {
	if s.tracker != nil {
		if !s.warnedPlaybackFrame {
			s.warnedPlaybackFrame = true
			slog.Warn(s.Name() + ": ignoring SonioxOmnioPlaybackFrame: " +
				"the service reports playback itself (AutoPlaybackReports is on)")
		}
		return
	}
	s.reportPosition(ctx, f.OutputIndex, f.PlayedSecs, f.Done)
}

// handleMessagesAppend puts appended messages into the interaction as Omnio's
// own messages.
//
// A user message goes in as user_text, which Omnio answers as typed input; any
// other message as a system event. Behind a context aggregator the append
// never reaches here: the aggregator records it in the context, and it goes
// from there (see handleContext).
func (s *Service) handleMessagesAppend(ctx context.Context, f *frames.LLMMessagesAppendFrame) {
	for _, message := range f.Messages {
		content := message.StandardText()
		if content == "" {
			continue
		}
		s.knownTexts = append(s.knownTexts, pytext.Strip(content))
		if message.Role == frames.RoleUser {
			s.sendUserText(ctx, content, true)
		} else {
			s.sendWhenReady(ctx, EventReportEvent{Content: content, Source: SourceSystem})
		}
	}
}

// sendEvent sends an event message.
func (s *Service) sendEvent(ctx context.Context, f *SonioxOmnioEventFrame) {
	allow := f.AllowInterruptingUser
	s.sendWhenReady(ctx, EventReportEvent{Content: f.Content, Source: f.Source, AllowInterruptingUser: &allow})
}

// sendState sends a state message.
func (s *Service) sendState(ctx context.Context, f *SonioxOmnioStateFrame) {
	s.sendWhenReady(ctx, StateEvent{Name: f.StateName, Content: f.Content})
}

// sendWhenReady sends a client message, or holds it until the interaction is
// ready.
func (s *Service) sendWhenReady(ctx context.Context, event ClientEvent) {
	if !s.ready {
		s.pendingEvents = append(s.pendingEvents, event)
		return
	}
	s.SendClientEvent(ctx, event)
}

// sendUserText sends a user_text message, remembered until Omnio takes or
// rejects it.
func (s *Service) sendUserText(ctx context.Context, content string, inContext bool) {
	s.typedTexts = append(s.typedTexts, typedText{text: pytext.Strip(content), inContext: inContext})
	s.sendWhenReady(ctx, UserTextEvent{Text: content})
}

// handleInterruption stops Omnio's outputs: the interruption has already
// flushed their audio.
//
// Omnio cancels its queued outputs too, so they are dropped here rather than
// released. Each output gets its final report now; Omnio's cancels for them
// come later and are ignored.
func (s *Service) handleInterruption(ctx context.Context) {
	if !s.ready {
		return
	}
	s.SendClientEvent(ctx, StopAgentOutputEvent{})
	s.outputLock.Lock()
	var outputs []*outputState
	for _, index := range sortedKeys(s.outputs) {
		if output := s.outputs[index]; output.stage != stageCancelled {
			outputs = append(outputs, output)
		}
	}
	for _, output := range outputs {
		s.dropOutput(ctx, output)
	}
	s.outputLock.Unlock()
	for _, output := range outputs {
		s.sendFinalReport(ctx, output)
	}
}

//
// connection
//

// SendClientEvent sends a client message as JSON.
func (s *Service) SendClientEvent(ctx context.Context, event ClientEvent) {
	data, err := json.Marshal(event)
	if err != nil {
		s.PushError(ctx, "Error sending: "+err.Error(), err, processor.ForceTreatAsPermanent())
		return
	}
	s.wsSend(ctx, websocket.MessageText, data)
}

// connect opens the WebSocket and sends create with the settings, tools and
// history.
func (s *Service) connect(ctx context.Context) {
	params, err := s.adapter.LLMInvocationParams(ctx, s.convo, adapter.Options{SystemInstruction: s.SystemInstruction()})
	if err != nil {
		s.PushError(ctx, "Error converting the context: "+err.Error(), err, processor.ForceTreatAsPermanent())
		return
	}
	instructions := params.Instructions
	if instructions == "" {
		s.PushError(ctx, "Omnio needs instructions: a leading system message in the context, "+
			"or the settings' system instruction", nil, processor.ForceTreatAsPermanent())
		return
	}
	header := http.Header{}
	header.Set("Authorization", "Bearer "+s.cfg.APIKey)
	conn, err := s.dial(ctx, s.cfg.BaseURL, header)
	if err != nil {
		s.ws = nil
		s.PushError(ctx, "Error connecting: "+err.Error(), err, processor.ForceTreatAsPermanent())
		return
	}
	s.ws = conn
	s.receiveTask = s.CreateTask(s.lifeCtx, "receive", func(ctx context.Context) {
		s.receiveTaskHandler(ctx, conn)
	})
	s.SendClientEvent(ctx, s.createEvent(params, instructions))
}

// createEvent builds create from the settings and the context.
func (s *Service) createEvent(params Params, instructions string) CreateEvent {
	st := s.live
	history := params.History
	opening := st.Opening.Or(nil)
	// A trailing developer message is the app asking the bot to open the
	// conversation; it stays in the history as the instruction.
	if opening == nil && len(history) > 0 {
		if last := history[len(history)-1]; last[keyType] == typeEvent && last["source"] == SourceSystem {
			opening = map[string]any{"mode": "agent"}
		}
	}
	tools := params.Tools
	if timeout, ok := st.ToolTimeoutSecs.Value(); ok {
		withTimeout := make([]map[string]any, 0, len(tools))
		for _, tool := range tools {
			t := make(map[string]any, len(tool)+1)
			maps.Copy(t, tool)
			t["timeout_seconds"] = timeout
			withTimeout = append(withTimeout, t)
		}
		tools = withTimeout
	}
	if len(tools) == 0 {
		tools = nil
	}
	if len(history) == 0 {
		history = nil
	}
	model := st.Model.Or("")
	if model == "" {
		model = DefaultModel
	}
	var initialLanguage *string
	if l := st.InitialLanguage.Or(""); l != "" {
		code := soniox.LanguageCode(l)
		initialLanguage = &code
	}
	format := audioFormat
	inRate, outRate := s.inSampleRate, s.outSampleRate
	timestamps := true
	return CreateEvent{
		Model:                 model,
		Voice:                 st.Voice.Or(""),
		Instructions:          instructions,
		Speed:                 st.Speed.Ptr(),
		LanguageHints:         prepareLanguageHints(st.LanguageHints),
		InitialLanguage:       initialLanguage,
		SingleLanguage:        st.SingleLanguage.Ptr(),
		Timezone:              st.Timezone.Ptr(),
		RecognitionContext:    st.RecognitionContext.Or(nil),
		VoiceIsolationEnabled: st.VoiceIsolationEnabled.Ptr(),
		Opening:               opening,
		Tools:                 tools,
		TypingEnabled:         st.TypingEnabled.Ptr(),
		UserEventsEnabled:     st.UserEventsEnabled.Ptr(),
		SystemEventsEnabled:   st.SystemEventsEnabled.Ptr(),
		InputAudioFormat:      &format,
		InputSampleRate:       &inRate,
		OutputAudioFormat:     &format,
		OutputSampleRate:      &outRate,
		MaxDurationMs:         st.MaxDurationMs.Ptr(),
		ReturnTimestamps:      &timestamps,
		ClientReferenceID:     st.ClientReferenceID.Ptr(),
		History:               history,
		InitialState:          st.InitialState.Or(nil),
	}
}

// prepareLanguageHints maps the hints to Soniox codes. Regional variants share
// a Soniox code, so each code is kept once, in order.
func prepareLanguageHints(hints settings.Opt[[]language.Language]) []string {
	languages, ok := hints.Value()
	if !ok {
		return nil
	}
	codes := make([]string, 0, len(languages))
	for _, l := range languages {
		if code := soniox.LanguageCode(l); !slices.Contains(codes, code) {
			codes = append(codes, code)
		}
	}
	return codes
}

// disconnect closes the WebSocket and stops the receive and playback tasks.
func (s *Service) disconnect(ctx context.Context) {
	s.disconnecting = true
	defer func() { s.disconnecting = false }()
	s.ready = false
	if task := s.connectTask; task != nil {
		s.connectTask = nil
		_ = s.CancelTask(ctx, task, processor.DefaultCancelTaskTimeout)
	}
	if conn := s.ws; conn != nil {
		s.ws = nil
		if err := conn.Close(websocket.StatusNormalClosure, ""); err != nil {
			slog.Debug(s.Name()+": closing the connection", "err", err)
		}
	}
	if task := s.receiveTask; task != nil {
		s.receiveTask = nil
		_ = s.CancelTask(ctx, task, time.Second)
	}
	if task := s.playbackTask; task != nil {
		s.playbackTask = nil
		_ = s.CancelTask(ctx, task, processor.DefaultCancelTaskTimeout)
	}
	s.pendingEvents = nil
	clear(s.openFunctionCalls)
	s.userTurnOpen = false
	s.knownTexts = nil
	s.typedTexts = nil
}

// wsSend sends one message, unless the connection is closing or gone.
func (s *Service) wsSend(ctx context.Context, typ websocket.MessageType, data []byte) {
	conn := s.ws
	if s.disconnecting || conn == nil {
		return
	}
	err := conn.Write(s.lifeCtx, typ, data)
	if err == nil {
		return
	}
	if conn.Closed() || websocket.CloseStatus(err) != -1 {
		// The receive task reports it, once.
		return
	}
	if s.disconnecting || s.ws == nil {
		return
	}
	s.PushError(ctx, "Error sending: "+err.Error(), err, processor.ForceTreatAsPermanent())
}

// receiveTaskHandler parses and handles each server message.
func (s *Service) receiveTaskHandler(ctx context.Context, conn wsConn) {
	// No interaction_ended can come now, so Stop need not wait for it.
	defer s.ended.Set()
	for {
		_, data, err := conn.Read(ctx)
		if err != nil {
			s.handleReadError(ctx, conn, err)
			return
		}
		evt, err := ParseServerEvent(data)
		if err != nil {
			slog.Warn(s.Name()+": ignoring unparseable server message", "err", err)
			continue
		}
		if err := s.handleServerEvent(ctx, evt); err != nil {
			slog.Error(tasks.Current().Name()+" unexpected exception", "err", err)
			return
		}
	}
}

// handleReadError reports how the connection ended. A close with a normal
// status, or one the service made, is the normal end, an error only before the
// interaction ended; any other end is an error.
func (s *Service) handleReadError(ctx context.Context, conn wsConn, err error) {
	if ctx.Err() != nil {
		return
	}
	status := websocket.CloseStatus(err)
	if s.ws != conn || status == websocket.StatusNormalClosure || status == websocket.StatusGoingAway {
		if !s.disconnecting && !s.ended.IsSet() && !s.errorReceived {
			s.PushError(ctx, "Connection closed before the interaction ended", nil, processor.ForceTreatAsPermanent())
		}
		return
	}
	if !s.disconnecting {
		s.PushError(ctx, "Connection closed: "+err.Error(), err, processor.ForceTreatAsPermanent())
	}
}

// handleServerEvent dispatches a server message to its handler.
//
//nolint:cyclop // one case per message the service answers
func (s *Service) handleServerEvent(ctx context.Context, evt ServerEvent) error {
	switch e := evt.(type) {
	case *InteractionReadyEvent:
		s.handleEvtInteractionReady(ctx, e)
	case *InteractionEndedEvent:
		s.handleEvtInteractionEnded(ctx, e)
	case *ErrorEvent:
		s.handleEvtError(ctx, e)
	case *RejectedEvent:
		s.handleEvtRejected(e)
	case *UserHearingEvent:
		s.handleEvtUserHearing(ctx, e)
	case *UserInputEvent:
		s.handleEvtUserInput(ctx, e)
	case *AgentOutputStartEvent:
		s.handleEvtAgentOutputStart(ctx, e)
	case *AgentOutputTextEvent:
		s.handleEvtAgentOutputText(ctx, e)
	case *AgentOutputAudioEvent:
		return s.handleEvtAgentOutputAudio(ctx, e)
	case *AgentOutputTextEndEvent:
		s.handleEvtAgentOutputTextEnd(ctx, e)
	case *AgentOutputEndEvent:
		s.handleEvtAgentOutputEnd(ctx, e)
	case *AgentOutputCancelEvent:
		s.handleEvtAgentOutputCancel(ctx, e)
	case *ToolCallEvent:
		s.handleEvtToolCall(ctx, e)
	case *ToolCancelEvent:
		s.handleEvtToolCancel(ctx, e)
	case *UnknownServerEvent:
		slog.Debug(s.Name() + ": ignoring unknown server event " + e.Type)
	default:
		slog.Debug(s.Name() + ": " + evt.EventType())
	}
	return nil
}

//
// interaction
//

// handleEvtInteractionReady starts sending audio, frames and playback reports,
// and raises EventInteractionReady.
func (s *Service) handleEvtInteractionReady(ctx context.Context, evt *InteractionReadyEvent) {
	s.interactionID = evt.InteractionID
	if evt.OutputSampleRate != 0 {
		s.outSampleRate = evt.OutputSampleRate
	}
	// Before ready, so a frame that arrives during a send joins the queue
	// behind it.
	for len(s.pendingEvents) > 0 {
		event := s.pendingEvents[0]
		s.pendingEvents = s.pendingEvents[1:]
		s.SendClientEvent(ctx, event)
	}
	s.ready = true
	s.playbackTask = s.CreateTask(s.lifeCtx, "playback", s.playbackTaskHandler)
	slog.Info(s.Name()+": interaction ready", "interaction_id", evt.InteractionID)
	s.Events().Call(ctx, EventInteractionReady, s, evt.InteractionID)
}

// handleEvtInteractionEnded raises EventInteractionEnded and closes the
// connection.
func (s *Service) handleEvtInteractionEnded(ctx context.Context, evt *InteractionEndedEvent) {
	s.ready = false
	s.ended.Set()
	slog.Info(s.Name()+": interaction ended", "interaction_id", s.interactionID, "reason", evt.Reason)
	if evt.Reason != "client_stop" && !s.errorReceived {
		s.PushError(ctx, pytext.Strip("Omnio interaction ended: "+evt.Reason+" "+evt.Message), nil,
			processor.ForceTreatAsPermanent())
	}
	if task := s.playbackTask; task != nil {
		s.playbackTask = nil
		_ = s.CancelTask(ctx, task, processor.DefaultCancelTaskTimeout)
	}
	s.Events().Call(ctx, EventInteractionEnded, s, InteractionEnded{Reason: evt.Reason, Message: evt.Message})
	// The server keeps the socket open for a while after interaction_ended.
	if conn := s.ws; conn != nil {
		s.ws = nil
		if err := conn.Close(websocket.StatusNormalClosure, ""); err != nil {
			slog.Debug(s.Name()+": closing the connection", "err", err)
		}
	}
}

// handleEvtError pushes an ErrorFrame; fatal errors end the interaction.
func (s *Service) handleEvtError(ctx context.Context, evt *ErrorEvent) {
	s.errorReceived = true
	code := "None"
	var raw json.RawMessage
	if evt.ErrorCode != nil {
		code = fmt.Sprint(*evt.ErrorCode)
		raw = json.RawMessage(code)
	}
	details := fmt.Sprintf("%s %s: %s", code, noneOr(evt.ErrorType), noneOr(evt.ErrorMessage))
	if len(evt.ValidationErrors) > 0 {
		details += fmt.Sprintf(" %v", evt.ValidationErrors)
	}
	s.PushError(ctx, fmt.Sprintf("Omnio error %s (interaction %s)", details, noneOr(evt.RequestID)), nil,
		processor.WithErrorCategory(soniox.ClassifyErrorCode(raw)), processor.ForceTreatAsPermanent())
}

// noneOr is a field that may be missing, as an error message names it.
func noneOr(s string) string {
	if s == "" {
		return "None"
	}
	return s
}

// handleEvtRejected warns about a message the server refused.
func (s *Service) handleEvtRejected(evt *RejectedEvent) {
	slog.Warn(fmt.Sprintf("%s: %s: %s: %s", s.Name(), evt.Type, noneOr(evt.Reason), noneOr(evt.Message)))
	// The rejection does not name its text: Omnio rejects a text as it
	// receives it, so it is the one sent last.
	if evt.Type == "user_text_rejected" && len(s.typedTexts) > 0 {
		s.typedTexts = s.typedTexts[:len(s.typedTexts)-1]
	}
}

//
// user
//

// handleEvtUserHearing opens a user turn on the first words heard, and pushes
// them as interim transcriptions. Empty, it closes the turn: Omnio dropped what
// it heard.
func (s *Service) handleEvtUserHearing(ctx context.Context, evt *UserHearingEvent) {
	heard := evt.Final + evt.Nonfinal
	if pytext.Strip(heard) == "" {
		s.closeUserTurn(ctx)
		return
	}
	// Omnio hears typed text too, before its user_input; text sent from the
	// context is already shown and recorded.
	typed := slices.Clone(s.typedTexts)
	heard = takeTexts(heard, &typed)
	if pytext.Strip(heard) == "" {
		return
	}
	if !s.userTurnOpen {
		s.userTurnOpen = true
		_ = s.BroadcastFrame(ctx, func() frames.Frame { return frames.NewProposedUserStartedSpeakingFrame() })
	}
	f := frames.NewInterimTranscriptionFrame(heard, "", frames.NowTimestamp())
	f.Result = evt
	_ = s.PushFrame(ctx, f, processor.Upstream)
}

// handleEvtUserInput closes the user turn with what the user said, opening one
// if none is open.
func (s *Service) handleEvtUserInput(ctx context.Context, evt *UserInputEvent) {
	said := evt.Text
	if evt.Typed {
		// One typed input can join several texts, and speech. The context
		// already holds the texts sent from it.
		said = takeTexts(said, &s.typedTexts)
	}
	if pytext.Strip(said) == "" {
		s.closeUserTurn(ctx)
		return
	}
	if !s.userTurnOpen {
		_ = s.BroadcastFrame(ctx, func() frames.Frame { return frames.NewProposedUserStartedSpeakingFrame() })
	}
	s.userTurnOpen = false
	s.knownTexts = append(s.knownTexts, pytext.Strip(said))
	f := frames.NewTranscriptionFrame(said, "", frames.NowTimestamp())
	f.Result = evt
	_ = s.PushFrame(ctx, f, processor.Upstream)
	_ = s.BroadcastFrame(ctx, func() frames.Frame { return frames.NewProposedUserStoppedSpeakingFrame() })
}

// closeUserTurn closes a user turn Omnio heard but took no input from.
func (s *Service) closeUserTurn(ctx context.Context) {
	if s.userTurnOpen {
		s.userTurnOpen = false
		_ = s.BroadcastFrame(ctx, func() frames.Frame { return frames.NewProposedUserStoppedSpeakingFrame() })
	}
}

//
// agent outputs
//

// handleEvtAgentOutputStart opens the output, and releases it into the
// pipeline when no other output is playing.
func (s *Service) handleEvtAgentOutputStart(ctx context.Context, evt *AgentOutputStartEvent) {
	s.closeUserTurn(ctx)
	if output := s.findOutput(evt.OutputIndex, true); output != nil {
		output.stage = stageStarted
		s.Events().Call(ctx, EventAgentOutputStart, s, evt.OutputIndex)
		s.releaseNext(ctx)
	}
}

// handleEvtAgentOutputText pushes the text chunk for display.
func (s *Service) handleEvtAgentOutputText(ctx context.Context, evt *AgentOutputTextEvent) {
	if output := s.findOutput(evt.OutputIndex, true); output != nil {
		s.pushText(ctx, output, evt.Text)
	}
}

// handleEvtAgentOutputAudio pushes the audio, then the text spoken in it, or
// buffers them until the output is released.
//
// The output transport passes the text on once the audio before it has
// played, so on an interruption the assistant aggregator records only the
// words played.
func (s *Service) handleEvtAgentOutputAudio(ctx context.Context, evt *AgentOutputAudioEvent) error {
	output := s.findOutput(evt.OutputIndex, true)
	if output == nil {
		return nil
	}
	var out []frames.Frame
	audio, err := pytext.B64Decode(evt.Audio)
	if err != nil {
		return fmt.Errorf("decoding output audio: %w", err)
	}
	if len(audio) > 0 {
		out = append(out, frames.NewTTSAudioRawFrame(audio, s.outSampleRate, 1))
	}
	if evt.Timestamps != nil && len(evt.Timestamps.Characters) > 0 {
		// Chunks split words: the unfinished word goes out with the next
		// chunk's text, so clients that show each frame apart see whole words.
		spoken := output.partialWord + strings.Join(evt.Timestamps.Characters, "")
		if end := wholeWordsEnd(spoken); end > 0 {
			out = append(out, spokenTextFrame(spoken[:end]))
			spoken = spoken[end:]
		}
		output.partialWord = spoken
	}
	s.emit(ctx, output, out...)
	return nil
}

// wholeWordsEnd is where the text's whole words end: after its last space, or
// its last character of a script written without spaces. Zero when it has no
// whole word.
func wholeWordsEnd(s string) int {
	end := 0
	for i, r := range s {
		if pytext.IsSpace(r) || text.IsUnspacedScript(r) {
			end = i + utf8.RuneLen(r)
		}
	}
	return end
}

// spokenTextFrame is the text spoken with the audio.
func spokenTextFrame(spoken string) *frames.TTSTextFrame {
	f := frames.NewTTSTextFrame(spoken, frames.TextTypeSentence)
	f.IncludesInterFrameSpaces = true
	return f
}

// handleEvtAgentOutputTextEnd pushes the output's complete text for display
// when no chunk carried it.
func (s *Service) handleEvtAgentOutputTextEnd(ctx context.Context, evt *AgentOutputTextEndEvent) {
	if output := s.findOutput(evt.OutputIndex, false); output != nil && output.text == "" {
		s.pushText(ctx, output, evt.Text)
	}
}

// handleEvtAgentOutputEnd marks the output's audio complete; it finishes when
// it has played out.
func (s *Service) handleEvtAgentOutputEnd(ctx context.Context, evt *AgentOutputEndEvent) {
	output := s.findOutput(evt.OutputIndex, false)
	if output == nil || output.ended {
		return
	}
	output.ended = true
	out := []frames.Frame{frames.NewTTSStoppedFrame(), frames.NewLLMFullResponseEndFrame()}
	if output.partialWord != "" {
		out = append([]frames.Frame{spokenTextFrame(output.partialWord)}, out...)
		output.partialWord = ""
	}
	s.emit(ctx, output, out...)
}

// handleEvtAgentOutputCancel flushes the output from the pipeline and sends
// its final report.
//
// Cancels of the outputs queued behind it can follow, so the next one, if any
// is left, is released by the playback task a moment later.
//
// While the interaction stops, the pipeline plays its audio out instead and no
// report is sent.
func (s *Service) handleEvtAgentOutputCancel(ctx context.Context, evt *AgentOutputCancelEvent) {
	output := s.findOutput(evt.OutputIndex, true)
	if output == nil {
		return
	}
	slog.Debug(fmt.Sprintf("%s: output %d canceled: %s", s.Name(), output.index, noneOr(evt.Cause)))
	s.outputLock.Lock()
	playing := output.stage == stageReleased && (s.tracker == nil || !s.tracker.IsPlayedOut(output.index))
	if playing && !s.stopping {
		// First, so the transport drops the audio and the assistant aggregator
		// writes what was played before the output ends.
		_ = s.BroadcastInterruption(ctx)
	}
	s.dropOutput(ctx, output)
	s.outputLock.Unlock()
	if s.stopping {
		return
	}
	s.lastCancelAt = s.now()
	s.sendFinalReport(ctx, output)
}

// dropOutput cancels an output: it drops its held frames and ends it in the
// pipeline.
func (s *Service) dropOutput(ctx context.Context, output *outputState) {
	released := output.stage == stageReleased
	output.stage = stageCancelled
	output.buffered = nil
	if released && !output.ended {
		_ = s.PushFrame(ctx, frames.NewTTSStoppedFrame(), processor.Downstream)
		_ = s.PushFrame(ctx, frames.NewLLMFullResponseEndFrame(), processor.Downstream)
	}
}

// sendFinalReport sends a canceled output's done: the tracker's position, or
// the app's last report.
func (s *Service) sendFinalReport(ctx context.Context, output *outputState) {
	if s.tracker != nil {
		// Nil when the output already played out: its pending done still
		// comes.
		if report := s.tracker.CancelOutput(output.index); report != nil {
			s.reportPosition(ctx, output.index, report.PlayedS, true)
		}
		return
	}
	s.reportPosition(ctx, output.index, output.reportedS, true)
}

// findOutput returns the output, opening it if asked; nil if unknown,
// finished or canceled.
func (s *Service) findOutput(outputIndex int, create bool) *outputState {
	output := s.outputs[outputIndex]
	if output == nil && create && outputIndex > s.newestFinishedIndex {
		output = &outputState{index: outputIndex, stage: stageSeen}
		s.outputs[outputIndex] = output
	}
	if output == nil || output.stage == stageCancelled {
		slog.Debug(fmt.Sprintf("%s: dropping a message about output %d", s.Name(), outputIndex))
		return nil
	}
	return output
}

// pushText pushes output text for display.
func (s *Service) pushText(ctx context.Context, output *outputState, chunk string) {
	output.text += chunk
	// RTVI relies on LLMTextFrames for its bot-llm-text event, but the
	// assistant aggregator records the TTSTextFrames that come with the audio,
	// so the LLMTextFrame must not also be appended to the context.
	f := frames.NewLLMTextFrame(chunk)
	f.AppendToContext = false
	s.emit(ctx, output, f)
}

// emit pushes an output's frames, or holds them until the output is released.
func (s *Service) emit(ctx context.Context, output *outputState, out ...frames.Frame) {
	s.outputLock.Lock()
	defer s.outputLock.Unlock()
	switch output.stage {
	case stageCancelled:
		return
	case stageReleased:
		for _, f := range out {
			s.pushOutputFrame(ctx, output, f)
		}
	default:
		output.buffered = append(output.buffered, out...)
	}
}

// pushOutputFrame pushes one of an output's frames, counting its audio for the
// reports.
func (s *Service) pushOutputFrame(ctx context.Context, output *outputState, f frames.Frame) {
	if audio, ok := f.(*frames.TTSAudioRawFrame); ok {
		secs := float64(len(audio.Audio)) / 2 / float64(audio.SampleRate)
		output.audioS += secs
		if s.tracker != nil {
			s.tracker.AddAudio(output.index, secs)
		}
	}
	_ = s.PushFrame(ctx, f, processor.Downstream)
	if _, ok := f.(*frames.LLMFullResponseEndFrame); ok && s.tracker != nil {
		s.tracker.EndOutput(output.index)
	}
}

// releaseNext releases the lowest started output once every output before it
// has played out.
//
// An output has played out when its done is sent or, with automatic reports,
// is waiting for the playout delay.
func (s *Service) releaseNext(ctx context.Context) {
	s.outputLock.Lock()
	defer s.outputLock.Unlock()
	for _, index := range sortedKeys(s.outputs) {
		output := s.outputs[index]
		if output.stage == stageCancelled {
			continue
		}
		if output.stage != stageReleased {
			if output.stage == stageStarted {
				s.releaseOutput(ctx, index)
			}
			return
		}
		if s.tracker == nil || !s.tracker.IsPlayedOut(index) {
			return
		}
	}
}

// releaseOutput pushes an output's start frames and buffered frames into the
// pipeline.
func (s *Service) releaseOutput(ctx context.Context, outputIndex int) {
	output := s.outputs[outputIndex]
	output.stage = stageReleased
	if s.tracker != nil {
		s.tracker.StartOutput(outputIndex)
	}
	_ = s.PushFrame(ctx, frames.NewLLMFullResponseStartFrame(), processor.Downstream)
	_ = s.PushFrame(ctx, frames.NewTTSStartedFrame(), processor.Downstream)
	for _, f := range output.buffered {
		s.pushOutputFrame(ctx, output, f)
	}
	output.buffered = nil
}

// reportPosition sends a position report; every report, automatic or from the
// app, comes here.
//
// Reports only grow and never pass the audio pushed so far; each output gets
// one done, after which the next output may be released. A done before the
// output has ended counts as progress only. Reports on outputs that are not in
// the pipeline are dropped.
func (s *Service) reportPosition(ctx context.Context, outputIndex int, playedS float64, done bool) {
	output := s.outputs[outputIndex]
	if output == nil || (output.stage != stageReleased && output.stage != stageCancelled) {
		slog.Debug(fmt.Sprintf("%s: dropping a position report for output %d", s.Name(), outputIndex))
		return
	}
	canceled := output.stage == stageCancelled
	done = done && (output.ended || canceled)
	playedS = min(playedS, output.audioS)
	if done {
		playedS = max(playedS, output.reportedS)
		delete(s.outputs, outputIndex)
		s.newestFinishedIndex = max(s.newestFinishedIndex, outputIndex)
	} else if playedS <= output.reportedS {
		return
	}
	output.reportedS = playedS
	s.SendClientEvent(ctx, PositionEvent{OutputIndex: outputIndex, PlayedS: playedS, Done: done})
	if done && !canceled {
		s.releaseNext(ctx)
	}
}

// playbackTaskHandler sends the tracker's reports and releases the next
// output, every 100 ms.
func (s *Service) playbackTaskHandler(ctx context.Context) {
	for {
		if err := tasks.Sleep(ctx, 100*time.Millisecond); err != nil {
			return
		}
		if s.tracker != nil {
			for _, report := range s.tracker.Poll() {
				s.reportPosition(ctx, report.OutputIndex, report.PlayedS, report.Done)
			}
		}
		if s.now()-s.lastCancelAt >= 0.1 {
			s.releaseNext(ctx)
		}
	}
}

//
// tools
//

// handleEvtToolCall runs the function through the pipeline's registered
// handlers.
func (s *Service) handleEvtToolCall(ctx context.Context, evt *ToolCallEvent) {
	arguments := json.RawMessage("{}")
	if evt.Arguments != "" {
		var parsed any
		if err := json.Unmarshal([]byte(evt.Arguments), &parsed); err != nil {
			s.PushError(ctx, fmt.Sprintf("Invalid arguments for function call %s: %v", evt.Name, err), err)
			message := fmt.Sprintf("Invalid JSON arguments: %v", err)
			s.sendToolResult(ctx, evt.CallID, nil, &message)
			return
		}
		arguments = json.RawMessage(evt.Arguments)
	}
	s.openFunctionCalls[evt.CallID] = true
	_ = s.RunFunctionCalls(ctx, []frames.FunctionCallFromLLM{{
		Context:      s.convo,
		ToolCallID:   evt.CallID,
		FunctionName: evt.Name,
		Arguments:    arguments,
	}})
}

// handleEvtToolCancel cancels the running function call; Omnio takes no result
// for it now.
func (s *Service) handleEvtToolCancel(ctx context.Context, evt *ToolCancelEvent) {
	delete(s.openFunctionCalls, evt.CallID)
	s.CancelFunctionCall(ctx, evt.CallID, "Omnio canceled it")
}

// handleFunctionCallResult sends the function's result as tool_result.
func (s *Service) handleFunctionCallResult(ctx context.Context, f *frames.FunctionCallResultFrame) {
	if !s.openFunctionCalls[f.ToolCallID] {
		return
	}
	if !f.Properties.Final() {
		slog.Warn(fmt.Sprintf("%s: Omnio takes one result per tool call; dropping intermediate result for %s:%s",
			s.Name(), f.FunctionName, f.ToolCallID))
		return
	}
	if f.Error != "" {
		// The handler failed: the result is a message saying so.
		result := f.Result
		s.sendToolResult(ctx, f.ToolCallID, nil, &result)
		return
	}
	// The same content the assistant aggregator records in the context.
	result := f.Result
	if result == "" {
		result = frames.ToolResultCompleted
	}
	s.sendToolResult(ctx, f.ToolCallID, &result, nil)
}

// handleFunctionCallCancel sends a canceled call as a tool_result error.
func (s *Service) handleFunctionCallCancel(ctx context.Context, f *frames.FunctionCallCancelFrame) {
	if !s.openFunctionCalls[f.ToolCallID] {
		return
	}
	//nolint:misspell // the wording the model reads
	message := "The function call was cancelled before it produced a result."
	s.sendToolResult(ctx, f.ToolCallID, nil, &message)
}

// sendToolResult answers a tool call with tool_result; the call takes no other
// answer.
func (s *Service) sendToolResult(ctx context.Context, callID string, result, errMessage *string) {
	delete(s.openFunctionCalls, callID)
	s.SendClientEvent(ctx, ToolResultEvent{CallID: callID, Result: result, Error: errMessage})
}

// sortedKeys are the output indexes in order.
func sortedKeys(outputs map[int]*outputState) []int {
	keys := make([]int, 0, len(outputs))
	for k := range outputs {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}
