package rtvi

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"log/slog"
	"strings"
	"sync"

	"github.com/gojargo/jargo/expressive"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/pytext"
	"github.com/gojargo/jargo/pipeline/capabilities"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/text"
)

// Processor bridges a pipeline to an RTVI client. It completes the handshake,
// replying to client-ready with bot-ready, and carries out what the client asks
// of the pipeline.
//
// Place it at the top of the pipeline, ahead of the input transport. What the
// client injects is pushed downstream from there, so it travels the pipeline by
// the same path a real caller's input takes: a typed message reaches the
// context aggregator, a keypress reaches the DTMF handling, and each arrives in
// order with everything the turn is made of. Its own messages to the client are
// pushed downstream too, and reach the output transport at the far end.
//
// It does not report pipeline events: pair it with an Observer, which watches
// the whole pipeline and sends through this processor. Incoming client messages
// arrive as InputTransportMessageFrames, which the input transport broadcasts so
// they reach this processor from either side; outgoing messages are pushed
// downstream as OutputTransportMessageUrgentFrames.
type Processor struct {
	*processor.Base

	// mu guards the fields below, which an application calling in from a
	// goroutine of its own reads, and the message task and its queue, which the
	// frame path and cleanup both reach.
	mu      sync.Mutex
	baseCtx context.Context //nolint:containedctx // outlives the frame that set it
	// clientVersion is the protocol version the client declared in its
	// client-ready, read by anything whose wire shape depends on it.
	clientVersion [3]int
	// clientReady is whether the client has sent its client-ready.
	clientReady bool
	// clientReadyID is the id of the client-ready the bot-ready answers.
	clientReadyID string
	// clientID is the participant that sent the client-ready, on transports that
	// name senders.
	clientID string
	// llmSkipTTS is the output configuration the LLM service is running under,
	// so a turn that changes it for itself can put back what it found. It starts
	// false, which is what an LLM service nothing has configured does.
	llmSkipTTS bool

	// messageQueue carries client messages from the frame path to the message
	// task, which carries them out. Acting on one can mean waiting for the
	// pipeline to settle, and the probe that reports settling has to travel
	// through this processor, so the wait cannot happen on the frame path.
	messageQueue *tasks.Queue[queuedMessage]
	// messageTask carries out client messages, one at a time and in order. It
	// runs from the StartFrame until the EndFrame or CancelFrame.
	messageTask *tasks.Task
	// newObserver builds the observer CreateObserver returns, nil for an
	// *Observer.
	newObserver ObserverFactory
}

// queuedMessage is a client message waiting for the message task, with who
// sent it when the transport knows. It is a client's disconnection instead when
// disconnected is set.
type queuedMessage struct {
	in           Incoming
	userID       string
	disconnected *frames.ClientDisconnectedFrame
}

// NewProcessor builds an RTVI processor.
func NewProcessor() *Processor {
	p := &Processor{}
	p.Base = processor.New("RTVI", p)
	p.Events().Register(EventBotStarted, false)
	p.Events().Register(EventClientReady, false)
	p.Events().Register(EventClientMessage, false)
	return p
}

// EventBotStarted fires when the processor starts, as the StartFrame reaches
// it.
const EventBotStarted = "on_bot_started"

// EventClientReady fires when the client has sent its client-ready. A worker
// answers it with the bot-ready (see SetBotReady).
const EventClientReady = "on_client_ready"

// EventClientMessage fires when the client sends a message of its own, one the
// protocol has no message for. Its argument is the *ClientMessageFrame, which
// also travels downstream; answer it with a ServerResponseFrame or through
// SendServerResponse.
const EventClientMessage = "on_client_message"

// Setup records the context an out-of-band send runs under.
func (p *Processor) Setup(ctx context.Context, s processor.Setup) error {
	p.mu.Lock()
	p.baseCtx = ctx
	p.mu.Unlock()
	return p.Base.Setup(ctx, s)
}

// Cleanup stops the message task and tears down the processor.
func (p *Processor) Cleanup(ctx context.Context) error {
	err := p.Base.Cleanup(ctx)
	p.cancelTasks(ctx)
	return err
}

// start starts the message task, unless it is already running, and reports
// that the bot started.
func (p *Processor) start(ctx context.Context) {
	p.mu.Lock()
	if p.messageTask == nil {
		p.messageQueue = tasks.NewQueue[queuedMessage]()
		// The task lives as long as the session, not as long as the frame that
		// started it.
		p.messageTask = p.CreateTask(context.WithoutCancel(ctx), "message", p.messageTaskHandler)
	}
	p.mu.Unlock()
	p.Events().Call(ctx, EventBotStarted, p)
}

// cancelTasks cancels the message task and waits for it.
func (p *Processor) cancelTasks(ctx context.Context) {
	p.mu.Lock()
	task := p.messageTask
	p.messageTask = nil
	p.mu.Unlock()
	if task != nil {
		_ = p.CancelTask(ctx, task, processor.DefaultCancelTaskTimeout)
	}
}

// messageTaskHandler carries out client messages, one at a time and in order,
// off the frame path.
func (p *Processor) messageTaskHandler(ctx context.Context) {
	p.mu.Lock()
	queue := p.messageQueue
	p.mu.Unlock()
	t := tasks.Current()
	for {
		m, ok := queue.Get(ctx, t)
		if !ok {
			return
		}
		if m.disconnected != nil {
			p.resetClient(m.disconnected.ClientID)
			continue
		}
		if err := p.handleMessage(ctx, m.in, m.userID); err != nil {
			slog.Warn("RTVI message failed", "type", m.in.Type, "err", err)
			_ = p.send(ctx, ErrorResponse(m.in.ID, "Exception processing message: "+err.Error()))
		}
	}
}

// handleClientDisconnected clears the negotiated client once the messages it
// already sent are handled.
func (p *Processor) handleClientDisconnected(f *frames.ClientDisconnectedFrame) {
	p.mu.Lock()
	queue, running := p.messageQueue, p.messageTask != nil
	p.mu.Unlock()
	if running {
		queue.Put(queuedMessage{disconnected: f})
		return
	}
	p.resetClient(f.ClientID)
}

// resetClient forgets the negotiated client if clientID is the one that sent the
// client-ready.
//
// Another participant leaving keeps the negotiated client. When either side has
// no id, the transport has a single client, so it resets.
func (p *Processor) resetClient(clientID string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if clientID != "" && p.clientID != "" && clientID != p.clientID {
		return
	}
	p.clientReady = false
	p.clientReadyID = ""
	p.clientID = ""
	p.clientVersion = [3]int{}
}

// ProcessFrame handles messages arriving from the client and forwards every
// frame on. Events going the other way are reported by an Observer.
func (p *Processor) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := p.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}

	switch f.(type) {
	case *frames.StartFrame:
		// Pushed before the message task starts, so every processor has the
		// StartFrame before any frame a client message produces.
		if err := p.PushFrame(ctx, f, dir); err != nil {
			return err
		}
		p.start(ctx)
		return nil
	case *frames.CancelFrame:
		p.cancelTasks(ctx)
		return p.PushFrame(ctx, f, dir)
	case *frames.EndFrame:
		// Pushed before the message task is stopped, so what the task is in the
		// middle of goes out ahead of nothing the EndFrame closes.
		if err := p.PushFrame(ctx, f, dir); err != nil {
			return err
		}
		p.cancelTasks(ctx)
		return nil
	}

	// Client messages are consumed here, not forwarded downstream.
	if fr, ok := f.(*frames.InputTransportMessageFrame); ok {
		return p.handleIncoming(ctx, fr)
	}
	if fr, ok := f.(*frames.ClientDisconnectedFrame); ok {
		p.handleClientDisconnected(fr)
		return p.PushFrame(ctx, f, dir)
	}
	// An error is reported to the client as it reaches the processor, at the
	// head of the pipeline: an error something on its way absorbed, a switcher
	// failing over from the service that raised it say, never gets here. It is
	// not a category a client turns off: it is what explains a conversation
	// that stopped working.
	if er, ok := f.(frames.ErrorReport); ok {
		fr := er.ErrorInfo()
		if err := p.send(ctx, Error(fr.Error, fr.Fatal)); err != nil {
			return err
		}
	}
	// Whatever configures the LLM's output is followed, so a turn asking for a
	// different setting knows what to put back after it.
	if fr, ok := f.(*frames.LLMConfigureOutputFrame); ok {
		p.mu.Lock()
		p.llmSkipTTS = fr.SkipTTS
		p.mu.Unlock()
	}
	return p.PushFrame(ctx, f, dir)
}

// messageFor maps a pipeline frame to the RTVI server message it should emit,
// reporting false for frames that produce no message. The mapping is split into
// user- and bot-originated frames to keep each dispatch small; the tool-call
// frames are separate again because how much of them is reported depends on the
// observer's per-function report level.
// A frame usually maps to one message, but a tool-call batch reports each call
// in it separately, so the result is a list.
func (o *Observer) messagesFor(f frames.Frame) []Message {
	if msgs, ok := o.userInputMessages(f); ok {
		return msgs
	}
	if msg, ok := o.userMessageFor(f); ok {
		return []Message{msg}
	}
	if msgs, ok := o.functionCallMessagesFor(f); ok {
		return msgs
	}
	if msg, ok := o.vadMessageFor(f); ok {
		return []Message{msg}
	}
	if msg, send, isAudio := o.audioLevelMessageFor(f); isAudio {
		if send {
			return []Message{msg}
		}
		return nil
	}
	if msgs, ok := o.botSpeakingMessages(f); ok {
		return msgs
	}
	if msgs, ok := o.llmTextMessages(f); ok {
		return msgs
	}
	if msg, ok := o.llmMarkerMessage(f); ok {
		return msg
	}
	if msg, ok := o.botMessageFor(f); ok {
		return []Message{msg}
	}
	if msgs, ok := o.outputMessages(f); ok {
		return msgs
	}
	if msg, ok := serverMessageFor(f); ok {
		return []Message{msg}
	}
	if fr, ok := f.(*FlowNodeEnteredFrame); ok && o.clientSupportsFlowNodes() {
		return []Message{FlowNodeEntered(fr.Data)}
	}
	return nil
}

// serverMessageFor maps the frames a bot pushes to say something of its own: an
// unprompted message, and the answer to a message the client sent. Unlike
// everything else here they are not derived from what the pipeline did but
// written by the bot outright, which is why they carry their data as it stands.
func serverMessageFor(f frames.Frame) (Message, bool) {
	switch fr := f.(type) {
	case *ServerMessageFrame:
		return ServerMessage(fr.Data), true
	case *ServerResponseFrame:
		if fr.ClientMsg == nil {
			slog.Warn("RTVI server response names no client message, dropping it")
			return Message{}, false
		}
		if fr.Error != nil {
			return ErrorResponse(fr.ClientMsg.MsgID, *fr.Error), true
		}
		return ServerResponse(fr.ClientMsg.MsgID, fr.ClientMsg.Type, fr.Data), true
	default:
		return Message{}, false
	}
}

// vadMessageFor maps the raw VAD speaking frames, which are reported only when
// the observer is configured to expose them. They reflect the VAD signal
// directly, where the user-started/stopped-speaking events reflect the turn a
// strategy may gate or defer.
func (o *Observer) vadMessageFor(f frames.Frame) (Message, bool) {
	switch f.(type) {
	case *frames.VADUserStartedSpeakingFrame:
		return event(TypeVADUserStarted), o.vadUserSpeakingEnabled()
	case *frames.VADUserStoppedSpeakingFrame:
		return event(TypeVADUserStopped), o.vadUserSpeakingEnabled()
	default:
		return Message{}, false
	}
}

// functionCallMessagesFor maps a tool-call frame to its messages, reporting only
// what each function's report level allows. A disabled function produces no
// message at all, and the second result reports whether the frame was a
// tool-call frame in the first place.
func (o *Observer) functionCallMessagesFor(f frames.Frame) ([]Message, bool) {
	switch fr := f.(type) {
	case *frames.FunctionCallsStartedFrame:
		// The model asked for these calls; none has begun executing yet. Each is
		// reported on its own, at its own level.
		var msgs []Message
		for _, call := range fr.FunctionCalls {
			if level := o.reportLevelFor(call.FunctionName); level != ReportDisabled {
				msgs = append(msgs, LLMFunctionCallStart(call.FunctionName, level))
			}
		}
		return msgs, true
	case *frames.FunctionCallInProgressFrame:
		level := o.reportLevelFor(fr.FunctionName)
		if fr.ClientFunction && level != ReportArguments && level != ReportFull {
			// The in-progress message is how the client receives a call it
			// runs, so it carries at least the name and arguments.
			level = ReportArguments
		}
		if level == ReportDisabled {
			return nil, true
		}
		return []Message{LLMFunctionCall(fr.FunctionName, fr.ToolCallID, fr.Arguments, level)}, true
	case *frames.FunctionCallResultFrame:
		// An intermediate result leaves the call running, so only the final one
		// stops it.
		if !fr.Properties.Final() {
			return nil, true
		}
		return o.callMessage(fr.FunctionName, func(level FunctionCallReportLevel) Message {
			return LLMFunctionCallStopped(fr.FunctionName, fr.ToolCallID, fr.Result, false, level)
		})
	case *frames.FunctionCallCancelFrame:
		return o.callMessage(fr.FunctionName, func(level FunctionCallReportLevel) Message {
			return LLMFunctionCallStopped(fr.FunctionName, fr.ToolCallID, "", true, level)
		})
	default:
		return o.externalFunctionCallMessagesFor(f)
	}
}

// externalFunctionCallMessagesFor maps a frame reporting a call made outside
// this pipeline, in a backend worker's say, to its messages. Such calls are
// reported as the pipeline's own are, at the level of their own function.
func (o *Observer) externalFunctionCallMessagesFor(f frames.Frame) ([]Message, bool) {
	switch fr := f.(type) {
	case *frames.ExternalFunctionCallsStartedFrame:
		var msgs []Message
		for _, call := range fr.FunctionCalls {
			if level := o.reportLevelFor(call.FunctionName); level != ReportDisabled {
				msgs = append(msgs, LLMFunctionCallStart(call.FunctionName, level))
			}
		}
		return msgs, true
	case *frames.ExternalFunctionCallInProgressFrame:
		return o.callMessage(fr.FunctionName, func(level FunctionCallReportLevel) Message {
			return LLMFunctionCall(fr.FunctionName, fr.ToolCallID, fr.Arguments, level)
		})
	case *frames.ExternalFunctionCallResultFrame:
		if !fr.IsFinal {
			return nil, true
		}
		return o.callMessage(fr.FunctionName, func(level FunctionCallReportLevel) Message {
			return LLMFunctionCallStopped(fr.FunctionName, fr.ToolCallID, fr.Result, false, level)
		})
	case *frames.ExternalFunctionCallCancelFrame:
		return o.callMessage(fr.FunctionName, func(level FunctionCallReportLevel) Message {
			return LLMFunctionCallStopped(fr.FunctionName, fr.ToolCallID, "", true, level)
		})
	default:
		return nil, false
	}
}

// callMessage builds one tool-call message at the function's report level, or
// none when the function is disabled.
func (o *Observer) callMessage(name string, build func(FunctionCallReportLevel) Message) ([]Message, bool) {
	level := o.reportLevelFor(name)
	if level == ReportDisabled {
		return nil, true
	}
	return []Message{build(level)}, true
}

// userInputMessages maps what the user said or typed: transcriptions, interim
// ones included, backchannels, and the text the client sent. A transcription is
// reported as user-input and, as before it, as user-transcription.
func (o *Observer) userInputMessages(f frames.Frame) ([]Message, bool) {
	var d UserInputData
	switch fr := f.(type) {
	case *frames.TranscriptionFrame:
		return o.transcriptionMessages(fr.Text, fr.UserID, fr.Timestamp, true, fr.Perception, fr.Speaker), true
	case *frames.InterimTranscriptionFrame:
		return o.transcriptionMessages(fr.Text, fr.UserID, fr.Timestamp, false, fr.Perception, fr.Speaker), true
	case *frames.UserBackchannelFrame:
		d = UserInputData{
			Text: fr.Text, InputType: UserInputBackchannel, Timestamp: fr.Timestamp, Final: true, UserID: &fr.UserID,
		}
	case *SendTextFrame:
		d = UserInputData{
			Text: fr.Text, InputType: UserInputChat, Timestamp: frames.NowTimestamp(), Final: true,
			MsgID: &fr.MsgID,
		}
		// The sender of a chat message is known only to some transports.
		if fr.UserID != "" {
			d.UserID = &fr.UserID
		}
	default:
		return nil, false
	}
	if !o.enabled(userInputOf) {
		return nil, true
	}
	return []Message{UserInput(d)}, true
}

// transcriptionMessages reports a transcription, final or interim, in each of
// the messages enabled for it. Its user-input message carries how the user said
// it, when the transcription comes with a reading. Its user-input and
// stt-raw-text messages carry who said it, when the STT service's diarization
// tells speakers apart; the deprecated user-transcription does not.
func (o *Observer) transcriptionMessages(
	text, userID, timestamp string, final bool, perception []expressive.PerceptionSignal,
	speaker *frames.TranscriptionSpeaker,
) []Message {
	var msgs []Message
	if o.enabled(userInputOf) {
		msgs = append(msgs, UserInput(UserInputData{
			Text: text, InputType: UserInputTranscription, Timestamp: timestamp, Final: final, UserID: &userID,
			Perception: userPerception(perception), Speaker: speaker,
		}))
	}
	if o.rawTextEnabled(sttRawTextOf) {
		msgs = append(msgs, STTRawText(STTRawTextData{
			Text: text, UserID: userID, Timestamp: timestamp, Final: final, Speaker: speaker,
		}))
	}
	if o.enabled(transcriptionOf) {
		msgs = append(msgs, UserTranscription(text, userID, timestamp, final)) //nolint:staticcheck // still sent
	}
	return msgs
}

// userPerception is a reading of how the user spoke, as a user-input message
// carries it, or nil for none.
func userPerception(perception []expressive.PerceptionSignal) []UserPerceptionSignal {
	if len(perception) == 0 {
		return nil
	}
	signals := make([]UserPerceptionSignal, 0, len(perception))
	for _, signal := range perception {
		labels := make([]UserPerceptionLabel, 0, len(signal.Labels))
		for _, l := range signal.Labels {
			labels = append(labels, UserPerceptionLabel{Label: l.Label, Confidence: l.Confidence})
		}
		signals = append(signals, UserPerceptionSignal{Name: signal.Name, Labels: labels, Value: signal.Value})
	}
	return signals
}

// userMessageFor maps user- and system-originated frames. The second result
// reports whether the frame was one of them at all, so a category the observer
// was told not to report stops the dispatch rather than falling through to
// another mapping.
func (o *Observer) userMessageFor(f frames.Frame) (Message, bool) {
	switch fr := f.(type) {
	case *frames.UserStartedSpeakingFrame:
		return o.gated(event(TypeUserStartedSpeaking), userSpeakingOf)
	case *frames.UserStoppedSpeakingFrame:
		return o.gated(event(TypeUserStoppedSpeaking), userSpeakingOf)
	case *frames.UserMuteStartedFrame:
		return o.gated(event(TypeUserMuteStarted), userMuteOf)
	case *frames.UserMuteStoppedFrame:
		return o.gated(event(TypeUserMuteStopped), userMuteOf)
	case *frames.LLMContextFrame:
		// What the user said as the model is about to read it, which is not
		// always what the transcription service heard: the turn may have been
		// assembled from several transcripts, or written by the client outright.
		text, ok := lastUserText(fr.Context)
		if !ok {
			return Message{}, false
		}
		return o.gated(UserLLMText(text), userLLMOf)
	case *frames.MetricsFrame:
		return o.gated(metricsMessage(fr), metricsOf)
	default:
		return Message{}, false
	}
}

// The categories a message can belong to, named so a gate reads as the thing it
// controls rather than as a field lookup.
func transcriptionOf(p ObserverParams) *bool {
	return p.UserTranscriptionEnabled //nolint:staticcheck // the deprecated field is honored
}
func userInputOf(p ObserverParams) *bool    { return p.UserInputEnabled }
func sttRawTextOf(p ObserverParams) bool    { return p.STTRawTextEnabled }
func llmRawTextOf(p ObserverParams) bool    { return p.LLMRawTextEnabled }
func ttsRawTextOf(p ObserverParams) bool    { return p.TTSRawTextEnabled }
func userSpeakingOf(p ObserverParams) *bool { return p.UserSpeakingEnabled }
func metricsOf(p ObserverParams) *bool      { return p.MetricsEnabled }
func botSpeakingOf(p ObserverParams) *bool  { return p.BotSpeakingEnabled }
func botLLMOf(p ObserverParams) *bool       { return p.BotLLMEnabled }
func botTTSOf(p ObserverParams) *bool       { return p.BotTTSEnabled }
func botOutputOf(p ObserverParams) *bool    { return p.BotOutputEnabled }
func userLLMOf(p ObserverParams) *bool      { return p.UserLLMEnabled }
func userMuteOf(p ObserverParams) *bool     { return p.UserMuteEnabled }

// gated reports msg unless its category was turned off, and reports either way
// that the frame was recognized: a frame the observer is silent about is still
// not one for another mapping to pick up.
func (o *Observer) gated(msg Message, pick func(ObserverParams) *bool) (Message, bool) {
	if !o.enabled(pick) {
		return Message{}, false
	}
	return msg, true
}

// botMessageFor maps bot-originated frames (the model's output, the
// synthesizer's brackets, tool calls).
func (o *Observer) botMessageFor(f frames.Frame) (Message, bool) {
	switch f.(type) {
	case *frames.InterruptionFrame:
		// The bot's in-flight output was cut off, by a VAD barge-in or by a
		// programmatic interrupt such as send-text with run_immediately. A client
		// drops whatever the bot was mid-saying.
		o.interrupted()
		return o.gated(event(TypeBotInterrupted), botSpeakingOf)
	case frames.AnyLLMFullResponseStartFrame:
		return o.gated(event(TypeBotLLMStarted), botLLMOf)
	case frames.AnyLLMFullResponseEndFrame:
		return o.gated(event(TypeBotLLMStopped), botLLMOf)
	case *frames.TTSStartedFrame:
		return o.gated(event(TypeBotTTSStarted), botTTSOf)
	case *frames.TTSStoppedFrame:
		return o.gated(event(TypeBotTTSStopped), botTTSOf)
	default:
		return Message{}, false
	}
}

// lastUserText is the text of the conversation's last message when the user
// wrote it, which is the message this context frame is putting to the model.
// Anything else means the model is not being asked to answer the user just now.
func lastUserText(convo *frames.LLMContext) (string, bool) {
	if convo == nil {
		return "", false
	}
	msgs := convo.Messages()
	if len(msgs) == 0 {
		return "", false
	}
	last := msgs[len(msgs)-1]
	// A message carrying tool results is the tool's, not the user's, in the
	// universal format.
	if last.Role != frames.RoleUser || last.IsLLMSpecific() || len(last.ToolResults) > 0 {
		return "", false
	}
	if last.Content == nil {
		return last.Text, true
	}
	// Content parts are joined by their text, an empty text part included.
	texts := make([]string, 0, len(last.Content))
	for _, p := range last.Content {
		if p.Type == frames.ContentPartText {
			texts = append(texts, p.Text)
		}
	}
	return strings.Join(texts, " "), true
}

// llmTextMessages maps the text the model streams: each token as it arrives,
// and the sentences assembled from them.
//
// The sentences are the superseded bot-transcription messages, which say the
// same thing as the tokens a sentence at a time. They are gathered here rather
// than anywhere else in the pipeline because nothing else sees the model's raw
// output on its way past.
func (o *Observer) llmTextMessages(f frames.Frame) ([]Message, bool) {
	fr, ok := f.(frames.AnyLLMTextFrame)
	if !ok {
		return nil, false
	}
	var msgs []Message
	if o.rawTextEnabled(llmRawTextOf) {
		msgs = append(msgs, LLMRawText(fr.LLMText().Text))
	}
	if !o.enabled(botLLMOf) {
		return msgs, true
	}
	msgs = append(msgs, BotLLMText(fr.LLMText().Text)) //nolint:staticcheck // still sent
	if sentence, done := o.gatherTranscription(fr.LLMText().Text); done {
		msgs = append(msgs, BotTranscription(sentence)) //nolint:staticcheck // still sent
	}
	return msgs, true
}

// llmMarkerMessage maps what a marker-reading service made of a whole response:
// the marker it found and the text the model produced before anything was held
// back.
//
// It is off unless a client asked for it. The report is for judging how well a
// model follows the protocol it was given, and its raw text is what the model
// said before the gating, which is not a client's business.
func (o *Observer) llmMarkerMessage(f frames.Frame) ([]Message, bool) {
	fr, ok := f.(*frames.LLMMarkerResponseFrame)
	if !ok {
		return nil, false
	}
	if !o.botLLMMarkerEnabled() {
		return nil, true
	}
	markers := fr.Markers
	if markers == nil {
		markers = []string{}
	}
	return []Message{BotLLMMarker(BotLLMMarkerData{
		Text: fr.Marker, Kind: fr.Kind, Raw: fr.Raw, Markers: markers,
	})}, true
}

// gatherTranscription folds one token into the bot transcription and reports the
// text when it has completed a sentence, starting the next one afresh.
func (o *Observer) gatherTranscription(token string) (string, bool) {
	o.transcriptMu.Lock()
	defer o.transcriptMu.Unlock()
	o.botTranscription += token
	if o.botTranscription == "" || text.MatchEndOfSentence(o.botTranscription, "") == 0 {
		return "", false
	}
	sentence := o.botTranscription
	o.botTranscription = ""
	return sentence, true
}

// segment is one unit of the bot's output on its way to the client, and whether
// it is text the synthesizer has spoken or text it is about to.
type segment struct {
	frame *frames.AggregatedTextFrame
	// spoken reports that this is text the synthesizer has said, rather than a
	// unit announced before synthesis. The two describe the same segment at
	// opposite ends of its playback.
	spoken bool
	// segmentID is the id of the segment spoken text was spoken in, carried by
	// the spoken frame, or zero when it names none.
	segmentID uint64
	// delivery is the delivery spoken text is spoken in, nil when it carries
	// none. Part of expressive conversation (alpha).
	delivery []string
}

// botSpeakingMessages maps the bot's audio starting and stopping.
//
// Starting also releases the segments held while the bot was silent, so a
// client is told what the bot is saying as it becomes audible rather than
// before. The speaking state is tracked whether or not the speaking events
// themselves are reported: a client that has turned them off still wants the
// output, and holding the segments for an event nobody asked for would keep
// them for good.
func (o *Observer) botSpeakingMessages(f frames.Frame) ([]Message, bool) {
	switch f.(type) {
	case *frames.BotStartedSpeakingFrame:
		held := o.startedSpeaking()
		var msgs []Message
		if msg, ok := o.gated(event(TypeBotStartedSpeaking), botSpeakingOf); ok {
			msgs = append(msgs, msg)
		}
		for _, seg := range held {
			msgs = append(msgs, o.segmentMessages(seg)...)
		}
		return msgs, true
	case *frames.BotStoppedSpeakingFrame:
		o.stoppedSpeaking()
		if msg, ok := o.gated(event(TypeBotStoppedSpeaking), botSpeakingOf); ok {
			return []Message{msg}, true
		}
		return nil, true
	default:
		return nil, false
	}
}

// outputMessages maps the frames carrying what the bot is saying: a segment of
// its output, and how far through one it has spoken.
func (o *Observer) outputMessages(f frames.Frame) ([]Message, bool) {
	switch fr := f.(type) {
	case *frames.TTSTextFrame:
		return o.reportSegment(segment{
			frame: &fr.AggregatedTextFrame, spoken: true, segmentID: fr.SegmentID, delivery: fr.Delivery,
		}), true
	case frames.AnyAggregatedTextFrame:
		return o.reportSegment(segment{frame: fr.AggregatedText()}), true
	case *frames.AggregatedTextProgressFrame:
		return o.progressMessages(fr), true
	default:
		return nil, false
	}
}

// reportSegment reports a segment now, or holds it until the bot is audible.
func (o *Observer) reportSegment(seg segment) []Message {
	if o.holdUnlessSpeaking(seg) {
		return nil
	}
	return o.segmentMessages(seg)
}

// segmentMessages builds the messages for one segment of the bot's output: what
// it says, and separately the caption for text the synthesizer has spoken.
func (o *Observer) segmentMessages(seg segment) []Message {
	agg := seg.frame
	if o.isSkipped(seg) {
		return nil
	}
	// A unit that is only tags reaches the context, with no words to show.
	if strings.TrimSpace(agg.Text) == "" {
		return nil
	}

	// A word or a token is not a segment of its own to a current client: the
	// segment is the sentence it belongs to, and the words within it are
	// reported as progress through that. An older client has no progress
	// reports, so it is told about each one as output in its own right.
	suppressed := !o.isLegacyClient() && (agg.TextType == frames.TextTypeWord ||
		agg.TextType == frames.TextTypeToken)

	// Rewritten once, so the segment and the caption for it say the same thing.
	text := o.transform(BotOutputText{Text: agg.Text, TextType: agg.TextType}).Text

	// Text the synthesizer spoke for a segment is reported as that segment, so
	// a client matches its completion to the announcement it already rendered.
	id := agg.ID()
	if seg.spoken && seg.segmentID != 0 {
		id = seg.segmentID
	}

	var msgs []Message
	if o.enabled(botOutputOf) && !suppressed {
		spoken, willBeSpoken := seg.spoken, agg.WillBeSpoken
		d := BotOutputData{
			Text:         text,
			OutputType:   agg.TextType,
			SegmentID:    &id,
			Spoken:       &spoken,
			WillBeSpoken: &willBeSpoken,
			Delivery:     seg.delivery,
			Speaker:      o.botSpeaker(agg.Speaker),
		}
		switch {
		case !willBeSpoken:
			// Text that is not spoken gets this one message, which starts its
			// segment as spoken text's first message does.
			d.SpokenStatus = SpokenNew
		case seg.spoken:
			// Spoken text arrives once synthesis is done, so the segment is
			// finished by the time the client hears about it.
			d.SpokenStatus = SpokenCompleted
			d.SpokenProgress = &SpokenProgressData{AccumulatedText: text}
		default:
			// The segment is announced before synthesis starts, so none of it
			// has been spoken yet.
			d.SpokenStatus = SpokenNew
			d.SpokenProgress = &SpokenProgressData{RemainingText: text}
		}
		msgs = append(msgs, BotOutput(d))
	}
	return append(msgs, o.captionMessages(seg, text)...)
}

// captionMessages builds the caption for text the synthesizer has spoken. The
// caption is a channel of its own and is not suppressed with the segment: a
// client rendering spoken text word by word still wants each one.
func (o *Observer) captionMessages(seg segment, text string) []Message {
	// A sound or pause isn't a word the bot spoke: bot-output alone carries it,
	// with its text type.
	if !seg.spoken || seg.frame.TextType == frames.TextTypeExpressionSound ||
		seg.frame.TextType == frames.TextTypeExpressionPause {
		return nil
	}
	var msgs []Message
	if o.rawTextEnabled(ttsRawTextOf) {
		msgs = append(msgs, TTSRawText(text))
	}
	if o.enabled(botTTSOf) {
		msgs = append(msgs, BotTTSText(text)) //nolint:staticcheck // still sent
	}
	return msgs
}

// progressMessages reports how far through a segment the bot has spoken.
//
// An older client is told nothing: it has no notion of progress within a
// segment, and hears about each word as output of its own instead.
func (o *Observer) progressMessages(fr *frames.AggregatedTextProgressFrame) []Message {
	// Progress through a skipped segment would give away the text the segment
	// was skipped to keep from the client.
	if o.skipsAggregation(fr.TextType) {
		if fr.RemainingText == "" {
			// The skipped segment's last word has been spoken.
			o.skippedSegmentSpoken(fr.SegmentID)
		}
		return nil
	}
	if o.isLegacyClient() || !o.enabled(botOutputOf) {
		return nil
	}
	// Rewritten as one, so the split stays consistent with the text it splits.
	seg := o.transform(BotOutputText{
		Text:        fr.Text,
		TextType:    fr.TextType,
		Accumulated: fr.AccumulatedText,
		Remaining:   fr.RemainingText,
		Progress:    true,
	})

	id, willBeSpoken := fr.SegmentID, true
	// Whether speech is done comes from the frame: a rewrite may empty the
	// text.
	status := SpokenInProgress
	if fr.RemainingText == "" {
		status = SpokenCompleted
	}
	return []Message{BotOutput(BotOutputData{
		Text:         seg.Text,
		OutputType:   fr.TextType,
		SegmentID:    &id,
		WillBeSpoken: &willBeSpoken,
		SpokenStatus: status,
		SpokenProgress: &SpokenProgressData{
			AccumulatedText: seg.Accumulated,
			RemainingText:   seg.Remaining,
		},
		Delivery: fr.Delivery,
		Speaker:  o.botSpeaker(fr.Speaker),
	})}
}

// botSpeaker is the speaker who says a segment's text, for a client that
// knows the speaker of bot output.
func (o *Observer) botSpeaker(speaker *frames.TranscriptionSpeaker) *frames.TranscriptionSpeaker {
	if !o.clientSupportsBotSpeakers() {
		return nil
	}
	return speaker
}

// metricsMessage converts a MetricsFrame into an RTVI metrics message, grouping
// its measurements by kind. A frame can carry several kinds, and measurements
// from more than one processor, so each kind is a list.
func metricsMessage(f *frames.MetricsFrame) Message {
	var d MetricsData
	for _, m := range f.Data {
		p, model := m.MetricsProcessor(), m.MetricsModel()
		switch v := m.(type) {
		case frames.TTFBMetricsData:
			d.TTFB = append(d.TTFB, MetricData{Processor: p, Value: v.Value.Seconds(), Model: model})
		case frames.TTFAMetricsData:
			d.TTFA = append(d.TTFA, TTFAMetricData{
				Processor:      p,
				Model:          model,
				TTFA:           v.TTFA.Seconds(),
				TTFB:           v.TTFB.Seconds(),
				LeadingSilence: v.LeadingSilence.Seconds(),
			})
		case frames.TTFATMetricsData:
			d.TTFAT = append(d.TTFAT, TTFATMetricData{
				Processor:    p,
				Model:        model,
				TTFAT:        v.TTFAT.Seconds(),
				TTFB:         v.TTFB.Seconds(),
				ThinkingTime: v.ThinkingTime.Seconds(),
			})
		case frames.ProcessingMetricsData:
			d.Processing = append(d.Processing, MetricData{Processor: p, Value: v.Value.Seconds(), Model: model})
		case frames.TTSUsageMetricsData:
			d.Characters = append(d.Characters, MetricData{Processor: p, Value: float64(v.Value), Model: model})
		case frames.STTUsageMetricsData:
			d.STTUsage = append(d.STTUsage, STTUsageMetricData{
				Processor: p, Model: model, Value: STTUsageValue{AudioSeconds: v.Value.AudioSeconds},
			})
		case frames.TextAggregationMetricsData:
			d.TextAggregation = append(d.TextAggregation,
				MetricData{Processor: p, Value: v.Value.Seconds(), Model: model})
		case frames.TurnMetricsData:
			d.Turn = append(d.Turn, TurnMetricData{
				Processor:    p,
				Complete:     v.Complete,
				Probability:  v.Probability,
				ProcessingMs: float64(v.E2EProcessing.Microseconds()) / 1000,
			})
		case frames.LLMUsageMetricsData:
			d.Tokens = append(d.Tokens, TokenMetricData{
				PromptTokens:              v.Value.PromptTokens,
				CompletionTokens:          v.Value.CompletionTokens,
				TotalTokens:               v.Value.TotalTokens,
				CacheReadInputTokens:      v.Value.CacheReadTokens,
				CacheCreationInputTokens:  v.Value.CacheCreationTokens,
				ReasoningTokens:           v.Value.ReasoningTokens,
				InputAudioTokens:          v.Value.InputAudioTokens,
				OutputAudioTokens:         v.Value.OutputAudioTokens,
				CacheReadInputAudioTokens: v.Value.CacheReadAudioTokens,
			})
		}
	}
	return Metrics(d)
}

// handleIncoming parses a message received from the client and hands it to the
// message task, which carries it out. Parsing is cheap and stays on the frame path;
// acting on the message does not, because it may have to wait for the pipeline
// to settle.
func (p *Processor) handleIncoming(ctx context.Context, f *frames.InputTransportMessageFrame) error {
	if !isRTVIMessage(f.Message) {
		slog.Warn("ignoring a message that is not an RTVI message", "message", f.Message)
		return nil
	}
	in, err := parseClientMessage(f.Message)
	if err != nil {
		// The label says this was meant for us, so the client is told its
		// message was unreadable rather than left waiting on a reply. The id is
		// part of what could not be read, or is missing, so this is the general
		// error rather than a response to a particular request.
		slog.Warn("invalid RTVI message", "err", err)
		return p.send(ctx, Error("Invalid RTVI transport message: "+err.Error(), false))
	}
	// A transport that knows who sent the message, such as LiveKit, says so on
	// the frame.
	p.mu.Lock()
	queue := p.messageQueue
	p.mu.Unlock()
	if queue == nil {
		// Only a client message arriving before the StartFrame finds no queue,
		// and nothing reaches ProcessFrame before that.
		return nil
	}
	queue.Put(queuedMessage{in: in, userID: f.ParticipantID})
	return nil
}

// handleMessage carries out one client message, sent by userID when the
// transport knows. It runs on the message task, never the frame path.
func (p *Processor) handleMessage(ctx context.Context, in Incoming, userID string) error {
	switch in.Type {
	case TypeClientReady:
		return p.handleClientReady(ctx, in, userID)
	case TypeSendText:
		return p.handleSendText(ctx, in, userID)
	case TypeSendFile:
		return p.handleSendFile(ctx, in)
	case TypeDTMF:
		return p.handleDTMF(ctx, in)
	case TypeDisconnectBot:
		// The client is done. Ending the worker is what stops the pipeline
		// gracefully, letting what is in flight finish rather than cutting it.
		return p.PushFrame(ctx, frames.NewEndWorkerFrame(), processor.Downstream)
	case TypeClientMessage:
		return p.handleClientMessage(ctx, in)
	case TypeFunctionCallResult:
		return p.handleFunctionCallResult(ctx, in)
	case TypeRawAudio:
		d, err := ParseRawAudioData(in.Data)
		if err != nil {
			slog.Warn("invalid RTVI raw-audio", "err", err)
			return p.send(ctx, ErrorResponse(in.ID, "Invalid message: "+err.Error()))
		}
		return p.handleAudioBuffer(ctx, in.ID, []string{d.Base64Audio}, d.SampleRate, d.NumChannels)
	case TypeRawAudioBatch:
		d, err := ParseRawAudioBatchData(in.Data)
		if err != nil {
			slog.Warn("invalid RTVI raw-audio-batch", "err", err)
			return p.send(ctx, ErrorResponse(in.ID, "Invalid message: "+err.Error()))
		}
		return p.handleAudioBuffer(ctx, in.ID, d.Base64AudioBatch, d.SampleRate, d.NumChannels)
	default:
		slog.Warn("unsupported RTVI message type", "type", in.Type)
		return p.send(ctx, ErrorResponse(in.ID, "Unsupported type "+in.Type))
	}
}

// isRTVIMessage reports whether raw carries the RTVI label, and so was meant
// for this processor. Anything else belongs to the transport or another
// protocol sharing the channel, and is not ours to answer or complain about.
func isRTVIMessage(raw []byte) bool {
	var envelope struct {
		Label string `json:"label"`
	}
	return json.Unmarshal(raw, &envelope) == nil && envelope.Label == MessageLabel
}

// handleClientMessage passes a client's own message into the pipeline and
// announces it.
//
// The protocol has no message for whatever the client is asking, so the bot
// answers it: the frame travels downstream to whatever processor knows the
// answer, which pushes a ServerResponseFrame back naming this request. A
// listener attached to EventClientMessage sees the same request, for an answer
// that comes from outside the pipeline.
func (p *Processor) handleClientMessage(ctx context.Context, in Incoming) error {
	d, err := ParseRawClientMessageData(in.Data)
	if err != nil {
		slog.Warn("invalid RTVI client-message", "err", err)
		return p.send(ctx, ErrorResponse(in.ID, "Invalid message: "+err.Error()))
	}
	f := NewClientMessageFrame(in.ID, d.T, d.D)
	if err := p.PushFrame(ctx, f, processor.Downstream); err != nil {
		return err
	}
	p.Events().Call(ctx, EventClientMessage, p, f)
	return nil
}

// handleFunctionCallResult delivers the result of a tool the client ran on the
// bot's behalf.
//
// A call to a function the client runs is reported to the client, which runs
// it and sends the result back here. The result goes downstream to the LLM
// service as a ClientFunctionCallResultFrame, which the service accepts only
// for a call to a function registered with RegisterClientFunction that it is
// still waiting on.
func (p *Processor) handleFunctionCallResult(ctx context.Context, in Incoming) error {
	d, err := ParseFunctionCallResultData(in.Data)
	if err != nil {
		slog.Warn("invalid RTVI llm-function-call-result", "err", err)
		return p.send(ctx, ErrorResponse(in.ID, "Invalid message: "+err.Error()))
	}
	f := frames.NewClientFunctionCallResultFrame(d.ToolCallID, d.ResultText())
	return p.PushFrame(ctx, f, processor.Downstream)
}

// handleAudioBuffer feeds the pipeline the chunks of the user's audio a
// raw-audio or raw-audio-batch message with id carried, which the client
// captured itself: 16-bit PCM, each chunk base64-encoded, in order.
//
// This processor sits at the top of the pipeline, so the frames go downstream to
// the input transport, which runs them through its own processing: a client
// doing its own capture is heard exactly as one streaming a media track is.
//
// Every chunk is decoded before any is pushed, so a batch holding a bad one
// pushes none of its audio, and the client is told its audio was not received.
func (p *Processor) handleAudioBuffer(
	ctx context.Context, id string, chunks []string, sampleRate, numChannels int,
) error {
	audio := make([][]byte, 0, len(chunks))
	for _, chunk := range chunks {
		pcm, err := base64.StdEncoding.DecodeString(chunk)
		if err != nil {
			slog.Warn("error processing an RTVI audio buffer", "err", err)
			return p.send(ctx, ErrorResponse(id, "Exception processing message: "+err.Error()))
		}
		audio = append(audio, pcm)
	}
	for _, pcm := range audio {
		f := frames.NewInputAudioRawFrame(pcm, sampleRate, numChannels)
		if err := p.PushFrame(ctx, f, processor.Downstream); err != nil {
			return err
		}
	}
	return nil
}

// SendServerMessage sends an unprompted message to the client, for a caller
// holding the processor rather than pushing a ServerMessageFrame. It may be
// called from any goroutine.
func (p *Processor) SendServerMessage(ctx context.Context, data any) error {
	return p.sendOnLoop(ctx, ServerMessage(data))
}

// SendServerResponse answers a client message. It may be called from any
// goroutine.
func (p *Processor) SendServerResponse(ctx context.Context, msg *ClientMessageFrame, data any) error {
	return p.sendOnLoop(ctx, ServerResponse(msg.MsgID, msg.Type, data))
}

// SendErrorResponse refuses a client message, giving reason. It may be called
// from any goroutine.
func (p *Processor) SendErrorResponse(ctx context.Context, msg *ClientMessageFrame, reason string) error {
	return p.sendOnLoop(ctx, ErrorResponse(msg.MsgID, reason))
}

// sendOnLoop is send for a caller that may not be a task of the session: an
// application answering from a handler or a goroutine of its own. The message
// is pushed as one step of the session's loop, like a frame any of its
// processors pushes.
func (p *Processor) sendOnLoop(ctx context.Context, msg Message) error {
	var err error
	p.EventLoop().Run(func() { err = p.send(ctx, msg) })
	return err
}

// handleClientReady completes the handshake.
//
// The version the client declares settles what the session speaks. A client of
// this protocol generation is answered with this implementation's version; one
// of the older generation is answered with its own, so it stays on the paths it
// understands rather than being pushed onto ones it has no code for. Any other
// version is told it is incompatible, and the session goes ahead anyway: the
// client is better placed to decide whether to carry on than the bot is to hang
// up on it.
//
// Whatever the version says, the client is ready, so the input transport is
// asked to start streaming audio. A transport configured to hold it back until
// now (see transport.Params.AudioInStreamOnStart) opens its source here; one
// that was already streaming does nothing.
//
// userID is who sent it, when the transport knows.
func (p *Processor) handleClientReady(ctx context.Context, in Incoming, userID string) error {
	// Data that cannot be read leaves the version unknown, which is what the
	// client is told below.
	d, err := ParseClientReadyData(in.Data)
	if err != nil {
		d = ClientReadyData{About: AboutClientData{Library: unknownLibrary}}
	}
	slog.Debug("RTVI client-ready", "id", in.ID, "version", d.Version, "client", d.About.Library)

	// Only a version that reads as three numbers replaces the one negotiated
	// before: an unknown or unreadable one leaves it as it was.
	version, parsed, complaint := p.negotiate(d.Version)
	if parsed {
		p.mu.Lock()
		p.clientVersion = version
		p.mu.Unlock()
	}

	if complaint != "" {
		slog.Warn("RTVI client version", "err", complaint)
		if err := p.send(ctx, ErrorResponse(in.ID, complaint)); err != nil {
			return err
		}
	}
	if err := p.PushFrame(ctx, frames.NewInputTransportStartAudioStreamingFrame(),
		processor.Downstream); err != nil {
		return err
	}
	p.mu.Lock()
	p.clientReadyID = in.ID
	p.clientID = userID
	p.mu.Unlock()
	return p.SetClientReady(ctx)
}

// SetClientReady marks the client ready and fires EventClientReady.
func (p *Processor) SetClientReady(ctx context.Context) error {
	slog.Debug("RTVI client is ready", "processor", p.Name())
	p.mu.Lock()
	p.clientReady = true
	p.mu.Unlock()
	p.Events().Call(ctx, EventClientReady, p)
	return nil
}

// SetBotReady marks the bot ready and sends the bot-ready, answering the
// client's client-ready. about describes the bot with whatever keys it cares to
// send; an empty one describes it as this library and its version. It may be
// called from any goroutine.
func (p *Processor) SetBotReady(ctx context.Context, about map[string]any) error {
	p.mu.Lock()
	id, version := p.clientReadyID, p.clientVersion
	p.mu.Unlock()
	return p.sendOnLoop(ctx, botReady(id, p.botReadyVersion(version), about, p.capabilities()))
}

// InterruptBot interrupts the bot, as BroadcastInterruption does. It may be
// called from any goroutine.
func (p *Processor) InterruptBot(ctx context.Context) error {
	var err error
	p.EventLoop().Run(func() { err = p.BroadcastInterruption(ctx) })
	return err
}

// SendError sends the client an error message. It may be called from any
// goroutine.
func (p *Processor) SendError(ctx context.Context, reason string) error {
	return p.sendOnLoop(ctx, Error(reason, false))
}

// PushTransportMessage sends message to the client as it is. It may be called
// from any goroutine.
func (p *Processor) PushTransportMessage(ctx context.Context, message any) error {
	var err error
	p.EventLoop().Run(func() {
		err = p.PushFrame(ctx, frames.NewOutputTransportMessageUrgentFrame(message), processor.Downstream)
	})
	return err
}

// HandleMessage hands a client message to the message task, as one received
// from the client would be. userID is who sent it, empty when unknown.
func (p *Processor) HandleMessage(in Incoming, userID string) {
	p.mu.Lock()
	queue := p.messageQueue
	p.mu.Unlock()
	if queue != nil {
		queue.Put(queuedMessage{in: in, userID: userID})
	}
}

// capabilities is what the bot does, as the pipeline it runs in reports it, or
// nil outside one.
func (p *Processor) capabilities() *capabilities.BotCapabilities {
	running := p.PipelineWorker()
	if running == nil {
		return nil
	}
	caps := running.Capabilities()
	return &caps
}

// negotiate reads the version a client declared, returning it parsed and the
// complaint to send back, which is empty when there is nothing to complain
// about. An unreadable or absent version leaves the parsed version at zero,
// which is no generation at all and so takes the bot-ready's own version.
func (p *Processor) negotiate(declared string) (version [3]int, parsed bool, complaint string) {
	const mayNotWork = " Compatibility issues may occur."
	if declared == "" {
		return [3]int{}, false, "Client version unknown." + mayNotWork
	}
	version, ok := parseProtocolVersion(declared)
	if !ok {
		return [3]int{}, false, "Invalid client version format (" + declared + ")." + mayNotWork
	}
	switch version[0] {
	case protocolMajor(), LegacySupportedMajor:
		return version, true, ""
	default:
		return version, true, "RTVI version " + declared + " is not compatible with server protocol " +
			ProtocolVersion + "." + mayNotWork
	}
}

// botReadyVersion is the version the bot-ready declares. A client of the older
// generation is told its own version back: this implementation would otherwise
// advertise a generation whose paths the client does not have, and the two would
// disagree about what the wire carries.
func (p *Processor) botReadyVersion(client [3]int) string {
	if client[0] == LegacySupportedMajor {
		return formatProtocolVersion(client)
	}
	return ProtocolVersion
}

// ClientVersion is the protocol version the client declared, as major, minor and
// patch. It is all zeros until a client-ready arrives, and again once that client
// disconnects.
func (p *Processor) ClientVersion() [3]int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.clientVersion
}

// ClientReady reports whether the client has sent its client-ready message, and
// has not disconnected since.
func (p *Processor) ClientReady() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.clientReady
}

// handleSendText injects a text user turn. The processor sits at the top of the
// pipeline, so the injected frames are pushed downstream to reach the context
// aggregator: the append adds the user message to the shared context, and,
// unless the client opted out, the run makes the LLM respond immediately,
// bypassing the VAD/turn-taking gating that governs spoken turns.
//
// Running immediately also cuts the bot off mid-answer, which is what makes it a
// barge-in the client typed rather than spoke.
//
// The append is followed by a SendTextFrame, sent by userID when the transport
// knows, which the Observer acknowledges to the client as a user-input message.
//
// A turn the client asked not to be spoken is bracketed by the output
// configuration it wants and the one that was in effect before it, so the
// setting applies to this turn alone. The three travel one behind the other in
// the same direction, which is what keeps the restore from overtaking the turn
// it closes.
func (p *Processor) handleSendText(ctx context.Context, in Incoming, userID string) error {
	d, err := ParseSendTextData(in.Data)
	if err != nil {
		slog.Warn("invalid RTVI send-text", "err", err)
		return p.send(ctx, ErrorResponse(in.ID, "Invalid message: "+err.Error()))
	}
	if d.RunImmediately() {
		if err := p.interruptAndSettle(ctx); err != nil {
			return err
		}
	}

	p.mu.Lock()
	current := p.llmSkipTTS
	p.mu.Unlock()
	skip := !d.AudioResponse()
	toggle := current != skip
	if toggle {
		if err := p.PushFrame(ctx, frames.NewLLMConfigureOutputFrame(skip), processor.Downstream); err != nil {
			return err
		}
	}

	appendMsg := frames.NewLLMMessagesAppendFrame([]frames.Message{{Role: frames.RoleUser, Text: d.Content}})
	appendMsg.RunLLM = d.RunImmediately()
	if err := p.PushFrame(ctx, appendMsg, processor.Downstream); err != nil {
		return err
	}
	if err := p.PushFrame(ctx, NewSendTextFrame(in.ID, d.Content, userID), processor.Downstream); err != nil {
		return err
	}
	if toggle {
		return p.PushFrame(ctx, frames.NewLLMConfigureOutputFrame(current), processor.Downstream)
	}
	return nil
}

// handleSendFile puts a file the client sent into the conversation. It only
// validates and frames it: a URL is passed on unresolved, and whether the
// provider fetches it itself or is given its content is decided when the
// conversation is sent. An image sent as bytes travels as an image, anything
// else as a file.
//
// Like a send-text, a file the client wants answered interrupts the bot, and
// one it wants answered in text only is bracketed by the output configuration
// it wants and the one in effect before it.
func (p *Processor) handleSendFile(ctx context.Context, in Incoming) error {
	d, err := ParseSendFileData(in.Data)
	if err != nil {
		slog.Warn("invalid RTVI send-file", "err", err)
		return p.send(ctx, ErrorResponse(in.ID, "Invalid message: "+err.Error()))
	}
	slog.DebugContext(ctx, "handling a file from RTVI", "format", d.File.Format, "type", d.File.Source.Type)
	// Bytes that do not decode are a failure to carry the message out, not an
	// invalid message: the message task answers it.
	fileFrame, err := sentFileFrame(d)
	if err != nil {
		return err
	}

	// Unlike a send-text, nothing is appended to the context here, so there is
	// no commit to wait for: the bot is interrupted and the file follows.
	if d.RunImmediately() {
		if err := p.BroadcastInterruption(ctx); err != nil {
			return err
		}
	}

	p.mu.Lock()
	current := p.llmSkipTTS
	p.mu.Unlock()
	skip := !d.AudioResponse()
	toggle := current != skip
	if toggle {
		if err := p.PushFrame(ctx, frames.NewLLMConfigureOutputFrame(skip), processor.Downstream); err != nil {
			return err
		}
	}
	if err := p.PushFrame(ctx, fileFrame, processor.Downstream); err != nil {
		return err
	}
	if toggle {
		return p.PushFrame(ctx, frames.NewLLMConfigureOutputFrame(current), processor.Downstream)
	}
	return nil
}

// sentFileFrame is the frame carrying a sent file: an image sent as bytes
// travels decoded, as an image, and anything else as a file.
func sentFileFrame(d SendFileData) (frames.Frame, error) {
	src, runLLM := d.File.Source, d.RunImmediately()
	if src.Bytes == nil {
		return userFileFrame(d, *src.URL, frames.FileSourceURL, runLLM), nil
	}
	source := *src.Bytes
	// Bytes are raw base64, but a client may send a whole data URL.
	if !strings.HasPrefix(source, "data:") {
		source = "data:" + d.File.Format + ";base64," + source
	}
	if !strings.HasPrefix(d.File.Format, "image/") {
		return userFileFrame(d, source, frames.FileSourceBytes, runLLM), nil
	}
	_, encoded, ok := strings.Cut(source, "base64,")
	if !ok {
		return nil, errNoBase64
	}
	// Decoded leniently, as base64.b64decode does: a line break or a space in
	// the bytes is skipped.
	image, err := pytext.B64Decode(encoded)
	if err != nil {
		return nil, err
	}
	f := frames.NewUserImageRawFrame("", image, derefInt(src.Width), derefInt(src.Height), d.File.Format)
	f.Text = d.Content
	f.AppendToContext = true
	f.RunLLM = &runLLM
	return f, nil
}

// userFileFrame is the frame carrying a sent file that is not an image sent as
// bytes.
func userFileFrame(d SendFileData, source string, typ frames.FileSourceType, runLLM bool) *frames.UserFileRawFrame {
	name := ""
	if d.File.Name != nil {
		name = *d.File.Name
	}
	f := frames.NewUserFileRawFrame("", source, typ, name, d.File.Format)
	f.Text = d.Content
	f.AppendToContext = true
	f.RunLLM = &runLLM
	if d.Options != nil {
		f.CustomOptions = d.Options.CustomOptions
	}
	return f
}

// derefInt is the value n points at, or 0.
func derefInt(n *int) int {
	if n == nil {
		return 0
	}
	return *n
}

// handleDTMF injects the keys the client pressed, one frame each. A
// DTMFAggregator in the pipeline accumulates them and flushes, on its
// terminator key or its idle timeout, into a transcription the bot reacts to:
// the same path a telephony caller's keypress takes.
//
// The keys go downstream, like the user message a send-text appends, because
// this processor sits at the top of the pipeline. A keypress is user input
// arriving from the client, so it travels the way the rest of it does, reaching
// the input transport and the DTMF handling behind it.
func (p *Processor) handleDTMF(ctx context.Context, in Incoming) error {
	// Validated whole before any key is pushed, so a batch holding a bad key
	// pushes none of them.
	d, err := ParseDTMFData(in.Data)
	if err != nil {
		slog.Warn("invalid RTVI dtmf", "err", err)
		return p.send(ctx, ErrorResponse(in.ID, "Invalid message: "+err.Error()))
	}
	for _, button := range d.Buttons {
		if err := p.PushFrame(ctx, frames.NewInputDTMFFrame(frames.KeypadEntry(button)), processor.Downstream); err != nil {
			return err
		}
	}
	return nil
}

// interruptAndSettle cuts off whatever the bot is saying, then waits for the
// pipeline to drain.
//
// The wait is the point. An interruption commits the in-progress assistant
// response into the context, and draining guarantees that lands before the new
// user message is appended and run. Without it the append can overtake the
// commit, and the model, seeing the new message ahead of what it was already
// saying, carries on with the turn it was interrupted out of.
//
// The wait is bounded by the flush itself, which gives up once the pipeline has
// gone quiet without the probe coming back: a processor that swallows it would
// otherwise stop the client being able to say anything at all. On giving up the
// turn goes ahead without the guarantee, which is what the client asked for,
// rather than nothing happening. A pipeline that is still working keeps the wait
// alive however long it takes.
func (p *Processor) interruptAndSettle(ctx context.Context) error {
	if err := p.BroadcastInterruption(ctx); err != nil {
		return err
	}
	if err := p.FlushPipeline(ctx); err != nil {
		slog.Warn("RTVI pipeline flush did not settle", "err", err)
	}
	return nil
}

// send pushes an RTVI message toward the output transport.
func (p *Processor) send(ctx context.Context, msg Message) error {
	return p.PushFrame(ctx, frames.NewOutputTransportMessageUrgentFrame(msg), processor.Downstream)
}
