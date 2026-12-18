package rtvi

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/gojargo/jargo/audio/loudness"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
)

// Observer reports pipeline events to an RTVI client. It watches every frame
// handed between processors and turns the ones a client cares about into RTVI
// messages, which it hands to a Processor to send.
//
// Only outgoing events come from here. Messages arriving from the client are
// handled by the Processor, which also carries out the handshake.
//
// Watching rather than sitting in the pipeline is what lets a client be told
// about frames that never travel the whole chain, and lets an event be reported
// from where the frame actually is: text pushed by the LLM is seen at the LLM,
// whether or not anything downstream forwards it.
type Observer struct {
	sink *Processor

	// outputMu guards the bot's output state below. A segment is reported when
	// the bot starts speaking, which is a different frame from the one carrying
	// the text, so the two can arrive from different goroutines.
	outputMu sync.Mutex
	// botSpeaking is whether the bot's audio is currently playing. A segment
	// arriving before it starts is held rather than reported, because a client
	// told about text the caller cannot yet hear would run ahead of the audio.
	botSpeaking bool
	// queuedSegments are the segments waiting for the bot to start speaking.
	queuedSegments []segment
	// skippedSegmentIDs are the skipped segments whose spoken text may still
	// come: the words a segment is spoken in carry their own text type,
	// so they are recognized as part of a skipped segment by its id instead.
	skippedSegmentIDs map[uint64]struct{}
	// skippedSegmentsInterrupted is whether an interruption cut off the skipped
	// segments still remembered.
	skippedSegmentsInterrupted bool

	// paramsMu guards params, which a ConfigureObserverFrame rewrites while the
	// pipeline is running.
	paramsMu sync.Mutex
	params   ObserverParams
	// ignoredSources are the processors whose frames the observer passes over:
	// a set of its own, started from params.IgnoredSources, so adding or
	// removing one changes this observer alone.
	ignoredSources map[processor.Processor]struct{}

	// systemLogsMu guards systemLogs, the sink sending the process's log to
	// the client while SystemLogsEnabled is on, until Cleanup removes it.
	systemLogsMu sync.Mutex
	systemLogs   *systemLogSink

	// transformMu guards the rewrites below, which can be registered and
	// removed while the pipeline runs.
	transformMu sync.Mutex
	transforms  []registeredTransform
	nextTransID TransformID

	// transcriptMu guards the bot transcription below, which is assembled from
	// the model's text as it streams.
	transcriptMu sync.Mutex
	// botTranscription is the model's text gathered since the last sentence
	// went out. It feeds the superseded bot-transcription messages.
	botTranscription string

	// levelMu guards the volume tracking below. Audio for the two sides arrives
	// from different processors, so on different goroutines.
	levelMu      sync.Mutex
	userVolume   loudness.Tracker
	botVolume    loudness.Tracker
	lastUserSent time.Time
	lastBotSent  time.Time

	// perceptionMu guards the perception tracking below. Transcriptions are
	// pushed by the STT and passed along by every processor after it, each on
	// its own goroutine.
	perceptionMu sync.Mutex
	// perceivers are the processors that read how the user spoke, known from
	// their PerceptionMetadataFrame, and unreadTranscriptions the
	// transcriptions pushed to one that it has not read yet. See
	// transcriptionRead.
	perceivers           map[processor.Processor]struct{}
	unreadTranscriptions map[uint64]struct{}
}

// BotOutputText is one segment of the bot's output as the client will see it.
//
// Accumulated and Remaining split Text at the word being spoken now, and are
// set only when the segment is being reported as progress through playback,
// which Progress says. A rewrite for a progress report is given all three, so
// it can keep the split consistent with the text it produces rather than
// rewriting each part on its own and hoping they still line up.
type BotOutputText struct {
	// Text is the whole segment.
	Text string
	// TextType is the unit the text stands for.
	TextType frames.TextType
	// Accumulated is what has been spoken so far, the current word included.
	Accumulated string
	// Remaining is what has not been spoken yet.
	Remaining string
	// Progress reports whether this is a report of progress through a segment
	// rather than the segment itself.
	Progress bool
}

// BotOutputTransform rewrites one segment of the bot's output on its way to the
// client, for a bot whose text needs shaping before anyone reads it: expanding
// an abbreviation, translating, redacting.
//
// It returns the segment rewritten. On a progress report it may rewrite the
// split too; a part it leaves nil keeps the value the rewrite was given, so a
// transform that only rewrites the whole text does not have to split it again.
type BotOutputTransform func(seg BotOutputText) BotOutputTransformResult

// BotOutputTransformResult is a segment of the bot's output, rewritten.
type BotOutputTransformResult struct {
	// Text is the whole segment, rewritten.
	Text string
	// Accumulated and Remaining are the split rewritten, read on a progress
	// report only. Nil keeps the part as the rewrite was given it; an empty
	// string is the part emptied, a redacted word say, and is sent empty.
	Accumulated *string
	Remaining   *string
}

// BotOutputTransformer is one rewrite and the text type it applies to.
type BotOutputTransformer struct {
	// TextType is the text type this rewrite applies to. frames.AnyTextType
	// applies it to every type.
	TextType frames.TextType
	// Transform rewrites the segment.
	Transform BotOutputTransform
}

// TransformID identifies a registered rewrite, for removing it again.
type TransformID uint64

// FunctionCallReportLevel is how much of a tool call is exposed in the RTVI
// function-call events. A call's name and its arguments can carry information a
// client has no business seeing, so what is reported is a per-function setting
// rather than a fixed payload.
type FunctionCallReportLevel string

// The report levels, in increasing order of disclosure.
const (
	// ReportDisabled emits no function-call event at all for the call.
	ReportDisabled FunctionCallReportLevel = "disabled"
	// ReportNone emits the event with the tool call id only. This is the default:
	// a client learns that a call is running, and nothing more.
	ReportNone FunctionCallReportLevel = "none"
	// ReportName adds the function's name, still without arguments or result.
	ReportName FunctionCallReportLevel = "name"
	// ReportArguments adds the function's name and its arguments, still without
	// the result.
	ReportArguments FunctionCallReportLevel = "arguments"
	// ReportFull adds the function's name, its arguments and its result.
	ReportFull FunctionCallReportLevel = "full"
)

// ObserverParams configures what an Observer reports.
//
// The categories a client normally wants are on unless they are turned off, so
// their fields are pointers: nil means on, and only an explicit false suppresses
// them. The ones that would flood a client that has not asked for them are off
// unless turned on, and are plain bools.
type ObserverParams struct {
	// FunctionCallReportLevel maps a function name to the level of detail its
	// events carry. The "*" key sets the level for functions not listed; when it
	// is absent too, ReportNone applies.
	FunctionCallReportLevel map[string]FunctionCallReportLevel
	// BotOutputEnabled reports what the bot is saying, segment by segment, and
	// how far through each one it has spoken. It is what a client renders as the
	// bot's side of the conversation. Nil leaves it on.
	BotOutputEnabled *bool
	// BotLLMEnabled reports what the model produced: the brackets around a
	// response and the text inside it. Of these, bot-llm-text is on its way
	// out, replaced by llm-raw-text (LLMRawTextEnabled); this flag stays for
	// bot-llm-started and bot-llm-stopped. Nil leaves it on.
	BotLLMEnabled *bool
	// BotTTSEnabled reports what the voice is doing: the brackets around a
	// synthesis and the text as it is spoken. Of these, bot-tts-text is on its
	// way out, replaced by tts-raw-text (TTSRawTextEnabled); this flag stays
	// for bot-tts-started and bot-tts-stopped. Nil leaves it on.
	BotTTSEnabled *bool
	// BotSpeakingEnabled reports when the bot's audio starts and stops playing,
	// and when it was cut off. Nil leaves it on.
	BotSpeakingEnabled *bool
	// UserSpeakingEnabled reports the user's turn starting and ending. This is
	// the turn as the pipeline settled it, which a strategy may gate or defer;
	// VADUserSpeakingEnabled is the raw signal behind it. Nil leaves it on.
	UserSpeakingEnabled *bool
	// UserTranscriptionEnabled reports what the user said, both the interim
	// guesses and the final transcript. Nil leaves it on.
	//
	// Deprecated: it only turns off user-transcription, which is deprecated in
	// favor of user-input and stt-raw-text. There is no replacement.
	UserTranscriptionEnabled *bool
	// UserInputEnabled reports what the user said or typed: transcriptions,
	// interim ones included, backchannels, and the text the client sent. Nil
	// leaves it on.
	UserInputEnabled *bool
	// UserLLMEnabled reports the user's message as the model is about to read
	// it, which is what was actually put to the model rather than what the
	// transcription service heard. Nil leaves it on.
	UserLLMEnabled *bool
	// UserMuteEnabled reports the user's input being suppressed and released
	// again, so a client can show that it is not being listened to. Nil leaves
	// it on.
	UserMuteEnabled *bool
	// MetricsEnabled reports the timings and usage the pipeline measures. Nil
	// leaves it on.
	MetricsEnabled *bool
	// BotOutputTransforms rewrite the bot's output on its way to the client,
	// each registered against the text type it applies to. They run in
	// the order given, each seeing what the last produced. More can be added and
	// removed while the pipeline runs with AddBotOutputTransformer and
	// RemoveBotOutputTransformer.
	BotOutputTransforms []BotOutputTransformer
	// SkipTextTypes are the text types not reported as bot output
	// or spoken text, and neither are the words a skipped segment is spoken in
	// or the progress through it. Text of type backchannel is only sent to
	// clients of protocol 2.2.0 or later, and expression sounds and pauses
	// (expression_sound, expression_pause) to clients of 2.3.0 or later; add a
	// type here to keep it from every client. It keeps a unit the bot produces but should not show from
	// the client's view, a pattern-matched block carrying something private
	// being the case for it. A client can still be told about it through the
	// model's own text, so turn BotLLMEnabled off alongside this when that is
	// what the list is for.
	SkipTextTypes []frames.TextType
	// IgnoredSources are processors whose frames the observer says nothing
	// about. It keeps a secondary branch of the pipeline out of the client's
	// view: an evaluation model answering alongside the real one has a whole
	// conversation of its own, and none of it is for the client to see. Sources
	// can be added and removed while the pipeline runs with AddIgnoredSource and
	// RemoveIgnoredSource.
	IgnoredSources []processor.Processor
	// VADUserSpeakingEnabled reports the raw VAD speaking signal as well as the
	// turn-level one. The two differ whenever a turn strategy gates or defers a
	// turn, which is what makes the raw signal useful as a timing anchor. Off by
	// default, because a client wants turns rather than the signal behind them.
	VADUserSpeakingEnabled bool
	// BotLLMMarkerEnabled reports the sideband markers the bot's LLM emits, such
	// as the turn-completion markers, with the raw text of the response behind
	// each. Off by default: it is meant for judging how well a model follows the
	// protocol it was given, not for a client, and the raw text it carries is
	// what the model said before anything was held back.
	BotLLMMarkerEnabled bool
	// UserAudioLevelEnabled reports how loud the user is, for a client drawing a
	// speaking meter. Off by default: it is a message every AudioLevelPeriod for
	// as long as the call lasts, which a client that draws nothing does not want.
	UserAudioLevelEnabled bool
	// BotAudioLevelEnabled reports how loud the bot is. Off by default, for the
	// same reason.
	BotAudioLevelEnabled bool
	// STTRawTextEnabled reports each transcription, interim ones included, as
	// the STT produced it. Only sent to clients of protocol 2.2.0 or later. Off
	// by default.
	STTRawTextEnabled bool
	// LLMRawTextEnabled reports each chunk of text the LLM streams. Only sent to
	// clients of protocol 2.2.0 or later. Off by default.
	LLMRawTextEnabled bool
	// TTSRawTextEnabled reports the text the TTS speaks, as it is spoken, and
	// leaves out the same text types as bot output. Only sent to clients of
	// protocol 2.2.0 or later. Off by default.
	TTSRawTextEnabled bool
	// SystemLogsEnabled sends the server's log to the client, each record
	// logged anywhere in the process at debug level and above as a system-log
	// message, from when the observer is built until its Cleanup. Off by
	// default: the log is the whole process's, not this session's alone.
	SystemLogsEnabled bool
	// AudioLevelPeriod is how often an audio level is reported while it is
	// enabled. Nil uses 150 ms, and zero reports every audio frame. Audio
	// arrives far more often than a meter can usefully be redrawn, and measuring
	// loudness is not free, so the level is reported on a period by default.
	AudioLevelPeriod *time.Duration
}

// defaultAudioLevelPeriod is how often an audio level is reported when
// AudioLevelPeriod is unset.
const defaultAudioLevelPeriod = 150 * time.Millisecond

// audioLevelPeriod is the configured reporting period, or the default.
func (p ObserverParams) audioLevelPeriod() time.Duration {
	if p.AudioLevelPeriod == nil {
		return defaultAudioLevelPeriod
	}
	return max(*p.AudioLevelPeriod, 0)
}

// DefaultObserverParams is the configuration NewObserver uses: function-call
// events carry the tool call id alone.
func DefaultObserverParams() ObserverParams {
	return ObserverParams{
		FunctionCallReportLevel: map[string]FunctionCallReportLevel{"*": ReportNone},
		AudioLevelPeriod:        new(defaultAudioLevelPeriod),
	}
}

// NewObserver builds an observer that sends through sink, with the default
// parameters. Use NewObserverWithParams to report more of a tool call than its
// id.
func NewObserver(sink *Processor) *Observer {
	return NewObserverWithParams(sink, DefaultObserverParams())
}

// NewObserverWithParams builds an observer that sends through sink and reports
// what params allows.
func NewObserverWithParams(sink *Processor, params ObserverParams) *Observer {
	o := &Observer{
		sink:           sink,
		params:         params,
		ignoredSources: make(map[processor.Processor]struct{}, len(params.IgnoredSources)),
	}
	for _, source := range params.IgnoredSources {
		o.ignoredSources[source] = struct{}{}
	}
	for _, t := range params.BotOutputTransforms {
		o.AddBotOutputTransformer(t)
	}
	if params.SystemLogsEnabled {
		o.systemLogs = addSystemLogSink(o.send)
	}
	return o
}

// Cleanup removes the observer's system-log sink, if it added one. It can run
// more than once: an observer removed from a worker and added back is cleaned
// up on removal and again when the worker stops.
func (o *Observer) Cleanup(context.Context) error {
	o.systemLogsMu.Lock()
	s := o.systemLogs
	o.systemLogs = nil
	o.systemLogsMu.Unlock()
	if s != nil {
		removeSystemLogSink(s)
	}
	return nil
}

// ObserverFactory builds the observer that sends through sink and reports what
// params allows. A service that tells the client about frames of its own builds
// an observer that embeds *Observer and handles them on top.
type ObserverFactory func(sink *Processor, params ObserverParams) processor.Observer

// SetObserverFactory sets how CreateObserver builds the observer that goes with
// the processor; nil builds an *Observer.
func (p *Processor) SetObserverFactory(f ObserverFactory) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.newObserver = f
}

// CreateObserver builds a new observer that sends through p and reports what
// params allows. A pipeline worker adding RTVI builds the observer that goes
// with the processor this way.
func (p *Processor) CreateObserver(params ObserverParams) processor.Observer {
	p.mu.Lock()
	create := p.newObserver
	p.mu.Unlock()
	if create != nil {
		return create(p, params)
	}
	return NewObserverWithParams(p, params)
}

// IsObserver reports whether o is an RTVI observer: an *Observer, or an
// observer that embeds one.
func IsObserver(o processor.Observer) bool {
	_, ok := o.(interface{ rtviObserver() })
	return ok
}

// rtviObserver marks an RTVI observer, for IsObserver.
func (*Observer) rtviObserver() {}

// registeredTransform is one rewrite with the id that removes it again.
type registeredTransform struct {
	id TransformID
	BotOutputTransformer
}

// AddBotOutputTransformer registers a rewrite applied to the bot's output
// before it reaches the client, and returns the id that removes it again. It
// runs after any already registered.
func (o *Observer) AddBotOutputTransformer(t BotOutputTransformer) TransformID {
	o.transformMu.Lock()
	defer o.transformMu.Unlock()
	o.nextTransID++
	o.transforms = append(o.transforms, registeredTransform{id: o.nextTransID, BotOutputTransformer: t})
	return o.nextTransID
}

// RemoveBotOutputTransformer undoes an AddBotOutputTransformer. Removing one
// that is not registered does nothing.
func (o *Observer) RemoveBotOutputTransformer(id TransformID) {
	o.transformMu.Lock()
	defer o.transformMu.Unlock()
	o.transforms = slices.DeleteFunc(o.transforms,
		func(t registeredTransform) bool { return t.id == id })
}

// transform applies every rewrite registered for the segment's text type,
// in the order they were registered, each seeing what the last produced.
func (o *Observer) transform(seg BotOutputText) BotOutputText {
	o.transformMu.Lock()
	registered := slices.Clone(o.transforms)
	o.transformMu.Unlock()

	for _, t := range registered {
		if t.TextType != seg.TextType && t.TextType != frames.AnyTextType {
			continue
		}
		out := t.Transform(seg)
		seg.Text = out.Text
		// A rewrite that only reshaped the whole text leaves the split alone
		// rather than having to work it out again.
		if seg.Progress {
			if out.Accumulated != nil {
				seg.Accumulated = *out.Accumulated
			}
			if out.Remaining != nil {
				seg.Remaining = *out.Remaining
			}
		}
	}
	return seg
}

// OnPushFrame implements processor.Observer. The observer is told about every
// push of a frame, and handles a frame on its first push, except the bot's
// output, which it handles once that has gone through the output transport.
func (o *Observer) OnPushFrame(data processor.FramePushed) {
	f, dir := data.Frame, data.Direction
	// Frames from explicitly ignored sources are always skipped. A frame leaving
	// such a branch is pushed on again by the pipeline around it, and that later
	// push is not its first, so it is skipped too.
	if o.ignores(data.Source) {
		return
	}
	// A broadcast frame is pushed both ways; report only the downstream copy so
	// the client is not told twice.
	if _, broadcast := f.Base().BroadcastSiblingID(); broadcast && dir != processor.Downstream {
		return
	}
	// Audio frames are the bulk of what a pipeline pushes, and they are only
	// handled when audio levels are reported.
	if _, audio := f.(frames.AudioFrame); audio && !o.audioLevelsEnabled() {
		return
	}
	if o.handledAsPerceived(data) {
		return
	}
	// A frame is handled the first time it is pushed, except transcriptions
	// (above) and a segment of the bot's output, which is handled once it has
	// gone through the output transport: only the copy coming out of playback
	// carries the timing of what the caller is hearing.
	if awaitsPlayback(f) {
		if !playsOutput(data.Source) {
			return
		}
	} else if !data.FirstPush {
		return
	}
	if cfg, ok := f.(*ConfigureObserverFrame); ok {
		o.applyConfig(cfg)
		return
	}
	for _, msg := range o.messagesFor(f) {
		o.send(msg)
	}
}

// handledAsPerceived records a perceiver as its metadata goes by, and reports a
// transcription once it has been read, rather than on its first push. It
// reports whether the push was a transcription's, which it has handled.
func (o *Observer) handledAsPerceived(data processor.FramePushed) bool {
	switch data.Frame.(type) {
	case *frames.PerceptionMetadataFrame:
		if data.FirstPush {
			o.addPerceiver(data.Source)
		}
	case *frames.TranscriptionFrame, *frames.InterimTranscriptionFrame:
		if o.transcriptionRead(data.Frame, data) {
			for _, msg := range o.messagesFor(data.Frame) {
				o.send(msg)
			}
		}
		return true
	}
	return false
}

// addPerceiver records a processor that reads how the user spoke.
func (o *Observer) addPerceiver(p processor.Processor) {
	o.perceptionMu.Lock()
	defer o.perceptionMu.Unlock()
	if o.perceivers == nil {
		o.perceivers = make(map[processor.Processor]struct{})
	}
	o.perceivers[p] = struct{}{}
}

// transcriptionRead reports whether a push of a transcription is the one to
// report it on: once every perceiver it is pushed to has read it.
//
// A processor after the STT that perceives how the user spoke sets the reading
// on the transcription it passes along. Reported on the STT's push, the
// user-input message would go out before that processor had read it, without
// its perception. So a transcription pushed to a perceiver waits until it is
// pushed on to a processor that is not one.
func (o *Observer) transcriptionRead(f frames.Frame, data processor.FramePushed) bool {
	o.perceptionMu.Lock()
	defer o.perceptionMu.Unlock()
	if _, ok := o.perceivers[data.Destination]; ok && data.Destination != nil {
		if data.FirstPush {
			if o.unreadTranscriptions == nil {
				o.unreadTranscriptions = make(map[uint64]struct{})
			}
			o.unreadTranscriptions[f.ID()] = struct{}{}
		}
		return false
	}
	if _, ok := o.unreadTranscriptions[f.ID()]; ok {
		delete(o.unreadTranscriptions, f.ID())
		return true
	}
	return data.FirstPush
}

// applyConfig applies a runtime reconfiguration, leaving unset fields alone.
func (o *Observer) applyConfig(f *ConfigureObserverFrame) {
	o.paramsMu.Lock()
	if f.FunctionCallReportLevel != nil {
		o.params.FunctionCallReportLevel = f.FunctionCallReportLevel
	}
	if f.VADUserSpeakingEnabled != nil {
		o.params.VADUserSpeakingEnabled = *f.VADUserSpeakingEnabled
	}
	if f.BotLLMMarkerEnabled != nil {
		o.params.BotLLMMarkerEnabled = *f.BotLLMMarkerEnabled
	}
	o.paramsMu.Unlock()
	slog.Debug("RTVI observer reconfigured",
		"function_call_report_level", f.FunctionCallReportLevel,
		"vad_user_speaking", f.VADUserSpeakingEnabled,
		"bot_llm_marker", f.BotLLMMarkerEnabled)
}

// audioLevelMessageFor feeds the audio to the rolling window for its side of the
// conversation and reports the level when one is due.
//
// Every frame feeds the window, but the window is only measured when a level is
// due to be sent: audio arrives far more often than a meter can be redrawn, and
// measuring loudness costs a few hundred microseconds. The second result reports
// whether the frame was audio at all, so the dispatch can stop looking.
func (o *Observer) audioLevelMessageFor(f frames.Frame) (Message, bool, bool) {
	var (
		audio    frames.AudioRawData
		tracker  *loudness.Tracker
		lastSent *time.Time
		enabled  bool
		build    func(float64) Message
	)

	o.paramsMu.Lock()
	params := o.params
	o.paramsMu.Unlock()

	switch fr := f.(type) {
	case frames.InputAudioFrame:
		audio, enabled, build = *fr.AudioData(), params.UserAudioLevelEnabled, UserAudioLevel
		tracker, lastSent = &o.userVolume, &o.lastUserSent
	case *frames.TTSAudioRawFrame:
		audio, enabled, build = fr.AudioRawData, params.BotAudioLevelEnabled, BotAudioLevel
		tracker, lastSent = &o.botVolume, &o.lastBotSent
	default:
		return Message{}, false, false
	}

	if !enabled {
		return Message{}, false, true
	}

	o.levelMu.Lock()
	defer o.levelMu.Unlock()

	tracker.Update(audio.Audio, audio.SampleRate)

	now := time.Now()
	if !lastSent.IsZero() && now.Sub(*lastSent) <= params.audioLevelPeriod() {
		return Message{}, false, true
	}
	level, err := tracker.Volume()
	if err != nil {
		// The frame is given up on, as an observer that fails is: no level is
		// sent, and one is due again with the next audio.
		slog.Error("uncaught exception in observer", "observer", fmt.Sprintf("%T", o), "err", err)
		return Message{}, false, true
	}
	*lastSent = now
	return build(level), true, true
}

// onUnlessOff reads a category that is reported unless it was explicitly turned
// off, which is what a nil setting means.
func onUnlessOff(p *bool) bool { return p == nil || *p }

// enabled reports whether the category read by pick is exposed.
func (o *Observer) enabled(pick func(ObserverParams) *bool) bool {
	o.paramsMu.Lock()
	defer o.paramsMu.Unlock()
	return onUnlessOff(pick(o.params))
}

// AddIgnoredSource stops the observer reporting anything about frames pushed by
// source. See ObserverParams.IgnoredSources.
func (o *Observer) AddIgnoredSource(source processor.Processor) {
	o.paramsMu.Lock()
	defer o.paramsMu.Unlock()
	o.ignoredSources[source] = struct{}{}
}

// RemoveIgnoredSource undoes an AddIgnoredSource. Removing one that was never
// ignored does nothing.
func (o *Observer) RemoveIgnoredSource(source processor.Processor) {
	o.paramsMu.Lock()
	defer o.paramsMu.Unlock()
	delete(o.ignoredSources, source)
}

// ignores reports whether frames from source are passed over in silence.
func (o *Observer) ignores(source processor.Processor) bool {
	if source == nil {
		return false
	}
	o.paramsMu.Lock()
	defer o.paramsMu.Unlock()
	_, ok := o.ignoredSources[source]
	return ok
}

// vadUserSpeakingEnabled reports whether the raw VAD speaking signal is exposed.
func (o *Observer) vadUserSpeakingEnabled() bool {
	o.paramsMu.Lock()
	defer o.paramsMu.Unlock()
	return o.params.VADUserSpeakingEnabled
}

// botLLMMarkerEnabled reports whether the bot's marker reports are exposed. They
// are off unless asked for: see ObserverParams.BotLLMMarkerEnabled.
func (o *Observer) botLLMMarkerEnabled() bool {
	o.paramsMu.Lock()
	defer o.paramsMu.Unlock()
	return o.params.BotLLMMarkerEnabled
}

// reportLevelFor is the level to report a call to name at: the function's own
// entry, else the "*" default, else ReportNone.
func (o *Observer) reportLevelFor(name string) FunctionCallReportLevel {
	o.paramsMu.Lock()
	defer o.paramsMu.Unlock()
	if level, ok := o.params.FunctionCallReportLevel[name]; ok {
		return level
	}
	if level, ok := o.params.FunctionCallReportLevel["*"]; ok {
		return level
	}
	return ReportNone
}

// audioLevelsEnabled reports whether either side's audio level is reported, the
// only reason the observer has to look at an audio frame.
func (o *Observer) audioLevelsEnabled() bool {
	o.paramsMu.Lock()
	defer o.paramsMu.Unlock()
	return o.params.UserAudioLevelEnabled || o.params.BotAudioLevelEnabled
}

// awaitsPlayback reports whether a frame is one the observer reports only once
// it has been through the output transport. These carry the bot's spoken output,
// and the copy the transport pushes is the one timed to what the caller hears.
func awaitsPlayback(f frames.Frame) bool {
	switch f.(type) {
	case *frames.TTSTextFrame, frames.AnyAggregatedTextFrame, *frames.AggregatedTextProgressFrame:
		return true
	default:
		return false
	}
}

// playsOutput reports whether source is a transport's output end, which is the
// point a frame has been through playback.
func playsOutput(source processor.Processor) bool {
	_, ok := source.(interface{ PlaysOutput() })
	return ok
}

// isLegacyClient reports whether the connected client speaks the older protocol
// generation. It knows nothing of segment progress, so it is told about each
// word as output of its own instead.
func (o *Observer) isLegacyClient() bool {
	if o.sink == nil {
		return false
	}
	return o.sink.ClientVersion()[0] == LegacySupportedMajor
}

// clientIsAtLeast reports whether the connected client speaks version or a
// later one. Until a client has negotiated a version the current protocol is
// assumed: a bot may speak before client-ready, as when it greets on connect.
func (o *Observer) clientIsAtLeast(version [3]int) bool {
	if o.sink == nil || !o.sink.ClientReady() {
		return true
	}
	client := o.sink.ClientVersion()
	return slices.Compare(client[:], version[:]) >= 0
}

// clientSupportsBackchannels reports whether the connected client knows the
// backchannel text type, which came with protocol 2.2.0.
func (o *Observer) clientSupportsBackchannels() bool {
	return o.clientIsAtLeast([3]int{2, 2, 0})
}

// clientSupportsRawText reports whether the connected client knows the raw
// text messages, which came with protocol 2.2.0.
func (o *Observer) clientSupportsRawText() bool {
	return o.clientIsAtLeast([3]int{2, 2, 0})
}

// clientSupportsExpression reports whether the connected client knows the
// expression sound and pause text types, which came with protocol 2.3.0.
func (o *Observer) clientSupportsExpression() bool {
	return o.clientIsAtLeast([3]int{2, 3, 0})
}

// clientSupportsFlowNodes reports whether the connected client knows the
// flow-node-entered message, which came with protocol 2.4.0.
func (o *Observer) clientSupportsFlowNodes() bool {
	return o.clientIsAtLeast([3]int{2, 4, 0})
}

// clientSupportsBotSpeakers reports whether the connected client knows the
// speaker of bot output, which came with protocol 2.5.0.
func (o *Observer) clientSupportsBotSpeakers() bool {
	return o.clientIsAtLeast([3]int{2, 5, 0})
}

// rawTextEnabled reports whether the raw text messages pick chooses are sent:
// turned on, and to a client that knows them.
func (o *Observer) rawTextEnabled(pick func(ObserverParams) bool) bool {
	o.paramsMu.Lock()
	on := pick(o.params)
	o.paramsMu.Unlock()
	return on && o.clientSupportsRawText()
}

// skipsAggregation reports whether text of this type is kept from bot output
// and the spoken text messages.
func (o *Observer) skipsAggregation(by frames.TextType) bool {
	// A client that does not support backchannels would show one as part of
	// the bot's response.
	if by == frames.TextTypeBackchannel && !o.clientSupportsBackchannels() {
		return true
	}
	// Expression sounds and pauses are part of protocol 2.3.0; an earlier
	// client would take one for part of the bot's response.
	if (by == frames.TextTypeExpressionSound || by == frames.TextTypeExpressionPause) &&
		!o.clientSupportsExpression() {
		return true
	}
	o.paramsMu.Lock()
	defer o.paramsMu.Unlock()
	return slices.Contains(o.params.SkipTextTypes, by)
}

// isSkipped reports whether a segment is kept from the client, by its own
// text type or by that of the segment it was spoken in.
//
// A skipped segment the synthesizer will speak is remembered, so the words it is
// spoken in are skipped with it: they carry the word type rather than the
// segment's, and only the segment id ties them to it.
func (o *Observer) isSkipped(seg segment) bool {
	var segmentID uint64
	if seg.spoken {
		segmentID = seg.segmentID
	}
	o.outputMu.Lock()
	defer o.outputMu.Unlock()
	if o.skipsAggregation(seg.frame.TextType) {
		switch {
		case segmentID != 0:
			// The segment spoken in one piece: no words of it follow.
			delete(o.skippedSegmentIDs, segmentID)
		case seg.frame.WillBeSpoken:
			if o.skippedSegmentIDs == nil {
				o.skippedSegmentIDs = make(map[uint64]struct{})
			}
			o.skippedSegmentIDs[seg.frame.ID()] = struct{}{}
		}
		return true
	}
	if segmentID == 0 {
		return false
	}
	_, skipped := o.skippedSegmentIDs[segmentID]
	return skipped
}

// skippedSegmentSpoken forgets a skipped segment once its last word has been
// spoken, since nothing more of it can come.
func (o *Observer) skippedSegmentSpoken(segmentID uint64) {
	o.outputMu.Lock()
	defer o.outputMu.Unlock()
	delete(o.skippedSegmentIDs, segmentID)
}

// interrupted records that an interruption cut off the bot's output, and with
// it the skipped segments still remembered. The segments queued for speech the
// interruption cut off are dropped: they would otherwise go out with the bot's
// next speech, and hold back text that is not spoken. Uninterruptible speech
// still plays, so its segments are kept.
func (o *Observer) interrupted() {
	o.outputMu.Lock()
	defer o.outputMu.Unlock()
	o.skippedSegmentsInterrupted = true
	o.queuedSegments = slices.DeleteFunc(o.queuedSegments, func(seg segment) bool {
		return frames.Interruptible(seg.frame)
	})
}

// forgetInterruptedSegmentsLocked forgets the skipped segments an interruption
// cut off. By the time the bot next starts or stops speaking, the output
// transport has dropped the interrupted words, so none of them can still come.
func (o *Observer) forgetInterruptedSegmentsLocked() {
	if o.skippedSegmentsInterrupted {
		clear(o.skippedSegmentIDs)
		o.skippedSegmentsInterrupted = false
	}
}

// startedSpeaking records that the bot's audio is playing and returns the
// segments held while it was silent, for reporting now that they are audible.
func (o *Observer) startedSpeaking() []segment {
	o.outputMu.Lock()
	defer o.outputMu.Unlock()
	o.forgetInterruptedSegmentsLocked()
	held := o.queuedSegments
	o.queuedSegments = nil
	o.botSpeaking = true
	return held
}

// stoppedSpeaking records that the bot's audio has finished.
func (o *Observer) stoppedSpeaking() {
	o.outputMu.Lock()
	defer o.outputMu.Unlock()
	o.forgetInterruptedSegmentsLocked()
	o.botSpeaking = false
}

// holdUnlessSpeaking holds a segment back when the bot is not yet audible,
// reporting whether it was held. A client told about text before the audio
// carrying it would run ahead of what the caller hears. Text waits for the bot
// to start speaking, including text spoken without a TTS service (a
// speech-to-speech service's transcript); text the TTS service left out has
// nothing to wait for, except text queued before it.
func (o *Observer) holdUnlessSpeaking(seg segment) bool {
	o.outputMu.Lock()
	defer o.outputMu.Unlock()
	skipped := seg.frame.SkipTTS != nil && *seg.frame.SkipTTS
	if o.botSpeaking || (skipped && len(o.queuedSegments) == 0) {
		return false
	}
	o.queuedSegments = append(o.queuedSegments, seg)
	return true
}

// Send hands an RTVI message to the client. It is safe to call from any
// goroutine: the message is pushed to the next processor like any other frame,
// as one step of the session's loop.
func (p *Processor) Send(msg Message) {
	_ = p.sendOnLoop(p.sendContext(), msg)
}

// sendContext is the context an out-of-band send runs under.
func (p *Processor) sendContext() context.Context {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.baseCtx != nil {
		return p.baseCtx
	}
	return context.Background()
}

// send hands msg to the processor the observer sends through. An observer
// built without one sends nothing.
func (o *Observer) send(msg Message) {
	if o.sink != nil {
		o.sink.Send(msg)
	}
}

var (
	_ processor.Observer        = (*Observer)(nil)
	_ processor.CleanupObserver = (*Observer)(nil)
)
