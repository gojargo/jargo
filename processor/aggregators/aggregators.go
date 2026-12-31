// Package aggregators assembles the conversation around an LLM. The user
// aggregator collects transcriptions into a user message and triggers the LLM;
// the assistant aggregator collects the streamed response into an assistant
// message. Both share one LLMContext, so the conversation accrues across turns.
//
// Place the user aggregator before the LLM and the assistant aggregator at the
// end of the pipeline:
//
//	pipeline.New(input, stt, agg.User(), llm, tts, output, agg.Assistant())
//
// The user aggregator decides when the user's turn starts and ends with the
// start and stop strategies of a turns.UserTurnController. By default a turn
// starts on voice activity (or a transcription the VAD missed) and ends when the
// Smart Turn model rates it complete and its transcript is in hand, so the
// model, not STT endpointing, decides when the bot responds. WithTurns replaces
// the strategies, and WithVAD runs the voice activity detection inside the
// aggregator when no vadproc.Processor provides it upstream.
package aggregators

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/gojargo/jargo/audio/vad"
	"github.com/gojargo/jargo/audio/vad/controller"
	"github.com/gojargo/jargo/expressive"
	"github.com/gojargo/jargo/expressive/formatter"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/turns"
	"github.com/gojargo/jargo/service/stt"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/text"
)

// The placeholder contents a tool-result message holds while its call has not
// reported a result of its own. The one written while a call is still running is
// frames.ToolResultInProgress, which lives beside the async-tool protocol
// because summarization has to recognize it too.
const (
	// toolResultCanceled replaces the placeholder when the call is canceled.
	// The spelling is the protocol's, not prose.
	toolResultCanceled = frames.ToolResultCanceled
	// toolResultCompleted stands in for a call that finished having produced no
	// result of its own.
	toolResultCompleted = frames.ToolResultCompleted
)

// The events the user half of a pair raises around each turn it collects.
const (
	// EventUserTurnStarted fires when the user's turn begins, carrying the
	// turns.StartStrategy that decided it began.
	//
	//	events.On(agg.User().Events(), aggregators.EventUserTurnStarted,
	//	    func(ctx context.Context, s turns.StartStrategy) { … })
	EventUserTurnStarted = "on_user_turn_started"
	// EventUserTurnStopped fires when the user's turn ends, carrying a
	// UserTurnStopped describing what they said and which strategy decided the
	// turn was over.
	EventUserTurnStopped = "on_user_turn_stopped"
	// EventUserTurnInferenceTriggered fires when a stop strategy decides there
	// is enough to answer, which is usually but not always the moment the turn
	// ends. It carries the turns.StopStrategy that decided.
	EventUserTurnInferenceTriggered = "on_user_turn_inference_triggered"
	// EventUserTurnStopTimeout fires when a turn was closed because no stop
	// strategy decided it had ended. It carries no argument.
	EventUserTurnStopTimeout = "on_user_turn_stop_timeout"
	// EventUserTurnIdle fires when the user has said nothing, with no
	// background work in progress, for the configured idle timeout. A
	// UserTurnIdleFrame is broadcast with it. It carries no argument.
	EventUserTurnIdle = "on_user_turn_idle"
	// EventUserWaiting fires when the user has waited quietly on background
	// work for the configured waiting timeout. A UserWaitingFrame is broadcast
	// with it. It carries no argument.
	EventUserWaiting = "on_user_waiting"
	// EventUserTurnMessageAdded fires when the user's words are written to the
	// conversation, carrying a UserTurnMessageAdded. A turn can write more than
	// once, when an early inference answers part of it, so this fires per write
	// where EventUserTurnStopped fires once per turn.
	EventUserTurnMessageAdded = "on_user_turn_message_added"
	// EventUserMuteStarted fires when the user becomes muted and their input
	// stops reaching the bot. It carries no argument.
	EventUserMuteStarted = "on_user_mute_started"
	// EventUserMuteStopped fires when the user is unmuted. It carries no
	// argument.
	EventUserMuteStopped = "on_user_mute_stopped"
	// EventUserBackchannel fires when the user acknowledges the bot without
	// interrupting it, from a UserBackchannelFrame, carrying a UserBackchannel.
	// The acknowledgment stays out of the conversation and its turn events.
	EventUserBackchannel = "on_user_backchannel"
)

// UserBackchannel describes a short acknowledgment the user said while the bot
// talks, such as "mhm", which stays out of the conversation.
type UserBackchannel struct {
	// Content is what the user said.
	Content string
	// Timestamp is when the user said it.
	Timestamp string
	// UserID identifies the user, and is empty when it is not known.
	UserID string
}

// UserTurnStopped describes a user turn that has just ended.
type UserTurnStopped struct {
	// Strategy is the stop strategy that decided the turn was over. It is nil
	// when nothing decided: a turn closed because no strategy did, or one closed
	// by the session ending.
	Strategy turns.StopStrategy
	// Content is everything the user said during the turn, including whatever an
	// earlier inference already answered. It is empty for a turn that said
	// nothing.
	Content string
	// Timestamp is when the turn began, as ISO 8601.
	Timestamp string
	// UserID identifies the speaker, and is empty when the transcription service
	// does not say who spoke.
	UserID string
	// Perception is the turn's final reading of how the user spoke, with
	// expressive conversation on and a perception producer in the pipeline, or
	// nil. Part of expressive conversation (alpha).
	Perception []expressive.PerceptionSignal
}

// UserTurnMessageAdded describes a user message written to the conversation.
type UserTurnMessageAdded struct {
	// Content is the message that was written. It is the segment written now,
	// not the whole turn: a turn answered early writes what it had, then writes
	// the rest when it ends.
	Content string
	// Timestamp is when the turn began, as ISO 8601.
	Timestamp string
	// UserID identifies the speaker, and is empty when the transcription service
	// does not say who spoke.
	UserID string
}

// The events the assistant half of a pair raises around each turn it writes.
const (
	// EventAssistantTurnStarted fires when the bot's turn begins, which is the
	// model starting to answer or, for an utterance spoken with no answer around
	// it, that speech starting. It carries no argument.
	//
	//	events.On(agg.Assistant().Events(), aggregators.EventAssistantTurnStarted,
	//	    func(ctx context.Context, _ any) { … })
	EventAssistantTurnStarted = "on_assistant_turn_started"
	// EventAssistantTurnStopped fires when the bot's turn ends, carrying an
	// AssistantTurnStopped describing what it said.
	//
	//	events.On(agg.Assistant().Events(), aggregators.EventAssistantTurnStopped,
	//	    func(ctx context.Context, t aggregators.AssistantTurnStopped) { … })
	EventAssistantTurnStopped = "on_assistant_turn_stopped"
	// EventAssistantThought fires when a reasoning model finishes a thought,
	// carrying an AssistantThought with what it reasoned.
	EventAssistantThought = "on_assistant_thought"
	// EventAssistantBackchannel fires when the assistant starts saying text of
	// type backchannel, such as a BotBackchannelFrame's, carrying an
	// AssistantBackchannel. It stays out of the conversation and its turn
	// events.
	EventAssistantBackchannel = "on_assistant_backchannel"
)

// AssistantBackchannel describes a short acknowledgment the assistant said
// while the user talks, such as "Mm-hmm.".
type AssistantBackchannel struct {
	// Content is what the assistant said.
	Content string
	// Timestamp is when the assistant started saying it, as ISO 8601.
	Timestamp string
}

// AssistantThought is one completed piece of a reasoning model's thinking.
type AssistantThought struct {
	// Content is the thought, whole.
	Content string
	// Timestamp is when the thought began, as ISO 8601.
	Timestamp string
}

// AssistantTurnStopped describes a bot turn that has just ended.
type AssistantTurnStopped struct {
	// Content is everything the bot said during the turn, as one message, which
	// the context also records. It is empty for a turn that said nothing. With
	// expressive conversation on, it is the words alone, while the context keeps
	// the expression tags the LLM wrote.
	Content string
	// Interrupted reports whether the turn was cut off rather than finishing.
	Interrupted bool
	// Timestamp is when the turn began, as ISO 8601.
	Timestamp string
}

// Pair is a user and assistant aggregator sharing one conversation context.
type Pair struct {
	context   *frames.LLMContext
	user      *UserAggregator
	assistant *AssistantAggregator
}

// Option configures an aggregator Pair.
type Option func(*options)

type options struct {
	turns *turns.Config
	// summarize configures the automatic summarization thresholds, and is nil
	// when only on-demand summarization is wanted.
	summarize *frames.AutoSummarizationConfig
	// autoSummarize turns the automatic thresholds on.
	autoSummarize bool
	// mute suppresses user input while the bot is engaged. It is separate from
	// the turn configuration because muting the user and deciding when their
	// turn ended are different things, and a pipeline can want either alone.
	mute []turns.MuteStrategy
	// vad configures voice-activity detection run inside the user aggregator,
	// and is nil when the pipeline detects speech somewhere else.
	vad *VADConfig
	// toolChangeMessages announces a change of toolset to the model as a
	// developer message.
	toolChangeMessages bool
	// realtime forces the speech-to-speech mode on or off; nil follows what the
	// LLM service says about itself.
	realtime *bool
}

// VADConfig configures the voice-activity detection a user aggregator runs.
type VADConfig struct {
	// Analyzer detects voice activity in the incoming audio.
	//
	// When nil, a Silero analyzer (vad.NewSilero) runs while the active user
	// turn strategies need VAD (see turns.UserTurnStrategies.RequiresVAD), as the
	// defaults do. It stops running when a service recommends strategies that
	// don't, such as a realtime LLM service or an STT service with its own turn
	// detection. Silero supports 8000 and 16000 Hz input; at other rates no
	// default analyzer runs. An analyzer given here always runs, at the
	// pipeline's input rate, and setup fails when it does not support that
	// rate.
	Analyzer vad.Analyzer
	// AudioIdleTimeout is how long to wait, with the user speaking and no audio
	// arriving at all, before taking the speech to have stopped. It covers the
	// audio going away mid-utterance, a muted microphone being the usual case.
	//
	// Leave it nil for one second. A zero duration turns the watch off.
	AudioIdleTimeout *time.Duration
}

// WithSummarization compresses the conversation automatically once it passes
// either of the configured thresholds. Older turns are replaced by a summary
// written into the conversation ahead of the messages kept back, so the model
// keeps the history without carrying every message of it.
//
// Summarization runs beside the conversation rather than in the path of it, so
// it never adds latency to a turn. Without this option the conversation is still
// compressed on demand, whenever an frames.LLMSummarizeContextFrame is pushed
// into the pipeline.
//
// The summary is generated by the pipeline's own LLM unless the configuration
// names one of its own, which is how summarization is routed to a cheaper model
// than the one carrying the conversation.
func WithSummarization(cfg frames.AutoSummarizationConfig) Option {
	return func(o *options) { o.summarize, o.autoSummarize = &cfg, true }
}

// WithSummarizationConfig sets how the conversation is summarized without
// compressing it automatically: the prompt, the dedicated LLM and the timeout
// of cfg.SummaryConfig are what an frames.LLMSummarizeContextFrame with no
// configuration of its own is answered with. The thresholds of cfg are used
// only when WithSummarization turns them on.
func WithSummarizationConfig(cfg frames.AutoSummarizationConfig) Option {
	return func(o *options) { o.summarize = &cfg }
}

// WithMuteStrategies suppresses the user's input while the bot is engaged: while
// it is speaking, or while a tool call it is waiting on runs. Input that arrives
// muted is dropped rather than queued, so the bot is not answered by something
// the user said while it was not listening.
//
// The strategies are consulted for every frame, so each keeps up with the
// conversation, and any one of them asking for silence is enough. A change of
// state is announced to the pipeline as a UserMuteStarted or UserMuteStopped
// frame, and raised as an event.
//
// It is independent of WithTurns: muting the user and deciding when their turn
// ended are different questions.
func WithMuteStrategies(strategies ...turns.MuteStrategy) Option {
	return func(o *options) { o.mute = strategies }
}

// WithVAD detects voice activity inside the user aggregator rather than in a
// processor of its own.
//
// The frames it produces are queued back into the aggregator rather than pushed
// at a neighbor, so the turn strategies running here see the speech their own
// detector heard.
//
// Without it, the aggregator runs a default Silero analyzer while its user turn
// strategies need VAD, as the defaults do (see VADConfig.Analyzer). A VADConfig
// with a nil Analyzer keeps that default and sets the rest, AudioIdleTimeout say.
//
// Muted input never reaches the detector, so a muted microphone does not read as
// speech.
func WithVAD(cfg VADConfig) Option {
	return func(o *options) { o.vad = &cfg }
}

// WithToolChangeMessages announces a change of toolset to the model.
//
// On each LLMSetToolsFrame the aggregators diff the new toolset against the one
// the conversation currently advertises and append a developer message naming
// what was added and what was removed. It helps the model stay coherent across a
// mid-conversation toolset change, and heads off several flavors of tool-call
// hallucination: calling tools that have been removed, avoiding tools that have
// been added back, and inventing output (made-up answers, or tool-call-shaped
// text that is not a tool call) when no tool is available.
//
// Only the standard tools are diffed; tools written in one provider's own format
// are left out of it.
//
// Both halves of the pair take part, which is what makes it work whichever of
// them handles a given frame first. They share the conversation, so whichever
// one gets there first writes the announcement and the other one's diff is
// empty by the time it looks, and the message is written exactly once.
func WithToolChangeMessages() Option {
	return func(o *options) { o.toolChangeMessages = true }
}

// WithRealtimeServiceMode configures the pair for a realtime (speech-to-speech)
// LLM service, or keeps it from being configured for one.
//
// Enabling it has two separate effects:
//
//   - The pair allows for the user's transcript arriving late, as it does from a
//     service that hears the user's audio itself. The user's message is written
//     to the conversation when the assistant starts responding rather than when
//     the turn ends, and the turn strategies stop waiting for transcripts.
//   - The pair sends context edits directly to the service, whose provider keeps
//     its own copy of the conversation. An LLMMessagesAppendFrame,
//     LLMMessagesUpdateFrame or LLMMessagesTransformFrame goes on to the
//     service, which takes its change into its session, before going to the
//     assistant aggregator, which records it in the context and decides when the
//     model answers it. The pair also sends the service the context when the
//     service announces itself (LLMContextRealtimeAttachFrame), so that the
//     service can work out an edit that reaches it before its first
//     LLMContextFrame.
//
// Without this option, the pair follows the LLM service's metadata: a realtime
// service turns both effects on, an audio-input service turns on the first
// alone, and a cascade LLM neither. True turns both on, and false turns both
// off, whatever the service says.
func WithRealtimeServiceMode(on bool) Option {
	return func(o *options) { o.realtime = &on }
}

// WithTurns configures the turn taking the user aggregator drives.
//
// The aggregator always decides when the user's turn began and ended; this is
// how the strategies it decides with, and the idle and mute settings around
// them, are chosen. Without it the defaults stand.
//
// The strategies run inside the user aggregator, on the same frames and in the
// same order as the aggregation. That is what makes the turn's own transcript
// part of it: a turn ends because a transcript finalized, and were the decision
// made in a processor of its own, the end-of-turn frame would be a system frame
// racing ahead of the transcript that caused it and the user's last words would
// be dropped from the message the model is given. Where the decision has to be
// shared instead, put a turns.UserTurnProcessor in the pipeline and give this
// aggregator turns.ExternalStrategies so it adopts what that decides.
func WithTurns(cfg turns.Config) Option {
	return func(o *options) { o.turns = &cfg }
}

// New builds a user/assistant aggregator pair around ctx.
func New(ctx *frames.LLMContext, opts ...Option) *Pair {
	user := NewUserAggregator(ctx, opts...)
	assistant := NewAssistantAggregator(ctx, opts...)
	// The assistant half needs to know which user half it belongs to, so a
	// proposal that reaches it can be stopped when that half resolves it.
	assistant.pairedUser = user
	return &Pair{context: ctx, user: user, assistant: assistant}
}

// NewUserAggregator builds the user-side aggregator alone, around ctx. The
// options that only concern the assistant side are ignored.
func NewUserAggregator(ctx *frames.LLMContext, opts ...Option) *UserAggregator {
	var o options
	for _, opt := range opts {
		opt(&o)
	}
	mute := o.mute
	if o.turns != nil && len(o.turns.MuteStrategies) > 0 {
		mute = append(append([]turns.MuteStrategy(nil), mute...), o.turns.MuteStrategies...)
	}
	return newUser(ctx, o.turns, mute, o.vad, o.toolChangeMessages, o.realtime)
}

// NewAssistantAggregator builds the assistant-side aggregator alone, around
// ctx. The options that only concern the user side are ignored.
//
// Built alone it knows no user aggregator, which a realtime LLM service needs
// for the user's message to be written when the assistant starts answering.
// With such a service it reports an error as the pipeline starts, or as the
// service describes itself: use New for that.
func NewAssistantAggregator(ctx *frames.LLMContext, opts ...Option) *AssistantAggregator {
	var o options
	for _, opt := range opts {
		opt(&o)
	}
	return newAssistant(ctx, o.summarize, o.autoSummarize, o.toolChangeMessages, o.realtime)
}

// User returns the user-side aggregator.
func (p *Pair) User() *UserAggregator { return p.user }

// Assistant returns the assistant-side aggregator.
func (p *Pair) Assistant() *AssistantAggregator { return p.assistant }

// Context returns the shared conversation context.
func (p *Pair) Context() *frames.LLMContext { return p.context }

// UserAggregator collects transcriptions into a user message and, when the
// user's turn ends, appends it to the context and triggers the LLM with an
// LLMContextFrame.
//
// When turn strategies are configured it also drives them, and the idle
// watchdog, from this same processor: every frame is folded into the
// aggregation first and only then handed to the controllers, so a turn that
// ends on a finalized transcript ends with that transcript already in the
// message.
type UserAggregator struct {
	*processor.Base
	context *frames.LLMContext
	// toolChangeMessages announces a change of toolset to the model.
	toolChangeMessages bool
	// provided are the turn strategies the application configured itself, nil
	// when it configured none. They replace what a service recommends, unless
	// strategiesParams extends a list, which they are then added to.
	provided         *turns.UserTurnStrategies
	strategiesParams turns.UserTurnStrategiesParams

	turn *turns.UserTurnController
	idle *turns.UserIdleController
	// vad detects voice activity for the strategies running here, and is nil
	// when the pipeline detects speech somewhere else.
	vad *controller.Controller
	// vadConfig is the detection the application configured, with a nil
	// Analyzer when it gave none.
	vadConfig VADConfig
	// vadIsDefault is whether vad is the default analyzer, created at setup
	// because none was given and the strategies need one. vadActive is whether
	// it runs: the default one stops while the active strategies do not need
	// VAD. Both are only touched on the frame path, or before it starts.
	vadIsDefault bool
	vadActive    bool

	muteStrategies []turns.MuteStrategy
	muteMu         sync.Mutex
	muted          bool

	mu sync.Mutex
	// aggregation is what the user has said so far this turn, in the order they
	// said it. Each piece records whether it carries its own spacing, because a
	// transcription service may deliver either kind and joining them all the
	// same way either doubles the spaces or runs the words together.
	aggregation []text.Part
	// aggregationItemIDs is the ids of the realtime LLM service's provider items
	// that the aggregated text is from, in the order the text arrived.
	aggregationItemIDs []string
	// turnStartedAt is when the open turn began, as ISO 8601, and is what every
	// report of the turn is stamped with.
	turnStartedAt string
	// wholeTurn is everything the turn has said across every write it has made.
	// A turn answered early writes what it had and empties the aggregation, so
	// without this the report of the turn ending would carry only the tail.
	wholeTurn string
	// userID is who the transcription service said was speaking, carried on what
	// the turn reports.
	userID string
	// realtime is what WithRealtimeServiceMode asked for, nil when it was not
	// given.
	realtime *bool
	// kind is the kind of the LLM service. Three things it implies each decide a
	// behavior of their own here:
	//
	//   - AnswersUserTurnsOnItsOwn: the service hears the user's audio itself and
	//     starts its answer from it, so the end of a user turn does not run the
	//     LLM, and an empty transcript does not mean the model missed the speech.
	//   - UserTranscriptCanArriveAfterTurnEnd: the user's message is written when
	//     the assistant response starts, and turn strategies do not wait for a
	//     transcript.
	//   - KeepsOwnConversationHistory: the service's provider keeps its own copy
	//     of the conversation, so a context edit goes on to the service.
	//
	// WithRealtimeServiceMode sets it outright: a realtime service for true, a
	// cascade LLM for false. Otherwise it starts as a cascade LLM and follows the
	// LLM service's metadata (see handleLLMServiceMetadata).
	kind frames.LLMServiceKind
	// realtimeHandled records that an LLM service that hears the user's audio has
	// already announced itself, so that it is logged exactly once.
	realtimeHandled bool
	// ttfsP99 is the transcript latency the last transcription service published,
	// which is how long a late transcript is waited for before the user's message
	// is written in realtime mode. Nil until one is published, when the default
	// applies; zero means no wait.
	ttfsP99 *time.Duration
	// handoffCancel stops the deferred write armed when the assistant began
	// answering, and is nil when none is armed.
	handoffCancel func()
	// sessionCtx is the session the processor was set up with, so the deferred
	// write has a context to push its frames on.
	sessionCtx context.Context //nolint:containedctx // the session, held for a timer
	// emptyUserTurn is how a user turn ending with no transcript is answered,
	// nil when it is not.
	emptyUserTurn *turns.EmptyUserTurnConfig
	// turnInterruptedBot is whether the current user turn interrupted the bot.
	turnInterruptedBot bool
	// emptyTurnRecoveries is how many empty turns in a row have been answered.
	emptyTurnRecoveries int
	// turnAnswerVoided is whether the user speaking again voided the answer to
	// words already in the conversation. Without new words, the turn's next
	// inference recovers it like an empty user turn that interrupted the bot.
	turnAnswerVoided bool
	// expressive is whether the pipeline has expressive conversation on
	// (alpha), which is what writes how the user spoke into the conversation.
	expressive bool
	// perception is the latest final reading of how the user spoke, for the
	// user message, written at its head. turnPerception is the same reading
	// for the turn, reported when it stops: a turn can write several messages.
	perception     []expressive.PerceptionSignal
	turnPerception []expressive.PerceptionSignal
}

// configuredKind is the kind of LLM service WithRealtimeServiceMode stands for: a
// realtime service when it is on, and a cascade LLM when it is off or not given.
func configuredKind(realtime *bool) frames.LLMServiceKind {
	if realtime != nil && *realtime {
		return frames.LLMServiceKindRealtime
	}
	return frames.LLMServiceKindCascade
}

func newUser(
	ctx *frames.LLMContext, cfg *turns.Config, mute []turns.MuteStrategy, vadCfg *VADConfig,
	toolChangeMessages bool, realtime *bool,
) *UserAggregator {
	// The turn controllers always exist. Deciding when the user's turn began and
	// ended is what this processor is for, and a pipeline that configures no
	// strategies gets the default chains rather than no turn taking at all.
	if cfg == nil {
		cfg = &turns.Config{}
	}
	u := &UserAggregator{
		context:            ctx,
		toolChangeMessages: toolChangeMessages,
		muteStrategies:     mute,
		strategiesParams:   cfg.StrategiesParams,
		realtime:           realtime,
		kind:               configuredKind(realtime),
	}
	strategies := cfg.Strategies
	if len(cfg.Strategies.Start) > 0 || len(cfg.Strategies.Stop) > 0 {
		provided := cfg.Strategies
		u.provided = &provided
		// No service has recommended strategies yet, so an extending list joins
		// the defaults.
		strategies = provided.MergeWith(nil, cfg.StrategiesParams)
	}
	u.Base = processor.New("UserContextAggregator", u)
	u.emptyUserTurn = &turns.EmptyUserTurnConfig{}
	if cfg.EmptyUserTurn != nil {
		c := *cfg.EmptyUserTurn
		u.emptyUserTurn = &c
	}
	// Only when the mode was asked for outright. Left to be decided from the
	// services, the mutation waits for the one that announces itself, which is
	// also where it is applied on top of any strategies a service recommends.
	if u.kind.UserTranscriptCanArriveAfterTurnEnd() {
		// The mode applies to the default chains as much as to configured ones,
		// so the defaults are filled in first: left empty, they would be filled
		// in later with the transcription start the mode drops.
		strategies.FillDefaults()
		u.mutateForRealtime(&strategies)
	}
	if u.kind.AnswersUserTurnsOnItsOwn() {
		u.disableEmptyUserTurnRecovery()
	}
	// VAD controller. Without an analyzer of the application's, a default one is
	// created at setup, and runs while the active strategies need VAD; see
	// setupDefaultVAD and updateDefaultVAD.
	if vadCfg != nil {
		u.vadConfig = *vadCfg
	}
	u.vadIsDefault = u.vadConfig.Analyzer == nil && strategies.RequiresVAD()
	u.vadActive = true
	if u.vadConfig.Analyzer != nil {
		u.vad = newVADController(u, u.vadConfig.Analyzer)
	}
	// All asynchronous: a handler may do anything, and the turn must not wait on
	// whatever is listening to it.
	for _, name := range []string{
		EventUserTurnStarted, EventUserTurnStopped, EventUserTurnInferenceTriggered,
		EventUserTurnStopTimeout, EventUserTurnIdle, EventUserWaiting, EventUserTurnMessageAdded,
		EventUserMuteStarted, EventUserMuteStopped, EventUserBackchannel,
	} {
		u.Events().Register(name, false)
	}
	u.turn = turns.NewUserTurnControllerWithParams(strategies, cfg.StrategiesParams, cfg.StopTimeout)
	// The event fires alongside the configured callback, so something watching
	// the aggregator hears about an idle conversation without having to be the
	// one thing the pipeline was built with.
	onIdle := func(ctx context.Context, c *turns.UserIdleController) error {
		quiet := c.QuietSecs()
		_ = u.BroadcastFrame(ctx, func() frames.Frame { return frames.NewUserTurnIdleFrame(quiet) })
		u.Events().Call(ctx, EventUserTurnIdle, u)
		if cfg.OnIdle == nil {
			return nil
		}
		return cfg.OnIdle(ctx, c)
	}
	onWaiting := func(ctx context.Context, c *turns.UserIdleController) error {
		quiet := c.QuietSecs()
		_ = u.BroadcastFrame(ctx, func() frames.Frame { return frames.NewUserWaitingFrame(quiet) })
		u.Events().Call(ctx, EventUserWaiting, u)
		if cfg.OnWaiting == nil {
			return nil
		}
		return cfg.OnWaiting(ctx, c)
	}
	u.idle = turns.NewUserIdleController(turns.IdleConfig{
		Timeout: cfg.IdleTimeout, Callback: onIdle,
		WaitingTimeout: cfg.WaitingTimeout, WaitingCallback: onWaiting,
		OnClientConnected: cfg.IdleOnClientConnected,
	})
	u.turn.SetHooks(turns.ControllerHooks{
		Started:             u.onTurnStarted,
		Stopped:             u.onTurnStopped,
		InferenceTriggered:  u.onInferenceTriggered,
		SpeculationCanceled: u.onSpeculationCanceled,
		Resumed:             u.onTurnResumed,
		StopTimeout:         u.onStopTimeout,
		ResetAggregation:    u.onResetAggregation,
		Push: func(ctx context.Context, f frames.Frame, dir processor.Direction) {
			// Queued, not pushed: a frame a strategy emits has to travel through
			// this processor like any other, so the aggregation and the rest of
			// the strategies see it. Pushing it at a neighbor would send it past
			// the very things it was emitted to reach.
			_ = u.QueueFrame(ctx, f, dir)
		},
		Broadcast: u.queuedBroadcast,
	})
	return u
}

// newVADController builds the detector the aggregator runs, wired so everything
// it produces is queued back into the aggregator rather than pushed at a
// neighbor.
//
// Queueing is what makes the detection reach the strategies at all. A frame
// pushed at a neighbor leaves this processor without ever being handled by it,
// so the turn controller running here would never see the speech its own
// detector heard. Queued, it arrives like any other frame and is handled in
// turn. The copy going the other way is pushed, since there is nothing on this
// side of the pipeline waiting for it.
func newVADController(u *UserAggregator, analyzer vad.Analyzer) *controller.Controller {
	return controller.New(analyzer, controller.Handlers{
		OnSpeechStarted: func(ctx context.Context) {
			startSecs := u.vad.Params().StartSecs
			// Taken once, outside the builder, so the frame sent each way reports
			// the same moment.
			ts := time.Now()
			u.queuedBroadcast(ctx, func() frames.Frame {
				return frames.NewVADUserStartedSpeakingFrame(startSecs, ts)
			})
		},
		OnSpeechStopped: func(ctx context.Context) {
			stopSecs := u.vad.Params().StopSecs
			ts := time.Now()
			u.queuedBroadcast(ctx, func() frames.Frame {
				return frames.NewVADUserStoppedSpeakingFrame(stopSecs, ts)
			})
		},
		OnSpeechActivity: func(ctx context.Context) {
			u.queuedBroadcast(ctx, func() frames.Frame { return frames.NewUserSpeakingFrame() })
		},
		OnPushFrame: func(ctx context.Context, f frames.Frame, dir processor.Direction) {
			_ = u.QueueFrame(ctx, f, dir)
		},
		OnBroadcastFrame: u.queuedBroadcast,
	}, controller.Config{AudioIdleTimeout: u.vadConfig.AudioIdleTimeout})
}

// setupDefaultVAD creates the default Silero analyzer, if it supports the input
// sample rate.
func (u *UserAggregator) setupDefaultVAD(sampleRate int) error {
	if u.vad != nil {
		return nil
	}
	if sampleRate != 8000 && sampleRate != 16000 {
		slog.Warn("no default VAD analyzer, as Silero needs 8000 or 16000 Hz input; "+
			"configure one with WithVAD if the user turn strategies need it",
			"processor", u.Name(), "audio_in_sample_rate", sampleRate)
		return nil
	}
	analyzer, err := vad.NewSilero()
	if err != nil {
		return err
	}
	u.vad = newVADController(u, analyzer)
	slog.Debug("no VAD analyzer given; using Silero", "processor", u.Name())
	return nil
}

// updateDefaultVAD runs the default VAD analyzer only while the active
// strategies need it.
func (u *UserAggregator) updateDefaultVAD() {
	if !u.vadIsDefault {
		return
	}
	active := u.turn.Strategies().RequiresVAD()
	if active == u.vadActive {
		return
	}
	u.vadActive = active
	if active {
		slog.Debug("default VAD analyzer running; the active strategies need it",
			"processor", u.Name())
	} else {
		slog.Debug("default VAD analyzer stopped; the active strategies don't need it",
			"processor", u.Name())
	}
}

// Setup wires the controllers.
func (u *UserAggregator) Setup(ctx context.Context, s processor.Setup) error {
	if err := u.Base.Setup(ctx, s); err != nil {
		return err
	}
	u.mu.Lock()
	u.sessionCtx = ctx
	u.expressive = s.EnableExpressiveConversation
	u.mu.Unlock()
	if u.vadIsDefault {
		if err := u.setupDefaultVAD(s.AudioInSampleRate); err != nil {
			return err
		}
	}
	if u.vad != nil {
		if err := u.vad.Setup(s); err != nil {
			return err
		}
	}
	if err := u.turn.Setup(ctx, s); err != nil {
		return err
	}
	u.idle.Setup(ctx, u)
	for _, m := range u.muteStrategies {
		if ms, ok := m.(turns.MuteStrategySetup); ok {
			if err := ms.Setup(s); err != nil {
				return err
			}
		}
	}
	return nil
}

// handleLifecycle brings the controllers up and takes them down around the
// session, and reports whether the frame was one of the three that do so.
//
// The controllers' timers belong to the session: there is no audio to go missing
// and no turn to stall until it starts, and once it is over they can only report
// what ending looks like rather than anything real.
func (u *UserAggregator) handleLifecycle(
	ctx context.Context, f frames.Frame, dir processor.Direction,
) (bool, error) {
	switch f.(type) {
	case *frames.StartFrame:
		// Forwarded before the controllers come up, so the frame reaches
		// everything downstream before any parameters they announce.
		if err := u.PushFrame(ctx, f, dir); err != nil {
			return true, err
		}
		u.startControllers(ctx)
		return true, nil

	case *frames.EndFrame:
		// The session is over, so whatever the user said last is committed
		// rather than lost with the processor. It happens after the frame has
		// been forwarded, so the end of the pipeline is not held up behind it.
		if err := u.PushFrame(ctx, f, dir); err != nil {
			return true, err
		}
		if err := u.commitOnSessionEnd(ctx); err != nil {
			return true, err
		}
		u.stopControllers()
		return true, nil

	case *frames.CancelFrame:
		// Same, the other way round: a cancel tears the pipeline down at once, so
		// what is held is committed before the frame that stops everything.
		if err := u.commitOnSessionEnd(ctx); err != nil {
			return true, err
		}
		u.stopControllers()
		return true, u.PushFrame(ctx, f, dir)
	}
	return false, nil
}

// commitOnSessionEnd writes whatever the user said last rather than losing it
// with the processor.
//
// In speech-to-speech mode the turn was already reported when it ended, and only
// the writing was left pending, so the pending write is taken now and the turn
// is not reported a second time.
//
// A turn strategy failing the frame that runs the inference ends the session's
// handling there, and is returned for the processor to report: the controllers
// are not stopped, and a CancelFrame is not forwarded.
func (u *UserAggregator) commitOnSessionEnd(ctx context.Context) error {
	if u.llmKind().UserTranscriptCanArriveAfterTurnEnd() {
		return u.realtimeHandoffNow(ctx)
	}
	return u.reportTurnStopped(ctx, nil, true, false, u.turn.Process)
}

// startControllers brings the controllers up for the session, which is where the
// timers that watch it belong: there is no audio to go missing and no turn to
// stall until the session has started.
func (u *UserAggregator) startControllers(ctx context.Context) {
	if u.vad != nil {
		u.vad.Start(ctx)
	}
	u.turn.Start()
}

// stopControllers stops the controllers' timers at the end of the session. Left
// running they report what ending looks like rather than anything real: no audio
// arrives, no turn finishes, the user is idle. What they hold, the detector and
// the strategies, may be shared and is released in Cleanup instead.
func (u *UserAggregator) stopControllers() {
	if u.vad != nil {
		u.vad.Stop()
	}
	u.turn.Stop()
	u.idle.Stop()
	u.mu.Lock()
	u.cancelHandoff()
	u.mu.Unlock()
}

// Cleanup releases what the controllers hold. It is the one call that happens
// exactly once, which is why releasing a shared detector or strategy belongs
// here rather than at the end of the session.
func (u *UserAggregator) Cleanup(ctx context.Context) error {
	// A user's message still waiting for its transcript is not written once this
	// aggregator is gone. The session ending has written it already.
	u.mu.Lock()
	u.cancelHandoff()
	u.mu.Unlock()
	if u.vad != nil {
		u.vad.Cleanup()
	}
	u.turn.Cleanup()
	u.idle.Cleanup()
	for _, m := range u.muteStrategies {
		if mc, ok := m.(turns.MuteStrategyCleanup); ok {
			mc.Cleanup()
		}
	}
	return u.Base.Cleanup(ctx)
}

// ProcessFrame collects transcriptions and triggers the LLM.
//
// The frame is handled first and only then given to the turn and idle
// controllers, so anything the frame contributes to the aggregation is already
// there when a strategy decides the turn ended on it.
func (u *UserAggregator) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := u.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	// A muted frame is dropped outright: the controllers must not see input the
	// user is not allowed to give.
	if u.suppressed(ctx, f) {
		return nil
	}
	err := u.handleFrame(ctx, f, dir)
	// Detection runs after the frame has been handled and forwarded, so the
	// speaking frames it raises are queued behind this one and reach the
	// strategies in order with it.
	if u.vad != nil && u.vadActive {
		if verr := u.vad.ProcessFrame(ctx, f); verr != nil {
			return verr
		}
	}
	if terr := u.turn.Process(f); terr != nil {
		return terr
	}
	u.idle.Process(f)
	return err
}

// handleFrame folds one frame into the aggregation and forwards it.
func (u *UserAggregator) handleFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if handled, err := u.handleLifecycle(ctx, f, dir); handled {
		return err
	}

	switch fr := f.(type) {
	case *frames.InterimTranscriptionFrame, *frames.TranscriptionFinalizedFrame,
		*frames.TranslationFrame, *frames.EagerTranscriptionFrame:
		// Consumed here, like the final transcript below: partial speech is not
		// aggregated either, and the turn strategies that read it run inside this
		// processor. What is downstream is the model, which is given the
		// conversation rather than the transcripts it was built from. A
		// finalization confirmed without text is consumed for the same reason.
		//
		// A translation is consumed for the same reason and never aggregated:
		// only the transcription is the user's own words, so a provider that
		// reports both must not have the turn counted twice.
		//
		// So is the transcript of a predicted end of turn: the strategies that
		// speculate on it are fed every frame after this, and anything further
		// down acting on it would act on a turn that may yet be withdrawn.
		return nil

	case *frames.TranscriptionFrame:
		return u.handleTranscription(fr)

	case *frames.UserBackchannelFrame:
		u.Events().Call(ctx, EventUserBackchannel, u,
			UserBackchannel{Content: fr.Text, Timestamp: fr.Timestamp, UserID: fr.UserID})
		return u.PushFrame(ctx, f, dir)

	case *frames.LLMRunFrame:
		// Explicit trigger: run the LLM on the current context now (e.g. to make
		// the bot speak first), bypassing the turn-completion gating. The frame
		// is consumed and turned into the LLMContextFrame the LLM service runs.
		return u.PushFrame(ctx, frames.NewLLMContextFrame(u.context), processor.Downstream)

	case *frames.LLMMessagesAppendFrame, *frames.LLMMessagesUpdateFrame,
		*frames.LLMMessagesTransformFrame, *frames.LLMSetToolsFrame,
		*frames.LLMSetToolChoiceFrame:
		return u.handleContextUpdate(ctx, f, dir)

	case *frames.ProposedUserStartedSpeakingFrame:
		// A proposal is resolved once. Forwarding one our own strategies resolve
		// would let a resolver further down the pipeline decide the same turn a
		// second time.
		if u.resolvesProposedStarts() {
			return nil
		}
		return u.PushFrame(ctx, f, dir)

	case *frames.ProposedUserStoppedSpeakingFrame:
		if u.resolvesProposedStops() {
			return nil
		}
		return u.PushFrame(ctx, f, dir)

	default:
		if md, ok := f.(frames.ServiceMetadata); ok {
			if err := u.handleServiceMetadata(ctx, md); err != nil {
				return err
			}
		}
		return u.PushFrame(ctx, f, dir)
	}
}

// resolvesProposedStarts reports whether the turn strategies running here take
// proposed turn starts as theirs to decide.
func (u *UserAggregator) resolvesProposedStarts() bool {
	return u.turn.ResolvesProposedTurnStartFrames()
}

// resolvesProposedStops is the end-of-turn counterpart.
func (u *UserAggregator) resolvesProposedStops() bool {
	return u.turn.ResolvesProposedTurnStopFrames()
}

// handleServiceMetadata acts on a service describing itself as the pipeline
// starts. Any service may recommend turn strategies, whatever kind of service it
// is, so that is applied first, and the frame travels on either way.
func (u *UserAggregator) handleServiceMetadata(ctx context.Context, md frames.ServiceMetadata) error {
	u.handleServiceUserTurnStrategies(md.Service(), md.RecommendedUserTurnStrategies())

	switch fr := md.(type) {
	case *frames.LLMServiceMetadataFrame:
		return u.handleLLMServiceMetadata(ctx, fr)
	case *frames.STTMetadataFrame:
		// How long a late transcript is waited for before the user's message is
		// written in realtime mode. A realtime service publishes it for the
		// transcription it runs inside itself.
		u.mu.Lock()
		u.ttfsP99 = &fr.TTFSP99Latency
		u.mu.Unlock()
	}
	return nil
}

// handleLLMServiceMetadata configures this half for the LLM service describing
// itself.
//
// A cascade LLM needs no configuration. For a realtime or an audio-input
// service, the service's kind is recorded unless WithRealtimeServiceMode set one.
// When the user's transcript can arrive after the turn's end, the transcript
// dependence is stripped from the strategies in force, those the service just
// recommended included.
//
// The strategies are mutated on every broadcast: a switcher making another
// service the active one re-applies the recommendation, and the mutation has to
// be re-applied on top of it. Updating the strategies is idempotent, so
// re-applying costs nothing. Only the log is written once.
//
// A service that keeps its own conversation history is sent the context, on
// every broadcast, so that a service a switcher switches to gets it too.
func (u *UserAggregator) handleLLMServiceMetadata(
	ctx context.Context, fr *frames.LLMServiceMetadataFrame,
) error {
	if fr.Kind == frames.LLMServiceKindCascade {
		return nil
	}

	u.mu.Lock()
	auto := u.realtime == nil
	if auto {
		u.kind = fr.Kind
	}
	kind := u.kind
	first := !u.realtimeHandled
	u.realtimeHandled = true
	u.mu.Unlock()

	if kind.KeepsOwnConversationHistory() {
		if err := u.PushFrame(ctx,
			frames.NewLLMContextRealtimeAttachFrame(u.context), processor.Downstream); err != nil {
			return err
		}
	}
	if first && auto {
		slog.DebugContext(ctx, "configured for an LLM service that hears the user's audio",
			"processor", u.Name(), "service", fr.Service(), "kind", fr.Kind.String())
	}

	// Turned off deliberately, the kind stays a cascade LLM's, which is the
	// application's call to make.
	if kind.AnswersUserTurnsOnItsOwn() {
		u.disableEmptyUserTurnRecovery()
	}
	if !kind.UserTranscriptCanArriveAfterTurnEnd() {
		return nil
	}

	strategies := u.turn.Strategies()
	u.mutateForRealtime(&strategies)
	if err := u.turn.UpdateStrategies(strategies); err != nil {
		slog.ErrorContext(ctx, "could not apply the speech-to-speech turn strategies",
			"processor", u.Name(), "err", err)
	}
	u.updateDefaultVAD()
	return nil
}

// mutateForRealtime strips the transcript dependence from the chains. Strategies
// the application configured itself are worth saying out loud, since the change is
// not what it asked for.
func (u *UserAggregator) mutateForRealtime(s *turns.UserTurnStrategies) {
	dropped, flipped := s.ApplyRealtimeServiceMode()
	if len(dropped) == 0 && len(flipped) == 0 {
		return
	}
	msg := "speech-to-speech mode: the turn strategies no longer wait on transcripts"
	args := []any{
		"processor", u.Name(),
		"dropped", strings.Join(dropped, ", "),
		"no_longer_waiting", strings.Join(flipped, ", "),
	}
	if u.provided != nil {
		slog.Warn(msg, args...)
	} else {
		slog.Debug(msg, args...)
	}
}

// disableEmptyUserTurnRecovery turns off empty user turn recovery for realtime
// mode. A realtime LLM service hears the user's audio directly, so an empty
// transcript does not mean the model missed the speech.
func (u *UserAggregator) disableEmptyUserTurnRecovery() {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.emptyUserTurn == nil {
		return
	}
	u.emptyUserTurn = nil
	slog.Debug("realtime mode: empty user turn recovery disabled; the realtime LLM service "+
		"hears the user's audio directly", "processor", u.Name())
}

// llmKind is the kind of the LLM service.
func (u *UserAggregator) llmKind() frames.LLMServiceKind {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.kind
}

// handleServiceUserTurnStrategies applies the turn strategies a service
// recommends through its metadata.
//
// The application's own strategies replace them, except for a list its
// UserTurnStrategiesParams extends, which the application's strategies are
// added to. Updating is idempotent, so a later broadcast (a switcher making
// another service the active one, say) can safely re-run it.
func (u *UserAggregator) handleServiceUserTurnStrategies(service string, recommended any) {
	if recommended == nil {
		return
	}
	strategies, ok := recommended.(turns.UserTurnStrategies)
	if !ok {
		slog.Warn("the recommended user turn strategies are not turn strategies",
			"processor", u.Name(), "service", service, "recommended", fmt.Sprintf("%T", recommended))
		return
	}
	if u.provided != nil && u.strategiesParams.ReplacesServiceStrategies() {
		slog.Debug("ignoring the user turn strategies a service recommends; "+
			"the ones the application configured are used instead",
			"processor", u.Name(), "service", service)
		u.warnOnDiscardedInterruptionSetting(service, strategies)
		return
	}
	slog.Debug("applying the user turn strategies a service recommends",
		"processor", u.Name(), "service", service)
	if u.provided != nil {
		strategies = u.provided.MergeWith(&strategies, u.strategiesParams)
	}
	if err := u.turn.UpdateStrategies(strategies); err != nil {
		slog.Error("could not apply the user turn strategies a service recommends",
			"processor", u.Name(), "service", service, "err", err)
	}
	u.updateDefaultVAD()
}

// warnOnDiscardedInterruptionSetting reports overruling a service in the one way
// that silently turns interruptions back on.
//
// A service recommends turn strategies by putting them on its metadata frame,
// and one built with interruptions off carries that setting there. Strategies
// the application configured that replace both lists discard the
// recommendation whole, so the pipeline would start interrupting with nothing
// to say why.
//
// Only the external container is checked. Strategies assembled by hand around a
// bare external start strategy contradict the service the same way and go
// unwarned, which is not expected to come up often enough to justify inspecting
// the individual strategies.
func (u *UserAggregator) warnOnDiscardedInterruptionSetting(
	service string, recommended turns.UserTurnStrategies,
) {
	wanted, isExternal := recommended.ExternalInterruptions()
	if !isExternal || wanted {
		return
	}
	provided, ok := u.provided.ExternalInterruptions()
	if !ok || !provided {
		return
	}
	slog.Warn("the service asked for interruptions to stay off, but the external turn "+
		"strategies the application configured leave them on, so the bot will be "+
		"interrupted when the user starts speaking; drop the configured strategies to "+
		"use the service's recommendation, or configure them with interruptions off",
		"processor", u.Name(), "service", service)
}

// handleContextUpdate applies a frame that mutates the shared LLM context.
//
// Only the toolset change is forwarded. A text LLM picks up a context change on
// its next run, but a speech-to-speech service is generating continuously and
// would never learn that the tools it may call had changed, so that one frame
// travels on. The message changes are consumed: the aggregators share the
// context, so a frame that reached one of them has already been applied, and
// forwarding it would let the other apply it a second time. The exception is a
// service that keeps its own conversation history: the change goes on to it
// instead of being applied here (see realtimeHandleContextEdit).
func (u *UserAggregator) handleContextUpdate(
	ctx context.Context, f frames.Frame, dir processor.Direction,
) error {
	if isContextEdit(f) && u.llmKind().KeepsOwnConversationHistory() {
		return u.realtimeHandleContextEdit(ctx, f)
	}
	runLLM := false

	switch fr := f.(type) {
	case *frames.LLMMessagesAppendFrame:
		// The turn-completion re-prompt appends a message to the context before a
		// follow-up LLMRunFrame; a conversation flow appends the node's objective
		// on entry.
		u.appendMessages(fr.Messages)
		runLLM = fr.RunLLM

	case *frames.LLMMessagesUpdateFrame:
		// Wholesale replacement of the conversation (restoring a saved session,
		// resetting the conversation).
		pendingBefore := pendingToolCallIDs(u.context)
		fr.ApplyTo(u.context)
		if err := cancelFunctionCallsRemoved(ctx, u, u.context, pendingBefore, processor.Downstream); err != nil {
			return err
		}
		runLLM = fr.RunLLM

	case *frames.LLMMessagesTransformFrame:
		// Rewriting the conversation from what it currently is, which is what a
		// wholesale replacement cannot express.
		pendingBefore := pendingToolCallIDs(u.context)
		u.context.TransformMessages(fr.Transform)
		if err := cancelFunctionCallsRemoved(ctx, u, u.context, pendingBefore, processor.Downstream); err != nil {
			return err
		}
		runLLM = fr.RunLLM

	case *frames.LLMSetToolsFrame:
		maybeAddToolChangeMessages(u.toolChangeMessages, u.context, fr.Tools.Standard)
		u.context.SetToolsSchema(fr.Tools)
		// The one frame that travels on, for a speech-to-speech service that
		// cannot pick the change up on a next run because it never stops running.
		if err := u.PushFrame(ctx, f, dir); err != nil {
			return err
		}

	case *frames.LLMSetToolChoiceFrame:
		u.context.SetToolChoice(fr.ToolChoice)
	}

	if runLLM {
		return u.PushFrame(ctx, frames.NewLLMContextFrame(u.context), processor.Downstream)
	}
	return nil
}

// pendingToolCallIDs is the function calls whose tool message in the
// conversation still awaits their result.
func pendingToolCallIDs(convo *frames.LLMContext) map[string]struct{} {
	pending := make(map[string]struct{})
	for _, m := range convo.Messages() {
		if m.IsLLMSpecific() {
			continue
		}
		for _, r := range m.ToolResults {
			if frames.IsPendingToolResult(r) {
				pending[r.ID] = struct{}{}
			}
		}
	}
	return pending
}

// cancelFunctionCallsRemoved cancels the calls in progress whose tool message a
// context edit removed. p is the aggregator that made the edit, pendingBefore
// the pendingToolCallIDs before it, and dir the direction the LLM service is in.
//
// Replacing the conversation leaves such a call's result nowhere to go: the LLM
// would get the result of a call it never made, about a conversation the
// application chose to drop. A call whose messages the edit keeps runs on.
func cancelFunctionCallsRemoved(
	ctx context.Context, p processor.Processor, convo *frames.LLMContext,
	pendingBefore map[string]struct{}, dir processor.Direction,
) error {
	pending := pendingToolCallIDs(convo)
	var removed []string
	for id := range pendingBefore {
		if _, kept := pending[id]; !kept {
			removed = append(removed, id)
		}
	}
	if len(removed) == 0 {
		return nil
	}
	slices.Sort(removed)
	slog.DebugContext(ctx, "context edit removed function calls in progress",
		"processor", p.Name(), "tool_call_ids", removed)
	cancel := frames.NewLLMCancelFunctionCallsFrame(removed)
	cancel.Reason = "context replaced"
	return p.PushFrame(ctx, cancel, dir)
}

// isContextEdit reports whether f changes the messages of the conversation.
func isContextEdit(f frames.Frame) bool {
	switch f.(type) {
	case *frames.LLMMessagesAppendFrame, *frames.LLMMessagesUpdateFrame, *frames.LLMMessagesTransformFrame:
		return true
	}
	return false
}

// realtimeHandleContextEdit passes a context edit on, so the realtime service
// can take it in straight away.
//
// In a cascade pipeline, the user aggregator handles an append, an update or a
// transform of the messages: it changes the context and triggers an LLM run. In a
// realtime pipeline, it passes the frame on. The realtime service takes the
// change into its session straight away, and the assistant aggregator records it
// in the context and decides when the model should answer it, waiting for the bot
// and the user to stop talking. (The paths differ because a cascade LLM only
// reads the context when it runs, while a realtime service takes a change in
// without answering, so it is already in its session for whatever it answers
// next.)
//
// An audio-input service reads the context each time it runs, as a cascade LLM
// does, so its context edits take the cascade path.
//
// llm.RealtimeContextSync explains why the service takes the change from the
// frame, not from the context.
func (u *UserAggregator) realtimeHandleContextEdit(ctx context.Context, f frames.Frame) error {
	// The frame has to reach the assistant aggregator, or the context never gets
	// the change. On its way it can wait behind the bot's speech, where an
	// interruption would drop it.
	f.Base().SetInterruptible(false)
	return u.PushFrame(ctx, f, processor.Downstream)
}

// appendMessages adds messages to the context as they were written. The role
// each message carries is kept: a developer message is an out-of-band
// instruction to the model and reads differently from something the user said,
// and every adapter renders the distinction.
func (u *UserAggregator) appendMessages(msgs []frames.Message) {
	for _, m := range msgs {
		u.context.AddMessage(m)
	}
}

// handleTranscription folds one transcript into the aggregation. The frame is
// consumed rather than forwarded: what the user said reaches the model as the
// conversation, and a client is told about the transcript by the RTVI observer,
// which watches it where the transcription service pushes it rather than
// waiting for it to travel any further.
func (u *UserAggregator) handleTranscription(fr *frames.TranscriptionFrame) error {
	u.handlePerception(fr.Perception)
	// Whitespace is not something the user said. A service that reports a final
	// transcript of nothing but spaces would otherwise open a turn, commit it as
	// a message and have the model answer it.
	if strings.TrimSpace(fr.Text) == "" {
		return nil
	}
	// A turn opened by a strategy is stamped when it opens. A transcript that
	// arrives with no turn open stamps it here instead, so every report of the
	// turn has a moment to carry.
	u.mu.Lock()
	if u.turnStartedAt == "" {
		u.turnStartedAt = frames.NowTimestamp()
	}
	u.userID = fr.UserID
	u.mu.Unlock()

	u.aggregate(text.Part{Text: fr.Text, IncludesInterPartSpaces: fr.IncludesInterFrameSpaces},
		fr.LLMProviderItemID)

	// A transcript only adds to the aggregation. What is aggregated is committed
	// when the turn controller says the turn is over, or when a stop strategy
	// says there is enough to answer: a transcript on its own is not an end of
	// turn, and one arriving after a turn closed is the beginning of the next one
	// rather than a second answer to the one that just ended.
	return nil
}

// handlePerception folds a final transcription's reading of how the user spoke
// into the readings kept, with expressive conversation on: for the user message
// and for the turn. A later reading in the same turn is merged in, keeping the
// higher of each (see expressive.MergePerception), so a reading taken early in a
// long turn is not lost. It is folded in under the turn controller's lock, as
// the transcript is.
func (u *UserAggregator) handlePerception(signals []expressive.PerceptionSignal) {
	u.mu.Lock()
	on := u.expressive
	u.mu.Unlock()
	if !on || len(signals) == 0 {
		return
	}
	u.turn.Locked(func() {
		u.mu.Lock()
		defer u.mu.Unlock()
		u.perception = expressive.MergePerception(u.perception, signals)
		u.turnPerception = expressive.MergePerception(u.turnPerception, signals)
	})
}

// withPerception is the user message for what was said: the reading of how the
// user spoke at its head, when there is one.
func withPerception(said string, perception []expressive.PerceptionSignal) string {
	if len(perception) == 0 {
		return said
	}
	return expressive.FormatPerception(perception) + " " + said
}

// aggregate folds a transcript into what the turn has said so far.
//
// It runs under the turn controller's lock. Ending a turn
// commits the aggregation twice: once when a stop strategy says there is enough
// to answer, and again when it finalizes, so that anything the user added
// between the two still reaches the model. Both run from the strategy's timer,
// under that lock, and a transcript folded in between them would be committed on
// its own: a second user message holding the tail of a sentence, and a second
// inference answering it. A streaming service is entitled to deliver one
// utterance as several final transcripts, so this is speech arriving as
// expected, not a fault. Taking the lock puts the transcript either side of the
// pair rather than inside it.
//
// itemID is the realtime LLM service's provider item the transcript is from,
// empty when there is none.
func (u *UserAggregator) aggregate(part text.Part, itemID string) {
	fold := func() {
		u.mu.Lock()
		defer u.mu.Unlock()
		u.aggregation = append(u.aggregation, part)
		u.aggregationItemIDs = noteProviderItem(u.aggregationItemIDs, itemID)
	}
	u.turn.Locked(fold)
}

// noteProviderItem adds the provider item a realtime LLM service says an
// aggregated text is from to the ones noted already, once.
func noteProviderItem(itemIDs []string, itemID string) []string {
	if itemID == "" || slices.Contains(itemIDs, itemID) {
		return itemIDs
	}
	return append(itemIDs, itemID)
}

// pushRealtimeMessageWritten tells the realtime LLM service which provider items
// a message was written from. p is the aggregator that wrote it, message the
// message just added to the context, itemIDs the ids of the items its text is
// from, and dir the direction the service is in. With no items, as in a cascade
// pipeline, it pushes nothing.
func pushRealtimeMessageWritten(
	ctx context.Context, p processor.Processor, message *frames.Message, itemIDs []string, dir processor.Direction,
) error {
	if len(itemIDs) == 0 {
		return nil
	}
	return p.PushFrame(ctx, frames.NewLLMContextRealtimeMessageWrittenFrame(message, itemIDs), dir)
}

// maybeRun commits the aggregated user message and triggers the LLM on it.
// Nothing is committed when the user has said nothing since the last time.
//
// With turn taking it is called only from the turn controller's hooks, which
// are the sole authority on when the aggregation becomes a message. Without turn
// taking a finalized transcript alone suffices.
func (u *UserAggregator) maybeRun(ctx context.Context, feed func(frames.Frame) error) (string, error) {
	return u.commitTurn(ctx, true, feed)
}

// commitTurn writes what the user said to the conversation and, when runLLM is
// set, asks the model to answer it.
//
// A turn confirming a speculation writes the message and does not ask: the reply
// was generated already, from the eager transcript, and is waiting on the turn
// frame this turn end emits.
//
// feed hands the turn controller the LLMContextFrame that asks, so a stop
// strategy that waits for the turn's inference, such as LLMTurnCompletionStop,
// waits for that one. A caller inside one of the controller's hooks passes its
// ProcessFromHook, and any other its Process.
//
// With nothing new to write after the user speaking again voided the answer to
// the words already written, it recovers that answer like an empty user turn
// that interrupted the bot.
func (u *UserAggregator) commitTurn(ctx context.Context, runLLM bool, feed func(frames.Frame) error) (string, error) {
	u.mu.Lock()
	parts, itemIDs := u.aggregation, u.aggregationItemIDs
	u.aggregation, u.aggregationItemIDs = nil, nil
	startedAt, userID := u.turnStartedAt, u.userID
	perception := u.perception
	if len(parts) > 0 {
		u.perception = nil
	}
	u.mu.Unlock()

	said := text.Concatenate(parts)
	if said == "" {
		u.mu.Lock()
		voided := runLLM && u.turnAnswerVoided
		if voided {
			u.turnAnswerVoided = false
		}
		u.mu.Unlock()
		if voided {
			if _, err := u.maybeRecoverEmptyUserTurn(ctx, true, feed); err != nil {
				return "", err
			}
		}
		return "", nil
	}
	message := u.context.AddMessage(frames.Message{Role: frames.RoleUser, Text: withPerception(said, perception)})
	if err := pushRealtimeMessageWritten(ctx, u, message, itemIDs, processor.Downstream); err != nil {
		return said, err
	}
	if err := u.BroadcastFrame(ctx, func() frames.Frame {
		turn := frames.NewLLMContextUserTurnFrame(said, startedAt)
		turn.Perception = perception
		return turn
	}); err != nil {
		return said, err
	}
	var err error
	if runLLM {
		err = u.runLLM(ctx, feed)
		if isStrategyError(err) {
			return said, err
		}
	}
	u.Events().Call(ctx, EventUserTurnMessageAdded, u,
		UserTurnMessageAdded{Content: said, Timestamp: startedAt, UserID: userID})
	return said, err
}

// runLLM pushes the conversation for the turn's inference, and hands the frame
// that runs it to the turn controller through feed. A strategy failing that
// frame is returned as a strategyError, which ends whatever committed the
// turn there.
func (u *UserAggregator) runLLM(ctx context.Context, feed func(frames.Frame) error) error {
	u.mu.Lock()
	u.turnAnswerVoided = false
	u.mu.Unlock()
	f := frames.NewLLMContextFrame(u.context)
	err := u.PushFrame(ctx, f, processor.Downstream)
	// A stop strategy that waits for the inference, such as
	// LLMTurnCompletionStop, waits for this one.
	if feed != nil {
		if ferr := feed(f); ferr != nil {
			return &strategyError{err: ferr}
		}
	}
	return err
}

// strategyError is a turn strategy failing the frame the aggregator handed
// the turn controller. It ends what the aggregator was doing at that point, as
// a failure in frame handling does, rather than being let go as a frame that
// could not be pushed is.
type strategyError struct{ err error }

func (e *strategyError) Error() string { return e.err.Error() }
func (e *strategyError) Unwrap() error { return e.err }

// isStrategyError reports whether err is a turn strategy failing a frame.
func isStrategyError(err error) bool {
	var sf *strategyError
	return errors.As(err, &sf)
}

// strategyErrorIn returns the turn strategy failure err carries, nil when it
// carries none.
func strategyErrorIn(err error) error {
	if isStrategyError(err) {
		return err
	}
	return nil
}

// logHookFailure logs a turn strategy failure that ended one of the turn
// controller's hooks, as a failure of the event handler it is, and reports
// whether there was one. Nothing handles frames there to return it to.
func (u *UserAggregator) logHookFailure(event string, err error) bool {
	if !isStrategyError(err) {
		return false
	}
	slog.Error("uncaught exception in event handler",
		"event", event, "source", fmt.Sprintf("%T", u.turn), "err", err)
	return true
}

// AssistantAggregator collects the LLM's streamed text into a single assistant
// message and appends it to the context when the response completes. If the
// response is interrupted (barge-in), the partial text gathered so far is
// committed so the context reflects what the bot actually said, including the
// words already queued behind the point the interruption overtook. The response
// fields are touched from both the process goroutine (text frames) and the
// input goroutine (the InterruptionFrame system frame), so they are
// mutex-guarded.
type AssistantAggregator struct {
	*processor.Base
	context *frames.LLMContext
	// expressive is whether the pipeline has expressive conversation on (alpha):
	// the context keeps the expression tags the LLM wrote, and what the turn is
	// reported to have said is the words alone.
	expressive bool
	// taggedAfterLLM is whether a tagger after the LLM writes the replies'
	// expression tags, announced by an ExpressionMetadataFrame. The LLM, never
	// taught them, then reads its replies back as plain words. Guarded by mu.
	taggedAfterLLM bool
	// toolChangeMessages announces a change of toolset to the model.
	toolChangeMessages bool
	// pairedUser is the user half this one was built with, so a proposal this
	// half sees can be stopped when the user half is the one resolving it, and
	// so the user's message can be written as this half starts answering.
	pairedUser *UserAggregator
	// realtime is what WithRealtimeServiceMode asked for, nil when it was not
	// given, and kind the kind of the LLM service, as in the user half. This half
	// needs the kind to know when to hand the user's message over, and to warn
	// about a context edit that carries no patch.
	realtime *bool
	kind     frames.LLMServiceKind
	// summarizer compresses the conversation once it has grown long. It is
	// always present, so an on-demand LLMSummarizeContextFrame is always
	// honored; the automatic thresholds are what WithSummarization enables.
	summarizer *Summarizer

	mu sync.Mutex
	// seenMarkers are the turn-completion markers that have arrived on marker
	// frames, so a service using a set other than the defaults still has them
	// stripped from the transcript.
	seenMarkers map[string]struct{}
	// aggregation is what the turn has said so far, in the order it was said:
	// the model's own text where that is what reaches the conversation, and the
	// playback-aligned words a word-timestamp TTS reports where it is not. The
	// two kinds space themselves differently, so each piece carries the answer
	// and the join respects it.
	aggregation []text.Part
	// aggregationItemIDs is the ids of the realtime LLM service's provider items
	// that the aggregated text is from, in the order the text arrived.
	aggregationItemIDs []string
	// aggregationSpeaker is the speaker of the text aggregated last, for a TTS
	// service that voices several speakers.
	aggregationSpeaker *frames.TranscriptionSpeaker
	// turnStartedAt is when the open assistant turn began, and empty when no turn
	// is open. A turn opens on the model's response starting, or, for an
	// utterance the service speaks with no response around it, on the start of
	// that speech. It doubles as the flag because a turn is reported with the
	// moment it began, so the two can never disagree.
	turnStartedAt string
	// turnInterrupted is set when an interruption cuts the open turn short, until
	// the turn closes.
	turnInterrupted bool
	// inProgress holds every tool call of the current turn that has not reported
	// a final result yet, keyed by tool call id. The value is nil between the
	// FunctionCallsStartedFrame that announced the call and the
	// FunctionCallInProgressFrame that starts it.
	inProgress map[string]*frames.FunctionCallInProgressFrame
	// announcedGroupIDs holds the group of each call announced by a
	// FunctionCallsStartedFrame whose in-progress frame, which carries the group,
	// has not arrived yet.
	announcedGroupIDs map[string]string
	// cancelsAwaitingInProgress holds the cancels that overtook their call's
	// in-progress frame (a cancel is a system frame), keyed by tool call id, each
	// settled once that frame lands.
	cancelsAwaitingInProgress map[string]*frames.FunctionCallCancelFrame
	// imageResults holds the image a tool call asked the user for, keyed by tool
	// call id, until the call's result arrives and the image goes into the
	// conversation after it.
	imageResults map[string]*frames.UserImageRawFrame
	// userSpeaking and botSpeaking track who holds the floor. A tool result that
	// arrives while the user is speaking never re-runs generation, and one that
	// arrives while the bot is speaking defers it until the bot finishes.
	userSpeaking bool
	botSpeaking  bool
	// pushOnBotStopped records a deferred re-run, so several results arriving
	// while the bot speaks are answered by a single inference once it stops. A
	// response that starts meanwhile settles it, as it does an owed push.
	pushOnBotStopped bool
	// contextPushOwed records that a tool result or an appended message asked to
	// run inference and the push has not happened yet: it was held for results or
	// appends still queued, or for a user who is speaking. Whichever result or
	// append is handled once the way is clear makes the push, whatever its own
	// request says. A run that starts meanwhile, such as the one the user's turn
	// brings, settles it, since that run sees the conversation as it stands. A
	// user turn with nothing in it brings no run, so the push stays owed until the
	// next arrival.
	contextPushOwed bool

	// thought is the reasoning being streamed now, and the moment it began. A
	// thought is kept apart from the turn's own text: it is the model reasoning
	// with itself, so it is never spoken and never joins what the bot said.
	thought        []text.Part
	thoughtStarted string
	// thoughtToContext and thoughtLLM record whether the thought being streamed
	// is written to the conversation, and as whose provider's native message.
	thoughtToContext bool
	thoughtLLM       string

	// Lifetime of the context-updated callbacks, which run off the frame path.
	// Cleanup cancels them and waits for them to return.
	taskCtx    context.Context
	taskCancel context.CancelFunc
	// contextUpdatedTasks are the context-updated callbacks still running.
	contextUpdatedTasks taskSet
}

func newAssistant(
	ctx *frames.LLMContext, sc *frames.AutoSummarizationConfig, autoSummarize, toolChangeMessages bool,
	realtime *bool,
) *AssistantAggregator {
	a := &AssistantAggregator{
		context:            ctx,
		toolChangeMessages: toolChangeMessages,
		inProgress:         make(map[string]*frames.FunctionCallInProgressFrame),
		announcedGroupIDs:  make(map[string]string),
		imageResults:       make(map[string]*frames.UserImageRawFrame),
		realtime:           realtime,
		kind:               configuredKind(realtime),
	}
	a.cancelsAwaitingInProgress = make(map[string]*frames.FunctionCallCancelFrame)
	// The summarizer exists whether or not the thresholds are enabled, so a
	// pushed LLMSummarizeContextFrame is always acted on; sc is what decides
	// whether it also triggers on its own.
	cfg := frames.NewAutoSummarizationConfig()
	if sc != nil {
		cfg = *sc
	}
	a.summarizer = NewSummarizer(ctx, cfg, autoSummarize)
	a.summarizer.Add(EventRequestSummarization, a.onRequestSummarization)
	a.summarizer.Add(EventSummaryApplied, a.onSummaryApplied)
	a.Base = processor.New("AssistantContextAggregator", a)
	// Both run on their own goroutine: a handler may do anything, and a turn
	// beginning or ending must not be held up by whatever is listening for it.
	a.Events().Register(EventAssistantTurnStarted, false)
	a.Events().Register(EventAssistantTurnStopped, false)
	a.Events().Register(EventAssistantThought, false)
	a.Events().Register(EventAssistantBackchannel, false)
	a.Events().Register(EventSummaryApplied, false)
	return a
}

// Summarizer is the conversation summarizer this aggregator owns, for attaching
// handlers to the events it raises.
func (a *AssistantAggregator) Summarizer() *Summarizer { return a.summarizer }

// onRequestSummarization puts a summary request to the LLM service. It travels
// upstream, which is where the service sits relative to the assistant half of
// the pair.
func (a *AssistantAggregator) onRequestSummarization(ctx context.Context, _ any, args ...any) {
	request, ok := args[0].(*frames.LLMContextSummaryRequestFrame)
	if !ok {
		return
	}
	if err := a.PushFrame(ctx, request, processor.Upstream); err != nil {
		slog.Error("putting the summary request to the LLM failed", "error", err)
	}
}

// onSummaryApplied fires the aggregator's EventSummaryApplied for the summary
// its summarizer applied, with the summarizer and the SummaryApplied as
// arguments.
func (a *AssistantAggregator) onSummaryApplied(ctx context.Context, summarizer any, args ...any) {
	a.Events().Call(ctx, EventSummaryApplied, a, append([]any{summarizer}, args...)...)
}

// HasFunctionCallsInProgress reports whether any tool call of the current turn
// has yet to report a final result.
//
// It is what tells something waiting on the whole batch, rather than on one
// call, that the turn's calls are done: a caller acting on a tool result in its
// context-updated callback reads this to know whether it is the last one, since
// acting while siblings are still running would act on a half-finished turn.
func (a *AssistantAggregator) HasFunctionCallsInProgress() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.inProgress) > 0
}

// HasSynchronousFunctionCallsInProgress reports whether a synchronous call is
// in flight, one whose result the model waits for.
//
// A synchronous call leaves the context without its result until it returns,
// so the model cannot run in the meantime; an asynchronous one (registered with
// CancelOnInterruption false) has a placeholder result in the context and the
// model runs on. A call announced but not yet started counts as synchronous.
func (a *AssistantAggregator) HasSynchronousFunctionCallsInProgress() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, started := range a.inProgress {
		if started == nil || started.CancelOnInterruption {
			return true
		}
	}
	return false
}

// Setup opens the lifetime the context-updated callbacks run under.
func (a *AssistantAggregator) Setup(ctx context.Context, s processor.Setup) error {
	if err := a.Base.Setup(ctx, s); err != nil {
		return err
	}
	a.expressive = s.EnableExpressiveConversation
	a.taskCtx, a.taskCancel = context.WithCancel(ctx)
	a.summarizer.Setup(s)
	return nil
}

// Cleanup cancels the context-updated callbacks and the summarization in
// flight, and waits for them to return.
func (a *AssistantAggregator) Cleanup(ctx context.Context) error {
	a.releaseWork(ctx)
	return a.Base.Cleanup(ctx)
}

// ProcessFrame collects LLM text into an assistant message.
func (a *AssistantAggregator) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := a.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	if mf, ok := f.(*frames.LLMMarkerFrame); ok {
		return a.handleMarker(ctx, mf)
	}
	if mr, ok := f.(*frames.LLMMarkerResponseFrame); ok {
		a.handleMarkerResponse(mr)
	}
	if _, ok := f.(*frames.ExpressionMetadataFrame); ok {
		a.mu.Lock()
		a.taggedAfterLLM = true
		a.mu.Unlock()
	}
	if handled, err := a.handleContextUpdate(ctx, f); handled {
		return err
	}
	return a.route(ctx, f, dir)
}

// route folds one frame into the turn being aggregated and forwards it. It is
// split from ProcessFrame so each stays readable: this is the frame taxonomy,
// ProcessFrame is the sideband handling that runs ahead of it.
func (a *AssistantAggregator) route(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	switch fr := f.(type) {
	case *frames.StartFrame, *frames.LLMServiceMetadataFrame:
		return a.routeServiceKind(ctx, f, dir)
	case frames.AnyLLMFullResponseStartFrame:
		// A new response is the run an owed or deferred push was waiting for: it
		// reads the conversation as it stands, so nothing is owed after it.
		a.mu.Lock()
		a.contextPushOwed = false
		a.pushOnBotStopped = false
		a.mu.Unlock()
		// A realtime service delivers the user's transcript late, sometimes only
		// once it has begun answering, so the answer starting is what stands in
		// for the end of the user's turn where the conversation is written.
		a.armUserMessageHandoff()
		a.openTurn(ctx)
	case *frames.TTSStartedFrame:
		// Speech that will be recorded opens a turn of its own when none is open.
		// It is how an utterance the service speaks, with no response around it to
		// mark where the turn begins, still gets one, while deferring to a turn the
		// model already started.
		a.openTurnForSpeech(ctx, fr)
	case *frames.LLMThoughtStartFrame, *frames.LLMThoughtTextFrame, *frames.LLMThoughtEndFrame:
		a.routeThought(ctx, f)
		return nil
	case *frames.LLMAssistantPushAggregationFrame, frames.AnyLLMFullResponseEndFrame,
		*frames.EndFrame, *frames.CancelFrame, *frames.InterruptionFrame,
		*assistantTurnInterruptedFrame:
		if err := a.writeUserMessageAndClose(ctx, f); err != nil {
			return err
		}
	case *frames.LLMRunFrame:
		// An explicit request to run the model, pushed down at this half rather
		// than up at the user half: the LLM service's own re-prompt after an
		// incomplete turn is the one that arrives here. The service sits
		// upstream of this processor, so the run it asks for has to travel back
		// the other way. The frame is consumed, since running the model is what
		// it asked for and nothing beyond this processor acts on it.
		return a.pushContextFrame(ctx, processor.Upstream)
	case *frames.FunctionCallsStartedFrame, *frames.FunctionCallInProgressFrame,
		*frames.FunctionCallResultFrame, *frames.FunctionCallCancelFrame:
		// Consumed, not forwarded. This aggregator is where a tool call becomes
		// conversation, and it is the last processor in the pipeline, so there is
		// nothing beyond it to tell. Every other consumer is reached by the LLM
		// service broadcasting each of these frames upstream as well as down: the
		// idle watchdog and the mute strategies run inside the user aggregator, and
		// an RTVI processor sits between the LLM and the output.
		return a.handleFunctionCallFrame(ctx, f)
	case *frames.UserImageRawFrame, *frames.AssistantImageRawFrame, *frames.UserFileRawFrame:
		// Consumed: this is where an image or a file from the user, or an image
		// the output transport has shown for the assistant, becomes
		// conversation.
		return a.handleImageOrFileFrame(ctx, f)
	case *frames.UserStartedSpeakingFrame, *frames.UserStoppedSpeakingFrame,
		*frames.BotStartedSpeakingFrame, *frames.BotStoppedSpeakingFrame:
		return a.handleSpeakingState(ctx, f, dir)
	case *frames.ProposedUserStartedSpeakingFrame, *frames.ProposedUserStoppedSpeakingFrame:
		if a.userHalfResolves(f) {
			return nil
		}
	default:
		a.routeText(ctx, f)
	}
	return a.pass(ctx, f, dir)
}

// routeServiceKind handles the two frames after which the kind of LLM service
// this half works for is checked against how it was built: the start of the
// pipeline, and the service saying what it is.
func (a *AssistantAggregator) routeServiceKind(
	ctx context.Context, f frames.Frame, dir processor.Direction,
) error {
	if fr, ok := f.(*frames.LLMServiceMetadataFrame); ok {
		a.noteLLMServiceKind(fr)
		if err := a.requirePairedUserAggregator(); err != nil {
			return err
		}
		return a.pass(ctx, f, dir)
	}
	// The start frame goes on first, so the rest of the pipeline starts
	// whatever this half makes of its own configuration.
	if err := a.pass(ctx, f, dir); err != nil {
		return err
	}
	return a.requirePairedUserAggregator()
}

// pass forwards a frame route is done with, unless it stops here, and shows it
// to the summarizer, which watches the conversation from beside the aggregator
// and sees each frame once it has gone on, or been consumed, so compressing
// never delays a turn.
func (a *AssistantAggregator) pass(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if !consumedHere(f) {
		if err := a.PushFrame(ctx, f, dir); err != nil {
			return err
		}
	}
	a.summarizer.ProcessFrame(ctx, f)
	return nil
}

// consumedHere reports whether f stops at the assistant aggregator: it is
// where the reply's text and the response around it become conversation, and
// nothing beyond it is told them a second time.
func consumedHere(f frames.Frame) bool {
	switch f.(type) {
	case frames.AnyLLMFullResponseStartFrame, frames.AnyLLMFullResponseEndFrame,
		*frames.LLMAssistantPushAggregationFrame, *assistantTurnInterruptedFrame:
		return true
	}
	_, text := frames.AsTextFrame(f)
	return text
}

// routeThought folds one piece of a reasoning model's thinking into the thought
// being collected. The frames are consumed: a thought is reported as a whole
// when it ends, and what the model reasoned is not what it said.
func (a *AssistantAggregator) routeThought(ctx context.Context, f frames.Frame) {
	switch fr := f.(type) {
	case *frames.LLMThoughtStartFrame:
		a.startThought(fr)
	case *frames.LLMThoughtTextFrame:
		a.aggregateThought(fr)
	case *frames.LLMThoughtEndFrame:
		a.endThought(ctx, fr)
	}
}

// userHalfResolves reports whether the paired user half is the one resolving
// this proposal.
//
// A broadcast sends a copy each way, so a proposal from a service sitting
// between the two halves reaches the user half as the upstream copy while this
// copy travels on. A proposal is resolved once, so it stops here when the user
// half resolves it. No ordinary pipeline has a resolver downstream of this half,
// so this guards the rule rather than fixing an escape that has been seen.
func (a *AssistantAggregator) userHalfResolves(f frames.Frame) bool {
	if a.pairedUser == nil {
		return false
	}
	switch f.(type) {
	case *frames.ProposedUserStartedSpeakingFrame:
		return a.pairedUser.resolvesProposedStarts()
	case *frames.ProposedUserStoppedSpeakingFrame:
		return a.pairedUser.resolvesProposedStops()
	}
	return false
}

// closeTurn ends the assistant turn, for each of the things that ends one.
//
// A response ending and an utterance ending are the turn finishing. An
// interruption and a cancellation cut it off, so what the bot said is not what
// it meant to say, and the turn is reported as interrupted. An interruption
// closes the turn only once the words queued ahead of it are in: it queues the
// frame that closes it behind them (see handleInterruptions). The session ending
// closes the turn out where it stands rather than losing it with the processor.
func (a *AssistantAggregator) closeTurn(ctx context.Context, f frames.Frame) error {
	switch f.(type) {
	case *frames.EndFrame, *frames.CancelFrame:
		_, canceled := f.(*frames.CancelFrame)
		err := a.commit(ctx, canceled)
		// The session is over, so what was running beside the conversation stops
		// here rather than waiting for teardown: a callback still running would
		// otherwise act on a conversation nothing is left to carry.
		a.releaseWork(ctx)
		return err
	case *frames.InterruptionFrame:
		// Whatever the bot already said is kept. The tool calls still running are
		// left alone: each already has a placeholder result in the context, so the
		// turn is balanced as it stands, and the LLM service resolves them by
		// canceling the calls it registered to cancel.
		return a.handleInterruptions(ctx)
	case *assistantTurnInterruptedFrame:
		return a.handleAssistantTurnInterrupted(ctx)
	default:
		return a.commit(ctx, false)
	}
}

// releaseWork stops what the aggregator has running beside the conversation: the
// context-updated callbacks a tool result started, and the summarizer. It is
// idempotent, so the session ending and teardown can both run it.
func (a *AssistantAggregator) releaseWork(ctx context.Context) {
	if a.taskCancel != nil {
		a.taskCancel()
	}
	a.contextUpdatedTasks.cancel(ctx, a.TaskManager())
	a.summarizer.Cleanup(ctx)
}

// reportBackchannel reports a backchannel the assistant starts saying. It is
// reported once, by the segment the TTS service will speak, which the output
// transport releases as its audio starts.
func (a *AssistantAggregator) reportBackchannel(ctx context.Context, agg *frames.AggregatedTextFrame) {
	if agg.TextType == frames.TextTypeBackchannel && agg.WillBeSpoken {
		a.Events().Call(ctx, EventAssistantBackchannel, a,
			AssistantBackchannel{Content: agg.Text, Timestamp: frames.NowTimestamp()})
	}
}

// routeText folds one piece of the turn's text into the aggregation, taking each
// kind of text frame for what it contributes to the conversation. A frame that
// is not text is left alone.
func (a *AssistantAggregator) routeText(ctx context.Context, f frames.Frame) {
	switch fr := f.(type) {
	case *frames.TranscriptionFrame, *frames.TranslationFrame,
		*frames.InterimTranscriptionFrame, *frames.EagerTranscriptionFrame:
		// Text the user said, not the bot: no part of the assistant's turn.
		return
	case *frames.TTSTextFrame:
		a.handleText(&fr.TextFrame, fr.Original(), fr.Speaker)
		return
	case frames.AnyAggregatedTextFrame:
		agg := fr.AggregatedText()
		a.reportBackchannel(ctx, agg)
		// A unit that is not spoken at all, a code block held back from the
		// synthesizer, reaches the conversation as itself once the speech ahead of
		// it has been said.
		a.handleText(&agg.TextFrame, rawOrText(agg), agg.Speaker)
		return
	}
	// Model text, or plain text put into the pipeline by something other than
	// the model: part of the turn like anything else the bot says. When a
	// word-timestamp TTS drives the turn it excludes the model's text from the
	// context (AppendToContext == false); the spoken words arrive as
	// TTSTextFrames instead.
	if tf, ok := frames.AsTextFrame(f); ok {
		a.handleText(tf, tf.Text, nil)
	}
}

// startThought begins a new thought, discarding anything a previous one left.
func (a *AssistantAggregator) startThought(fr *frames.LLMThoughtStartFrame) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.resetThought()
	a.thoughtToContext = fr.AppendToContext
	a.thoughtLLM = fr.LLM
	a.thoughtStarted = frames.NowTimestamp()
}

// aggregateThought folds one chunk of reasoning into the thought being streamed.
func (a *AssistantAggregator) aggregateThought(fr *frames.LLMThoughtTextFrame) {
	if fr.Text == "" {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.thought = append(a.thought,
		text.Part{Text: fr.Text, IncludesInterPartSpaces: fr.IncludesInterFrameSpaces})
}

// endThought closes the thought out: it is written to the conversation when the
// provider asked for it back, and reported either way.
//
// A thought that is written goes in as that provider's own message, signature
// and all, because only the provider it came from can make sense of it. Every
// other provider skips a message that is not theirs.
func (a *AssistantAggregator) endThought(ctx context.Context, fr *frames.LLMThoughtEndFrame) {
	a.mu.Lock()
	parts, startedAt := a.thought, a.thoughtStarted
	toContext, llm := a.thoughtToContext, a.thoughtLLM
	a.resetThought()
	a.mu.Unlock()

	thought := text.Concatenate(parts)
	if toContext {
		a.context.AddMessage(frames.NewLLMSpecificMessage(llm, map[string]any{
			"type":      "thought",
			"text":      thought,
			"signature": fr.Signature,
		}))
	}
	a.Events().Call(ctx, EventAssistantThought, a,
		AssistantThought{Content: thought, Timestamp: startedAt})
}

// handleMarker records a sideband marker the LLM service emitted.
//
// A marker that stands alone is the whole assistant turn, which is what an
// incomplete-turn signal is: the spoken reply was suppressed and the marker is
// the only thing that happened. A marker that does not is the prefix of a reply
// still being aggregated, so it joins the aggregation and is written with the
// text as one message.
// handleMarkerResponse reads the service's report on a reply's markers, which
// is then forwarded like any other frame. A reply dropped as silent records
// nothing: what the aggregation holds by now is a turn-completion marker pushed
// before the silent mark after it was read.
func (a *AssistantAggregator) handleMarkerResponse(fr *frames.LLMMarkerResponseFrame) {
	if fr.Kind != frames.LLMMarkerKindSilent {
		return
	}
	a.mu.Lock()
	a.aggregation, a.aggregationItemIDs = nil, nil
	a.aggregationSpeaker = nil
	a.mu.Unlock()
}

func (a *AssistantAggregator) handleMarker(ctx context.Context, fr *frames.LLMMarkerFrame) error {
	// Recorded so a service configured with markers of its own still gets them
	// stripped from the transcript: the defaults are known here, the rest is
	// whatever has actually been seen.
	a.mu.Lock()
	if a.seenMarkers == nil {
		a.seenMarkers = map[string]struct{}{}
	}
	a.seenMarkers[fr.Marker] = struct{}{}
	a.mu.Unlock()

	if fr.AppendToContextImmediately {
		// The conversation is announced downstream, as a written turn is, and not
		// sent back to the model: the marker is the model's whole answer, so
		// running the model on it would answer the same turn twice.
		a.context.AddAssistantMessage(fr.Marker)
		if err := a.pushContextFrame(ctx, processor.Downstream); err != nil {
			return err
		}
		return a.PushFrame(ctx,
			frames.NewLLMContextAssistantTimestampFrame(frames.NowTimestamp()), processor.Downstream)
	}
	a.mu.Lock()
	a.aggregation = append(a.aggregation, text.Part{Text: fr.Marker, IncludesInterPartSpaces: false})
	a.mu.Unlock()
	return nil
}

// markersSeen is every marker that has arrived on a marker frame, so a set other
// than the defaults is stripped from the transcript too.
// stripSeenMarkers removes every marker seen so far on a marker frame from
// text, wherever it appears. Only those: a marker character in a reply whose
// markers never came as frames is content, a bullet say, and is reported as
// written. Text nothing was removed from is returned as it came; text something
// was removed from is trimmed.
func stripSeenMarkers(text string, seen []string) string {
	found := false
	for _, marker := range seen {
		if marker != "" && strings.Contains(text, marker) {
			text = strings.ReplaceAll(text, marker, "")
			found = true
		}
	}
	if !found {
		return text
	}
	return strings.TrimSpace(text)
}

func (a *AssistantAggregator) markersSeen() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Collect(maps.Keys(a.seenMarkers))
}

// handleContextUpdate applies a conversation change arriving from this side of
// the pipeline, reporting whether it was one. Both halves of the pair handle
// these, and both consume them: they share the conversation, so a frame that
// reached one of them has been applied and must not travel on to the other.
func (a *AssistantAggregator) handleContextUpdate(ctx context.Context, f frames.Frame) (bool, error) {
	switch fr := f.(type) {
	case *frames.LLMMessagesAppendFrame:
		return true, a.handleMessagesAppend(ctx, fr)
	case *frames.LLMMessagesUpdateFrame:
		return true, a.handleMessagesUpdate(ctx, fr)
	case *frames.LLMMessagesTransformFrame:
		return true, a.handleMessagesTransform(ctx, fr)
	case *frames.LLMSetToolsFrame:
		// Consumed here. The user half forwards this one so a continuously
		// running service learns of the change, which is what brings it this far;
		// the two halves share the conversation, so applying it again settles
		// nothing new and it stops here.
		maybeAddToolChangeMessages(a.toolChangeMessages, a.context, fr.Tools.Standard)
		a.context.SetToolsSchema(fr.Tools)
		return true, nil
	case *frames.LLMSetToolChoiceFrame:
		a.context.SetToolChoice(fr.ToolChoice)
		return true, nil
	}
	return false, nil
}

// handleMessagesAppend adds messages to the conversation from this side of the
// pipeline, and runs the model on them when asked. It is what the LLM service's
// own re-prompt reaches: the service pushes it downstream, so it arrives here
// rather than at the user aggregator, and the run it asks for has to travel back
// upstream to the service. In realtime mode it is also where an append queued
// upstream of the user aggregator lands, since the user half passes it on to
// the service rather than applying it.
//
// A run it asks for is treated as a tool result's is: held while the bot speaks,
// owed while the user speaks, and bundled with the appends and results queued
// behind it. Run at once, a message appended mid-sentence would run the model on
// a conversation that lacks the answer in progress, and the model would answer
// it again.
//
// The frame is consumed, so a conversation both halves share is never appended
// to twice: the user half applies an append and consumes it, or, in realtime
// mode, passes it on without applying it.
func (a *AssistantAggregator) handleMessagesAppend(ctx context.Context, fr *frames.LLMMessagesAppendFrame) error {
	if fr.RealtimePatch != nil {
		a.context.ApplyRealtimePatch(fr.RealtimePatch)
	} else {
		a.warnIfNoPatchFromRealtimeService(ctx, fr)
		a.context.AddMessages(fr.Messages)
	}
	return a.pushContextWhenItsTurn(ctx, fr.RunLLM)
}

// pushContextWhenItsTurn pushes the context for a tool result or a context edit
// once the bot and the user are done talking.
//
// An edit that asks to run is treated as a tool result that asks to run is: held
// while the bot speaks, owed while the user speaks, and bundled with the edits
// and results queued behind it. Run at once, a message appended mid-sentence
// runs the model on a conversation that lacks the answer in progress, and the
// model answers it again. A push owed while the user speaks waits: the run their
// turn brings settles it, or else the next result or edit to arrive makes it.
func (a *AssistantAggregator) pushContextWhenItsTurn(ctx context.Context, runLLM bool) error {
	a.mu.Lock()
	if runLLM {
		a.contextPushOwed = true
	}
	push := a.contextPushOwed && !a.userSpeaking
	a.mu.Unlock()
	if !push {
		return nil
	}
	return a.maybePushContext(ctx)
}

// handleMessagesUpdate replaces the conversation from this side of the pipeline,
// and runs the model on it when asked.
func (a *AssistantAggregator) handleMessagesUpdate(ctx context.Context, fr *frames.LLMMessagesUpdateFrame) error {
	pendingBefore := pendingToolCallIDs(a.context)
	if fr.RealtimePatch != nil {
		a.context.ApplyRealtimePatch(fr.RealtimePatch)
	} else {
		a.warnIfNoPatchFromRealtimeService(ctx, fr)
		fr.ApplyTo(a.context)
	}
	if err := cancelFunctionCallsRemoved(ctx, a, a.context, pendingBefore, processor.Upstream); err != nil {
		return err
	}
	return a.pushContextWhenItsTurn(ctx, fr.RunLLM)
}

// handleMessagesTransform rewrites the conversation from this side of the
// pipeline, and runs the model on it when asked.
func (a *AssistantAggregator) handleMessagesTransform(
	ctx context.Context, fr *frames.LLMMessagesTransformFrame,
) error {
	pendingBefore := pendingToolCallIDs(a.context)
	if fr.RealtimePatch != nil {
		a.context.ApplyRealtimePatch(fr.RealtimePatch)
	} else {
		a.warnIfNoPatchFromRealtimeService(ctx, fr)
		a.transformMessages(ctx, fr.Transform)
	}
	if err := cancelFunctionCallsRemoved(ctx, a, a.context, pendingBefore, processor.Upstream); err != nil {
		return err
	}
	return a.pushContextWhenItsTurn(ctx, fr.RunLLM)
}

// warnIfNoPatchFromRealtimeService warns about a context edit that carries no
// patch from the realtime LLM service.
//
// A realtime LLM service that handles context edits with llm.RealtimeContextSync
// puts a patch on every edit it handles, having made the change in its
// provider's conversation. An edit that arrives here with no patch either got
// here another way, such as from a processor placed after the service, or passed
// through a service that does not use llm.RealtimeContextSync. Either way this
// aggregator has no record of a change at the provider.
func (a *AssistantAggregator) warnIfNoPatchFromRealtimeService(ctx context.Context, f frames.Frame) {
	if !a.llmKind().KeepsOwnConversationHistory() {
		return
	}
	slog.WarnContext(ctx, "a context edit changes the context only, as far as the assistant aggregator can "+
		"tell: it carries no patch from the realtime LLM service. Either it did not pass through the service, "+
		"so the provider's conversation is unchanged and the model still has the earlier messages, or the "+
		"service does not handle context edits with llm.RealtimeContextSync",
		"processor", a.Name(), "frame", f.Name())
}

// transformMessages applies the application's function to the conversation.
//
// A function that panics changes nothing and asks for nothing. An LLM run that
// an earlier frame asked for may have waited for this transform to be recorded
// first, as an append asking to run queued just ahead of it does. That run still
// has to go out before the panic goes on to be reported.
func (a *AssistantAggregator) transformMessages(
	ctx context.Context, transform func([]frames.Message) []frames.Message,
) {
	transformed := false
	defer func() {
		if transformed {
			return
		}
		if err := a.pushContextWhenItsTurn(ctx, false); err != nil {
			slog.ErrorContext(ctx, "could not push the context a failed transform held",
				"processor", a.Name(), "err", err)
		}
	}()
	a.context.TransformMessages(transform)
	transformed = true
}

// handleText folds one piece of the turn's text into the aggregation. original
// is what the piece contributes to the conversation, which for a spoken word is
// its written form rather than the pronunciation handed to the synthesizer.
//
// A piece that says it does not belong in the conversation is dropped here. That
// is how a turn driven by a word-timestamp TTS keeps the model's own text out:
// the text arrives saying so, and the words the synthesizer actually spoke
// arrive later saying the opposite, which is what makes an interruption leave
// exactly the words that were heard.
//
// speaker is who says the piece, for a TTS service that voices several
// speakers. That service takes each speaker's tag out of the text it speaks; it
// is written back where the speaker changes, so the LLM reads who said what.
func (a *AssistantAggregator) handleText(fr *frames.TextFrame, original string, speaker *frames.TranscriptionSpeaker) {
	// The text as the LLM wrote it, which a unit that is only tags has without
	// any words to show. Spaces count, too.
	if !fr.AppendToContext || original == "" {
		return
	}
	a.mu.Lock()
	if speaker != nil && (a.aggregationSpeaker == nil || *speaker != *a.aggregationSpeaker) {
		original = text.SpeakerTag(text.SpeakerIndex(speaker)) + original
		a.aggregationSpeaker = speaker
	}
	a.aggregation = append(a.aggregation,
		text.Part{Text: original, IncludesInterPartSpaces: fr.IncludesInterFrameSpaces})
	a.aggregationItemIDs = noteProviderItem(a.aggregationItemIDs, fr.LLMProviderItemID)
	a.mu.Unlock()
}

// rawOrText returns what an aggregated unit contributes to the conversation: its
// original written form where it has one, such as a code block with its
// delimiters, and its text otherwise.
func rawOrText(fr *frames.AggregatedTextFrame) string {
	if fr.RawText != "" {
		return fr.RawText
	}
	return fr.Text
}

// handleFunctionCallFrame applies one frame of a tool call's life to the
// conversation. The four arrive on two different goroutines: the two system
// frames as they are queued, the other two in turn behind the frames of the turn
// they belong to.
func (a *AssistantAggregator) handleFunctionCallFrame(ctx context.Context, f frames.Frame) error {
	switch fr := f.(type) {
	case *frames.FunctionCallsStartedFrame:
		a.handleFunctionCallsStarted(fr)
	case *frames.FunctionCallInProgressFrame:
		return a.handleFunctionCallInProgress(ctx, fr)
	case *frames.FunctionCallResultFrame:
		return a.handleFunctionCallResult(ctx, fr)
	case *frames.FunctionCallCancelFrame:
		return a.handleFunctionCallCancel(ctx, fr)
	}
	return nil
}

// handleFunctionCallsStarted records the announced calls as awaiting results. It
// writes nothing to the context: each call's own FunctionCallInProgressFrame
// writes its tool-use block and the placeholder answering it, which is what keeps
// the conversation balanced at every instant rather than only once the turn ends.
func (a *AssistantAggregator) handleFunctionCallsStarted(fr *frames.FunctionCallsStartedFrame) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, c := range fr.FunctionCalls {
		a.inProgress[c.ToolCallID] = nil
		a.announcedGroupIDs[c.ToolCallID] = fr.GroupID
	}
}

// hasPendingSiblings reports whether another call of groupID than toolCallID is
// still running or not yet in progress. toolCallID is the call settling now,
// which an intermediate result leaves in the map.
//
// A call whose tool message a context edit removed does not count: it settles
// without running inference, so nothing should wait for it.
func (a *AssistantAggregator) hasPendingSiblings(groupID, toolCallID string) bool {
	pending := pendingToolCallIDs(a.context)
	a.mu.Lock()
	defer a.mu.Unlock()
	for id, started := range a.inProgress {
		if id == toolCallID {
			continue
		}
		sibling := a.announcedGroupIDs[id]
		if started != nil {
			if _, ok := pending[id]; !ok {
				continue
			}
			sibling = started.GroupID
		}
		if sibling == groupID {
			return true
		}
	}
	return false
}

// handleFunctionCallInProgress writes the assistant message requesting this one
// call, immediately followed by the message that answers it: a placeholder
// result for an ordinary call, or an async-tool started message for a call the
// model does not wait on. The pair is written together, so no inference can ever
// read a tool-use block with nothing answering it.
//
// A cancel that overtook the frame is settled now that the call is in the
// conversation.
func (a *AssistantAggregator) handleFunctionCallInProgress(
	ctx context.Context, fr *frames.FunctionCallInProgressFrame,
) error {
	a.context.AddAssistantToolCall(frames.ToolCall{ID: fr.ToolCallID, Name: fr.FunctionName, Args: fr.Arguments})
	if fr.CancelOnInterruption {
		a.context.AddToolResult(frames.ToolResult{
			ID:      fr.ToolCallID,
			Name:    fr.FunctionName,
			Content: frames.ToolResultInProgress,
		})
	} else {
		a.context.AddMessage(frames.NewAsyncToolStartedMessage(fr.ToolCallID))
	}
	a.mu.Lock()
	a.inProgress[fr.ToolCallID] = fr
	delete(a.announcedGroupIDs, fr.ToolCallID)
	cancel, overtaken := a.cancelsAwaitingInProgress[fr.ToolCallID]
	delete(a.cancelsAwaitingInProgress, fr.ToolCallID)
	a.mu.Unlock()

	if overtaken {
		return a.handleFunctionCallCancel(ctx, cancel)
	}
	return nil
}

// handleFunctionCallResult applies one tool result to the context and decides
// whether generation re-runs on it. A final result replaces the call's
// placeholder in place, which is what keeps it next to the tool call it answers
// however long the call took and whatever was appended meanwhile.
func (a *AssistantAggregator) handleFunctionCallResult(
	ctx context.Context, fr *frames.FunctionCallResultFrame,
) error {
	a.mu.Lock()
	started, running := a.inProgress[fr.ToolCallID]
	a.mu.Unlock()
	if !running {
		slog.WarnContext(ctx, "tool result for a call that is not running",
			"processor", a.Name(), "tool", fr.FunctionName, "tool_call_id", fr.ToolCallID)
		return nil
	}

	if started == nil {
		// The call was announced but has not begun: there is no tool-use block in
		// the conversation yet, so there is nothing for this result to answer.
		slog.WarnContext(ctx, "tool result for a call that is not in progress",
			"processor", a.Name(), "tool", fr.FunctionName, "tool_call_id", fr.ToolCallID)
		return nil
	}

	if fr.FunctionName != started.FunctionName {
		// A result naming another function than the call in progress does not
		// answer that call.
		slog.WarnContext(ctx, "tool result does not match the call in progress, ignoring it",
			"processor", a.Name(), "tool", fr.FunctionName, "tool_call_id", fr.ToolCallID,
			"in_progress", started.FunctionName)
		return nil
	}

	if a.forgetIfRemovedFromContext(ctx, fr.ToolCallID) {
		// A context push owed to an earlier frame may have waited for this result.
		return a.pushContextWhenItsTurn(ctx, false)
	}

	groupID := started.GroupID
	props := fr.Properties
	if props.Final() {
		a.finishFunctionCall(fr, started)
	} else {
		a.recordIntermediateResult(ctx, fr)
	}

	// An image the call asked the user for goes into the conversation after the
	// call's result, and having added it is a reason to run the model.
	a.mu.Lock()
	image, hasImage := a.imageResults[fr.ToolCallID]
	delete(a.imageResults, fr.ToolCallID)
	a.mu.Unlock()
	runLLM := false
	if hasImage {
		runLLM = a.maybeAppendImageToContext(ctx, image)
	}
	// A result decides for itself whether to run. Only a call that completed
	// with no result leaves it to the image.
	if fr.Result != "" {
		runLLM = a.shouldRunLLM(fr, props, groupID)
	}

	// A push owed by an earlier result or append is made here once the way is
	// clear, whether or not this result asks to run: a burst can end with an
	// intermediate result, or one that declines, and the run asked for earlier in
	// it must not be lost.
	if err := a.pushContextWhenItsTurn(ctx, runLLM); err != nil {
		return err
	}

	// The callback is told the context now holds the result. It runs off the
	// frame path so that whatever it does cannot hold up the pipeline.
	if props != nil && props.OnContextUpdated != nil {
		a.runContextUpdated(fr.FunctionName+":"+fr.ToolCallID+":on_context_updated", props.OnContextUpdated)
	}
	return nil
}

// shouldRunLLM decides whether this result re-runs generation. An explicit
// choice, from the properties or the frame, wins. Otherwise a call that belongs
// to a group re-runs only as the last of its group to settle, so a turn that
// requested several calls answers once rather than once per call. Siblings
// announced but not yet in progress count too. A call with no group re-runs on
// its own.
func (a *AssistantAggregator) shouldRunLLM(
	fr *frames.FunctionCallResultFrame, props *frames.FunctionCallResultProperties, groupID string,
) bool {
	if fr.Result == "" {
		return false
	}
	switch {
	case props != nil && props.RunLLM != nil:
		return *props.RunLLM
	case fr.RunLLM != nil:
		return *fr.RunLLM
	case groupID != "":
		return !a.hasPendingSiblings(groupID, fr.ToolCallID)
	default:
		return true
	}
}

// finishFunctionCall applies a call's final result and stops tracking it. A
// result that settles in place replaces the call's placeholder; a deferred one
// gets an async-tool final message appended instead, since by now the
// conversation has moved past the point the placeholder sits at.
func (a *AssistantAggregator) finishFunctionCall(
	fr *frames.FunctionCallResultFrame, started *frames.FunctionCallInProgressFrame,
) {
	deferred := a.isDeferred(started)

	a.mu.Lock()
	delete(a.inProgress, fr.ToolCallID)
	a.mu.Unlock()

	result := fr.Result
	if result == "" {
		result = toolResultCompleted
	}
	if deferred {
		// The conversation moved on while the call ran, so the model is told about
		// the result in a developer message rather than in the tool result it has
		// already read.
		a.context.AddMessage(frames.NewAsyncToolFinalMessage(fr.ToolCallID, result))
		return
	}
	a.context.UpdateToolResult(fr.ToolCallID, result)
}

// isDeferred reports whether a call's final result has to be delivered as a
// deferred message rather than settled into the placeholder answering it.
//
// A call the model does not wait on (CancelOnInterruption false) whose result
// arrives before the conversation moved on is indistinguishable from one it
// waits on, and settles the same way: its started placeholder becomes the tool
// result, and the model reads an ordinary call. The conversation alone decides.
//
// The result is deferred when a user or developer message follows the
// placeholder: something the user said, new task instructions, or an
// intermediate update from this call. Assistant messages are ignored, so filler
// spoken with a TTSSpeakFrame while the call runs does not defer it, whoever
// spoke it, and neither does text the model wrote after seeing the placeholder
// with no user turn in between, as when an ungrouped sibling's result runs
// generation. Other calls' placeholders, results and deferred messages are
// ignored too, so parallel fast calls all settle in place.
func (a *AssistantAggregator) isDeferred(started *frames.FunctionCallInProgressFrame) bool {
	if started == nil || started.CancelOnInterruption {
		return false
	}
	afterPlaceholder := false
	for _, m := range a.context.Messages() {
		if m.IsLLMSpecific() {
			continue
		}
		if !afterPlaceholder {
			afterPlaceholder = answersToolCall(m, started.ToolCallID)
			continue
		}
		if len(m.ToolResults) > 0 || m.Role == frames.RoleAssistant {
			// A sibling's placeholder or result, or assistant output.
			continue
		}
		if p, ok := frames.ParseAsyncToolMessage(m); ok && p.ToolCallID != started.ToolCallID {
			// A sibling's deferred update or result.
			continue
		}
		return true
	}
	return !afterPlaceholder
}

// forgetIfRemovedFromContext stops tracking a call whose tool message a context
// edit removed, and reports whether it did. The edit also canceled the call, so
// the LLM is told nothing more about it.
func (a *AssistantAggregator) forgetIfRemovedFromContext(ctx context.Context, toolCallID string) bool {
	if _, ok := pendingToolCallIDs(a.context)[toolCallID]; ok {
		return false
	}
	slog.DebugContext(ctx, "function call is no longer in the context",
		"processor", a.Name(), "tool_call_id", toolCallID)
	a.mu.Lock()
	delete(a.inProgress, toolCallID)
	a.mu.Unlock()
	return true
}

// answersToolCall reports whether the message carries the result answering
// toolCallID, which is the placeholder while the call is still running.
func answersToolCall(m frames.Message, toolCallID string) bool {
	for _, r := range m.ToolResults {
		if r.ID == toolCallID {
			return true
		}
	}
	return false
}

// recordIntermediateResult appends an async-tool intermediate message, leaving
// the call running. Only a call the model does not wait on reports these.
func (a *AssistantAggregator) recordIntermediateResult(
	ctx context.Context, fr *frames.FunctionCallResultFrame,
) {
	if fr.Result == "" {
		slog.WarnContext(ctx, "intermediate tool result with no result",
			"processor", a.Name(), "tool", fr.FunctionName, "tool_call_id", fr.ToolCallID)
		return
	}
	a.context.AddMessage(frames.NewAsyncToolIntermediateMessage(fr.ToolCallID, fr.Result))
}

// handleFunctionCallCancel settles a canceled call in the conversation, so the
// tool-use block it answers stays answered rather than being left in progress
// for the rest of the session.
//
// An ordinary call's placeholder is marked canceled where it sits. A call the
// model does not wait on is settled with an async-tool message instead, the same
// channel its results would have arrived on.
//
// The frame says whether inference follows. Only a call canceled by its own
// deadline asks for it, and only then is there nothing else to run it: an
// interruption must not answer over the user, and a cancellation the model asked
// for is answered by the result of the tool that asked.
func (a *AssistantAggregator) handleFunctionCallCancel(
	ctx context.Context, fr *frames.FunctionCallCancelFrame,
) error {
	a.mu.Lock()
	started, tracked := a.inProgress[fr.ToolCallID]
	if !tracked {
		a.mu.Unlock()
		return nil
	}
	if started == nil {
		// The cancel overtook the call's in-progress frame, which the output
		// transport holds behind the speech before the call. That frame is
		// uninterruptible and always lands; the cancel is settled then, so the
		// call's group keeps waiting for it meanwhile.
		a.cancelsAwaitingInProgress[fr.ToolCallID] = fr
		a.mu.Unlock()
		return nil
	}
	a.mu.Unlock()

	if a.forgetIfRemovedFromContext(ctx, fr.ToolCallID) {
		return nil
	}

	a.mu.Lock()
	delete(a.inProgress, fr.ToolCallID)
	sync := started.CancelOnInterruption
	groupID := started.GroupID
	speaking := a.userSpeaking
	a.mu.Unlock()

	if sync {
		a.context.UpdateToolResult(fr.ToolCallID, toolResultCanceled)
	} else {
		a.context.AddMessage(frames.NewAsyncToolCanceledMessage(fr.ToolCallID))
	}

	if !fr.RunLLM || speaking {
		return nil
	}
	// Hold off while siblings from the same response are still running:
	// whichever of them settles last runs inference, with this cancellation
	// already in the conversation.
	if groupID != "" && a.hasPendingSiblings(groupID, fr.ToolCallID) {
		return nil
	}
	// The run is owed from here on. With a context edit or a result queued behind
	// this cancellation, the push waits for that frame, and one that asks for no
	// run itself, such as an update that does not run the LLM, then makes the push
	// this cancellation is owed.
	a.mu.Lock()
	a.contextPushOwed = true
	a.mu.Unlock()
	return a.maybePushContext(ctx)
}

// maybePushContext pushes the context a tool result or a context edit asked for,
// or holds it: while more results or edits are queued, so that they share one
// run, and while the bot is speaking.
//
// The context frame goes upstream and asks the LLM to run: a cascade LLM runs
// inference on the context, which now holds the result or the edit, and a
// realtime LLM service asks its provider for a response.
func (a *AssistantAggregator) maybePushContext(ctx context.Context) error {
	if a.HasQueuedFrame(makesContextPush) {
		// More results or edits are already on their way. Leaving the push to
		// the last of them answers the whole batch with one inference instead of
		// one each. The push stays owed until it happens, so the last frame makes
		// it whether or not that frame asks to run.
		return nil
	}

	a.mu.Lock()
	speaking := a.botSpeaking
	if speaking {
		// Deferred rather than dropped: BotStoppedSpeakingFrame pushes it. Results
		// arriving meanwhile accumulate in the context and share this one push, so
		// the bot answers once rather than talking over itself.
		a.pushOnBotStopped = true
	}
	a.mu.Unlock()
	if speaking {
		return nil
	}
	return a.pushContextFrame(ctx, processor.Upstream)
}

// Developer-role messages written to the conversation when the toolset changes
// under WithToolChangeMessages. The names are sorted, comma-separated and
// wrapped in backticks.
const (
	toolActivationMessage = "The following function(s) have just been added and may now be called: " +
		"%s. Any previously available functions remain available."
	toolDeactivationMessage = "The following function(s) have just been removed and should not be called: " +
		"%s. Any previously available functions remain available. " +
		"The removed function(s) may become available again later, in which case " +
		"you will be informed."
)

// maybeAddToolChangeMessages appends a developer message describing what the new
// toolset adds and removes against the one the conversation currently
// advertises.
//
// It does nothing unless the aggregator was built with WithToolChangeMessages,
// and nothing when the diff is empty. Only the standard tools are diffed; tools
// written in one provider's own format are ignored.
//
// Both halves call it on every LLMSetToolsFrame they handle. Whichever half
// handles the frame first computes a real diff against the shared conversation
// and writes the announcement; by the time the other one sees it, if it does at
// all, the conversation already holds the new tools, so its diff is empty and no
// second message is written. That holds whichever way the frame travels.
func maybeAddToolChangeMessages(enabled bool, ctx *frames.LLMContext, newTools []frames.Tool) {
	if !enabled {
		return
	}
	names := func(tools []frames.Tool) map[string]struct{} {
		out := make(map[string]struct{}, len(tools))
		for _, t := range tools {
			out[t.Name] = struct{}{}
		}
		return out
	}
	old, fresh := names(ctx.Tools()), names(newTools)
	added, removed := missingFrom(fresh, old), missingFrom(old, fresh)
	if len(added) == 0 && len(removed) == 0 {
		return
	}

	var parts []string
	if len(added) > 0 {
		parts = append(parts, fmt.Sprintf(toolActivationMessage, quoteNames(added)))
	}
	if len(removed) > 0 {
		parts = append(parts, fmt.Sprintf(toolDeactivationMessage, quoteNames(removed)))
	}
	ctx.AddMessage(frames.Message{Role: frames.RoleDeveloper, Text: strings.Join(parts, " ")})
}

// missingFrom returns the names in a that b does not have.
func missingFrom(a, b map[string]struct{}) []string {
	var out []string
	for n := range a {
		if _, ok := b[n]; !ok {
			out = append(out, n)
		}
	}
	return out
}

// quoteNames renders tool names the way the announcement lists them: sorted,
// comma-separated and wrapped in backticks.
func quoteNames(names []string) string {
	sort.Strings(names)
	quoted := make([]string, len(names))
	for i, n := range names {
		quoted[i] = "`" + n + "`"
	}
	return strings.Join(quoted, ", ")
}

// makesContextPush reports whether f is a frame whose handler makes a context
// push that is owed: a tool result or a context edit.
func makesContextPush(f frames.Frame) bool {
	switch f.(type) {
	case *frames.FunctionCallResultFrame, *frames.LLMMessagesAppendFrame,
		*frames.LLMMessagesUpdateFrame, *frames.LLMMessagesTransformFrame:
		return true
	}
	return false
}

// pushContextFrame pushes the current context in dir: upstream it runs
// generation, downstream it announces the conversation as it now stands. Only
// an upstream push runs the LLM, so only that one clears a deferred or owed
// push. A downstream one, such as the record of a finished assistant turn,
// leaves a held or owed run in place.
func (a *AssistantAggregator) pushContextFrame(ctx context.Context, dir processor.Direction) error {
	_, err := a.PushContextFrame(ctx, dir)
	return err
}

// pushDeferredContext runs the generation a tool result deferred while the bot
// was speaking. It stays deferred while the user is speaking, whose turn ends by
// running the LLM anyway.
func (a *AssistantAggregator) pushDeferredContext(ctx context.Context) error {
	a.mu.Lock()
	deferred := a.pushOnBotStopped && !a.userSpeaking
	a.mu.Unlock()
	if !deferred {
		return nil
	}
	return a.pushContextFrame(ctx, processor.Upstream)
}

// runContextUpdated runs a result's context-updated callback on a task of its
// own, kept so that the end of the session can cancel it and wait for it.
func (a *AssistantAggregator) runContextUpdated(name string, fn func(ctx context.Context) error) {
	taskCtx := a.taskCtx
	if taskCtx == nil {
		// Setup has not run, so there is no lifetime to attach to.
		return
	}
	a.contextUpdatedTasks.create(taskCtx, a.TaskManager(), name,
		func(ctx context.Context) {
			if err := fn(ctx); err != nil && ctx.Err() == nil {
				slog.Error("tool result context-updated callback", "processor", a.Name(), "err", err)
			}
		})
}

// handleSpeakingState tracks who holds the floor, which is what tells a tool
// result whether re-running generation now would talk over somebody. The bot
// falling silent is also when a deferred re-run finally happens.
func (a *AssistantAggregator) handleSpeakingState(
	ctx context.Context, f frames.Frame, dir processor.Direction,
) error {
	a.mu.Lock()
	switch f.(type) {
	case *frames.UserStartedSpeakingFrame:
		a.userSpeaking = true
	case *frames.UserStoppedSpeakingFrame:
		a.userSpeaking = false
	case *frames.BotStartedSpeakingFrame:
		a.botSpeaking = true
	case *frames.BotStoppedSpeakingFrame:
		a.botSpeaking = false
	}
	a.mu.Unlock()

	if err := a.PushFrame(ctx, f, dir); err != nil {
		return err
	}
	if _, stopped := f.(*frames.BotStoppedSpeakingFrame); !stopped {
		return nil
	}
	return a.pushDeferredContext(ctx)
}

// openTurnForSpeech opens a turn for speech that will be recorded, when none is
// open.
func (a *AssistantAggregator) openTurnForSpeech(ctx context.Context, f *frames.TTSStartedFrame) {
	a.mu.Lock()
	open := a.turnStartedAt != ""
	a.mu.Unlock()
	if f.AppendToContext && !open {
		a.openTurn(ctx)
	}
}

// openTurn marks an assistant turn open and reports that the bot has begun. A
// response starting while one is open starts it anew: the turn is reported again,
// and dates from the later start.
func (a *AssistantAggregator) openTurn(ctx context.Context) {
	a.mu.Lock()
	a.turnStartedAt = frames.NowTimestamp()
	a.mu.Unlock()
	a.Events().Call(ctx, EventAssistantTurnStarted, a)
}

// commit closes the assistant turn out, writing what it said to the
// conversation as one message and reporting the turn. A turn that was never
// opened writes nothing, so text arriving with no turn around it waits for one
// rather than landing on its own.
//
// interrupted says whether the turn was cut off rather than finishing, which is
// what tells a consumer that what the bot said is not what it meant to say.
func (a *AssistantAggregator) commit(ctx context.Context, interrupted bool) error {
	a.mu.Lock()
	startedAt := a.turnStartedAt
	if startedAt == "" {
		a.mu.Unlock()
		return nil
	}
	// Whichever frame closes it, a turn cut short by an interruption is
	// reported as interrupted.
	interrupted = interrupted || a.turnInterrupted
	a.turnInterrupted = false
	a.mu.Unlock()

	said, err := a.pushAggregation(ctx)
	if err != nil {
		return err
	}
	// What is reported is what the bot said, so the protocol markers that
	// prefixed the reply come out. The conversation keeps them, since the model
	// reads its own earlier verdicts back.
	if said != "" {
		said = stripSeenMarkers(said, a.markersSeen())
	}
	// The context keeps the expression tags the LLM wrote; the transcript is the
	// words.
	if said != "" && a.expressive {
		said = formatter.StripExpressionTags(said)
	}

	a.Events().Call(ctx, EventAssistantTurnStopped, a, AssistantTurnStopped{
		Content:     said,
		Interrupted: interrupted,
		Timestamp:   startedAt,
	})

	// A turn that said nothing is reported but not announced to the pipeline:
	// there is no text for anything downstream to record.
	if said != "" {
		if err := a.BroadcastFrame(ctx, func() frames.Frame {
			return frames.NewLLMContextAssistantTurnFrame(said, startedAt)
		}); err != nil {
			return err
		}
	}

	// The turn stays open until it is closed out, so an interruption that cuts
	// the close short still finds a turn to report.
	a.mu.Lock()
	a.turnStartedAt = ""
	a.mu.Unlock()
	return nil
}

// pushAggregation writes what the turn has said so far to the conversation,
// empties the aggregation, and announces the conversation as it now stands. It
// returns what was written, which is empty when nothing was said.
//
// The timestamp frame that follows marks when the message was written, for
// anything building a transcript alongside the conversation.
func (a *AssistantAggregator) pushAggregation(ctx context.Context) (string, error) {
	said, err := a.addAggregationToContext(ctx)
	if err != nil || said == "" {
		return said, err
	}

	// A run a tool result deferred or owes is kept for whatever releases it.
	if err := a.pushContextFrame(ctx, processor.Downstream); err != nil {
		return said, err
	}
	return said, a.PushFrame(ctx,
		frames.NewLLMContextAssistantTimestampFrame(frames.NowTimestamp()), processor.Downstream)
}

// addAggregationToContext writes what the turn has said so far to the
// conversation and empties the aggregation. It returns what
// was written, which is empty when nothing was said.
//
// On its own it serves a write in the middle of an open turn (an image from the
// user arriving mid-reply, say): the frames announcing the conversation belong
// to the turn's real end, not to this write, so it pushes none of them. A
// realtime LLM service is still told which of its provider's items the message
// was written from.
func (a *AssistantAggregator) addAggregationToContext(ctx context.Context) (string, error) {
	a.mu.Lock()
	parts, itemIDs := a.aggregation, a.aggregationItemIDs
	a.aggregation, a.aggregationItemIDs = nil, nil
	if len(parts) > 0 {
		a.aggregationSpeaker = nil
		a.resetThought()
	}
	taggedAfterLLM := a.taggedAfterLLM
	a.mu.Unlock()

	if len(parts) == 0 {
		return "", nil
	}
	said := text.Concatenate(parts)
	// The LLM writes its own replies' tags, or a tagger writes them and the
	// LLM, never taught them, reads its replies as plain words.
	if a.expressive && taggedAfterLLM {
		said = formatter.StripExpressionTags(said)
		if said == "" {
			return "", nil
		}
	}
	message := a.context.AddMessage(frames.Message{Role: frames.RoleAssistant, Text: said})
	return said, pushRealtimeMessageWritten(ctx, a, message, itemIDs, processor.Upstream)
}

// handleImageOrFileFrame writes an image into the conversation, the user's or
// one the assistant generated, or a file from the user.
func (a *AssistantAggregator) handleImageOrFileFrame(ctx context.Context, f frames.Frame) error {
	switch fr := f.(type) {
	case *frames.UserImageRawFrame:
		return a.handleUserImageFrame(ctx, fr)
	case *frames.AssistantImageRawFrame:
		return a.handleAssistantImageFrame(ctx, fr)
	case *frames.UserFileRawFrame:
		return a.handleUserFileFrame(ctx, fr)
	}
	return nil
}

// handleUserFileFrame writes a file from the user into the conversation, and
// runs the model unless the frame says not to.
//
// What the bot has said so far goes in first, so the file lands after it. That
// matters beyond the order of events: RemoveInvalidFileMessage only considers
// messages after the last assistant message, so a file written ahead of a reply
// committed later could never be removed if the provider rejected it. The turn
// stays open, and its frames go out at its real end.
func (a *AssistantAggregator) handleUserFileFrame(ctx context.Context, fr *frames.UserFileRawFrame) error {
	if !fr.AppendToContext {
		return nil
	}
	if _, err := a.addAggregationToContext(ctx); err != nil {
		return err
	}
	slog.DebugContext(ctx, "appending a user file to the conversation",
		"processor", a.Name(), "format", fr.Format)
	a.context.AddFileFrameMessage(fr.Type, fr.Format, fr.File, fr.Text, fr.Filename, frames.RoleUser)
	if fr.RunLLM == nil || *fr.RunLLM {
		return a.pushContextFrame(ctx, processor.Upstream)
	}
	return nil
}

// handleUserImageFrame writes an image from the user into the conversation.
//
// An image a tool call asked for is held until the call's result arrives, so
// it lands after the result rather than ahead of it, and the call is told the
// image has been taken, which is what lets it complete. Any other image is
// written now, after whatever the bot has said so far, and runs the model
// unless the frame says not to.
func (a *AssistantAggregator) handleUserImageFrame(ctx context.Context, fr *frames.UserImageRawFrame) error {
	req := fr.Request
	forCall := false
	if req != nil && req.ToolCallID != "" {
		a.mu.Lock()
		if _, forCall = a.inProgress[req.ToolCallID]; forCall {
			a.imageResults[req.ToolCallID] = fr
		}
		a.mu.Unlock()
	}

	if forCall {
		if req.ResultCallback != nil {
			if err := req.ResultCallback(ctx, "", nil); err != nil {
				slog.WarnContext(ctx, "image request result callback failed",
					"processor", a.Name(), "tool_call_id", req.ToolCallID, "err", err)
			}
		}
		return nil
	}

	// What the bot has said so far goes in first, so the image lands after it.
	// The turn stays open, and its frames go out at its real end.
	if _, err := a.addAggregationToContext(ctx); err != nil {
		return err
	}
	if a.maybeAppendImageToContext(ctx, fr) && (fr.RunLLM == nil || *fr.RunLLM) {
		return a.pushContextFrame(ctx, processor.Upstream)
	}
	return nil
}

// handleAssistantImageFrame writes an image the assistant generated into the
// conversation, as the assistant's. The image as it was produced goes in when
// the frame carries it, rather than the pixels shown.
func (a *AssistantAggregator) handleAssistantImageFrame(
	ctx context.Context, fr *frames.AssistantImageRawFrame,
) error {
	slog.DebugContext(ctx, "appending an assistant image to the conversation",
		"processor", a.Name(), "width", fr.Width, "height", fr.Height)
	var err error
	if len(fr.OriginalData) > 0 && fr.OriginalMIMEType != "" {
		err = a.context.AddImageFrameMessage(
			fr.OriginalMIMEType, fr.Width, fr.Height, fr.OriginalData, "", frames.RoleAssistant)
	} else {
		err = a.context.AddImageFrameMessage(
			fr.Format, fr.Width, fr.Height, fr.Image, "", frames.RoleAssistant)
	}
	if err != nil {
		a.PushError(ctx, "add an assistant image to the conversation", err)
	}
	return nil
}

// maybeAppendImageToContext writes an image from the user into the
// conversation when the frame asks for it, and reports whether it did.
func (a *AssistantAggregator) maybeAppendImageToContext(ctx context.Context, fr *frames.UserImageRawFrame) bool {
	if !fr.AppendToContext {
		return false
	}
	slog.DebugContext(ctx, "appending a user image to the conversation",
		"processor", a.Name(), "width", fr.Width, "height", fr.Height)
	if err := a.context.AddImageFrameMessage(
		fr.Format, fr.Width, fr.Height, fr.Image, fr.Text, frames.RoleUser); err != nil {
		a.PushError(ctx, "add a user image to the conversation", err)
		return false
	}
	return true
}

// assistantTurnInterruptedFrame closes an interrupted assistant turn after the
// text queued ahead of it.
//
// The assistant aggregator queues this to itself on an interruption, so the
// words already played to the user are added to the turn before it closes.
type assistantTurnInterruptedFrame struct {
	frames.BaseControlFrame
}

func newAssistantTurnInterruptedFrame() *assistantTurnInterruptedFrame {
	return &assistantTurnInterruptedFrame{
		BaseControlFrame: frames.NewBaseControlFrame("AssistantTurnInterruptedFrame"),
	}
}

// handleInterruptions starts closing out a turn cut off by an interruption.
//
// The output transport releases each word downstream as it is played, and the
// InterruptionFrame is a system frame, so it jumps ahead of the text frames
// already waiting in this processor's queue. The user already heard those
// words. Instead of closing the turn now, a frame is queued behind them, so they
// are added to this turn before it closes. With no turn open, the aggregation is
// reset straight away.
func (a *AssistantAggregator) handleInterruptions(ctx context.Context) error {
	a.mu.Lock()
	// The output transport sends a BotStoppedSpeakingFrame right after the
	// interruption, and it is handled before the turn closes. Drop the context
	// push waiting for it: it belongs to the canceled response. An owed push
	// goes with it: the user's new turn brings a run of its own.
	a.pushOnBotStopped = false
	a.contextPushOwed = false
	open := a.turnStartedAt != ""
	if open {
		a.turnInterrupted = true
	}
	a.mu.Unlock()

	if !open {
		a.reset()
		return nil
	}
	return a.QueueFrame(ctx, newAssistantTurnInterruptedFrame(), processor.Downstream)
}

// handleAssistantTurnInterrupted closes out the interrupted turn once the words
// queued ahead of the interruption are in: whatever the bot had said by then is
// committed, so the context reflects what was actually heard, and anything left
// over is dropped rather than carried into the next turn. The turn's own end
// frame may have been waiting in the queue too, and already closed it, in which
// case there is nothing left to do.
//
// It does no tool balancing. Every call in flight already has a message
// answering it, written when the call started, so the context is valid as it
// stands. A call the interruption cancels is resolved by its own cancel frame,
// which marks that message canceled where it sits. Appending anything here
// instead would put it after whatever a new user turn has meanwhile added,
// separating a result from the call it answers for the rest of the session.
func (a *AssistantAggregator) handleAssistantTurnInterrupted(ctx context.Context) error {
	a.mu.Lock()
	interrupted := a.turnInterrupted
	a.mu.Unlock()
	if !interrupted {
		return nil
	}
	err := a.commit(ctx, true)
	a.reset()
	return err
}

// reset drops what the turn has gathered and not written, and the thought being
// collected. A run a tool result or an appended message deferred or owes is
// kept: a response starting, an upstream push or an interruption settles it.
func (a *AssistantAggregator) reset() {
	a.mu.Lock()
	a.aggregation, a.aggregationItemIDs = nil, nil
	a.aggregationSpeaker = nil
	a.resetThought()
	a.mu.Unlock()
}

// resetThought drops the thought being collected. The caller holds mu.
func (a *AssistantAggregator) resetThought() {
	a.thought = nil
	a.thoughtToContext = false
	a.thoughtLLM = ""
}

// suppressed runs the mute strategies and reports whether this user-input frame
// should be dropped. It emits UserMute frames on a change of state.
//
// Whether this frame is dropped is decided by the mute state as it stood before
// the frame arrived, not by what the frame does to it. The frame that starts the
// bot speaking is what mutes the user, and it is not itself user input; the
// frame that unmutes them is likewise the bot falling silent. Deciding after the
// strategies had run would shift the mute window by one frame at each end.
func (u *UserAggregator) suppressed(ctx context.Context, f frames.Frame) bool {
	switch f.(type) {
	case *frames.StartFrame, *frames.EndFrame, *frames.CancelFrame:
		// Lifecycle frames are never muted and must not move the mute state:
		// deciding on the StartFrame would announce the user muted before the
		// StartFrame had reached anything downstream.
		return false
	}
	u.muteMu.Lock()
	defer u.muteMu.Unlock()

	drop := u.muted && isUserInput(f)
	if drop {
		slog.DebugContext(ctx, "frame suppressed, the user is muted",
			"processor", u.Name(), "frame", f.Name())
	}

	muted := false
	for _, m := range u.muteStrategies {
		if m.ShouldMute(f) { // call all, so each updates its state
			muted = true
		}
	}
	if muted != u.muted {
		u.muted = muted
		if muted {
			u.Events().Call(ctx, EventUserMuteStarted, u)
			_ = u.BroadcastFrame(ctx, func() frames.Frame { return frames.NewUserMuteStartedFrame() })
		} else {
			u.Events().Call(ctx, EventUserMuteStopped, u)
			_ = u.BroadcastFrame(ctx, func() frames.Frame { return frames.NewUserMuteStoppedFrame() })
		}
	}
	return drop
}

// isUserInput reports whether a frame carries something the user did, which is
// what muting suppresses. Everything else passes whatever the mute state is.
func isUserInput(f frames.Frame) bool {
	switch f.(type) {
	case *frames.InterruptionFrame,
		*frames.VADUserStartedSpeakingFrame, *frames.VADUserStoppedSpeakingFrame,
		*frames.ProposedUserStartedSpeakingFrame, *frames.ProposedUserStoppedSpeakingFrame,
		*frames.UserStartedSpeakingFrame, *frames.UserStoppedSpeakingFrame,
		frames.InputAudioFrame,
		*frames.InterimTranscriptionFrame, *frames.TranscriptionFrame,
		*frames.TranscriptionFinalizedFrame, *frames.EagerTranscriptionFrame,
		*frames.UserBackchannelFrame:
		return true
	}
	return false
}

// queuedBroadcast sends a frame a strategy raised both ways: the downstream copy
// is queued back into this processor rather than pushed, so it flows through the
// aggregation and the strategies on its way out, while the upstream copy goes
// straight to the neighbor.
//
// The two copies are marked as broadcast siblings, as BroadcastFrame marks them, so
// observers report the moment once. The downstream one has not been sent
// anywhere yet: it still has to be handled here, and whether it travels on at
// all is for that handling to decide. A muted user's copy is dropped there,
// and observers skip the upstream sibling, so the moment goes unreported.
func (u *UserAggregator) queuedBroadcast(ctx context.Context, build func() frames.Frame) {
	down, up := build(), build()
	down.Base().SetBroadcastSiblingID(up.ID())
	up.Base().SetBroadcastSiblingID(down.ID())
	_ = u.QueueFrame(ctx, down, processor.Downstream)
	_ = u.PushFrame(ctx, up, processor.Upstream)
}

// Push implements turns.Emitter.
func (u *UserAggregator) Push(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	return u.PushFrame(ctx, f, dir)
}

// BroadcastFrame, which turns.Emitter also requires, is promoted from processor.Base.

// onTurnStarted broadcasts the turn-start decision and barges in, and feeds the
// idle controller a synthetic user-started frame so it tracks the turn.
// The aggregation deliberately survives this. The words that opened the turn are
// the turn's first words: a start strategy that holds out for a few of them only
// decides once they have been transcribed, and by then they are already
// aggregated. Clearing here would throw away exactly the speech that caused the
// turn, leaving it to close having produced nothing. Speech that must not count
// is dropped explicitly instead, by a strategy asking for it through
// onResetAggregation.
func (u *UserAggregator) onTurnStarted(
	ctx context.Context, strategy turns.StartStrategy, params turns.UserTurnStartedParams,
) {
	// Unless the bot is waiting for the user, it is thinking, speaking or
	// running a function call, and the interruption below cancels that.
	interruptedBot := params.EnableInterruptions && !u.idle.WaitingForUser()
	u.mu.Lock()
	u.turnStartedAt = frames.NowTimestamp()
	u.wholeTurn = ""
	u.turnInterruptedBot = interruptedBot
	u.turnAnswerVoided = false
	u.mu.Unlock()

	if params.EnableUserSpeakingFrames {
		_ = u.BroadcastFrame(ctx, func() frames.Frame { return frames.NewUserStartedSpeakingFrame() })
	}
	u.idle.Process(frames.NewUserStartedSpeakingFrame())
	if params.EnableInterruptions {
		_ = u.BroadcastInterruption(ctx)
	}
	u.Events().Call(ctx, EventUserTurnStarted, u, strategy)
}

// onInferenceTriggered commits what the user has said so far and runs the LLM on
// it, without the turn being over.
//
// For most strategies this arrives together with the turn ending and is the
// moment the answer starts being written. It matters on its own when
// finalization is deferred to a separate judge: the detector says there is
// enough to answer, and the answer begins while the judge is still deciding,
// rather than after it. Anything the user adds before the turn actually ends is
// committed by onTurnStopped, which runs the LLM again on it.
func (u *UserAggregator) onInferenceTriggered(
	ctx context.Context, strategy turns.StopStrategy, speculation *turns.UserTurnSpeculation,
) {
	if speculation != nil && !u.llmKind().AnswersUserTurnsOnItsOwn() {
		// The turn is still open, so nothing is committed: the inference runs
		// against a provisional conversation and the aggregation keeps
		// accumulating for whenever the turn does end.
		if u.logHookFailure(turns.EventUserTurnInferenceTriggered, u.runSpeculativeInference(ctx, *speculation)) {
			return
		}
		u.Events().Call(ctx, EventUserTurnInferenceTriggered, u, strategy)
		return
	}
	if u.llmKind().AnswersUserTurnsOnItsOwn() {
		// Nothing is committed here. The service is generating from the audio
		// rather than from the conversation, and the user's transcript arrives
		// late; the assistant starting to answer is what writes it.
		u.Events().Call(ctx, EventUserTurnInferenceTriggered, u, strategy)
		return
	}
	// What is committed now is the segment since the last commit, so it is kept
	// alongside the rest of the turn: the report of the turn ending carries
	// everything the user said, not just the tail nobody answered yet.
	segment, err := u.maybeRun(ctx, u.turn.ProcessFromHook)
	if u.logHookFailure(turns.EventUserTurnInferenceTriggered, err) {
		return
	}
	u.rememberSegment(segment)
	u.Events().Call(ctx, EventUserTurnInferenceTriggered, u, strategy)
}

// runSpeculativeInference runs an inference for a turn that has not ended.
//
// The turn is still open, so the conversation must not record it. The inference
// runs against a provisional copy carrying the speculated turn and its reading: nothing
// here touches the real conversation, and the aggregation keeps accumulating for
// whenever the turn does end. The reply is held downstream until the turn is
// confirmed, and discarded if it is not.
func (u *UserAggregator) runSpeculativeInference(ctx context.Context, s turns.UserTurnSpeculation) error {
	// The turn is broadcast as a speculation first. Queued ahead of the
	// inference, it passes the LLM before the response is held, while the turn
	// written once it ends waits for the inference to finish.
	u.mu.Lock()
	startedAt := u.turnStartedAt
	var perception []expressive.PerceptionSignal
	if u.expressive {
		perception = s.Perception
	}
	// The speculated turn is what of the turn the conversation lacks:
	// transcripts committed earlier in the turn but not written, then the
	// prediction. What an earlier inference in the turn wrote is already there.
	said := text.Concatenate(append(slices.Clone(u.aggregation), text.Part{Text: s.Text}))
	u.mu.Unlock()
	_ = u.BroadcastFrame(ctx, func() frames.Frame {
		turn := frames.NewLLMContextUserTurnFrame(said, startedAt)
		turn.Perception = perception
		turn.Speculation = true
		return turn
	})

	provisional := frames.NewLLMContext(u.context.System())
	provisional.SetMessages(append(u.context.Messages(), frames.Message{
		Role: frames.RoleUser,
		Text: withPerception(said, perception),
	}))
	provisional.SetTools(u.context.Tools())
	provisional.SetToolChoice(u.context.ToolChoice())

	f := frames.NewLLMContextFrame(provisional)
	f.Speculation = true
	_ = u.PushFrame(ctx, f, processor.Downstream)
	// A stop strategy that waits for the inference decides on this one too. It
	// runs from the controller's hook, which holds its lock.
	if err := u.turn.ProcessFromHook(f); err != nil {
		return &strategyError{err: err}
	}
	return nil
}

// onTurnResumed voids the answer started for the turn so far when the user
// speaks again in it. An interruption stops that answer wherever it got to. A
// turn that does not interrupt the bot only withdraws a speculation.
func (u *UserAggregator) onTurnResumed(ctx context.Context, params turns.UserTurnResumedParams) {
	if !params.InferenceTriggered {
		return
	}
	if params.EnableInterruptions {
		_ = u.BroadcastInterruption(ctx)
		// An answer ran only if the turn's words were written for it.
		u.mu.Lock()
		u.turnAnswerVoided = u.wholeTurn != ""
		u.mu.Unlock()
		return
	}
	_ = u.BroadcastFrame(ctx, func() frames.Frame { return frames.NewUserTurnResponseCancelFrame() })
}

// onSpeculationCanceled withdraws a speculative reply.
//
// It is broadcast rather than queued, so it reaches the gate holding that reply
// ahead of the turn end that may follow it. Queued, it would arrive after, and
// the gate would have released the reply this withdraws.
func (u *UserAggregator) onSpeculationCanceled(ctx context.Context) {
	_ = u.BroadcastFrame(ctx, func() frames.Frame { return frames.NewUserTurnResponseCancelFrame() })
}

// onResetAggregation drops the speech aggregated so far, at a start strategy's
// request. It is how words that must not count toward a turn are discarded:
// anything said before a wake phrase, or an utterance too short to open one.
// Since a turn beginning no longer clears the aggregation, this is the only way
// such speech is kept out of the conversation.
//
// The turn's reading of how the user spoke goes with it, since that speech is
// no longer part of the turn.
func (u *UserAggregator) onResetAggregation(context.Context, turns.StartStrategy) {
	u.Reset()
	u.mu.Lock()
	u.turnPerception = nil
	u.mu.Unlock()
}

// Reset drops the speech aggregated so far, with the reading of how the user
// spoke it. The turn itself stays as it is: what the user says next is
// aggregated into it.
func (u *UserAggregator) Reset() {
	u.mu.Lock()
	u.aggregation, u.aggregationItemIDs = nil, nil
	u.perception = nil
	u.mu.Unlock()
}

// onStopTimeout reports a turn closed because no stop strategy decided it had
// ended.
func (u *UserAggregator) onStopTimeout(ctx context.Context) {
	u.Events().Call(ctx, EventUserTurnStopTimeout, u)
}

// rememberSegment folds a committed segment into what the whole turn has said.
func (u *UserAggregator) rememberSegment(segment string) {
	if segment == "" {
		return
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.wholeTurn == "" {
		u.wholeTurn = segment
		return
	}
	u.wholeTurn = strings.TrimSpace(u.wholeTurn + " " + segment)
}

// onTurnStopped broadcasts the turn-stop decision, feeds the idle controller a
// synthetic user-stopped frame, and commits the turn.
//
// Committing here rather than on a received UserStoppedSpeakingFrame is the
// point of driving the turn from inside the aggregator: the frame that ended
// the turn has already been folded into the aggregation by the time this runs,
// so the user's last words are part of the message the model is given.
func (u *UserAggregator) onTurnStopped(
	ctx context.Context, strategy turns.StopStrategy, params turns.UserTurnStoppedParams,
) {
	if params.EnableUserSpeakingFrames {
		_ = u.BroadcastFrame(ctx, func() frames.Frame { return frames.NewUserStoppedSpeakingFrame() })
	}
	u.idle.Process(frames.NewUserStoppedSpeakingFrame())

	if u.llmKind().UserTranscriptCanArriveAfterTurnEnd() {
		// The turn ending is not what finalizes the user's message here: the
		// assistant starting to answer is, and the message is written then. The
		// turn is still reported, with nothing to carry; a listener that wants
		// the text takes EventUserTurnMessageAdded instead.
		u.mu.Lock()
		startedAt, userID := u.turnStartedAt, u.userID
		u.mu.Unlock()
		u.Events().Call(ctx, EventUserTurnStopped, u, UserTurnStopped{
			Strategy:  strategy,
			Timestamp: startedAt,
			UserID:    userID,
		})
		return
	}
	// A turn end confirming a speculation has its reply already: running the
	// model again would answer the same turn twice.
	u.logHookFailure(turns.EventUserTurnStopped,
		u.reportTurnStopped(ctx, strategy, false, params.ConfirmsSpeculation, u.turn.ProcessFromHook))
}

// reportTurnStopped commits whatever the turn had left to say and reports the
// turn as a whole.
//
// onSessionEnd reports only a turn that has something unreported left in it. The
// session ending is not itself the end of a turn, so a turn already reported
// must not be reported a second time on the way out.
func (u *UserAggregator) reportTurnStopped(
	ctx context.Context, strategy turns.StopStrategy, onSessionEnd, confirmsSpeculation bool,
	feed func(frames.Frame) error,
) error {
	// Like an empty turn, a voided answer is not recovered when the session
	// ends.
	if onSessionEnd {
		u.mu.Lock()
		u.turnAnswerVoided = false
		u.mu.Unlock()
	}
	// The message is written to the conversation either way: the committed
	// transcript is what the conversation records, never the speculated one. Only
	// the inference is skipped, the speculative reply having already answered it.
	segment, err := u.commitTurn(ctx, !confirmsSpeculation, feed)
	if isStrategyError(err) {
		return err
	}
	u.rememberSegment(segment)

	u.mu.Lock()
	content, startedAt, userID := u.wholeTurn, u.turnStartedAt, u.userID
	u.wholeTurn = ""
	perception := u.turnPerception
	u.turnPerception = nil
	u.mu.Unlock()

	if !onSessionEnd || content != "" {
		u.mu.Lock()
		u.turnStartedAt = ""
		u.mu.Unlock()
		u.Events().Call(ctx, EventUserTurnStopped, u, UserTurnStopped{
			Strategy:   strategy,
			Content:    content,
			Timestamp:  startedAt,
			UserID:     userID,
			Perception: perception,
		})
	}

	u.mu.Lock()
	interruptedBot := u.turnInterruptedBot
	u.turnInterruptedBot = false
	if content != "" {
		u.emptyTurnRecoveries = 0
	}
	u.mu.Unlock()

	if content == "" && !onSessionEnd {
		// An empty turn does not run the LLM, so the bot stays silent unless a
		// recovery runs it. Without one, restart the idle timer, which this
		// turn's start canceled.
		if recovered, _ := u.maybeRecoverEmptyUserTurn(ctx, interruptedBot, nil); !recovered {
			u.idle.WaitForUser()
		}
	}
	return nil
}

// maybeRecoverEmptyUserTurn runs the LLM for a user turn with no transcript,
// and reports whether it did, with the turn strategy failure that ended it. It
// also covers the part of a turn after its answer was voided, when the user
// said nothing new. interruptedBot is whether the turn interrupted a response
// in progress.
//
// turnInference is set when the run is the turn's own inference, which a stop
// strategy such as LLMTurnCompletionStop waits for: the frame that runs it is
// handed to the turn controller through it, as commitTurn's feed is.
func (u *UserAggregator) maybeRecoverEmptyUserTurn(
	ctx context.Context, interruptedBot bool, turnInference func(frames.Frame) error,
) (bool, error) {
	u.mu.Lock()
	cfg := u.emptyUserTurn
	if cfg == nil {
		u.mu.Unlock()
		return false, nil
	}
	prompt := cfg.Prompt(interruptedBot)
	if prompt == "" {
		u.mu.Unlock()
		return false, nil
	}
	if u.emptyTurnRecoveries >= cfg.MaxRecoveries() {
		u.mu.Unlock()
		slog.DebugContext(ctx, "empty user turn left unanswered, too many in a row", "processor", u.Name())
		return false, nil
	}
	u.mu.Unlock()

	// A pending function call result runs the LLM itself, and a muted user
	// should not be prompted to speak.
	u.muteMu.Lock()
	muted := u.muted
	u.muteMu.Unlock()
	if muted || u.idle.FunctionCallsInProgress() {
		return false, nil
	}

	kind := "idle"
	if interruptedBot {
		kind = "interrupted"
	}
	slog.DebugContext(ctx, "empty user turn, running the LLM", "processor", u.Name(), "turn", kind)
	u.mu.Lock()
	u.emptyTurnRecoveries++
	u.mu.Unlock()
	u.context.AddMessage(frames.Message{Role: frames.RoleDeveloper, Text: prompt})
	var err error
	if turnInference != nil {
		err = u.runLLM(ctx, turnInference)
	} else {
		err = u.PushFrame(ctx, frames.NewLLMContextFrame(u.context), processor.Downstream)
	}
	if isStrategyError(err) {
		return true, err
	}
	if err != nil {
		slog.DebugContext(ctx, "pushing the context for an empty user turn failed", "error", err)
	}
	return true, nil
}

var _ turns.Emitter = (*UserAggregator)(nil)

// noteLLMServiceKind records the kind of the LLM service describing itself,
// unless WithRealtimeServiceMode set one. The broadcast reaches both halves; the
// user half owns the strategies. A cascade LLM needs no configuration.
func (a *AssistantAggregator) noteLLMServiceKind(fr *frames.LLMServiceMetadataFrame) {
	if fr.Kind == frames.LLMServiceKindCascade {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.realtime == nil {
		a.kind = fr.Kind
	}
}

// errNoPairedUserAggregator reports an assistant aggregator that has to write
// the user's message and knows no user aggregator to write it.
var errNoPairedUserAggregator = errors.New("this assistant aggregator writes the user message when " +
	"the assistant response starts, and has no paired user aggregator to write it. Build both " +
	"aggregators with aggregators.New(context) rather than constructing them individually, so " +
	"both halves are configured together")

// requirePairedUserAggregator fails when the user's message is written as the
// assistant starts answering and no user aggregator is paired with this one.
//
// Writing the user's message at the start of the answer goes through the user
// half, which only a pair wires up. An assistant aggregator built alone has
// none, and would lose every user message without a word.
func (a *AssistantAggregator) requirePairedUserAggregator() error {
	if !a.llmKind().UserTranscriptCanArriveAfterTurnEnd() || a.pairedUser != nil {
		return nil
	}
	return fmt.Errorf("%s: %w", a.Name(), errNoPairedUserAggregator)
}

// armUserMessageHandoff has the user half start writing its message, which in
// speech-to-speech mode happens as the answer starts rather than at the end of
// the user's turn.
func (a *AssistantAggregator) armUserMessageHandoff() {
	if !a.llmKind().UserTranscriptCanArriveAfterTurnEnd() || a.pairedUser == nil {
		return
	}
	a.pairedUser.realtimeHandoff()
}

// writeUserMessageAndClose closes the turn f ends, once the user's message
// that comes before it is written.
func (a *AssistantAggregator) writeUserMessageAndClose(ctx context.Context, f frames.Frame) error {
	if err := a.writeUserMessageBeforeClosing(ctx, f); err != nil {
		return err
	}
	return a.closeTurn(ctx, f)
}

// writeUserMessageBeforeClosing writes the user's message once the answer is
// complete, before this half writes the answer itself.
//
// By then even a slow transcript has landed, so it goes in whether or not the
// wait armed when the answer started has elapsed. Writing it first is what keeps
// the conversation in the order it happened. A turn strategy failing the frame
// that runs the user's inference is returned, and the answer is not closed.
func (a *AssistantAggregator) writeUserMessageBeforeClosing(ctx context.Context, f frames.Frame) error {
	if _, ok := f.(frames.AnyLLMFullResponseEndFrame); !ok {
		return nil
	}
	if !a.llmKind().UserTranscriptCanArriveAfterTurnEnd() || a.pairedUser == nil {
		return nil
	}
	return a.pairedUser.realtimeHandoffNow(ctx)
}

// llmKind is the kind of the LLM service.
func (a *AssistantAggregator) llmKind() frames.LLMServiceKind {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.kind
}

// realtimeHandoff arms the write of the user's message, which in
// speech-to-speech mode happens as the assistant starts answering rather than
// when the turn ends.
//
// It is deferred by the transcript latency the transcription service published,
// because a realtime service delivers the user's transcript in pieces and
// sometimes only after it has begun answering. The answer completing writes it
// regardless, so nothing is lost if the wait was too short.
func (u *UserAggregator) realtimeHandoff() {
	u.mu.Lock()
	wait := stt.DefaultTTFSP99
	if u.ttfsP99 != nil {
		wait = *u.ttfsP99
	}
	u.cancelHandoff()
	ctx := u.sessionCtx
	if ctx == nil {
		ctx = context.Background()
	}
	stopped := false
	timer := u.CreateTask(ctx, "realtime_handoff_flush", func(ctx context.Context) {
		if tasks.Sleep(ctx, wait) != nil {
			return
		}
		u.mu.Lock()
		if stopped {
			u.mu.Unlock()
			return
		}
		u.handoffCancel = nil
		u.mu.Unlock()
		if err := u.writeUserMessage(ctx); err != nil {
			slog.Error("unexpected exception in task",
				"task", u.Name()+"::realtime_handoff_flush", "err", err)
		}
	})
	u.handoffCancel = func() {
		stopped = true
		timer.Cancel()
	}
	u.mu.Unlock()
}

// realtimeHandoffNow writes the user's message without waiting any longer. It
// returns a turn strategy failing the frame that runs the inference.
func (u *UserAggregator) realtimeHandoffNow(ctx context.Context) error {
	u.mu.Lock()
	u.cancelHandoff()
	u.mu.Unlock()
	return u.writeUserMessage(ctx)
}

// writeUserMessage commits whatever the user has said, and forgets when the turn
// began so the next one is stamped for itself. A turn strategy failing the
// frame that runs the inference is returned, and ends the write there.
func (u *UserAggregator) writeUserMessage(ctx context.Context) error {
	segment, err := u.maybeRun(ctx, u.turn.Process)
	if err = strategyErrorIn(err); err != nil {
		return err
	}
	if segment == "" {
		return nil
	}
	u.rememberSegment(segment)
	u.mu.Lock()
	u.wholeTurn = ""
	u.turnStartedAt = ""
	u.mu.Unlock()
	return nil
}

// cancelHandoff stops a pending write. The caller holds u.mu.
func (u *UserAggregator) cancelHandoff() {
	if u.handoffCancel != nil {
		u.handoffCancel()
		u.handoffCancel = nil
	}
}
