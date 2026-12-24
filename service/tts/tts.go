// Package tts is the shared base for text-to-speech services. The base
// aggregates incoming text into sentences and sends each one on the turn's audio
// context, a queue that holds a turn's audio in the order it was generated and
// is played downstream by a task of its own. Bracketing a turn with
// TTSStarted/TTSStopped, sentence aggregation, and the HTTP response streaming
// helper live here; the context machinery is in audiocontext.go.
//
// A provider implements Synthesize and has its audio appended for it, or
// implements ContextSynthesizer and appends the audio itself as its receive loop
// reads it. Either way the audio reaches the pipeline through a context, so one
// sentence never waits on the one before it.
//
// # The session's loop
//
// The service runs on its session's loop (see package tasks). A provider whose
// waits all let go of the loop on their own (a websocket service, whose
// connection is a wsutil one, and any Synthesizer that says so through
// IOAwaiter, such as one sending its requests through an awaiting HTTP client)
// is called on the loop: RunTTS, the optional hooks, the receive task and the
// keepalive run as the session's tasks do, and only the I/O inside them lets
// go of the loop. Such a provider never holds a lock across one of those waits,
// since another task could be waiting on the lock while holding the loop the
// waiter needs back. A provider that starts work of its own in the background
// starts it as a task of the service (see processor.Base.CreateTask).
//
// Any other Synthesizer (one calling a vendor SDK, a gRPC stream or a local
// model) is run off the loop with tasks.Await, as the blocking library it is,
// and what it yields and the usage it reports take the loop as they reach the
// service.
package tts

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/expressive"
	"github.com/gojargo/jargo/expressive/formatter"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/telemetry/metrics"
	ttstext "github.com/gojargo/jargo/text"
	"github.com/gojargo/jargo/text/align"
	"github.com/google/uuid"
)

// Synthesizer turns text into speech. SampleRate reports the PCM rate the
// service was configured to put its audio out at, or 0 to put it out at the
// pipeline's output rate. The service resolves it when the pipeline starts, and
// a provider reads the rate it resolved to from Base.SampleRate.
//
// RunTTS synthesizes one unit of text and hands each frame it produces to yield,
// which routes them to the synthesis context they belong to. Most providers
// yield audio and nothing else, wrapped in TTSAudioRawFrames;
// yielding is the contract so a provider that has more to report, such as an
// error mid-stream, can say so in the same ordered stream as its audio.
//
// contextID names the synthesis the text belongs to. A provider that keeps a
// server-side stream open across a turn needs it; one that answers each call on
// its own can ignore it.
type Synthesizer interface {
	SampleRate() int
	RunTTS(ctx context.Context, text, contextID string, yield func(f frames.Frame) error) error
}

// chunkSeconds is how much audio ChunkSize covers.
const chunkSeconds = 0.5

// ChunkSize is the recommended size, in bytes, of the audio frames a provider
// that downloads its audio in pieces cuts it into: half a second of 16-bit mono
// PCM at sampleRate. Holding the first frame back until that much has arrived
// lets the rest download while it plays, which keeps the start of the speech
// from stuttering, though how well depends on how fast the provider produces
// it.
func ChunkSize(sampleRate int) int {
	return int(float64(sampleRate)*chunkSeconds) * 2
}

// WordTimestamps is an optional interface a Synthesizer implements to report
// per-word timing aligned to the audio RunTTS returns, through a callback. A
// provider that reports its timings on a receive loop of its own adds them to
// its AudioContextHost instead and needs none of this.
//
// Either way, the base turns the timings into playback-aligned TTSTextFrames,
// mapping each spoken word back to its written form, so the assistant context
// records only what was actually spoken before an interruption. A provider
// reporting word timings is built with WithPushTextFrames(false), so the base
// does not also push the text whole.
type WordTimestamps interface {
	Synthesizer
	// RunTTSTimed synthesizes like RunTTS and additionally reports word timing
	// via word: each call carries a batch of tokens in spoken order, with the
	// offset of each in seconds from the beginning of this synthesis and, for a
	// provider that reports it, where each ends. Word ends let the next
	// context's words start where this context's words end. A batch
	// rather than one token at a time, because normalizing a token stream can
	// need the token before it, which the base cannot see one call at a time.
	RunTTSTimed(
		ctx context.Context,
		text, contextID string,
		yield func(f frames.Frame) error,
		word func(words []align.WordTiming, opts WordTimingOptions) error,
	) error
}

// WordTimingOptions says how a batch of word timings should be treated, for the
// shapes a provider's token stream can take.
type WordTimingOptions struct {
	// IncludesInterFrameSpaces marks each token as carrying whatever spacing
	// separates it from the ones around it, so a consumer joining them adds none
	// of its own. Set it for a language written without spaces between words,
	// Chinese and Japanese, where a provider reports tokens that already read as
	// continuous text and inserting spaces between them is wrong. Off by default:
	// a stream of words in a spaced language needs the separator supplied.
	//
	// Leave it off when PreMergeTokens is set. Merging produces clean word
	// strings, which is the spaced shape.
	IncludesInterFrameSpaces bool
	// PreMergeTokens merges punctuation- and space-only tokens into the word
	// before them, for a provider that reports those as tokens of their own
	// rather than attached to the word they belong to. Off by default: a
	// provider whose stream is already word-level needs no merging, and merging
	// it anyway would join tokens that were meant to stand apart.
	PreMergeTokens bool
}

// Metadata describes a TTS service to the observability layer.
type Metadata struct {
	// Model is the provider's model identifier, e.g. "eleven_flash_v2_5". It
	// labels the metrics and is what a cost-tracking backend prices the
	// synthesis against, so it should be the identifier the provider bills
	// under.
	Model string
	// VoiceID is the provider's voice identifier, or "" when the service has no
	// notion of a voice separate from the model.
	VoiceID string
}

// Describer is an optional interface a Synthesizer implements to describe the
// model it synthesizes with. A Synthesizer that does not implement it still
// reports character usage on its spans; only the model label is missing, and
// with it the ability to price the synthesis.
type Describer interface {
	Metadata() Metadata
}

// SettingsHolder is an optional interface a Synthesizer implements when part of
// what it was built with can change while the pipeline runs: the voice it speaks
// in, the language, the model. The value returned is the provider's own store, a
// pointer to a settings value, which an update is merged into.
type SettingsHolder interface {
	Settings() any
}

// SettingsUpdater is an optional interface a Synthesizer implements to act on a
// settings change, with what changed and what each field held before. A provider
// whose new settings only take effect on a fresh connection reconnects here,
// which it can do because it owns its connection. A Synthesizer that holds
// settings without implementing this still has them updated; it picks them up
// the next time it synthesizes.
type SettingsUpdater interface {
	SettingsHolder
	UpdateSettings(ctx context.Context, changed settings.Changed) error
}

// LanguageNamer is an optional interface a Synthesizer implements to name a
// language the way its provider does. Providers disagree on the codes, so a
// caller naming a language neutrally has it converted before it is stored,
// leaving the store holding the code the provider itself uses. Without that the
// stored value and the next update would be in different vocabularies, and a
// change would be reported for two spellings of the same language.
type LanguageNamer interface {
	ServiceLanguage(l language.Language) string
}

// TrailingSpaceRequirer is an optional interface a Synthesizer implements when
// its provider reads trailing punctuation aloud, saying "dot" for the full stop
// ending a sentence, unless the text it is given ends in a space. The Base
// appends one before handing the text over.
//
// It applies to sentence-sized text only. When the aggregator streams tokens the
// text's own whitespace is what separates the words, so a space appended to
// every token would break them apart.
type TrailingSpaceRequirer interface {
	// RequiresTrailingSpace reports whether text sent for synthesis has to end
	// in a space.
	RequiresTrailingSpace() bool
}

// Closer is an optional interface a Synthesizer implements when it holds a
// resource open across syntheses, such as a connection it reuses rather than
// redialing per sentence. The Base closes it when the pipeline tears down. A
// Synthesizer that does not implement it is unaffected.
type Closer interface {
	Close() error
}

// Starter is an optional interface a Synthesizer implements when it has setup to
// do before the first synthesis, such as dialing the connection it will reuse.
// The Base calls it when the pipeline starts (the counterpart to Closer at
// teardown), so the cost lands while the transport is still negotiating rather
// than in front of the first thing the bot says. It runs off the frame task.
// A Synthesizer that does not implement it is unaffected.
type Starter interface {
	Start(ctx context.Context)
}

// SampleRateSetter is an optional interface a Synthesizer implements when it
// needs the rate the service resolved its SampleRate to: to ask its provider
// for audio at that rate, or to label the audio it produces. The Base calls
// SetSampleRate when the pipeline is set up, before Starter.Start. OutputRate
// implements it for a Synthesizer that embeds it.
type SampleRateSetter interface {
	SetSampleRate(rate int)
}

// OutputRate keeps a Synthesizer's sample rate: the rate it was configured
// with, 0 for the pipeline's output rate, which SampleRate reports to the
// service; and the rate the service resolved that to, which SetSampleRate
// records and Rate reads. A Synthesizer embeds it to implement both methods.
type OutputRate struct {
	configured int
	resolved   int
}

// NewOutputRate is the rate of a Synthesizer configured with rate, 0 for the
// pipeline's output rate.
func NewOutputRate(rate int) OutputRate { return OutputRate{configured: rate} }

// SampleRate is the configured rate, implementing part of Synthesizer.
func (r *OutputRate) SampleRate() int { return r.configured }

// SetSampleRate records the rate the service resolved, implementing
// SampleRateSetter.
func (r *OutputRate) SetSampleRate(rate int) { r.resolved = rate }

// Rate is the rate the service's audio goes out at: the resolved rate once the
// pipeline is set up. Until then, as for a Synthesizer driven outside a
// pipeline, it is the configured rate, or the pipeline's default output rate
// when none was configured.
func (r *OutputRate) Rate() int {
	switch {
	case r.resolved > 0:
		return r.resolved
	case r.configured > 0:
		return r.configured
	default:
		return frames.DefaultAudioOutSampleRate
	}
}

// Base is the shared TTS processor. It aggregates text into sentences,
// synthesizes each one, and routes the audio through an audio context so it
// reaches the pipeline in the order it was generated. See audiocontext.go.
type Base struct {
	*service.Base
	syn  Synthesizer
	meta Metadata
	// sampleRate is the rate the service's audio goes out at, resolved when
	// the pipeline starts (see SampleRate).
	sampleRate atomic.Int64
	// transforms reshape a unit for the provider after the filters have
	// normalized it. See TextTransform.
	transforms []*TextTransformer
	// skippingPronunciations is whether pronunciation transforms are being
	// skipped, so the warning is logged once each time they start being
	// skipped, not for every sentence.
	skippingPronunciations bool
	// skipTypes name the ways of grouping text whose units are not spoken. See
	// SetSkipTextTypes.
	skipTypes []frames.TextType

	// appendTrailingSpace says the provider needs the text it synthesizes to end
	// in a space. See TrailingSpaceRequirer.
	appendTrailingSpace bool

	// pushTextFrames says the base pushes the text it speaks as whole
	// TTSTextFrames behind their audio; off, the provider's word timings drive
	// them. See WithPushTextFrames.
	pushTextFrames bool
	// pushStopFrames says the base pushes a TTSStoppedFrame when an audio
	// context ends. See WithPushStopFrames.
	pushStopFrames bool
	// pushStartFrame says the base opens each request's audio context, with its
	// TTSStartedFrame. See WithPushStartFrame.
	pushStartFrame bool
	// textAggregationMode is how incoming text is aggregated before synthesis.
	// It is fixed for the run: the aggregator and the sequencer are built for it.
	textAggregationMode TextAggregationMode
	// aggregator groups streamed text into the units the provider is given.
	aggregator ttstext.Aggregator
	// skippedAggregator cuts model text marked to skip synthesis into
	// sentences, so a reply that is not spoken still reaches a client as the
	// bot's output. It is separate from aggregator because that one yields
	// single tokens when streaming them, and only spoken tokens are regrouped
	// into sentences afterwards, by the sequencer.
	skippedAggregator ttstext.Aggregator
	// aggregatingItemID is the provider item of the LLM text last given to
	// aggregate, which the frame built for each aggregation carries on.
	aggregatingItemID string
	// sequencer keeps the frames of a synthesis in the order the text was
	// spoken, so the conversation records it that way.
	sequencer *align.AggregatedFrameSequencer

	// Audio contexts. serial orders playback across contexts; audioContexts
	// holds each open context's queue. See audiocontext.go.
	audioCtxMu    sync.Mutex
	audioContexts map[string]*audioContext
	// audioCtxSeq numbers contexts as they are created, so the open ones can be
	// listed in creation order.
	audioCtxSeq uint64
	// ttsContexts records what each context carries beyond its audio. It is read
	// on the audio context task, long after the call that set it, which is why the
	// answers are kept here rather than passed along with each frame.
	ttsContexts map[string]ttsContext
	// audioRemainders holds, per context, the trailing bytes of a sample split
	// across audio chunks. See alignAudioFrame.
	audioRemainders map[string]audioRemainder
	// pendingTexts holds the text sent for a context before it was opened, for
	// a provider that opens its context inside the synthesis call. See
	// attachText.
	pendingTexts map[string][]string
	serial       *serialQueue
	// audioContextTask plays the audio contexts and the frames between them,
	// in order. See audioContextTaskHandler.
	audioContextTask *tasks.Task
	// audioTornDown records that the queue was torn down rather than drained, so
	// a graceful end has nothing left to wait for.
	audioTornDown bool
	// playingContext is the context the audio context task is playing, or "" between
	// contexts. An interruption cuts it off only when it is interruptible.
	playingContext string
	// uninterruptibleLastPTS is when the last word of uninterruptible speech is
	// spoken. Those words outlive an interruption, so the next words are timed
	// after them.
	uninterruptibleLastPTS time.Duration
	// stopFrameTimeout is how long a context waits for more audio before it is
	// taken as finished.
	stopFrameTimeout time.Duration
	// synthesizing holds the contexts with a provider request still running. A
	// context isn't idle while its audio is still being synthesized, however
	// long that takes.
	synthesizingMu sync.Mutex
	synthesizing   map[string]struct{}

	// yieldsSync records whether the provider answered the last call with its
	// audio, which is what says who closes the context out.
	yieldsSync bool

	// wordLastPTS is when the last word pushed downstream was spoken, so a
	// context starting while another is still playing times its words after it.
	wordLastPTS time.Duration
	// wordLastEndPTS is where the words timed so far end, as far as the
	// provider reports word ends. The next context's words start there.
	wordLastEndPTS time.Duration
	// replyStartPTS is what wordLastPTS was when the current model response
	// started playing, which tells whether the response timed any words.
	replyStartPTS time.Duration

	// turnContext is the context every sentence of the current turn is sent on,
	// empty between turns. Reusing it is what keeps the provider from opening a
	// cold context per sentence.
	turnContext string

	// Pausing frame handling while a turn's audio is generated. See pause.go.
	pauseStateMu sync.Mutex
	// pauseOpts is how the service was configured; pausing is off by default.
	pauseOpts PauseOptions

	// outMu guards how what leaves the service is shaped: the silence padding
	// each utterance and the transport stream the audio is addressed to.
	outMu       sync.Mutex
	silence     SilenceOptions
	destination string

	// Contexts that complete with no audio at all. See silentcontext.go.
	silentMu sync.Mutex
	// zeroAudioLimit is how many such contexts in a row write the service off;
	// 0 reports them without ever doing so.
	zeroAudioLimit int
	// zeroAudioRun is how many have completed in a row.
	zeroAudioRun int

	// textAgg times how long grouping text into sentences takes. See
	// textaggregation.go.
	textAgg textAggregationMetrics

	// tokens carries the whitespace bookkeeping a streamed token needs. See
	// textaggregation.go.
	tokens tokenSpacing
	// streamed gathers a reply spoken token by token, for its usage.
	streamed streamedText

	// metaMu guards meta, which the model labeling the metrics is read from
	// and which a settings update can change while a turn is being measured.
	metaMu sync.Mutex

	// exprFormatter reads the expression tags an LLM writes, when the pipeline
	// has expressive conversation on, and is nil otherwise. See expression.go.
	exprFormatter *formatter.ExpressionFormatter
	// exprMu guards exprSettings, what the expression adapter asked to send
	// beside the latest request's text.
	exprMu       sync.Mutex
	exprSettings map[string]any

	// newContextPerUnit says every unit of a turn is spoken on a context of its
	// own rather than on the turn's. See SetReuseContextIDWithinTurn.
	newContextPerUnit bool

	// websocket is the connection lifecycle of a service that speaks over a
	// WebSocket held open for the call, nil for any other. See websocket.go.
	websocket *Websocket
}

// IOAwaiter is an optional interface a Synthesizer implements to say whether
// everything it waits on lets go of the session's loop on its own, as a wsutil
// connection or an awaiting HTTP client does. One that reports true is called on the loop, as a websocket
// service (see Websocket) always is. Any other is called with tasks.Await, so a
// blocking client it uses holds no other part of the session up.
type IOAwaiter interface {
	AwaitsIO() bool
}

// awaitsProviderIO reports whether the provider's waits let go of the loop on
// their own, so it is called on the loop.
func (b *Base) awaitsProviderIO() bool {
	if b.websocket != nil {
		return true
	}
	a, ok := b.syn.(IOAwaiter)
	return ok && a.AwaitsIO()
}

// callProvider runs fn, a call into the provider: on the loop for a provider
// whose waits let go of it on their own, and off it, through tasks.Await, for
// one that blocks.
func (b *Base) callProvider(fn func()) {
	if b.awaitsProviderIO() {
		fn()
		return
	}
	tasks.Await(fn)
}

// onLoop runs fn holding the session's loop, for what a provider run through
// tasks.Await hands back to the service. Called on the loop, fn just runs; a
// service not running in a pipeline has no loop, and fn just runs.
func (b *Base) onLoop(fn func()) {
	b.EventLoop().Run(fn)
}

// model is the identifier the synthesis is measured and priced against.
func (b *Base) model() string {
	b.metaMu.Lock()
	defer b.metaMu.Unlock()
	return b.meta.Model
}

// New builds a TTS Base named name driven by syn. A service type that embeds the
// returned Base passes itself with WithSelf.
func New(name string, syn Synthesizer, opts ...Option) *Base {
	var o options
	for _, opt := range opts {
		opt(&o)
	}
	b := &Base{syn: syn, zeroAudioLimit: defaultZeroAudioContextLimit, stopFrameTimeout: defaultStopFrameTimeout}
	if o.stopFrameTimeout > 0 {
		b.stopFrameTimeout = o.stopFrameTimeout
	}
	b.pushTextFrames = o.pushTextFrames == nil || *o.pushTextFrames
	b.pushStopFrames = o.pushStopFrames
	b.pushStartFrame = o.pushStartFrame
	b.textAggregationMode = o.textAggregationMode
	if b.textAggregationMode == "" {
		b.textAggregationMode = TextAggregationModeSentence
	}
	// Sentences are found in the language the service speaks, as the settings
	// name it before the provider names it its own way, and English when they
	// name none.
	lang := settingsLanguage(syn)
	b.aggregator = ttstext.NewSimpleAggregator(frames.TextType(b.textAggregationMode), lang)
	b.skippedAggregator = ttstext.NewSimpleAggregator(frames.TextTypeSentence, lang)
	// Streaming tokens, the sequencer regroups them back into sentences, which
	// relies on the whole turn sharing one context id: it is only sound while
	// context ids are reused within a turn.
	b.sequencer = align.NewAggregatedFrameSequencer(name, b.isStreamingTokens())
	if d, ok := syn.(Describer); ok {
		b.meta = d.Metadata()
	}
	if t, ok := syn.(TrailingSpaceRequirer); ok {
		b.appendTrailingSpace = t.RequiresTrailingSpace()
	}
	var self processor.Processor = b
	if o.self != nil {
		self = o.self
	}
	b.Base = service.New(name, self)
	b.SyncModelNameToMetrics(b.meta.Model)
	// A provider is handed the language its settings start with as the caller
	// gave it, and it is named the provider's way here, as an update's is: the
	// store holds the provider's code from the start.
	if holder, ok := syn.(SettingsHolder); ok && lang != "" {
		b.nameLanguage(holder.Settings())
	}
	// A sentence never ends inside a speaker tag, so sentence aggregation
	// gives the service each tag whole.
	if len(b.Speakers()) > 0 && b.textAggregationMode == TextAggregationModeToken {
		slog.Warn("speakers need sentence text aggregation; with token aggregation, "+
			"frames and the context don't carry the speaker", "service", name)
	}
	b.Events().Register(service.EventConnected, false)
	b.Events().Register(service.EventDisconnected, false)
	b.Events().Register(EventTTSRequest, false)
	if cs, ok := syn.(ContextSynthesizer); ok {
		cs.SetAudioContextHost(b)
	}
	return b
}

// Synthesizer is the provider the service speaks through, for a caller that
// drives its RunTTS directly, outside the pipeline.
func (b *Base) Synthesizer() Synthesizer { return b.syn }

// SampleRate is the rate the service's audio goes out at: the rate the
// Synthesizer was configured with, or, when that is 0, the pipeline's output
// rate. It is resolved when the pipeline starts; until then it is the
// configured rate. Audio a provider produces at another rate is resampled to it
// as it plays.
func (b *Base) SampleRate() int {
	if rate := b.sampleRate.Load(); rate > 0 {
		return int(rate)
	}
	return b.syn.SampleRate()
}

// resolveSampleRate settles the rate the service's audio goes out at: the
// configured one, or the pipeline's output rate when none was.
func (b *Base) resolveSampleRate(s processor.Setup) {
	rate, source := b.syn.SampleRate(), "service"
	if rate <= 0 {
		rate, source = s.AudioOutSampleRate, "pipeline"
	}
	b.sampleRate.Store(int64(rate))
	slog.Debug(fmt.Sprintf("%s: TTS sample rate %d Hz (from %s)", b.Name(), rate, source))
	if setter, ok := b.syn.(SampleRateSetter); ok {
		setter.SetSampleRate(rate)
	}
}

// Cleanup releases the Synthesizer's resources, when it holds any, and tears
// down the processor.
func (b *Base) Cleanup(ctx context.Context) error {
	b.stopAudioContexts(ctx)
	if c, ok := b.syn.(Closer); ok {
		b.callProvider(func() { _ = c.Close() })
	}
	if b.websocket != nil {
		b.websocket.disconnect(context.WithoutCancel(ctx))
	}
	return b.Base.Cleanup(ctx)
}

// settingsLanguage is the language the provider's settings name, or "" when it
// keeps none.
func settingsLanguage(syn Synthesizer) string {
	holder, ok := syn.(SettingsHolder)
	if !ok {
		return ""
	}
	value, _ := settings.Get(holder.Settings(), "language")
	code, _ := value.(string)
	return code
}

// TextAggregationLanguage is the language sentence boundaries are found in,
// derived from the service's settings.
func (b *Base) TextAggregationLanguage() string { return b.aggregator.Language() }

// TextAggregationMode is how incoming text is aggregated before synthesis, as
// WithTextAggregationMode set it.
func (b *Base) TextAggregationMode() TextAggregationMode { return b.textAggregationMode }

// SetTextAggregator replaces the aggregator the base built for its
// TextAggregationMode, as a provider that keeps its own tags whole does (a
// SkipTagsAggregator). Build it with TextAggregationMode and
// TextAggregationLanguage, so it aggregates as the base does otherwise. Call
// this before the pipeline starts.
func (b *Base) SetTextAggregator(a ttstext.Aggregator) {
	b.aggregator = a
}

// PushTextFrames reports whether the base pushes the text it speaks as whole
// TTSTextFrames behind their audio, rather than the provider's word timings
// driving them. See WithPushTextFrames.
func (b *Base) PushTextFrames() bool { return b.pushTextFrames }

// EventTTSRequest fires just before each unit of text is handed to the
// synthesizer, carrying a Request.
//
//	event.On(svc.Events(), tts.EventTTSRequest,
//	    func(ctx context.Context, r tts.Request) { … })
const EventTTSRequest = "on_tts_request"

// Request is one unit of text on its way to the synthesizer.
type Request struct {
	// ContextID identifies the synthesis context the text belongs to, which is
	// how the audio it produces is grouped.
	ContextID string
	// Text is what the synthesizer is given, after the filters, the transforms
	// and whatever final shaping the provider needs.
	Text string
}

// TextTransform is the text transform shape (text.Transform) as a TTS service
// takes it: it reshapes one unit of text on its way to the provider, and is
// told how that unit was aggregated so it can treat a sentence differently from
// a token or from the content of a matched pattern.
//
// It is for changes the provider needs and the conversation should not record:
// inserting a tag that asks for a word to be spelled out or said in a particular
// tone, or writing "@" as "at". The text that goes into the conversation is
// taken before any of this runs, so what is recorded is what the model wrote
// rather than what the provider had to be told.
//
// Returning an error abandons the unit: it produces no audio and the failure is
// reported as an application error. Speaking the untransformed text instead is
// not safe, because a transform may exist precisely to take something out.
type TextTransform = ttstext.Transform

// TextTransformer pairs a transform with the text type whose units it applies
// to.
type TextTransformer struct {
	// TextType names the units this transform applies to:
	// frames.AnyTextType, or empty, for every unit whatever its type.
	TextType frames.TextType
	// Transform is the reshaping itself.
	Transform TextTransform

	// pronunciation marks a pronunciation transform, which is skipped while
	// the provider cannot read pronunciation markup.
	pronunciation bool
}

// PronunciationTransformer returns a text transformer applying t to every unit.
// Like every pronunciation transform, it is skipped while the provider cannot
// read pronunciation markup (see PronunciationSupporter), so its words are
// spoken as written.
func PronunciationTransformer(t *ttstext.PronunciationTransform) TextTransformer {
	return TextTransformer{
		TextType: frames.AnyTextType,
		Transform: func(_ context.Context, text string, _ frames.TextType) (string, error) {
			return t.Apply(text), nil
		},
		pronunciation: true,
	}
}

// PronunciationFormatter is an optional interface a Synthesizer implements to
// take pronunciation hints. FormatPronunciation renders a word's pronunciation,
// given in IPA, in the provider's markup, and reports false when the provider
// cannot use it. A Synthesizer that does not implement it takes none.
type PronunciationFormatter interface {
	FormatPronunciation(word, ipa string) (string, bool)
}

// PronunciationSupporter is an optional interface a Synthesizer implements when
// whether it reads pronunciation markup depends on its model or settings.
// Pronunciation transforms are skipped while SupportsPronunciations reports
// false, so their words are spoken as written. It is asked for every text sent,
// so it follows settings updates. A Synthesizer that does not implement it
// reads its markup always.
type PronunciationSupporter interface {
	SupportsPronunciations() bool
}

// PronunciationTransformIPA returns a text transform that makes this service say
// words as IPA describes, applied to every unit.
//
// Each word is replaced with the provider's FormatPronunciation output, so the
// same IPA works with any service that supports it. Words the provider cannot
// use are reported once and spoken as written. While the provider cannot read
// pronunciation markup at all (see PronunciationSupporter), the transform is
// skipped.
//
// Register it last among the text transformers. They run in order, and one that
// runs after it (stripping markdown or symbols, replacing text) can rewrite the
// markup it inserts, such as Cartesia's <<…>> blocks or an SSML <phoneme> tag,
// and break the hint:
//
//	pronounce := t.PronunciationTransformIPA(map[string]string{"Metformin": "mɛtˈfɔɹmɪn"})
//	t.SetTextTransformers(stripMarkdown, pronounce) // last, so nothing rewrites its markup
func (b *Base) PronunciationTransformIPA(pronunciations map[string]string) TextTransformer {
	format := func(string, string) (string, bool) { return "", false }
	if f, ok := b.syn.(PronunciationFormatter); ok {
		format = f.FormatPronunciation
	}
	name, _, _ := strings.Cut(b.Name(), "#")
	return PronunciationTransformer(ttstext.NewPronunciationTransform(pronunciations, format, name))
}

// canApplyPronunciations reports whether the provider reads pronunciation markup
// with its current settings, warning once each time it stops.
func (b *Base) canApplyPronunciations() bool {
	supported := true
	if s, ok := b.syn.(PronunciationSupporter); ok {
		supported = s.SupportsPronunciations()
	}
	if !supported && !b.skippingPronunciations {
		slog.Warn("the service does not read pronunciation markup with its current settings, so "+
			"pronunciation hints are spoken as written", "service", b.Name(), "model", b.model())
	}
	b.skippingPronunciations = !supported
	return supported
}

// SetTextTransformers sets the transforms applied to each unit just before the
// provider is given it, replacing any set before. They run in order, each one
// seeing what the one before it produced.
func (b *Base) SetTextTransformers(ts ...TextTransformer) {
	b.transforms = nil
	for _, t := range ts {
		b.AddTextTransformer(t)
	}
}

// AddTextTransformer appends one transform to those already set, for a caller
// registering them as it builds the service rather than all at once. Calling
// remove withdraws this registration.
func (b *Base) AddTextTransformer(t TextTransformer) (remove func()) {
	added := &t
	b.transforms = append(b.transforms, added)
	return func() {
		b.transforms = slices.DeleteFunc(slices.Clone(b.transforms), func(r *TextTransformer) bool { return r == added })
	}
}

// transformText applies the transforms whose type matches how this unit was
// aggregated. It reports false when one of them failed, which abandons the unit.
func (b *Base) transformText(
	ctx context.Context, text string, aggregatedBy frames.TextType,
) (string, bool) {
	for _, t := range b.transforms {
		if t.Transform == nil {
			continue
		}
		if t.TextType != "" && t.TextType != aggregatedBy && t.TextType != frames.AnyTextType {
			continue
		}
		if t.pronunciation && !b.canApplyPronunciations() {
			continue
		}
		out, err := t.Transform(ctx, text, aggregatedBy)
		if err != nil {
			// The failure came from application code rather than the provider, so
			// it is reported as such and the service stays usable. The unit is
			// dropped rather than spoken as it stands: a transform may be there to
			// remove something, and saying it anyway would defeat it.
			b.PushError(ctx, fmt.Sprintf("transforming text for synthesis [%s]", text), err,
				processor.WithErrorCategory(errclass.Application))
			return "", false
		}
		text = out
	}
	return text, true
}

// SetSkipTextTypes names the ways of grouping text whose units are not to
// be spoken. A unit grouped that way is passed downstream unsynthesized, in its
// place among the units around it, so a consumer recording the conversation
// still sees it and only the audio is missing.
//
// It is how a pattern-pair aggregator's own types are kept out of the speech: a
// block of code cut out under a "code" type reads terribly aloud but still
// belongs in the transcript.
func (b *Base) SetSkipTextTypes(types ...frames.TextType) {
	b.skipTypes = types
}

// skipsSynthesis reports whether units grouped this way are passed on unspoken.
func (b *Base) skipsSynthesis(t frames.TextType) bool {
	return slices.Contains(b.skipTypes, t)
}

// Setup opens the synthesizer's connection, for a synthesizer that dials one.
//
// Dialing here rather than on the StartFrame is what keeps it off the frame
// path: a pipeline sets its processors up at once, so several services connect
// together instead of one after another as the frame reaches them, and a service
// that cannot connect is reported and left unusable before the pipeline starts,
// in time for a switcher to move off it.
func (b *Base) Setup(ctx context.Context, s processor.Setup) error {
	if err := b.Base.Setup(ctx, s); err != nil {
		return err
	}
	b.resolveSampleRate(s)
	b.setupExpression(s)
	if st, ok := b.syn.(Starter); ok {
		// The connection outlives this call, so it is not tied to a context that
		// ends with it.
		b.callProvider(func() { st.Start(context.WithoutCancel(ctx)) })
	}
	return nil
}

// ProcessFrame aggregates text into sentences and synthesizes them.
func (b *Base) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := b.processFrame(ctx, f, dir); err != nil {
		return err
	}
	if b.websocket != nil {
		b.websocket.trackFrame(f)
	}
	return nil
}

// processFrame is ProcessFrame without what a websocket service follows of the
// frames once they are processed.
func (b *Base) processFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := b.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	// Text the LLM service stamped to skip synthesis is not spoken, but it still
	// belongs in the conversation, and a client still shows it. The response
	// brackets are stamped with it too, so the turn they describe is not opened
	// and closed here for speech that never happens. A reply that is not spoken
	// is queued behind the audio still playing, so it comes out after that
	// audio, its start, sentences and end in order.
	if skipsTTS(f) {
		return b.handleSkipped(ctx, f, dir)
	}
	switch fr := f.(type) {
	case frames.AnyAggregatedTextFrame:
		// Already a unit, aggregated upstream (by an LLMText processor, say), so
		// it is spoken as it stands rather than aggregated again.
		b.handleAggregatedText(ctx, fr.AggregatedText(), "")
		return nil
	case *frames.InterimTranscriptionFrame, *frames.TranscriptionFrame, *frames.EagerTranscriptionFrame:
		// What the user said is text too, but it is not the bot's to speak.
		return b.processControlFrame(ctx, f, dir)
	case *frames.BotBackchannelFrame:
		// Spoken like any TTSSpeakFrame. The frame's own interruptibility is
		// carried over first: a backchannel is uninterruptible unless made
		// otherwise, which the speak frame inside it does not know by its type.
		fr.TTSSpeakFrame.SetInterruptible(frames.Interruptible(fr))
		return b.handleSpeak(ctx, &fr.TTSSpeakFrame, dir)
	case frames.AnyTTSSpeakFrame:
		return b.handleSpeak(ctx, fr.TTSSpeak(), dir)
	case frames.AnyLLMFullResponseStartFrame:
		// A new turn gets one context id, shared by all of its sentences.
		b.setTurnContextID(b.createContextID())
		if c, ok := b.syn.(TurnContextCreator); ok {
			id := b.turnContextID()
			b.callProvider(func() { c.OnTurnContextCreated(ctx, id) })
		}
		// Through the serialization queue, so this frame is emitted only after any
		// context already queued has drained rather than racing ahead of it.
		return b.queueSerial(ctx, f, dir)
	case frames.AnyLLMFullResponseEndFrame, *frames.EndFrame:
		return b.handleTurnEnd(ctx, f, dir)
	}
	if tf, ok := frames.AsTextFrame(f); ok {
		b.handleText(ctx, tf)
		return nil
	}
	return b.processControlFrame(ctx, f, dir)
}

// processControlFrame handles the frames that steer the service rather than
// carry what it speaks: the pipeline starting, an interruption, a cancellation,
// a settings update. Anything else is queued behind the audio.
func (b *Base) processControlFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	switch fr := f.(type) {
	case *frames.InterruptionFrame:
		// The processor stopped every clock on the interruption; the next
		// response starts its text aggregation clock afresh.
		b.resetTextAggregationMetrics()
		reconnect := b.websocket != nil && b.websocket.beginInterruption()
		b.handleInterruption(ctx)
		if reconnect && b.websocket.connectionSettled() {
			// The provider is still generating the speech cut off, and only a
			// fresh connection is sure to carry none of it.
			b.websocket.resetConnection(context.WithoutCancel(ctx))
		}
		return b.PushFrame(ctx, f, dir)
	case *frames.CancelFrame:
		// The audio stops at once. Nothing is interrupted: the pipeline is
		// going away, and the provider has nothing to be told about it.
		b.stopAudioContexts(ctx)
		if b.websocket != nil {
			// The receive loop runs apart from the audio contexts, so stopping
			// them halts the output but not the reading: the prompt teardown
			// is closing the connection.
			b.websocket.disconnect(context.WithoutCancel(ctx))
		}
		b.reportStreamedUsage(ctx)
		return b.PushFrame(ctx, f, dir)
	case *frames.StartFrame:
		return b.handleStart(ctx, f, dir)
	case *frames.TTSUpdateSettingsFrame:
		return b.handleSettingsUpdate(ctx, fr, dir)
	default:
		return b.queueSerial(ctx, f, dir)
	}
}

// handleSettingsUpdate applies an update addressed to this service, and leaves
// one meant for another service untouched for that one.
func (b *Base) handleSettingsUpdate(
	ctx context.Context, f *frames.TTSUpdateSettingsFrame, dir processor.Direction,
) error {
	if !f.TargetsService(b.Self()) {
		return b.PushFrame(ctx, f, dir)
	}
	b.updateSettings(ctx, f)
	return nil
}

// handleSkipped handles a frame stamped to skip synthesis: the brackets and
// sentences of a reply that is not spoken are queued behind the audio, and any
// other text, such as an IVR tag, is pushed on as it is.
func (b *Base) handleSkipped(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	switch fr := f.(type) {
	case frames.AnyLLMFullResponseStartFrame:
		return b.queueSerial(ctx, f, dir)
	case frames.AnyLLMTextFrame:
		return b.handleSkippedLLMText(ctx, fr.LLMText(), dir)
	case frames.AnyLLMFullResponseEndFrame:
		return b.handleSkippedResponseEnd(ctx, f, dir)
	default:
		return b.PushFrame(ctx, f, dir)
	}
}

// handleSkippedLLMText queues each sentence of model text that is not spoken.
func (b *Base) handleSkippedLLMText(ctx context.Context, f *frames.LLMTextFrame, dir processor.Direction) error {
	b.aggregatingItemID = f.LLMProviderItemID
	for _, agg := range b.skippedAggregator.Aggregate(f.Text) {
		if err := b.queueSkippedLLMText(ctx, agg, dir); err != nil {
			return err
		}
	}
	return nil
}

// handleSkippedResponseEnd queues the rest of a reply that is not spoken, then
// the end of the reply.
func (b *Base) handleSkippedResponseEnd(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if rest, ok := b.skippedAggregator.Flush(); ok {
		if err := b.queueSkippedLLMText(ctx, rest, dir); err != nil {
			return err
		}
	}
	return b.queueSerial(ctx, f, dir)
}

// queueSkippedLLMText queues a sentence of model text that is not spoken, as
// the bot's output: an AggregatedTextFrame marked as skipping synthesis, which
// RTVI sends as bot-output and the assistant aggregator writes to the
// conversation.
func (b *Base) queueSkippedLLMText(ctx context.Context, agg ttstext.Aggregation, dir processor.Direction) error {
	if strings.TrimSpace(agg.Text) == "" {
		return nil
	}
	f := b.aggregatedTextFrame(agg)
	skip := true
	f.SkipTTS = &skip
	f.SetTransportDestination(b.destinationName())
	return b.queueSerial(ctx, f, dir)
}

// skipsTTS reports whether the frame was stamped to bypass synthesis. Text of
// any kind carries the stamp, and so do the brackets of a model's response; an
// unstamped frame is not one to skip.
func skipsTTS(f frames.Frame) bool {
	var skip *bool
	switch fr := f.(type) {
	case frames.AnyLLMFullResponseStartFrame:
		skip = fr.LLMFullResponseStart().SkipTTS
	case frames.AnyLLMFullResponseEndFrame:
		skip = fr.LLMFullResponseEnd().SkipTTS
	default:
		if tf, ok := frames.AsTextFrame(f); ok {
			skip = tf.SkipTTS
		}
	}
	return skip != nil && *skip
}

// CurrentSettings is the service's current settings, for code outside the
// service to read, or nil when its provider keeps none. They are still changed
// through a TTSUpdateSettingsFrame.
func (b *Base) CurrentSettings() any {
	if holder, ok := b.syn.(SettingsHolder); ok {
		return holder.Settings()
	}
	return nil
}

// rebroadcastMetadata broadcasts the service's metadata again after a settings
// change, when the change altered the speakers it voices or, with expressive
// conversation on, what it can perform. speakers and capabilities are what
// they were before the change.
func (b *Base) rebroadcastMetadata(
	ctx context.Context, speakers []string, capabilities *expressive.ExpressionCapabilities,
) {
	switch {
	case !slices.Equal(b.Speakers(), speakers):
		// With no speakers left, the frame still tells the LLM to stop writing
		// their tags.
		f := b.ServiceMetadataFrame()
		if f == nil {
			f = frames.NewTTSMetadataFrame(b.Name())
		}
		_ = b.BroadcastFrameInstance(ctx, f)
	case b.exprFormatter != nil && !reflect.DeepEqual(b.exprFormatter.Capabilities(), capabilities):
		b.BroadcastServiceMetadata(ctx)
	}
}

// updateSettings merges an update into the provider's own settings and lets it
// act on what changed. A provider whose new settings only take effect on a
// fresh connection reconnects for itself: unlike a transcription session, which
// the base owns, a synthesizer owns its own connection. The service's metadata
// is broadcast again when the change alters the speakers it voices or, with
// expressive conversation on, what it can perform.
func (b *Base) updateSettings(ctx context.Context, f *frames.TTSUpdateSettingsFrame) {
	holder, ok := b.syn.(SettingsHolder)
	if !ok {
		slog.Warn("settings update for a service whose provider has none", "service", b.Name())
		return
	}
	store := holder.Settings()

	resolved, ok, err := settings.Resolve(&f.ServiceUpdateSettingsFrame, store)
	if err != nil {
		b.PushError(ctx, "tts: settings update", err)
		return
	}
	if !ok {
		return
	}
	// The update is the caller's, and naming its language is the service's: it
	// works on a copy, so the caller's update reads afterwards as it was sent.
	delta, err := settings.Copy(resolved)
	if err != nil {
		b.PushError(ctx, "tts: settings update", err)
		return
	}

	// The language as the update gave it, before it is named the provider's
	// way, is what sentence boundaries are found in. A language given no value
	// goes back to English.
	givenFields, _ := settings.Given(delta)
	given, hasLanguage := givenFields["language"]
	lang, _ := given.(string)

	// Naming the language the provider's way before applying is what keeps the
	// comparison honest: the store holds the provider's code, so a neutral name
	// meaning the same language must be converted first or it reads as a change
	// when nothing changed.
	b.nameLanguage(delta)

	// A setting such as the model can change what the service performs, and
	// one such as the voices the speakers it voices.
	var capabilities *expressive.ExpressionCapabilities
	if b.exprFormatter != nil {
		capabilities = b.exprFormatter.Capabilities()
	}
	speakers := b.Speakers()
	defer b.rebroadcastMetadata(ctx, speakers, capabilities)

	changed, err := settings.Apply(store, delta)
	if err != nil {
		b.PushError(ctx, "tts: settings update", err)
		return
	}
	if hasLanguage {
		// Applied with the settings, whether or not the stored value changed,
		// and without clearing what the aggregator has buffered.
		b.aggregator.SetLanguage(lang)
		b.skippedAggregator.SetLanguage(lang)
	}
	if len(changed) == 0 {
		return
	}
	slog.Info("updated settings", "service", b.Name(), "fields", changed.String())
	b.SettingsUpdated(ctx)

	if changed.Has("model") {
		// The model labels the synthesis this service reports and is what the
		// characters are priced against, so a model that changed mid-call has to
		// relabel what follows.
		name, _ := settings.Get(store, "model")
		model, _ := name.(string)
		b.metaMu.Lock()
		b.meta.Model = model
		b.metaMu.Unlock()
		b.SyncModelNameToMetrics(model)
	}

	if updater, ok := b.syn.(SettingsUpdater); ok {
		var err error
		b.callProvider(func() { err = updater.UpdateSettings(ctx, changed) })
		if err != nil {
			b.PushError(ctx, "tts: settings update", err)
		}
	}
}

// nameLanguage rewrites a language the delta gives into the code the provider
// uses, when the provider says how. A code that names no language jargo knows
// is left as it came, since it may be one the service accepts directly, and so
// is one the provider does not recognize.
func (b *Base) nameLanguage(delta any) {
	namer, ok := b.syn.(LanguageNamer)
	if !ok {
		return
	}
	value, ok := settings.Get(delta, "language")
	if !ok {
		return
	}
	code, ok := value.(string)
	if !ok || code == "" {
		return
	}
	if !slices.Contains(language.All(), language.Language(code)) {
		slog.Debug("the language is not a recognized language code, so it is passed to the service as it is",
			"service", b.Name(), "language", code)
		return
	}
	named := namer.ServiceLanguage(language.Language(code))
	if named == "" || named == code {
		return
	}
	if err := settings.SetNamed(delta, "language", named); err != nil {
		slog.Warn("naming the language the provider's way failed", "service", b.Name(), "err", err)
	}
}

// handleTurnEnd closes a turn out: an LLMFullResponseEndFrame ends the model's
// response, an EndFrame ends the pipeline. Both flush whatever text did not land
// on a sentence boundary and close the context it was sent on.
func (b *Base) handleTurnEnd(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	_, isEnd := f.(*frames.EndFrame)
	if isEnd {
		// The pipeline is ending. The serialization queue is shut down and
		// waited on first, so the audio a provider is still delivering, and
		// anything queued behind it, reaches the output before the frame that
		// stops the pipeline rather than being cut off by it.
		b.drainAudioContexts()
		if b.websocket != nil {
			b.websocket.disconnect(context.WithoutCancel(ctx))
		}
	}
	b.flush(ctx)
	if b.exprFormatter != nil {
		b.exprFormatter.Reset()
	}
	// Streaming tokens, a sentence the response ended without punctuating is
	// still pending in the sequencer, waiting on a boundary that is not coming.
	// It is promoted now, or its words would never be spoken into the context.
	b.pushSequencerFrames(ctx, b.sequencer.Finalize(b.turnContextID()), b.turnContextID())
	b.endTagsOnlyReply(ctx, b.turnContextID())
	b.holdFramesWhileAudioContextsOpen()
	// The streamed reply's text is logged and its usage reported.
	if text := b.streamed.get(); text != "" {
		slog.DebugContext(ctx, fmt.Sprintf("%s: Generating TTS [%s]", b.Name(), text))
	}
	b.reportStreamedUsage(ctx)
	// The turn's context is done, so the whitespace opening the next one is its
	// own to drop again.
	b.setSentNonWhitespace(false)
	var err error
	if isEnd {
		err = b.PushFrame(ctx, f, dir)
	} else {
		// Queued behind the audio contexts, so the end follows the response's
		// audio and text. It goes out whether or not the response produced any
		// speech.
		err = b.queueSerial(ctx, f, dir)
	}
	b.onTurnContextCompleted(ctx)
	return err
}

// queueSerial routes a downstream frame through the serialization queue so it is
// emitted in the order it arrived relative to the contexts already queued. A
// system frame, or anything going upstream, overtakes the queue by design.
func (b *Base) queueSerial(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if _, isSystem := f.(frames.SystemFrame); isSystem || dir != processor.Downstream {
		return b.PushFrame(ctx, f, dir)
	}
	b.audioCtxMu.Lock()
	serial := b.serial
	b.audioCtxMu.Unlock()
	if serial == nil {
		return b.PushFrame(ctx, f, dir)
	}
	serial.push(serialItem{frame: f})
	return nil
}

// SetReuseContextIDWithinTurn says whether the sentences of a turn share the
// turn's context, which is the default. A provider that ends each request on
// its own, with no way to add to one it has started, turns it off, and every
// sentence then gets a context of its own.
//
// Streaming tokens needs it on: the tokens are regrouped into sentences by the
// context they share.
func (b *Base) SetReuseContextIDWithinTurn(reuse bool) {
	b.newContextPerUnit = !reuse
}

// createContextID returns the turn's context id, so every sentence of a turn is
// synthesized on one context, or a fresh one outside a turn or for a service
// that does not reuse the turn's.
func (b *Base) createContextID() string {
	if id := b.turnContextID(); id != "" && !b.newContextPerUnit {
		// Keep the open context from timing out while the next sentence is still
		// being generated.
		b.refreshAudioContext(id)
		return id
	}
	return uuid.NewString()
}

// turnContextID is the context the current turn is spoken on, or "" between
// turns. It is read by a provider's receive loop as well as the frame
// goroutine, which is why it goes through the lock.
func (b *Base) turnContextID() string {
	b.audioCtxMu.Lock()
	defer b.audioCtxMu.Unlock()
	return b.turnContext
}

// TurnContextID reports the context the current turn is spoken on, empty
// between turns. A provider whose receive loop handles a context differently
// while its turn is still sending text reads it there.
func (b *Base) TurnContextID() string { return b.turnContextID() }

// setTurnContextID records the context the current turn is spoken on.
func (b *Base) setTurnContextID(id string) {
	b.audioCtxMu.Lock()
	defer b.audioCtxMu.Unlock()
	b.turnContext = id
}

// onTurnContextCompleted closes the turn out once its text has all been sent.
// The audio for it may still be arriving: for a provider that streams on its own
// receive loop the context is removed when the provider marks it final, and for
// one that returns its audio inline the base closes it here. A provider with
// handling of its own (see TurnContextCompleter) runs it around the base's.
func (b *Base) onTurnContextCompleted(ctx context.Context) {
	if ctx.Err() != nil {
		// Interrupted while the turn's last sentence was still being synthesized.
		// The interruption tears the context down, and the words it was holding
		// back are meant to stay unspoken.
		//
		// The check is here because a goroutine cannot be stopped from outside:
		// canceling only cancels the context, so the call that was in flight
		// runs to its end and has to notice for itself. Closing the turn out here
		// would speak what the interruption was meant to cut off.
		b.setTurnContextID("")
		return
	}
	c, ok := b.syn.(TurnContextCompleter)
	if !ok {
		b.completeTurnContext(ctx)
		return
	}
	id := b.turnContextID()
	b.callProvider(func() {
		// The provider may be running off the loop, and the base's handling
		// takes it back.
		c.OnTurnContextCompleted(ctx, id, func() { b.onLoop(func() { b.completeTurnContext(ctx) }) })
	})
}

// completeTurnContext is the base's handling of the end of a turn.
func (b *Base) completeTurnContext(ctx context.Context) {
	id := b.turnContextID()
	// A provider that yields its audio inline has its context closed here, once
	// all the turn's frames, its text frames included, are queued.
	if id != "" && b.yieldingSync() && b.AudioContextAvailable(id) {
		if b.pushStopFrames {
			stopped := frames.NewTTSStoppedFrame()
			stopped.ContextID = id
			b.AppendToAudioContext(id, stopped)
		}
		b.RemoveAudioContext(id)
	}
	// Anything the provider is still holding is flushed so it closes the
	// context, if text ever reached it. A turn interrupted before any text
	// flowed has an id the provider never opened.
	if f, ok := b.syn.(AudioFlusher); ok && id != "" && b.AudioContextAvailable(id) {
		b.callProvider(func() { f.FlushAudio(ctx, id) })
	}
	b.setTurnContextID("")
}

// handleInterruption drops everything queued for playback. The audio is no
// longer wanted, and the provider is told so it stops generating into contexts
// nobody is listening to.
func (b *Base) handleInterruption(ctx context.Context) {
	b.setSentNonWhitespace(false)
	b.reportStreamedUsage(ctx)
	if b.aggregator != nil {
		b.aggregator.HandleInterruption()
	}
	b.skippedAggregator.HandleInterruption()
	if b.exprFormatter != nil {
		b.exprFormatter.Reset()
	}
	// Interruptible contexts are dropped, along with their place in the
	// sequencer and the turn they were spoken on. Uninterruptible speech carries
	// on, and the audio context task is restarted only if it was stopped.
	b.interruptAudioContexts(ctx)
	b.createAudioContextTask(ctx)
	// Uninterruptible speech still open holds frames, even when the reply it was
	// part of never ended to hold them. The contexts dropped never end on their
	// own, so frames held for them are released here.
	b.holdFramesWhileAudioContextsOpen()
	b.releaseFramesIfAudioContextsEnded()
	if h, ok := b.syn.(InterruptionHandler); ok {
		b.callProvider(func() { h.OnInterruption(ctx) })
	}
}

// handleSpeak speaks fixed text immediately, bypassing sentence aggregation.
//
// The frame is consumed rather than forwarded: it is a request to speak, and
// what the pipeline behind this service is told is the speech it produced. The
// conversation is built from what was actually spoken, never from the text on
// its way to the synthesizer, so this utterance reaches it as TTSTextFrames, per
// word where the provider times them and as one whole unit where it does not.
// The caller's answer about whether it belongs there is carried to those frames,
// so an utterance the service says rather than the assistant (a phrase covering
// a tool call, a stall while something is fetched) stays out of the conversation
// when the caller asked for that.
func (b *Base) handleSpeak(ctx context.Context, fr *frames.TTSSpeakFrame, _ processor.Direction) error {
	// Get ready before saving the turn's context ID below: a reconnect while
	// getting ready replaces it, and restoring the old one would leave the rest
	// of the turn in a closed context.
	if !b.prepareToSpeak(ctx) {
		return ctx.Err()
	}
	savedSentNonWhitespace := b.sentNonWhitespace()
	b.setSentNonWhitespace(false)
	// The speak frame is independent: the turn's context is cleared for now, so
	// createContextID generates a fresh id for this utterance.
	saved := b.turnContextID()
	b.setTurnContextID("")
	speakContextID := b.createContextID()
	b.setTurnContextID(speakContextID)
	// Inside an LLM turn, the end of the turn commits the spoken text to the
	// context. Outside one, the speak frame commits it once spoken.
	interruptible := frames.Interruptible(fr)
	b.setTTSContext(speakContextID, ttsContext{
		appendToContext:          fr.AppendToContext,
		pushAssistantAggregation: fr.AppendToContext && saved == "",
		interruptible:            interruptible,
	})
	if c, ok := b.syn.(TurnContextCreator); ok {
		b.callProvider(func() { c.OnTurnContextCreated(ctx, speakContextID) })
	}
	textType := fr.TextType
	if textType == "" {
		textType = frames.TextTypeSentence
	}
	textFrame := frames.NewAggregatedTextFrame(fr.Text, textType)
	textFrame.RawText = fr.Text
	textFrame.SetInterruptible(interruptible)
	if b.exprFormatter != nil && expressiveTextType(textType) {
		// Text of its own, apart from any response it is spoken in the middle of.
		b.exprFormatter.RestateDelivery()
		for part := range b.speakerParts(textFrame, speakContextID) {
			b.speakExpression(ctx, part, speakContextID, true)
		}
		b.exprFormatter.RestateDelivery()
	} else {
		b.handleAggregatedText(ctx, textFrame, speakContextID)
	}
	// Streaming tokens, the utterance is a self-contained sentence with no
	// following token to confirm its boundary, so its pending sentence is
	// promoted here or it is never spoken. A no-op otherwise.
	b.pushSequencerFrames(ctx, b.sequencer.Finalize(b.turnContextID()), b.turnContextID())
	b.onTurnContextCompleted(ctx)
	if !b.AudioContextAvailable(speakContextID) {
		b.deleteTTSContext(speakContextID)
	}
	b.setTurnContextID(saved)
	b.setSentNonWhitespace(savedSentNonWhitespace)
	// Inside an LLM turn, the end of the turn holds the next frames.
	if saved == "" {
		b.holdFramesWhileAudioContextsOpen()
	}
	return nil
}

// handleStart forwards the StartFrame, announces the service, and gives the
// provider its chance to set up before the first sentence.
func (b *Base) handleStart(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := b.PushFrame(ctx, f, dir); err != nil {
		return err
	}
	b.startAudioContexts(ctx)
	return nil
}

// levelTrace is the level below debug that the most verbose logs go out at.
const levelTrace = slog.LevelDebug - 4

// handleText aggregates a text frame's text and speaks each aggregation. The
// frame itself is not forwarded: what reaches the pipeline is the text the
// synthesizer actually spoke, as TTSTextFrames timed to the audio, so the
// conversation records what was said rather than what was generated.
func (b *Base) handleText(ctx context.Context, tf *frames.TextFrame) {
	// The model has started answering, which is when the wait for the first
	// sentence starts. A transcription is a distinct type and does not land here.
	b.StartTextAggregationMetrics()
	b.aggregatingItemID = tf.LLMProviderItemID
	for _, agg := range b.aggregator.Aggregate(tf.Text) {
		if agg.Type != frames.TextTypeToken {
			// Stop the aggregation metric on the first sentence only.
			b.StopTextAggregationMetrics(ctx)
		}
		b.handleAggregatedText(ctx, b.aggregatedTextFrame(agg), "")
	}
}

// aggregatedTextFrame builds the frame for an aggregation. Its raw text keeps a
// pattern's delimiters, which are what the model actually wrote.
func (b *Base) aggregatedTextFrame(agg ttstext.Aggregation) *frames.AggregatedTextFrame {
	f := frames.NewAggregatedTextFrame(agg.Text, agg.Type)
	f.RawText = agg.Original()
	f.LLMProviderItemID = b.aggregatingItemID
	return f
}

// prepareToSpeak gets the service ready to speak text, before the text's context
// is chosen: a context replaced meanwhile is not the one the text is spoken in.
// It runs for every piece of text to be spoken, and does nothing for a service
// that holds no websocket. It reports false when the text was canceled as it
// waited.
func (b *Base) prepareToSpeak(ctx context.Context) bool {
	if b.websocket == nil {
		return true
	}
	return b.websocket.prepareToSpeak(ctx)
}

// handleAggregatedText speaks aggregated text in contextID, or in the context
// createContextID settles on when it is "", or pushes it on if its type is
// skipped. A unit that arrived already aggregated, from an LLMText processor
// say, is src itself.
func (b *Base) handleAggregatedText(ctx context.Context, src *frames.AggregatedTextFrame, contextID string) {
	if contextID == "" && !b.skipsSynthesis(src.TextType) && !b.prepareToSpeak(ctx) {
		// A caller passing a context got ready itself.
		return
	}
	if contextID == "" {
		contextID = b.createContextID()
	}
	if b.skipsSynthesis(src.TextType) {
		b.pushSkippedText(ctx, src, contextID)
		return
	}
	for f := range b.speakerParts(src, contextID) {
		if b.exprFormatter != nil && expressiveTextType(f.TextType) {
			b.speakExpression(ctx, f, contextID, false)
		} else if text, ok := b.trimText(f.Text); ok {
			b.speakText(ctx, f, text, contextID, nil, false)
		}
	}
}

// pushSkippedText pushes text that is not spoken, in order with the spoken text
// around it.
func (b *Base) pushSkippedText(ctx context.Context, f *frames.AggregatedTextFrame, contextID string) {
	// Marked so whatever is downstream knows the TTS left it out.
	skip := true
	f.SkipTTS = &skip
	// The sequencer returns the frame at once if no spoken slot precedes it, or
	// holds it until it can flush it in order.
	b.pushSequencerFrames(ctx, b.sequencer.RegisterSkipped(f, contextID, b.destinationName()), contextID)
}

// flush speaks the text left buffered when a response ends without a boundary.
func (b *Base) flush(ctx context.Context) {
	rest, ok := b.aggregator.Flush()
	// Stop the aggregation metric (a no-op if already stopped on the first
	// sentence), whether or not anything was left.
	b.StopTextAggregationMetrics(ctx)
	if ok {
		b.handleAggregatedText(ctx, b.aggregatedTextFrame(rest), "")
	}
}

// setYieldsSync records whether the provider yielded its audio.
func (b *Base) setYieldsSync(v bool) {
	b.audioCtxMu.Lock()
	defer b.audioCtxMu.Unlock()
	b.yieldsSync = v
}

// yieldingSync reports whether the provider answers with its audio.
func (b *Base) yieldingSync() bool {
	b.audioCtxMu.Lock()
	defer b.audioCtxMu.Unlock()
	return b.yieldsSync
}

// PushFrame pushes a frame on, closing the assistant turn behind an utterance
// the service said on its own.
//
// What the service measured, carried by a MetricsFrame it pushes, is recorded
// as OpenTelemetry metrics, and on the span of the context playing.
//
// It is done here rather than where the stop frame is built because there is
// more than one place that builds one, the base's own and a provider's, and
// every one of them passes through here.
func (b *Base) PushFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if h, ok := b.syn.(FramePushInterceptor); ok {
		var hold bool
		b.callProvider(func() { hold = h.InterceptPushFrame(ctx, f, dir) })
		if hold {
			return nil
		}
	}
	err := b.pushFrame(ctx, f, dir)
	if h, ok := b.syn.(FramePushHandler); ok {
		b.callProvider(func() { h.OnPushFrame(ctx, f, dir) })
	}
	return err
}

// pushFrame is PushFrame before the provider is told of the frame.
func (b *Base) pushFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if b.websocket != nil {
		b.websocket.trackPush(f)
	}
	b.applyContextInterruptible(f)
	b.applyContextProviderItem(f)
	if stopped, ok := f.(*frames.TTSStoppedFrame); ok {
		b.reportUnreportedExpression(ctx, stopped, dir)
		interruptible := frames.Interruptible(stopped)
		if stopped.ContextID != "" {
			if err := b.maybeCloseAssistantTurn(ctx, stopped.ContextID, interruptible); err != nil {
				return err
			}
		}
		// Ahead of the stop frame, so the padding is part of the utterance
		// rather than something arriving after it has been called finished.
		if err := b.pushTrailingSilence(ctx, interruptible); err != nil {
			return err
		}
	}
	b.stampDestination(f)
	if af, ok := f.(frames.AnyAggregatedTextFrame); ok {
		b.stampSegmentAnnouncement(af.AggregatedText())
	}
	if b.exprFormatter != nil {
		sounds, keep := b.reportExpression(f)
		for _, sound := range sounds {
			if err := b.PushFrame(ctx, sound, dir); err != nil {
				return err
			}
		}
		if !keep {
			return nil
		}
	}
	err := b.Base.PushFrame(ctx, f, dir)
	if mf, ok := f.(*frames.MetricsFrame); ok {
		b.recordMetrics(ctx, mf)
	}
	return err
}

// stampSegmentAnnouncement sends a segment's will-be-spoken frame through the
// transport's clock queue, on the word-timestamp path.
//
// That frame announces the segment the progress frames of its words name.
// Those carry a PTS and travel the transport's clock queue, while a frame with
// none takes the queue behind the audio. For a context whose audio waits behind
// another context's, its progress could then reach a client before the segment
// it belongs to had been announced. The announcement is stamped with the
// baseline its first word will be timed from, so it rides the clock queue
// too, just ahead of its first progress frame.
func (b *Base) stampSegmentAnnouncement(f *frames.AggregatedTextFrame) {
	if !f.WillBeSpoken || b.pushTextFrames {
		return
	}
	if _, has := f.PTS(); has {
		return
	}
	f.SetPTS(int64(b.wordTimingBaseline(b.now())))
}

// maybeCloseAssistantTurn tells the aggregator to commit, for a context that
// asked for it when it was opened. The answer is taken rather than read, so the
// turn is closed once however many stop frames the context produces. The commit
// is as interruptible as the speech it closes.
func (b *Base) maybeCloseAssistantTurn(ctx context.Context, contextID string, interruptible bool) error {
	c, known := b.takeTTSContext(contextID)
	if !known || !c.pushAssistantAggregation {
		return nil
	}
	push := frames.NewLLMAssistantPushAggregationFrame()
	push.Base().SetInterruptible(interruptible)
	// The words of this utterance travel the transport's clock queue, which
	// holds each until its moment. A frame with no timing of its own takes the
	// other queue and would overtake them, closing the turn before the last
	// words had been said, so it is timed just past the last of them.
	if pts := b.lastWordPTS(); pts > 0 {
		push.Base().SetPTS(int64(pts) + 1)
	}
	return b.Base.PushFrame(ctx, push, processor.Downstream)
}

// trimText trims leading whitespace from text to synthesize, and reports false
// when nothing is left to say.
//
// The whitespace gating depends on the aggregation mode. Streaming tokens, all
// leading whitespace is dropped at the start of a context, as nothing
// substantive has been sent yet for it to attach to; once a token carrying
// something has been sent, whitespace is sent as is, since it can influence the
// prosody between tokens. Aggregating sentences, only leading newlines come off,
// and text that is only whitespace is dropped.
func (b *Base) trimText(text string) (string, bool) {
	if b.isStreamingTokens() {
		if !b.sentNonWhitespace() {
			text = strings.TrimLeftFunc(text, unicode.IsSpace)
		}
		return text, text != ""
	}
	text = strings.TrimLeft(text, "\n")
	return text, strings.TrimSpace(text) != ""
}

// transformForTTS turns text to speak into the text sent to the provider: the
// transforms, then the last preparation the provider needs. They only affect
// the text sent to the provider, for its own purposes (inserting tags for
// spelling or emotion, say, or replacing an @ with "at"); the context keeps the
// text as it arrived. It reports false when nothing is left to say or a
// transform failed.
func (b *Base) transformForTTS(ctx context.Context, text string, textType frames.TextType) (string, bool) {
	transformed, ok := b.transformText(ctx, text, textType)
	if !ok {
		return "", false
	}
	// Mirrors the whitespace gate in trimText, so output that collapses to
	// whitespace is handled the same way. Streaming tokens, whitespace is only
	// sent once something else has been.
	var hasText bool
	if b.isStreamingTokens() {
		hasText = strings.TrimSpace(transformed) != "" || (transformed != "" && b.sentNonWhitespace())
		if hasText {
			b.setSentNonWhitespace(true)
		}
	} else {
		hasText = strings.TrimSpace(transformed) != ""
	}
	if !hasText {
		return "", false
	}
	return b.prepareText(transformed), true
}

// TextPreparer is an optional interface a Synthesizer implements to shape the
// text it is given, after every transform and the expression markup, such as
// to keep markup whole for word tracking. What it returns is both sent and
// tracked; the base adds the trailing space a TrailingSpaceRequirer needs
// after it.
type TextPreparer interface {
	PrepareTextForTTS(text string) string
}

// prepareText applies the last shaping the provider needs before it is given
// the text: its own (see TextPreparer), then a trailing space, for a provider that would otherwise read the
// punctuation ending a sentence aloud. See TrailingSpaceRequirer. It only makes
// sense on sentence-sized inputs: streaming tokens, the text's own whitespace is
// authoritative, and a space appended to every token would split words.
func (b *Base) prepareText(text string) string {
	if p, ok := b.syn.(TextPreparer); ok {
		text = p.PrepareTextForTTS(text)
	}
	if b.appendTrailingSpace && !b.isStreamingTokens() && !strings.HasSuffix(text, " ") {
		return text + " "
	}
	return text
}

// reportsProcessingMetrics reports whether the provider's processing time means
// anything. See ProcessingMetricsSupporter.
func (b *Base) reportsProcessingMetrics() bool {
	if p, ok := b.syn.(ProcessingMetricsSupporter); ok {
		return p.SupportsProcessingMetrics()
	}
	if b.websocket != nil {
		// The text is sent and the call returns; the audio arrives on the
		// receive loop, so there is no synthesis inside the measured window.
		return false
	}
	_, handsOff := b.syn.(ContextSynthesizer)
	return !handsOff
}

// speakText transforms and synthesizes text, timing it as processing. src is
// the unit's frame and text its trimmed text.
//
// With expressive conversation on, formatted is set and segments are the
// unit's words and tags, possibly none, and the request is built from them: the
// words transformed, and the tags formatted in the provider's markup.
func (b *Base) speakText(
	ctx context.Context, src *frames.AggregatedTextFrame, text, contextID string,
	segments []formatter.Segment, formatted bool,
) {
	streaming := b.isStreamingTokens()
	// Streaming tokens, the reply's text is gathered for one log and one usage
	// report when it ends.
	if streaming {
		b.streamed.add(text)
	}
	// Two things disqualify the measurement. A service that hands text off for
	// synthesis elsewhere would time only the handoff, and a token is the wrong
	// unit to report a processing time against: one metric per token, for work
	// that spans a sentence. TTFB and TTFA carry the timing that matters in both
	// cases.
	if b.reportsProcessingMetrics() && !streaming {
		b.StartProcessingMetrics(time.Time{})
	}

	var prepared string
	var spans []formatter.ExpressionSpan
	formatted = formatted && b.exprFormatter != nil
	if formatted {
		request := b.exprFormatter.Format(segments, src.TextType,
			func(words string, by frames.TextType) (string, bool) { return b.transformForTTS(ctx, words, by) },
			b.trimText)
		prepared, spans = request.Text, request.Spans
		b.setExpressionSettings(request.Settings)
		// The formatter trims a sentence's request, so a provider that needs its
		// inputs to end in a space gets it back here.
		if prepared != "" {
			prepared = b.prepareText(prepared)
		}
	} else {
		prepared, _ = b.transformForTTS(ctx, text, src.TextType)
	}
	switch {
	case prepared != "":
		// A TTSSpeakFrame sets up its context before its text gets here.
		tc := b.startTTSContextFrom(src, contextID)
		if formatted {
			b.spokenExpression(contextID).Add(src.RawText, spans)
		}
		b.announceText(ctx, src, contextID)
		// Announced before the provider is asked, with the text exactly as it
		// will be sent, filters and transforms included.
		b.Events().Call(ctx, EventTTSRequest, b, Request{ContextID: contextID, Text: prepared})
		b.startAudioContext(contextID)
		b.registerSpokenText(ctx, src, prepared, contextID)
		b.synthesizeText(ctx, prepared, contextID)
		if ctx.Err() != nil {
			// Interrupted while the provider was synthesizing. The interruption
			// dropped the context, and the text it was going to report stays
			// unspoken.
			return
		}
		b.pushSpokenText(ctx, src, text, contextID, tc.appendToContext)
	case formatted && strings.TrimSpace(src.RawText) != "":
		// A unit with nothing to say, such as a tag alone, still reaches the
		// context as the LLM wrote it, in order with the text around it.
		tc := b.startTTSContextFrom(src, contextID)
		b.registerSpokenText(ctx, src, "", contextID)
		b.pushSpokenText(ctx, src, "", contextID, tc.appendToContext)
	}
	b.StopProcessingMetrics(ctx, time.Time{})
}

// announceText marks text as about to be spoken and pushes it ahead of its
// audio, for a consumer that wants to know the text before it is spoken: an
// RTVI client starts its segment from it. It does not go into the conversation
// here; the text that lands there is what was actually spoken, which an
// interruption can cut short.
func (b *Base) announceText(ctx context.Context, src *frames.AggregatedTextFrame, contextID string) {
	src.AppendToContext = false
	src.ContextID = contextID
	src.WillBeSpoken = true
	// Streaming tokens, src is a single token, not the unit a listener cares
	// about: the sequencer regroups the tokens into a sentence and announces
	// that. Announcing src too would be a second announcement (for a
	// TTSSpeakFrame, an exact duplicate). Otherwise it is queued behind the
	// audio contexts, so it lands immediately before the TTSStartedFrame of the
	// context it describes, or into that context if it is open.
	if b.isStreamingTokens() {
		return
	}
	if b.AudioContextAvailable(contextID) {
		b.AppendToAudioContext(contextID, src)
	} else {
		_ = b.queueSerial(ctx, src, processor.Downstream)
	}
}

// startAudioContext opens an audio context with a TTSStartedFrame, for a
// provider that leaves it to the base. See WithPushStartFrame.
func (b *Base) startAudioContext(contextID string) {
	if !b.pushStartFrame || b.AudioContextAvailable(contextID) {
		return
	}
	b.CreateAudioContext(contextID)
	b.StartTTFBMetrics(time.Time{})
	// The started frame's AppendToContext is stamped where every started frame
	// passes, the base's and a provider's alike, as the context plays.
	started := frames.NewTTSStartedFrame()
	started.ContextID = contextID
	b.AppendToAudioContext(contextID, started)
}

// registerSpokenText gives the text a slot in the sequencer, which orders it
// with skipped text. The slot releases any skipped frames queued behind it once
// it completes: word timings complete it for a provider that reports them, and
// pushSpokenText does for one that does not. Streaming tokens, the sequencer
// gathers this call's text into a pending sentence and only opens a slot once a
// sentence boundary is found.
func (b *Base) registerSpokenText(ctx context.Context, src *frames.AggregatedTextFrame, text, contextID string) {
	tc := b.startTTSContextFrom(src, contextID)
	b.pushSequencerFrames(ctx, b.sequencer.RegisterSpoken(
		src, contextID, text, tc.appendToContext, !b.pushTextFrames, false, b.TextAggregationLanguage()),
		contextID)
}

// synthesizeText has the provider speak text, unless the service is no longer
// usable.
func (b *Base) synthesizeText(ctx context.Context, text, contextID string) {
	// Streaming tokens, each call is logged at trace level; the reply's text is
	// logged at debug level when it ends.
	if b.isStreamingTokens() {
		slog.Log(ctx, levelTrace, fmt.Sprintf("%s: Generating TTS [%s]", b.Name(), text))
	} else {
		slog.DebugContext(ctx, fmt.Sprintf("%s: Generating TTS [%s]", b.Name(), text))
	}
	// A service that can no longer work cannot synthesize anything, and one that
	// connects on demand would attempt a handshake per request. The bookkeeping
	// around this still runs, so the turn completes with no audio rather than
	// stalling.
	if !b.Usable() {
		// The text that goes unspoken is named: silence from the bot is
		// otherwise hard to trace back to the service that caused it.
		slog.WarnContext(ctx, fmt.Sprintf("%s: service is no longer usable, not speaking [%s]", b.Name(), text))
		return
	}
	b.ttsProcessGenerator(ctx, contextID, text)
}

// ttsProcessGenerator runs the provider for text and routes every frame it
// yields to the audio context contextID, so audio and anything else it reports
// stay in the order it produced them. A provider whose audio arrives later on
// its own receive loop yields none and appends it itself: it is the one that
// ends its contexts. One that yields its audio here leaves its context to
// onTurnContextCompleted, which closes it once the turn's remaining frames are
// queued.
func (b *Base) ttsProcessGenerator(ctx context.Context, contextID, text string) {
	// Before the provider runs, so a synthesis cut off still has its text on
	// the span.
	b.attachText(contextID, text)
	// A provider run off the loop (see callProvider) hands back what it yields
	// and the words it times from there, so they take the loop to be appended.
	yielding := false
	appendYielded := func(f frames.Frame) {
		b.onLoop(func() {
			if ef, failed := f.(frames.ErrorReport); failed {
				b.recordSynthesisError(contextID, ef.ErrorInfo())
			}
			b.AppendToAudioContext(contextID, f)
			if _, audio := f.(*frames.TTSAudioRawFrame); audio {
				yielding = true
			}
		})
	}
	var err error
	b.setSynthesizing(contextID, true)
	if wt, ok := b.syn.(WordTimestamps); ok {
		b.callProvider(func() {
			err = wt.RunTTSTimed(withUsageReporter(ctx, b), text, contextID,
				func(f frames.Frame) error {
					appendYielded(f)
					return nil
				},
				func(words []align.WordTiming, opts WordTimingOptions) error {
					b.onLoop(func() { b.AddWordTimestamps(contextID, words, opts) })
					return nil
				})
		})
	} else {
		b.callProvider(func() {
			err = b.syn.RunTTS(withUsageReporter(ctx, b), text, contextID, func(f frames.Frame) error {
				appendYielded(f)
				return nil
			})
		})
	}
	b.setSynthesizing(contextID, false)
	// The context's idle timeout starts once its request ends.
	b.refreshAudioContext(contextID)
	if ctx.Err() != nil {
		return
	}
	if err != nil {
		// Behind the speech the provider yielded before failing.
		ef := frames.NewErrorFrame("tts synthesis failed")
		ef.Err = err
		appendYielded(ef)
	}
	b.setYieldsSync(yielding)
}

// recordSynthesisError records an error the provider reported on the span of
// the context it was synthesizing.
func (b *Base) recordSynthesisError(contextID string, ef *frames.ErrorFrame) {
	c := b.audioContextFor(contextID)
	if c == nil {
		return
	}
	err := ef.Err
	if err == nil {
		err = errors.New(ef.Error) //nolint:err113 // the provider's own message
	}
	c.span.RecordError(err)
}

// setSynthesizing records whether a provider request is running for the
// context.
func (b *Base) setSynthesizing(contextID string, running bool) {
	b.synthesizingMu.Lock()
	defer b.synthesizingMu.Unlock()
	if !running {
		delete(b.synthesizing, contextID)
		return
	}
	if b.synthesizing == nil {
		b.synthesizing = make(map[string]struct{})
	}
	b.synthesizing[contextID] = struct{}{}
}

// isSynthesizing reports whether a provider request is running for the
// context.
func (b *Base) isSynthesizing(contextID string) bool {
	b.synthesizingMu.Lock()
	defer b.synthesizingMu.Unlock()
	_, ok := b.synthesizing[contextID]
	return ok
}

// pushSpokenText queues the spoken text behind its audio, for a provider
// without word timestamps (see WithPushTextFrames). A provider with them has
// its TTSTextFrames pushed as each word is spoken. Without them, the whole text
// goes in once the provider has been asked to speak it, as the text arrived
// rather than what the transforms made of it, so an interruption keeps it out of
// the conversation and what does go in carries no provider tags. It carries the
// text as the LLM wrote it, which the context records, as it does for a provider
// with word timings.
//
// Streaming tokens, the sequencer does this instead as it promotes each
// sentence: a call here is a single token, not the unit the frame should carry.
func (b *Base) pushSpokenText(
	ctx context.Context, src *frames.AggregatedTextFrame, text, contextID string, appendToContext bool,
) {
	if !b.pushTextFrames || b.isStreamingTokens() {
		return
	}
	f := frames.NewTTSTextFrame(text, src.TextType)
	f.RawText = src.RawText
	f.SegmentID = src.ID()
	f.Speaker = src.Speaker
	f.WillBeSpoken = true
	f.ContextID = contextID
	f.AppendToContext = appendToContext
	// Appended to the audio context, so it keeps its place. A unit that is only
	// tags may come before anything is spoken, with no audio context.
	if b.AudioContextAvailable(contextID) {
		b.AppendToAudioContext(contextID, f)
	} else {
		_ = b.PushFrame(ctx, f, processor.Downstream)
	}
	// The text frame is queued, so the slot is complete and whatever was held
	// behind it (a code block, say) can follow it, in order.
	b.pushSequencerFrames(ctx, b.sequencer.CompleteSpokenSlot(), contextID)
}

// ServiceMetadataFrame implements service.MetadataDescriber, describing this
// synthesizer to the rest of the pipeline. A TTSMetadataFrame carries the
// speakers the service voices, if several, and with expressive conversation
// on, its expression adapter's capabilities. Nothing is broadcast when there is
// nothing to say.
func (b *Base) ServiceMetadataFrame() frames.ServiceMetadata {
	speakers := b.Speakers()
	if b.exprFormatter == nil && len(speakers) == 0 {
		return nil
	}
	f := frames.NewTTSMetadataFrame(b.Name())
	if b.exprFormatter != nil {
		f.Expression = b.ExpressionAdapter().Capabilities()
	}
	f.Speakers = speakers
	return f
}

// CanGenerateMetrics reports that this service times synthesis and reports
// the result, so the pipeline counts it when it collects the processors that
// report metrics.
func (b *Base) CanGenerateMetrics() bool { return true }

// recordMetrics records what the service measured, carried by a MetricsFrame it
// has pushed: as OpenTelemetry metrics, and its time to first byte and to first
// audible sample on the span of the context playing. Measurements another
// processor made, which the service only passes on, are left alone.
func (b *Base) recordMetrics(ctx context.Context, f *frames.MetricsFrame) {
	metrics.RecordMetricsFrame(ctx, "tts", b.TypeName(), b.Name(), f)
	if c := b.audioContextFor(b.playingContextID()); c != nil {
		c.recordMetrics(b.Name(), f)
	}
}
