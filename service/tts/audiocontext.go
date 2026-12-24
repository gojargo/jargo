package tts

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/gojargo/jargo/audio/resample"
	"github.com/gojargo/jargo/expressive/spoken"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/timeutil"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/telemetry/tracing"
	"github.com/gojargo/jargo/text/align"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// defaultStopFrameTimeout is how long an audio context waits for more audio
// before it is taken as finished and its stop frame is pushed.
const defaultStopFrameTimeout = 3 * time.Second

// AudioContextHost is the part of the Base a ContextSynthesizer pushes its audio
// into. A provider whose audio arrives on its own receive loop appends frames to
// the context they belong to and removes the context when the provider has
// marked it final. Base implements it; it may gain methods in a minor release,
// so implement it only as a test double.
type AudioContextHost interface {
	// CreateAudioContext opens a context, for a provider that opens its own in
	// RunTTS rather than leaving it to the base (see WithPushStartFrame).
	CreateAudioContext(contextID string)
	// StartTTFBMetrics starts the wait for a context's first audio, for a
	// provider that opens its own context.
	StartTTFBMetrics(start time.Time)
	// AppendToAudioContext adds a frame to an existing context's queue.
	AppendToAudioContext(contextID string, f frames.Frame)
	// AppendWordToAudioContext adds one spoken token to a context's queue, with
	// the offset in seconds where it starts in the context's audio, so its text
	// frame is pushed only once the audio that speaks it has gone out.
	AppendWordToAudioContext(contextID, word string, offset float64)
	// AddWordTimestamps adds a batch of spoken tokens to a context's queue,
	// normalizing them as opts asks first. It is the entry point for a provider
	// that reports timings on its own receive loop rather than through the
	// callback, so both arrive normalized the same way.
	AddWordTimestamps(contextID string, words []align.WordTiming, opts WordTimingOptions)
	// RemoveAudioContext marks a context for deletion once the audio already
	// queued for it has been pushed.
	RemoveAudioContext(contextID string)
	// AudioContextAvailable reports whether the context is still open.
	AudioContextAvailable(contextID string) bool
	// RotateTurnContext closes the turn's context out and opens a fresh one for
	// the sentences still to come. See Base.RotateTurnContext.
	RotateTurnContext(ctx context.Context)
	// ReplaceConnection closes every open context and moves a turn in progress
	// to a new context ID, for a provider replacing its connection. See
	// Base.ReplaceConnection.
	ReplaceConnection()
	// PushFrame pushes a frame from the service itself, outside any context's
	// queue: for a provider whose receive loop has to say something now rather
	// than after the audio already queued.
	PushFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error
	// PushError reports a failure the provider learned of on its own receive
	// loop, where no RunTTS call is waiting to return it: an error message the
	// server sends about a context, say. It is the service's own PushError, so
	// the error is categorized and reaches a service switcher like any other.
	PushError(ctx context.Context, msg string, err error, opts ...processor.ErrorOption)
	// ResetActiveAudioContext forgets which context is playing. See
	// Base.ResetActiveAudioContext.
	ResetActiveAudioContext()
}

// ContextSynthesizer is an optional interface a Synthesizer implements when its
// audio does not come back from RunTTS but arrives later on a receive loop of
// its own. Such a provider yields nothing: RunTTS returns once the text is sent,
// so the next sentence goes out while the current one is still being generated,
// and the audio is appended to the context it belongs to as it arrives.
//
// A provider that yields its audio needs none of this. Either way the audio
// reaches the pipeline through an audio context.
type ContextSynthesizer interface {
	Synthesizer
	// SetAudioContextHost hands the provider the host it appends audio to. The
	// Base calls it once, when the service is built.
	SetAudioContextHost(h AudioContextHost)
}

// ProcessingMetricsSupporter is an optional interface a Synthesizer implements
// to say whether its processing time means anything.
//
// Processing time is measured around speaking each unit, the RunTTS call
// included, so it only means something when synthesis finishes before RunTTS
// returns. A provider that hands the text off and receives its audio elsewhere
// (a ContextSynthesizer) would time the handoff and nothing else, so by default
// such a provider reports none, and every other one does. Time to first byte
// and to first audio carry the latency either way.
type ProcessingMetricsSupporter interface {
	SupportsProcessingMetrics() bool
}

// TurnContextCreator is an optional interface a Synthesizer implements to open
// its server-side context as soon as the turn starts, before any text flows.
type TurnContextCreator interface {
	OnTurnContextCreated(ctx context.Context, contextID string)
}

// TurnContextCompleter is an optional interface a Synthesizer implements to
// act once the turn's text has all been sent, such as closing its server-side
// context. The audio for it may still be arriving. It is called at the end of
// every turn, with the turn's context id, "" when there is none, whether or
// not any text reached it: a provider that opened its context as the turn
// started (see TurnContextCreator) closes it here even when the turn spoke
// nothing, as one that only called tools does.
//
// complete runs the base's own handling of the turn's end: closing the context
// of a provider that returns its audio inline, flushing the provider, and
// ending the turn. The provider calls it exactly once, where its own handling
// belongs relative to the base's; what it checks before calling it sees the
// turn as it was before the base closed it.
type TurnContextCompleter interface {
	OnTurnContextCompleted(ctx context.Context, contextID string, complete func())
}

// FramePushHandler is an optional interface a Synthesizer implements when a
// frame the service pushes changes its state, such as a stop frame or an
// interruption starting its word clock from zero. OnPushFrame is called with
// every frame the service pushes, once it has been pushed.
type FramePushHandler interface {
	OnPushFrame(ctx context.Context, f frames.Frame, dir processor.Direction)
}

// FramePushInterceptor is an optional interface a Synthesizer implements when it
// has to see a frame before the service pushes it, or hold the frame back.
// InterceptPushFrame is called with every frame the service pushes, before it
// is pushed. Returning true holds the frame: it is not pushed, and the
// synthesizer pushes it later with the service's PushFrame, where
// InterceptPushFrame sees it again and has to let it through.
type FramePushInterceptor interface {
	InterceptPushFrame(ctx context.Context, f frames.Frame, dir processor.Direction) (hold bool)
}

// InterruptionHandler is an optional interface a Synthesizer implements to act
// on every interruption, such as stopping a synthesis still running. The
// service calls OnInterruption once it has handled the interruption itself,
// whether or not a context was open.
type InterruptionHandler interface {
	OnInterruption(ctx context.Context)
}

// AudioContextInterrupter is an optional interface a Synthesizer implements when
// it has cleanup to do for a context an interruption cut short, such as telling
// the provider to stop generating into it.
type AudioContextInterrupter interface {
	OnAudioContextInterrupted(ctx context.Context, contextID string)
}

// AudioFlusher is an optional interface a Synthesizer implements when it holds
// text server-side until told to generate it. The Base flushes the turn's
// context once its text has all been sent.
type AudioFlusher interface {
	FlushAudio(ctx context.Context, contextID string)
}

// AudioContextCompleter is an optional interface a Synthesizer implements when
// it has state to release once a context has finished playing out.
type AudioContextCompleter interface {
	OnAudioContextCompleted(ctx context.Context, contextID string)
}

// callHook runs a provider's audio context hook, logging a panic in it as a
// warning rather than letting it end what called it. A hook messages the
// provider, so it can fail while the connection is down.
func (b *Base) callHook(name, contextID string, fn func()) {
	defer func() {
		if r := recover(); r != nil {
			slog.Warn(fmt.Sprintf("%s %s failed for %s: %v", b.Name(), name, contextID, r))
		}
	}()
	b.callProvider(fn)
}

// ctxItem is one entry on an audio context's queue: a frame to push, a spoken
// token to turn into a text frame, a keepalive that only resets the idle
// timeout, or the sentinel that ends the context.
type ctxItem struct {
	frame frames.Frame
	word  string
	// offset is where the word starts, in seconds from the beginning of the
	// context's audio.
	offset float64
	// wordEnd is where the word ends, in the same terms, or zero when the
	// provider does not report it.
	wordEnd float64
	// includesInterFrame reports whether the token carries whatever spacing
	// separates it from the ones around it, so a consumer joining them adds none
	// of its own.
	includesInterFrame bool
	isWord             bool
	keepalive          bool
	end                bool
}

// audioContext is one context's queue of audio, in the order the provider
// generated it, along with the sentence trackers its words are attributed to and
// the measurement of what the synthesis cost.
//
// The timing is measured here rather than at the synthesis call because that is
// where both kinds of provider meet: one returns its audio inline, the other
// delivers it later on its own receive loop, and only the queue sees both.
type audioContext struct {
	mu    sync.Mutex
	items []ctxItem
	// ready is set while there may be an item to take.
	ready tasks.Event

	// seq is the context's place in creation order.
	seq uint64

	chars int
	// texts are the sentences spoken on this context, in the order they were
	// sent. One context covers a whole utterance, which sentence aggregation
	// splits into several synthesis calls, so the span reports the utterance
	// rather than whichever sentence happened to be last.
	texts []string
	// ttfbRecorded and ttfaRecorded are set once the span carries the service's
	// time to first byte and to first audible sample measured while this
	// context played: only the first of each is recorded.
	ttfbRecorded, ttfaRecorded bool
	// spanEnded is set once span is closed, by whichever of the synthesis
	// ending, the context being removed or played out, or an interruption came
	// first.
	spanEnded bool
	span      trace.Span
	// spanCtx carries span, so the usage recorded when the context finishes
	// lands on the span that covered it.
	spanCtx context.Context //nolint:containedctx // the span outlives the call that opened it

	// initialWordTimestamp is the clock reading the context's words are timed
	// from, fixed on its first chunk of audio. Negative until then.
	initialWordTimestamp time.Duration
	// pendingWords holds words that arrived before any audio did, so there was
	// no baseline yet to time them against.
	pendingWords []ctxItem
	// ended is set once the context's end is queued: it still plays out what it
	// holds, but no more audio is coming for it.
	ended bool
}

func newAudioContext(spanCtx context.Context, span trace.Span) *audioContext {
	return &audioContext{
		span:                 span,
		spanCtx:              spanCtx,
		initialWordTimestamp: -1,
	}
}

// addText records a sentence sent on this context, and the characters it cost,
// and puts the utterance so far on the open span, its pieces joined by separator.
// Providers bill per character,
// and the count is in runes because that is the unit they bill in: an accented
// character is one character, not the two bytes it occupies.
func (c *audioContext) addText(text, separator string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.texts = append(c.texts, text)
	c.chars += utf8.RuneCountInString(text)
	if !c.spanEnded {
		c.span.SetAttributes(
			attribute.String("text", strings.Join(c.texts, separator)),
			attribute.Int("metrics.character_count", c.chars),
		)
	}
}

// recordMetrics puts on the open span the first time to first byte and to
// first audible sample in the measurements the service pushed while this
// context played. A measurement arriving after the span closed is not
// recorded.
func (c *audioContext) recordMetrics(name string, f *frames.MetricsFrame) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.spanEnded {
		return
	}
	for _, d := range f.Data {
		switch m := d.(type) {
		case frames.TTFBMetricsData:
			if m.Processor == name && !c.ttfbRecorded {
				c.span.SetAttributes(attribute.Float64("metrics.ttfb", m.Value.Seconds()))
				c.ttfbRecorded = true
			}
		case frames.TTFAMetricsData:
			// Time to the first audible sample has no key in the GenAI
			// conventions, which measure the response rather than when it
			// starts being heard.
			if m.Processor == name && !c.ttfaRecorded {
				c.span.SetAttributes(attribute.Float64("metrics.ttfa", m.TTFA.Seconds()))
				c.ttfaRecorded = true
			}
		}
	}
}

// startWordTimestamps fixes the point the context's words are timed from, on the
// first chunk of its audio, and returns the words that were waiting for it.
// baseline is that point: see Base.wordTimingBaseline.
func (c *audioContext) startWordTimestamps(baseline time.Duration) []ctxItem {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.initialWordTimestamp >= 0 {
		return nil
	}
	c.initialWordTimestamp = baseline
	waiting := c.pendingWords
	c.pendingWords = nil
	return waiting
}

// wordPTS reports when a word at offset seconds into the context is spoken. It
// reports ok=false while no audio has arrived, since there is nothing to time
// it against yet.
func (c *audioContext) wordPTS(offset float64) (time.Duration, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.initialWordTimestamp < 0 {
		return 0, false
	}
	return c.initialWordTimestamp + timeutil.SecondsToDuration(offset), true
}

// holdWord keeps a word that arrived before any audio, to be timed once the
// baseline is fixed.
func (c *audioContext) holdWord(it ctxItem) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pendingWords = append(c.pendingWords, it)
}

// push appends an item and wakes the audio context task. It never blocks.
func (c *audioContext) push(it ctxItem) {
	c.mu.Lock()
	c.items = append(c.items, it)
	if it.end {
		c.ended = true
	}
	c.mu.Unlock()
	c.ready.Set()
}

// get returns the next item, waiting up to timeout for one. It reports timedOut
// when nothing arrived in time and ok=false when ctx was canceled, even with
// items still queued: a canceled task stops at its next wait. t is the calling
// task.
func (c *audioContext) get(ctx context.Context, t *tasks.Task, timeout time.Duration) (it ctxItem, ok, timedOut bool) {
	deadline := time.Now().Add(timeout)
	for {
		if ctx.Err() != nil {
			return ctxItem{}, false, false
		}
		c.mu.Lock()
		if len(c.items) > 0 {
			next := c.items[0]
			c.items = c.items[1:]
			c.mu.Unlock()
			return next, true, false
		}
		c.mu.Unlock()
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return ctxItem{}, false, true
		}
		set, err := c.ready.WaitFor(ctx, t, remaining)
		switch {
		case err != nil:
			return ctxItem{}, false, false
		case !set:
			return ctxItem{}, false, true
		}
		c.ready.Clear()
	}
}

// serialItem is what the serialization queue carries: an audio context to drain,
// a frame to emit at exactly this position in the output stream, or the sentinel
// that shuts the queue down once everything queued ahead of it has been
// processed.
type serialItem struct {
	contextID string
	// uninterruptible marks a context an interruption does not drop while it
	// waits to play.
	uninterruptible bool
	frame           frames.Frame
	end             bool
	// reached is set when the audio context task reaches the sentinel, or when
	// the queue is torn down before it could.
	reached *tasks.Event
}

// serialQueue is an unbounded FIFO of serialization items. Unbounded because its
// consumer waits on each context's audio while its producer is the frame task,
// which must not be held up behind playback.
type serialQueue struct {
	mu    sync.Mutex
	items []serialItem
	// finished reports that the task taking the items has ended on its own, so
	// nothing takes another until a new one starts.
	finished bool
	// ready is set while there may be an item to take.
	ready tasks.Event
}

func newSerialQueue() *serialQueue {
	return &serialQueue{}
}

func (q *serialQueue) push(it serialItem) {
	q.mu.Lock()
	q.items = append(q.items, it)
	q.mu.Unlock()
	q.ready.Set()
}

// reset drops everything queued, for an interruption, except what is
// uninterruptible: frames such as a FunctionCallResultFrame, which must not be
// lost mid-flight, and the contexts of uninterruptible speech. The shutdown
// sentinel is kept too: it is what a graceful end, itself uninterruptible, is
// waiting on.
func (q *serialQueue) reset() {
	q.mu.Lock()
	defer q.mu.Unlock()
	kept := q.items[:0:0]
	for _, it := range q.items {
		switch {
		case it.end,
			it.frame != nil && !frames.Interruptible(it.frame),
			it.contextID != "" && it.uninterruptible:
			kept = append(kept, it)
		}
	}
	q.items = kept
}

// pushEnd queues the shutdown sentinel and returns the event that says it was
// reached, or that it never will be: the task taking the items has ended, or
// the queue was torn down.
func (q *serialQueue) pushEnd() *tasks.Event {
	reached := &tasks.Event{}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.finished {
		reached.Set()
		return reached
	}
	q.items = append(q.items, serialItem{end: true, reached: reached})
	q.ready.Set()
	return reached
}

// setFinished records whether the task taking the items has ended on its own.
// One that has releases whoever is waiting for it to reach a sentinel.
func (q *serialQueue) setFinished(finished bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.finished = finished
	if finished {
		q.dropEnds()
	}
}

// releaseEnds drops the shutdown sentinels still queued and releases whoever is
// waiting on them, for a queue torn down before they were reached.
func (q *serialQueue) releaseEnds() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.dropEnds()
}

// dropEnds is releaseEnds for a caller holding the lock.
func (q *serialQueue) dropEnds() {
	q.items = slices.DeleteFunc(q.items, func(it serialItem) bool {
		if it.end && it.reached != nil {
			it.reached.Set()
		}
		return it.end
	})
}

// get returns the next item, waiting for one. It reports false when ctx ended
// the wait, even with items still queued. t is the calling task.
func (q *serialQueue) get(ctx context.Context, t *tasks.Task) (serialItem, bool) {
	for {
		if ctx.Err() != nil {
			return serialItem{}, false
		}
		q.mu.Lock()
		if len(q.items) > 0 {
			it := q.items[0]
			q.items = q.items[1:]
			q.mu.Unlock()
			return it, true
		}
		q.mu.Unlock()
		if !q.ready.Wait(ctx, t) {
			return serialItem{}, false
		}
		q.ready.Clear()
	}
}

// startAudioContexts brings up the audio context task and the context registry.
func (b *Base) startAudioContexts(ctx context.Context) {
	b.stopAudioContexts(ctx)
	b.audioCtxMu.Lock()
	b.audioContexts = map[string]*audioContext{}
	b.ttsContexts = map[string]ttsContext{}
	b.audioRemainders = map[string]audioRemainder{}
	b.serial = newSerialQueue()
	b.playingContext = ""
	b.audioTornDown = false
	b.audioCtxMu.Unlock()
	b.createAudioContextTask(ctx)
}

// createAudioContextTask starts the audio context task if it is not running.
// The serialization queue is kept: an interruption restarts the task without
// losing the uninterruptible contexts and frames still queued on it. The task
// lives as long as the session, not as long as the frame that started it.
func (b *Base) createAudioContextTask(ctx context.Context) {
	b.audioCtxMu.Lock()
	defer b.audioCtxMu.Unlock()
	if b.audioContextTask != nil {
		return
	}
	if b.serial != nil {
		b.serial.setFinished(false)
	}
	b.audioContextTask = b.CreateTask(context.WithoutCancel(ctx), "audio_context", b.audioContextTaskHandler)
}

// stopAudioContexts cancels the audio context task and waits for it. What was
// queued is dropped, which is what a cancel wants; a graceful end goes through
// drainAudioContexts instead, and is released here if it was still waiting.
func (b *Base) stopAudioContexts(ctx context.Context) {
	if b.stopAudioContextTask(ctx) {
		b.abandonOpenAudioContexts()
	}
	b.audioCtxMu.Lock()
	b.audioTornDown = true
	if b.serial != nil {
		b.serial.releaseEnds()
	}
	b.audioCtxMu.Unlock()
}

// stopAudioContextTask cancels the audio context task and waits for it, leaving
// the contexts it had not finished registered. It reports whether a task was
// running.
func (b *Base) stopAudioContextTask(ctx context.Context) bool {
	b.audioCtxMu.Lock()
	task := b.audioContextTask
	b.audioContextTask = nil
	b.audioCtxMu.Unlock()
	if task == nil {
		return false
	}
	_ = b.CancelTask(ctx, task, processor.DefaultCancelTaskTimeout)
	return true
}

// interruptAudioContexts drops the interruptible contexts for an interruption,
// while the synthesis and playback of uninterruptible speech carry on.
//
// The audio context task is stopped only when what it is playing can be cut off;
// otherwise it goes on playing it. Either way the queue behind it loses
// everything interruptible. The provider is told about each context dropped
// while it is still registered, so a hook that looks the context up still finds
// it, and only then is the context removed. The one being played is among them
// when it was cut off: the audio context task leaves it in place.
func (b *Base) interruptAudioContexts(ctx context.Context) {
	preserved := b.uninterruptibleContexts()
	interruptPlaying := !slices.Contains(preserved, b.playingContextID())
	if interruptPlaying {
		b.stopAudioContextTask(ctx)
		// The next words are timed after the uninterruptible ones still to play,
		// not the end of the words just dropped.
		b.audioCtxMu.Lock()
		b.wordLastPTS = b.uninterruptibleLastPTS
		b.wordLastEndPTS = 0
		b.audioCtxMu.Unlock()
	}

	b.audioCtxMu.Lock()
	if b.serial != nil {
		b.serial.reset()
	}
	b.audioCtxMu.Unlock()
	b.sequencer.Clear(preserved...)

	interrupter, _ := b.syn.(AudioContextInterrupter)
	for _, id := range b.openAudioContexts() {
		if slices.Contains(preserved, id) {
			continue
		}
		if interrupter != nil {
			// A failing provider hook must not prevent cleanup or task restart.
			b.callHook("OnAudioContextInterrupted", id, func() { interrupter.OnAudioContextInterrupted(ctx, id) })
		}
		b.removeInterruptedAudioContext(id)
	}

	if interruptPlaying {
		b.setPlayingContextID("")
	}
	if !slices.Contains(preserved, b.turnContextID()) {
		b.setTurnContextID("")
	}
}

// uninterruptibleContexts lists the synthesis contexts an interruption leaves
// in place.
func (b *Base) uninterruptibleContexts() []string {
	b.audioCtxMu.Lock()
	defer b.audioCtxMu.Unlock()
	var out []string
	for id, c := range b.ttsContexts {
		if !c.interruptible {
			out = append(out, id)
		}
	}
	return out
}

// onlyUninterruptibleAudioContextsOpen reports whether there are open contexts
// the service recorded, and all of them are uninterruptible speech.
func (b *Base) onlyUninterruptibleAudioContextsOpen() bool {
	open := b.openAudioContexts()
	b.audioCtxMu.Lock()
	defer b.audioCtxMu.Unlock()
	known := 0
	for _, id := range open {
		c, ok := b.ttsContexts[id]
		if !ok {
			continue
		}
		if c.interruptible {
			return false
		}
		known++
	}
	return known > 0
}

// ResetActiveAudioContext forgets which context is playing, for a provider
// whose server has failed the context: nothing is reported as playing until the
// drain goroutine starts the next one.
func (b *Base) ResetActiveAudioContext() { b.setPlayingContextID("") }

// AudioContextIDs lists the open contexts, in the order they were created.
func (b *Base) AudioContextIDs() []string { return b.openAudioContexts() }

// HasActiveAudioContext reports whether a context is playing and still open.
func (b *Base) HasActiveAudioContext() bool {
	id := b.playingContextID()
	return id != "" && b.AudioContextAvailable(id)
}

// ActiveAudioContextID is the context the provider's audio belongs to now: the
// one playing, or the turn's context when none is, between contexts and at the
// start of a turn before playback has taken the context up. It is for a
// provider whose messages do not name the context they belong to, which labels
// its audio with this instead. It is "" when there is neither.
func (b *Base) ActiveAudioContextID() string {
	b.audioCtxMu.Lock()
	defer b.audioCtxMu.Unlock()
	if b.playingContext != "" {
		return b.playingContext
	}
	return b.turnContext
}

// RemoveActiveAudioContext closes the context playing, if any, once the audio
// queued for it has been pushed, and forgets it is playing.
func (b *Base) RemoveActiveAudioContext() {
	id := b.playingContextID()
	if id == "" {
		return
	}
	b.RemoveAudioContext(id)
	b.ResetActiveAudioContext()
}

// playingContextID is the context the audio context task is playing, or "" when it
// is between contexts.
func (b *Base) playingContextID() string {
	b.audioCtxMu.Lock()
	defer b.audioCtxMu.Unlock()
	return b.playingContext
}

// setPlayingContextID records the context the audio context task is playing.
func (b *Base) setPlayingContextID(id string) {
	b.audioCtxMu.Lock()
	defer b.audioCtxMu.Unlock()
	b.playingContext = id
}

// removeInterruptedAudioContext forgets a context an interruption dropped and
// closes its span as cut off, if it is still open.
func (b *Base) removeInterruptedAudioContext(contextID string) {
	b.audioCtxMu.Lock()
	c := b.audioContexts[contextID]
	delete(b.audioContexts, contextID)
	delete(b.audioRemainders, contextID)
	delete(b.ttsContexts, contextID)
	b.audioCtxMu.Unlock()
	if c != nil {
		b.endSpan(c, true)
	}
}

// abandonOpenAudioContexts closes the spans of the contexts still open once the
// drain loop has stopped: the one that was playing and the ones queued behind
// it, which are dropped without being spoken in full. Their spans would
// otherwise stay open and never be exported, so the utterance cut off would
// vanish from the trace instead of being recorded as cut off.
func (b *Base) abandonOpenAudioContexts() {
	b.audioCtxMu.Lock()
	open := b.audioContexts
	b.audioContexts = map[string]*audioContext{}
	b.audioCtxMu.Unlock()
	for _, c := range open {
		b.endSpan(c, true)
	}
}

// traceSettings renders the provider's settings for a synthesis span. A provider
// that keeps no settings of its own contributes none.
func (b *Base) traceSettings() map[string]any {
	holder, ok := b.syn.(SettingsHolder)
	if !ok {
		return nil
	}
	given, err := settings.Given(holder.Settings())
	if err != nil {
		return nil
	}
	return given
}

// drainAudioContexts shuts the serialization queue down gracefully and returns
// once it has drained. The sentinel is queued behind everything already there,
// so reaching it means every context queued ahead has played out in full and
// every frame behind them has been pushed, including audio a provider was still
// delivering on its own receive loop.
//
// It is what an EndFrame waits on: the frame that stops the pipeline must not
// overtake the speech it was queued behind. An interruption arriving meanwhile
// drops what is interruptible and may restart the loop; the sentinel survives
// it, so the wait goes on until the loop running then has reached it too, behind
// the uninterruptible speech still to play. A loop that ended on its own, for
// audio it could not play say, has nothing left to wait for.
func (b *Base) drainAudioContexts() {
	b.audioCtxMu.Lock()
	if b.serial == nil || b.audioTornDown {
		b.audioCtxMu.Unlock()
		return
	}
	reached := b.serial.pushEnd()
	b.audioCtxMu.Unlock()
	reached.Wait(context.Background(), tasks.Current())
}

// CreateAudioContext opens a context and queues it for playback behind whatever
// is already queued, so contexts are played in the order they were created.
func (b *Base) CreateAudioContext(contextID string) {
	// The context is played out on the serialization queue, long after the frame
	// that opened it was processed, so the span is parented explicitly to the
	// turn being spoken rather than through a context that is already gone.
	spanCtx, span := b.StartSpan(context.Background(), "tts")
	tracing.SetTTSAttributes(span, tracing.TTSAttributes{
		Service:  b.TypeName(),
		Model:    b.meta.Model,
		VoiceID:  b.meta.VoiceID,
		Settings: b.traceSettings(),
	})
	b.audioCtxMu.Lock()
	if b.audioContexts == nil {
		b.audioContexts = map[string]*audioContext{}
	}
	c := newAudioContext(spanCtx, span)
	// Text sent before the context was opened, by a provider that opens it
	// inside the synthesis call, is what the span starts with.
	pending := b.pendingTexts[contextID]
	delete(b.pendingTexts, contextID)
	if old, ok := b.audioContexts[contextID]; ok {
		// A context opened again under the same id keeps its place.
		c.seq = old.seq
	} else {
		b.audioCtxSeq++
		c.seq = b.audioCtxSeq
	}
	b.audioContexts[contextID] = c
	serial := b.serial
	// Uninterruptible speech keeps its place in the queue through an
	// interruption. A context nothing was recorded for is interruptible.
	tc, known := b.ttsContexts[contextID]
	uninterruptible := known && !tc.interruptible
	b.audioCtxMu.Unlock()
	for _, text := range pending {
		c.addText(text, b.spanTextSeparator())
	}
	if serial != nil {
		serial.push(serialItem{contextID: contextID, uninterruptible: uninterruptible})
	}
}

// spanTextSeparator is what joins the pieces of an utterance on its span.
// Streamed tokens carry their own whitespace, and sentences arrive without it.
func (b *Base) spanTextSeparator() string {
	if b.isStreamingTokens() {
		return ""
	}
	return " "
}

// attachText records text sent for synthesis on its context before the
// provider runs, so the span carries every sentence handed to the provider,
// the one an interruption cut off included. Text for a context not opened yet
// waits for it: a provider may open its context inside the synthesis call.
func (b *Base) attachText(contextID, text string) {
	if text == "" || !b.TracingEnabled() {
		return
	}
	if c := b.audioContextFor(contextID); c != nil {
		c.addText(text, b.spanTextSeparator())
		return
	}
	b.audioCtxMu.Lock()
	defer b.audioCtxMu.Unlock()
	if b.pendingTexts == nil {
		b.pendingTexts = map[string][]string{}
	}
	b.pendingTexts[contextID] = append(b.pendingTexts[contextID], text)
}

// AppendToAudioContext adds a frame to an open context.
//
// A provider can take longer than the idle timeout to send any audio, and the
// drain loop then takes its context as finished. Audio that arrives afterwards
// for the turn still being spoken opens the context again, queued behind what
// is already there, rather than being dropped.
func (b *Base) AppendToAudioContext(contextID string, f frames.Frame) {
	if contextID != "" && f != nil && !b.AudioContextAvailable(contextID) && contextID == b.turnContextID() {
		slog.Debug("recreating audio context", "service", b.Name(), "context", contextID)
		b.CreateAudioContext(contextID)
	}
	c := b.audioContextFor(contextID)
	if c == nil {
		return
	}
	// A frame on a context belongs to it. Providers often leave the id unset,
	// and it is what marks the frame as part of uninterruptible speech when it is
	// pushed.
	stampContextID(f, contextID)
	switch fr := f.(type) {
	case *frames.TTSAudioRawFrame:
		if !b.alignAudioFrame(contextID, fr) {
			return
		}
	case *frames.TTSStoppedFrame:
		// The context's audio ends here, so a held-back partial sample must be
		// queued before the stop frame that follows it.
		b.flushAudioRemainder(contextID, c)
		// The synthesis is over, and so is its span.
		b.endSpan(c, false)
	}
	c.push(ctxItem{frame: f})
}

// audioRemainder is the bytes of a sample split across audio chunks, with the
// format they were delivered in.
type audioRemainder struct {
	audio       []byte
	sampleRate  int
	numChannels int
}

// alignAudioFrame trims an audio frame to whole samples, carrying a split
// sample forward.
//
// A provider may cut its PCM stream at any byte, so a chunk can end mid-sample.
// The partial sample is held back and put in front of the context's next frame,
// which keeps every queued frame sample-aligned for whatever reads audio frame
// by frame downstream (metrics, resamplers, filters). A frame that is already
// aligned passes through untouched.
//
// It reports false when the frame holds less than one whole sample and is to be
// dropped.
func (b *Base) alignAudioFrame(contextID string, f *frames.TTSAudioRawFrame) bool {
	blockSize := 2 * max(f.NumChannels, 1)
	b.audioCtxMu.Lock()
	defer b.audioCtxMu.Unlock()
	remainder, held := b.audioRemainders[contextID]
	delete(b.audioRemainders, contextID)
	if !held && len(f.Audio)%blockSize == 0 {
		return true
	}
	audio := append(append([]byte{}, remainder.audio...), f.Audio...)
	aligned := len(audio) - len(audio)%blockSize
	if aligned < len(audio) {
		if b.audioRemainders == nil {
			b.audioRemainders = map[string]audioRemainder{}
		}
		b.audioRemainders[contextID] = audioRemainder{
			audio:       audio[aligned:],
			sampleRate:  f.SampleRate,
			numChannels: f.NumChannels,
		}
	}
	if aligned == 0 {
		return false
	}
	f.Audio = audio[:aligned]
	return true
}

// flushAudioRemainder queues a context's held-back partial sample, zero-padded
// to a whole one.
func (b *Base) flushAudioRemainder(contextID string, c *audioContext) {
	b.audioCtxMu.Lock()
	remainder, held := b.audioRemainders[contextID]
	delete(b.audioRemainders, contextID)
	b.audioCtxMu.Unlock()
	if !held {
		return
	}
	audio := make([]byte, 2*max(remainder.numChannels, 1))
	copy(audio, remainder.audio)
	f := frames.NewTTSAudioRawFrame(audio, remainder.sampleRate, remainder.numChannels)
	f.ContextID = contextID
	c.push(ctxItem{frame: f})
}

// AddWordTimestamps queues a batch of spoken tokens for a context, normalizing
// them as opts asks before they are queued.
//
// Normalizing belongs here rather than in each provider: one that skips it
// reports tokens nothing downstream expects, and there is no way to tell from
// the outside which of them did.
func (b *Base) AddWordTimestamps(contextID string, words []align.WordTiming, opts WordTimingOptions) {
	if opts.PreMergeTokens {
		words = align.MergePunctTokens(words)
	}
	c := b.audioContextFor(contextID)
	if c == nil {
		return
	}
	for _, w := range words {
		c.push(ctxItem{
			word:               w.Word,
			offset:             w.Offset,
			wordEnd:            w.End,
			includesInterFrame: opts.IncludesInterFrameSpaces,
			isWord:             true,
		})
	}
}

// AppendWordToAudioContext adds one spoken token to an open context, so its text
// frame is pushed in step with the audio around it.
func (b *Base) AppendWordToAudioContext(contextID, word string, offset float64) {
	if c := b.audioContextFor(contextID); c != nil {
		c.push(ctxItem{word: word, offset: offset, isWord: true})
	}
}

// RemoveAudioContext marks a context for deletion. The audio context task reaches the
// sentinel once it has pushed everything queued ahead of it, which is what keeps
// the last of the audio from being cut off.
func (b *Base) RemoveAudioContext(contextID string) {
	if c := b.audioContextFor(contextID); c != nil {
		// The context's audio ends here, so a held-back partial sample must be
		// queued before the end marker.
		b.flushAudioRemainder(contextID, c)
		b.endSpan(c, false)
		c.push(ctxItem{end: true})
	}
}

// AudioContextAvailable reports whether the context is still open.
func (b *Base) AudioContextAvailable(contextID string) bool {
	return b.audioContextFor(contextID) != nil
}

// ReplaceConnection closes every open audio context, and moves a turn in
// progress to a new context ID, for a provider replacing its connection.
//
// A provider keeps its context state per connection and does not resume it on a
// new one, so audio still due on the old connection never arrives. Every open
// context is closed (the audio already received still plays), and the rest of a
// turn in progress opens a fresh context with the provider, rather than reusing
// an ID the new connection has never seen, which a provider may drop without an
// error or speak without the settings it was opened with. A provider holding
// one connection across requests calls it before it dials a replacement.
func (b *Base) ReplaceConnection() {
	for _, id := range b.openAudioContexts() {
		b.RemoveAudioContext(id)
	}
	b.audioCtxMu.Lock()
	if b.turnContext != "" {
		b.turnContext = uuid.NewString()
	}
	b.audioCtxMu.Unlock()
}

// RenewTurnContext moves the turn in progress to a new context ID when the turn
// is spoken on contextID, for a provider that ended that context on its own
// mid-turn. The turn's next sentence then opens a new context with the
// provider, rather than reusing an ID the provider has closed. A turn spoken on
// another context, or no turn at all, is left as it is.
func (b *Base) RenewTurnContext(contextID string) {
	b.audioCtxMu.Lock()
	defer b.audioCtxMu.Unlock()
	if contextID != "" && b.turnContext == contextID {
		b.turnContext = uuid.NewString()
	}
}

// RotateTurnContext closes the turn's context out and opens a fresh one for the
// sentences still to come.
//
// It is for a provider whose settings are fixed for the length of a context: a
// voice or a model changed mid-turn takes effect only on a new one, so the turn
// is split in two and the rest of it is spoken in the new voice.
//
// The sentence the old context was still holding is finalized first, so its
// already-heard prefix is still reported. Without that a change landing
// mid-sentence would abandon it before it was promoted, and that prefix would
// go missing from the transcript.
// It runs on the frame task, which is where the turn's context is owned and
// where a settings update is handled.
func (b *Base) RotateTurnContext(ctx context.Context) {
	current := b.turnContextID()
	if current == "" {
		// Nothing is being spoken, so the next turn opens its own context with
		// the new settings already in force.
		return
	}

	b.pushSequencerFrames(ctx, b.sequencer.Finalize(current), current)
	if b.AudioContextAvailable(current) {
		if f, ok := b.syn.(AudioFlusher); ok {
			b.callProvider(func() { f.FlushAudio(ctx, current) })
		}
	}
	// An interruption handled while the flush waited has ended the turn, and
	// the next turn opens its own context.
	if b.turnContextID() == "" {
		return
	}
	b.setTurnContextID(uuid.NewString())
}

// refreshAudioContext resets a context's idle timeout without emitting
// anything, for a turn whose next sentence is still being generated.
func (b *Base) refreshAudioContext(contextID string) {
	if c := b.audioContextFor(contextID); c != nil {
		c.push(ctxItem{keepalive: true})
	}
}

// ttsContext is what a synthesis context carries beyond its audio.
type ttsContext struct {
	// appendToContext reports whether what is spoken on this context belongs in
	// the conversation.
	appendToContext bool
	// pushAssistantAggregation reports whether the assistant aggregator has to be
	// told to commit once this context has finished speaking. It is set for an
	// utterance the service says on its own, which has no model response around
	// it to close the assistant turn.
	pushAssistantAggregation bool
	// interruptible reports whether an interruption may discard this synthesis.
	// Uninterruptible speech goes on being synthesized and played through one,
	// and every frame it produces is marked uninterruptible so the transport
	// keeps it too.
	interruptible bool
	// spoken is the delivery and sounds of the words the provider reports
	// speaking in this context, created with its first expressive unit. Part of
	// expressive conversation (alpha).
	spoken *spoken.Expression
	// speaker is the speaker of the text being spoken in this context, for a
	// service that voices several speakers.
	speaker *frames.TranscriptionSpeaker
	// llmProviderItemID is the id of the item, in the LLM provider's
	// conversation, that the text spoken in this context is from. A context holds
	// one: text from a second item spoken in the same context counts as the
	// first's.
	llmProviderItemID string
}

// setTTSContext records what a context carries.
func (b *Base) setTTSContext(contextID string, c ttsContext) {
	b.audioCtxMu.Lock()
	defer b.audioCtxMu.Unlock()
	if b.ttsContexts == nil {
		b.ttsContexts = map[string]ttsContext{}
	}
	b.ttsContexts[contextID] = c
}

// ttsContextOrDefault returns what a context carries, recording def for it
// first when nothing was. A TTSSpeakFrame records its context before its text
// gets here; the sentences of a model response take the default.
func (b *Base) ttsContextOrDefault(contextID string, def ttsContext) ttsContext {
	b.audioCtxMu.Lock()
	defer b.audioCtxMu.Unlock()
	if b.ttsContexts == nil {
		b.ttsContexts = map[string]ttsContext{}
	}
	if c, ok := b.ttsContexts[contextID]; ok {
		return c
	}
	b.ttsContexts[contextID] = def
	return def
}

// startTTSContextFrom returns what a context carries, starting it from the text spoken
// in it when it has nothing yet.
func (b *Base) startTTSContextFrom(src *frames.AggregatedTextFrame, contextID string) ttsContext {
	return b.ttsContextOrDefault(contextID, ttsContext{
		appendToContext:   true,
		interruptible:     frames.Interruptible(src),
		llmProviderItemID: src.LLMProviderItemID,
	})
}

// applyContextProviderItem names, on a text frame of a context, the provider item
// its context's text is from.
//
// The service builds the text frames it pushes: sentences, and words as they are
// spoken. Each carries on the LLMProviderItemID of the LLM text it was built from,
// so a processor downstream still knows which of the LLM provider's items the text
// belongs to.
func (b *Base) applyContextProviderItem(f frames.Frame) {
	id := frameContextID(f)
	if id == "" {
		return
	}
	var aggregated *frames.AggregatedTextFrame
	switch fr := f.(type) {
	case *frames.TTSTextFrame:
		aggregated = &fr.AggregatedTextFrame
	case frames.AnyAggregatedTextFrame:
		aggregated = fr.AggregatedText()
	default:
		return
	}
	b.audioCtxMu.Lock()
	itemID := b.ttsContexts[id].llmProviderItemID
	b.audioCtxMu.Unlock()
	if itemID != "" {
		aggregated.LLMProviderItemID = itemID
	}
}

// applyContextInterruptible makes a frame of an uninterruptible context
// uninterruptible too, and notes when the last uninterruptible word is spoken.
func (b *Base) applyContextInterruptible(f frames.Frame) {
	if id := frameContextID(f); id != "" {
		b.audioCtxMu.Lock()
		c, ok := b.ttsContexts[id]
		b.audioCtxMu.Unlock()
		if ok && !c.interruptible {
			f.Base().SetInterruptible(false)
		}
	}
	if _, word := f.(*frames.TTSTextFrame); word && !frames.Interruptible(f) {
		if pts, has := f.Base().PTS(); has && pts != 0 {
			b.audioCtxMu.Lock()
			b.uninterruptibleLastPTS = time.Duration(pts)
			b.audioCtxMu.Unlock()
		}
	}
}

// frameContextID is the synthesis context a frame names, or "" for a frame
// that names none.
func frameContextID(f frames.Frame) string {
	switch fr := f.(type) {
	case *frames.TTSAudioRawFrame:
		return fr.ContextID
	case *frames.TTSStartedFrame:
		return fr.ContextID
	case *frames.TTSStoppedFrame:
		return fr.ContextID
	case *frames.TTSTextFrame:
		return fr.ContextID
	case frames.AnyAggregatedTextFrame:
		return fr.AggregatedText().ContextID
	case *frames.AggregatedTextProgressFrame:
		return fr.ContextID
	}
	return ""
}

// stampContextID names the context on a frame that belongs to it, when the
// frame does not name one already.
func stampContextID(f frames.Frame, contextID string) {
	switch fr := f.(type) {
	case *frames.TTSAudioRawFrame:
		if fr.ContextID == "" {
			fr.ContextID = contextID
		}
	case *frames.TTSStartedFrame:
		if fr.ContextID == "" {
			fr.ContextID = contextID
		}
	case *frames.TTSStoppedFrame:
		if fr.ContextID == "" {
			fr.ContextID = contextID
		}
	case *frames.TTSTextFrame:
		if fr.ContextID == "" {
			fr.ContextID = contextID
		}
	case frames.AnyAggregatedTextFrame:
		if fr.AggregatedText().ContextID == "" {
			fr.AggregatedText().ContextID = contextID
		}
	}
}

// appendsToContext reports what setTTSContext recorded for a context. A context
// nothing was recorded for appends, which is the default everywhere else.
func (b *Base) appendsToContext(contextID string) bool {
	b.audioCtxMu.Lock()
	defer b.audioCtxMu.Unlock()
	c, ok := b.ttsContexts[contextID]
	return !ok || c.appendToContext
}

// AppendsToContext reports whether what is spoken on a context belongs in the
// conversation, for a provider that pushes spoken text of its own: the text of a
// context its provider never timed, say. A context nothing was recorded for
// appends.
func (b *Base) AppendsToContext(contextID string) bool { return b.appendsToContext(contextID) }

// AudioContextInterruptible reports whether an interruption may discard a
// context's speech. A context nothing was recorded for is interruptible.
func (b *Base) AudioContextInterruptible(contextID string) bool {
	c, ok := b.ttsContextFor(contextID)
	return !ok || c.interruptible
}

// ttsContextFor returns what was recorded for a context, and whether anything
// was.
func (b *Base) ttsContextFor(contextID string) (ttsContext, bool) {
	b.audioCtxMu.Lock()
	defer b.audioCtxMu.Unlock()
	c, ok := b.ttsContexts[contextID]
	return c, ok
}

// takeTTSContext returns what a context carries and forgets it, so the answer is
// acted on once.
func (b *Base) takeTTSContext(contextID string) (ttsContext, bool) {
	b.audioCtxMu.Lock()
	defer b.audioCtxMu.Unlock()
	c, ok := b.ttsContexts[contextID]
	delete(b.ttsContexts, contextID)
	return c, ok
}

// deleteTTSContext forgets a context that has finished.
func (b *Base) deleteTTSContext(contextID string) {
	b.audioCtxMu.Lock()
	defer b.audioCtxMu.Unlock()
	delete(b.ttsContexts, contextID)
}

// audioContextFor looks a context up, or nil when it is not open.
func (b *Base) audioContextFor(contextID string) *audioContext {
	if contextID == "" {
		return nil
	}
	b.audioCtxMu.Lock()
	defer b.audioCtxMu.Unlock()
	return b.audioContexts[contextID]
}

// hasOpenAudioContexts reports whether any context is still open, which is what
// says audio may yet arrive for the turn.
func (b *Base) hasOpenAudioContexts() bool {
	b.audioCtxMu.Lock()
	defer b.audioCtxMu.Unlock()
	return len(b.audioContexts) > 0
}

// openAudioContexts lists the contexts still open in the order they were
// created, for an interruption.
func (b *Base) openAudioContexts() []string {
	b.audioCtxMu.Lock()
	defer b.audioCtxMu.Unlock()
	out := make([]string, 0, len(b.audioContexts))
	for id := range b.audioContexts {
		out = append(out, id)
	}
	slices.SortFunc(out, func(x, y string) int {
		return cmp.Compare(b.audioContexts[x].seq, b.audioContexts[y].seq)
	})
	return out
}

// deleteAudioContext forgets a context that has been fully drained.
func (b *Base) deleteAudioContext(contextID string) {
	b.audioCtxMu.Lock()
	defer b.audioCtxMu.Unlock()
	delete(b.audioContexts, contextID)
	// If audio resumes after a timeout, the context is recreated without the
	// partial sample held here.
	delete(b.audioRemainders, contextID)
}

// audioContextTaskHandler plays the audio contexts and the frames between them
// in the order they were queued: a context is played out in full before
// whatever was queued behind it. It runs until the task is canceled or the
// shutdown sentinel is reached, which it reports so a graceful end knows the
// queue has drained.
func (b *Base) audioContextTaskHandler(ctx context.Context) {
	t := tasks.Current()
	b.audioCtxMu.Lock()
	serial := b.serial
	b.audioCtxMu.Unlock()
	if serial == nil {
		return
	}
	defer func() {
		// Canceled, the task was stopped by an interruption, which starts
		// another on the same queue, or by the teardown. Otherwise it reached the
		// sentinel or failed, a panic included, and plays nothing more.
		if ctx.Err() == nil {
			serial.setFinished(true)
		}
	}()
	for {
		it, ok := serial.get(ctx, t)
		if !ok {
			return
		}
		if it.end {
			// Everything queued ahead of the sentinel has been processed.
			if it.reached != nil {
				it.reached.Set()
			}
			return
		}
		if it.frame != nil {
			b.stampLLMResponseFrame(it.frame)
			_ = b.PushFrame(ctx, it.frame, processor.Downstream)
			continue
		}
		// A context an interruption removed before it played is skipped.
		if it.contextID == "" || !b.AudioContextAvailable(it.contextID) {
			continue
		}
		b.setPlayingContextID(it.contextID)
		ended, err := b.handleAudioContext(ctx, t, it.contextID)
		if err != nil {
			// Audio that cannot be played ends the playback task, and the
			// context stays registered as it would if cut off.
			slog.Error("unexpected error in task", "task", t.Name(), "err", err)
			return
		}
		if !ended {
			// Cut off mid-play: the context stays registered so whoever stopped
			// the loop can report it interrupted rather than completed.
			return
		}
		// What was recorded for the context stays until its stop frame is
		// pushed or an interruption drops it: audio arriving after the context
		// went quiet reopens it, and is spoken as the context asked.
		b.deleteAudioContext(it.contextID)
		if c, ok := b.syn.(AudioContextCompleter); ok {
			// A failing hook must not end the playback task, or no more audio is
			// played.
			b.callHook("OnAudioContextCompleted", it.contextID, func() { c.OnAudioContextCompleted(ctx, it.contextID) })
		}
		b.setPlayingContextID("")
		b.releaseFramesIfAudioContextsEnded()
	}
}

// nextContextItem waits for the context's next item, skipping keepalives. quiet
// reports the context went quiet for the stop frame timeout with no request
// running; ok is false when the wait was canceled.
func (b *Base) nextContextItem(
	ctx context.Context, t *tasks.Task, c *audioContext, contextID string,
) (it ctxItem, ok, quiet bool) {
	for {
		it, ok, timedOut := c.get(ctx, t, b.stopFrameTimeout)
		if timedOut {
			// A slow request (a local model synthesizing a long sentence, say)
			// can take longer than the timeout to produce its first audio, so
			// a context with a request running never goes quiet. runTTS
			// restarts this wait when the request ends.
			if b.isSynthesizing(contextID) {
				continue
			}
			return it, ok, true
		}
		if !ok || !it.keepalive {
			return it, ok, false
		}
	}
}

// handleAudioContext pushes one context's frames downstream until the context is
// marked finished, or until it has been idle long enough to be taken as
// finished on its own. It reports false when the loop was canceled before the
// context ended, and fails, leaving the context unfinished, when its audio
// cannot be converted to the service's rate.
func (b *Base) handleAudioContext(ctx context.Context, t *tasks.Task, contextID string) (bool, error) {
	c := b.audioContextFor(contextID)
	if c == nil {
		return true, nil
	}
	shouldPushStop := false
	// Whether any audio arrived for this context at all, which is what says the
	// provider actually spoke rather than accepting the request in silence.
	receivedAudio := false
	// TTSTextFrames, and any frames queued behind them that arrived before audio,
	// are held until the audio confirms that the text was actually spoken.
	var held []frames.Frame
	// One resampler converts all of the context's audio at a rate other than
	// the service's, so it stays continuous across frames. A context cut off
	// mid-play drops what it holds.
	var rs contextResampler
	defer rs.close()
	for {
		it, ok, quiet := b.nextContextItem(ctx, t, c, contextID)
		if quiet {
			break
		}
		if !ok {
			return false, nil
		}
		if it.end {
			break
		}
		if it.isWord {
			b.pushWord(ctx, c, contextID, it)
			continue
		}
		if ef, ok := it.frame.(frames.ErrorReport); ok {
			// A provider reports a failure in the same ordered stream as its
			// audio, and it is pushed as the error it is when its turn comes.
			b.PushErrorFrame(ctx, ef.ErrorInfo(), false)
			continue
		}
		if shouldHoldFrame(it.frame, receivedAudio, held) {
			held = append(held, it.frame)
			continue
		}
		switch fr := it.frame.(type) {
		case *frames.TTSStartedFrame:
			shouldPushStop = b.pushStopFrames
			// Stamped here rather than where the frame is built: this is the one
			// point every started frame passes through, the base's own and the ones
			// a provider emits for itself. A context nothing was recorded for
			// keeps what the frame says.
			if tc, ok := b.ttsContextFor(contextID); ok {
				fr.AppendToContext = tc.appendToContext
			}
		case *frames.TTSAudioRawFrame:
			if err := b.pushContextAudio(ctx, c, contextID, &rs, fr, !receivedAudio, held); err != nil {
				return false, err
			}
			receivedAudio = true
			held = nil
			continue
		case *frames.TTSStoppedFrame:
			b.pushResamplerTail(ctx, contextID, &rs)
			// Checking if we have any remaining spoken slots before pushing the
			// stop frame.
			b.releaseHeldFramesWithoutAudio(ctx, contextID, held)
			held = nil
			b.applyForceComplete(ctx, contextID, receivedAudio)
			shouldPushStop = false
			b.stampStopFrame(fr)
		}
		_ = b.PushFrame(ctx, it.frame, processor.Downstream)
	}
	b.pushResamplerTail(ctx, contextID, &rs)
	// Words the provider never timed come before the stop frame.
	b.releaseHeldFramesWithoutAudio(ctx, contextID, held)
	b.applyForceComplete(ctx, contextID, receivedAudio)
	if shouldPushStop {
		stopped := frames.NewTTSStoppedFrame()
		stopped.ContextID = contextID
		_ = b.PushFrame(ctx, stopped, processor.Downstream)
	}
	b.endSpan(c, false)
	b.recordContextAudioOutcome(ctx, contextID, receivedAudio)
	return true, nil
}

// pushContextAudio pushes one audio frame of the playing context, converted to
// the service's rate. The first is what the context's words are timed from: it
// is the point the audio starts being heard. It ends the TTFB, then the words
// reported before it go out, then the frames held for it. Each frame is then
// scanned for the first audible sample, ahead of the frame itself. It fails,
// pushing nothing, when the audio cannot be converted.
func (b *Base) pushContextAudio(
	ctx context.Context, c *audioContext, contextID string, rs *contextResampler,
	f *frames.TTSAudioRawFrame, first bool, held []frames.Frame,
) error {
	if err := b.resampleContextAudio(ctx, contextID, rs, f); err != nil {
		return err
	}
	if first {
		b.StopTTFBMetrics(ctx, time.Time{})
		for _, w := range c.startWordTimestamps(b.wordTimingBaseline(b.now())) {
			b.pushWord(ctx, c, contextID, w)
		}
		b.pushHeldFrames(ctx, held)
	}
	b.ProcessTTFAMetrics(ctx, f)
	_ = b.PushFrame(ctx, f, processor.Downstream)
	return nil
}

// contextResampler converts a playing context's audio from the rate the
// provider sent it at to the service's rate.
type contextResampler struct {
	// rate is the rate of the context's latest audio, and r the resampler
	// converting it, nil while that rate is the service's.
	rate     int
	channels int
	r        *resample.Resampler
}

// close releases the resampler, dropping whatever it still holds.
func (rs *contextResampler) close() {
	if rs.r != nil {
		rs.r.Close()
		rs.r = nil
	}
	rs.rate = 0
}

// resampleContextAudio converts an audio frame of the playing context to the
// service's sample rate, in place. Audio at another rate than the context's
// last, the service's included, first ends the audio the resampler was
// converting, so the tail at the old rate goes out ahead of it. Audio that is
// not a whole number of frames fails with resample.ErrPartialFrame.
func (b *Base) resampleContextAudio(
	ctx context.Context, contextID string, rs *contextResampler, f *frames.TTSAudioRawFrame,
) error {
	want := b.SampleRate()
	if f.SampleRate != rs.rate {
		b.pushResamplerTail(ctx, contextID, rs)
		rs.rate = f.SampleRate
		if f.SampleRate != want && f.SampleRate > 0 && want > 0 {
			slog.Debug("resampling tts audio to the service rate",
				"service", b.Name(), "from", f.SampleRate, "to", want)
			r, err := resample.NewWithConfig(f.SampleRate, want, max(f.NumChannels, 1),
				resample.Config{ClearAfter: resample.NeverClear})
			if err != nil {
				slog.Warn("cannot resample tts audio to the service rate",
					"service", b.Name(), "from", f.SampleRate, "to", want, "err", err)
			} else {
				rs.r, rs.channels = r, max(f.NumChannels, 1)
			}
		}
	}
	if rs.r != nil {
		pcm, err := rs.r.Process(f.Audio)
		if err != nil {
			return err
		}
		f.Audio = pcm
		f.SampleRate = want
	}
	return nil
}

// pushResamplerTail pushes the audio the context's resampler still holds, and
// drops the resampler.
func (b *Base) pushResamplerTail(ctx context.Context, contextID string, rs *contextResampler) {
	if rs.r == nil {
		rs.rate = 0
		return
	}
	audio := rs.r.Flush()
	channels := rs.channels
	rs.close()
	if len(audio) == 0 {
		return
	}
	tail := frames.NewTTSAudioRawFrame(audio, b.SampleRate(), channels)
	tail.ContextID = contextID
	_ = b.PushFrame(ctx, tail, processor.Downstream)
}

// stampLLMResponseFrame sends the end of a model response after its words. The
// start of a response records where its words begin; the end is stamped with
// the moment its last word is spoken, so it lands behind that word rather than
// ahead of it. A response that timed no words leaves the end unstamped, right
// behind its start.
func (b *Base) stampLLMResponseFrame(f frames.Frame) {
	switch fr := f.(type) {
	case frames.AnyLLMFullResponseStartFrame:
		b.audioCtxMu.Lock()
		b.replyStartPTS = b.wordLastPTS
		b.audioCtxMu.Unlock()
	case frames.AnyLLMFullResponseEndFrame:
		if b.pushTextFrames {
			return
		}
		b.audioCtxMu.Lock()
		last, start := b.wordLastPTS, b.replyStartPTS
		b.audioCtxMu.Unlock()
		if last != start {
			fr.LLMFullResponseEnd().SetPTS(int64(last))
		}
	}
}

// endSpan closes the context's span the first time it is called: when the
// provider reports the synthesis over, when the context is removed, once it
// has played out, or when an interruption drops it, whichever comes first. A
// context cut off is marked so; one that ran its course records the
// characters it cost as its usage.
func (b *Base) endSpan(c *audioContext, interrupted bool) {
	c.mu.Lock()
	if c.spanEnded {
		c.mu.Unlock()
		return
	}
	c.spanEnded = true
	chars := c.chars
	c.mu.Unlock()
	if interrupted {
		c.span.SetAttributes(attribute.Bool("tts.interrupted", true))
	} else {
		tracing.SetTTSUsage(c.spanCtx, b.meta.Model, chars)
	}
	c.span.End()
}

// pushWord stamps one spoken token with the moment it is heard and hands it to
// the sequencer, which attributes it to the sentence it belongs to and returns
// the frames that follow from it. The transport holds each frame until its
// moment, so an interruption before then leaves the word unspoken. A token
// arriving before any audio has nothing to be timed against yet and waits for
// the first chunk.
func (b *Base) pushWord(ctx context.Context, c *audioContext, contextID string, it ctxItem) {
	pts, timed := c.wordPTS(it.offset)
	if !timed {
		c.holdWord(it)
		return
	}
	out := b.sequencer.ProcessWord(it.word, int64(pts), contextID, it.includesInterFrame)
	if it.wordEnd != 0 {
		end, _ := c.wordPTS(it.wordEnd)
		b.endWord(end)
	}
	b.pushWordFrames(ctx, out)
}

// pushSequencerFrames emits what the sequencer returned for text registered on a
// context, in audio order.
//
// These frames (skipped text the spoken text before it has released and,
// streaming tokens, a promoted sentence and the words replayed against it)
// follow text queued in a context whose audio and text the audio context task emits.
// They go through that context's queue, so one goroutine emits everything in
// order; pushed from here they would overtake it. With the context gone, they
// are pushed directly.
func (b *Base) pushSequencerFrames(ctx context.Context, out []frames.Frame, contextID string) {
	for _, f := range out {
		if c := b.audioContextFor(contextID); contextID != "" && c != nil {
			stampContextID(f, contextID)
			c.push(ctxItem{frame: f})
			continue
		}
		_ = b.PushFrame(ctx, f, processor.Downstream)
	}
}

// pushWordFrames emits the word frames the sequencer built, recording when the
// last word was spoken so a later context times its own words after it.
func (b *Base) pushWordFrames(ctx context.Context, out []frames.Frame) {
	for _, f := range out {
		if _, ok := f.(*frames.TTSTextFrame); ok {
			if pts, has := f.Base().PTS(); has {
				b.setLastWordPTS(time.Duration(pts))
			}
		}
		_ = b.PushFrame(ctx, f, processor.Downstream)
	}
}

// now reads the pipeline clock, or zero before the pipeline has one.
func (b *Base) now() time.Duration {
	clk := b.Clock()
	if clk == nil {
		return 0
	}
	return clk.Time()
}

// stampStopFrame stamps the end of a context's speech with the moment its last
// word is spoken, so it lands behind that word rather than ahead of it. A frame
// already stamped keeps its time.
func (b *Base) stampStopFrame(f *frames.TTSStoppedFrame) {
	if _, has := f.PTS(); has {
		return
	}
	if last := b.lastWordPTS(); last > 0 {
		f.SetPTS(int64(last))
	}
}

// lastWordPTS is when the last word pushed was spoken, which keeps the timeline
// moving forward across contexts whose audio overlaps.
func (b *Base) lastWordPTS() time.Duration {
	b.audioCtxMu.Lock()
	defer b.audioCtxMu.Unlock()
	return b.wordLastPTS
}

// wordTimingBaseline is the point the next context's words are timed from: the
// later of now and where the words before it end. A context's audio is pushed as
// soon as it arrives, often while the one before it is still playing, so it is
// the previous words that say when it is heard. Where they end is known as far
// as the provider reports word ends; otherwise their last word's start stands
// for it.
func (b *Base) wordTimingBaseline(now time.Duration) time.Duration {
	b.audioCtxMu.Lock()
	defer b.audioCtxMu.Unlock()
	return max(b.wordLastPTS, b.wordLastEndPTS, now)
}

// endWord records where a timed word ends.
func (b *Base) endWord(end time.Duration) {
	b.audioCtxMu.Lock()
	defer b.audioCtxMu.Unlock()
	b.wordLastEndPTS = max(b.wordLastEndPTS, end)
}

// setLastWordPTS records when the last word pushed was spoken.
func (b *Base) setLastWordPTS(pts time.Duration) {
	b.audioCtxMu.Lock()
	defer b.audioCtxMu.Unlock()
	b.wordLastPTS = pts
}

// applyForceComplete closes out a context whose audio has ended, emitting the
// text of any sentence the provider never finished reporting words for and
// releasing the frames that were waiting behind it. receivedAudio is whether any
// audio arrived for the context: without audio nothing was spoken, so the
// remaining text is dropped.
func (b *Base) applyForceComplete(ctx context.Context, contextID string, receivedAudio bool) {
	b.pushWordFrames(ctx, b.sequencer.ForceComplete(contextID, int64(b.lastWordPTS()), receivedAudio))
}

// shouldHoldFrame reports whether a frame waits for the context's first audio
// before being pushed.
//
// Spoken text is queued as soon as it is sent for synthesis, often before its
// audio, and only belongs in the context once audio shows it was spoken. Frames
// queued behind it wait too, so they keep their order.
func shouldHoldFrame(f frames.Frame, receivedAudio bool, held []frames.Frame) bool {
	if receivedAudio {
		return false
	}
	switch f.(type) {
	case *frames.TTSAudioRawFrame, *frames.TTSStoppedFrame:
		return false
	case *frames.TTSTextFrame:
		return true
	}
	return len(held) > 0
}

// pushHeldFrames pushes the frames held back until the context's first audio.
func (b *Base) pushHeldFrames(ctx context.Context, held []frames.Frame) {
	for _, f := range held {
		_ = b.PushFrame(ctx, f, processor.Downstream)
	}
}

// releaseHeldFramesWithoutAudio drops the held spoken text of a context that
// produced no audio, and pushes the rest.
func (b *Base) releaseHeldFramesWithoutAudio(ctx context.Context, contextID string, held []frames.Frame) {
	var dropped strings.Builder
	for _, f := range held {
		if tf, ok := f.(*frames.TTSTextFrame); ok {
			dropped.WriteString(tf.Text)
			continue
		}
		_ = b.PushFrame(ctx, f, processor.Downstream)
	}
	if dropped.Len() > 0 {
		slog.WarnContext(ctx, "audio context produced no audio, not adding its text to the context",
			"service", b.Name(), "context", contextID, "text", dropped.String())
	}
}
