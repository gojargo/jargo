// Package voicemail detects whether an outbound call reached a person or went to
// voicemail.
//
// A bot that places a call needs to know whether a person answered or the call
// went to voicemail. The Detector listens to what the other side says and asks
// a classifier; until it has an answer, its TTSGate holds the bot's speech back
// so a voicemail greeting is never talked over.
//
// Any classifier will do. A classifier/llmclassifier classifier needs a service that runs
// a one-shot inference, so a realtime LLM cannot back the detector.
package voicemail

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/gojargo/jargo/classifier"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/notify"
	"github.com/gojargo/jargo/tasks"
)

// The events a Detector raises. Each handler receives the detector as its
// source, which it can push frames through.
const (
	// EventConversationDetected is raised when a person answered.
	EventConversationDetected = "on_conversation_detected"
	// EventVoicemailDetected is raised when the call went to voicemail and the
	// greeting has been quiet for VoicemailResponseDelay.
	EventVoicemailDetected = "on_voicemail_detected"
)

const (
	defaultVoicemailResponseDelay = 2 * time.Second
	defaultDecisionTimeout        = time.Second

	verdictConversation = "conversation"
	verdictVoicemail    = "voicemail"
	// questionName is the name the question is asked, and answered, under.
	questionName = "voicemail"
)

// errNoClassifier reports a detector given nothing to decide with.
var errNoClassifier = errors.New("voicemail: a detector needs a classifier")

// voicemailQuestion is the question put to the classifier, with the transcript
// so far as the state.
//
//nolint:gochecknoglobals // the question the detector asks, fixed
var voicemailQuestion = classifier.ChoiceQuestion{
	Instructions: "A bot has placed an outbound phone call. This is what was heard after the " +
		"call connected. Decide whether a person answered or the call went to " +
		"voicemail.",
	Options: []classifier.Option{
		{
			Name: verdictConversation,
			Description: "a person answered: a greeting such as 'hello?', 'hi', 'yeah?' or " +
				"'John speaking'; a question to the caller such as 'who is this?' or " +
				"'can I help you?'; spontaneous speech that expects a reply",
		},
		{
			Name: verdictVoicemail,
			Description: "an automated greeting or carrier message: 'you've reached', 'leave a " +
				"message', 'I'm not available right now', 'call me back', 'mailbox is " +
				"full', 'not in service', 'all circuits are busy', 'our office is " +
				"currently closed'",
		},
	},
}

// Question returns the question put to the classifier. The copy is the
// caller's to change.
func Question() classifier.ChoiceQuestion {
	q := voicemailQuestion
	q.Options = slices.Clone(q.Options)
	return q
}

// Config configures a Detector.
type Config struct {
	// Classifier decides between a person and a voicemail. It is asked a choice
	// question with the transcript so far. Required, unless LLM is given.
	Classifier classifier.Classifier
	// VoicemailResponseDelay is how long the greeting must be quiet after a
	// voicemail verdict before EventVoicemailDetected is raised, so the message
	// is left after the greeting ends and the recording starts. Nil uses 2s,
	// and zero raises it as soon as the verdict is in.
	VoicemailResponseDelay *time.Duration `validate:"omitnil,min=0"`
	// DecisionTimeout is how long the caller must be quiet after they stop
	// speaking before the latest answer decides. Nil uses 1s, and zero decides
	// as soon as the answer is in. A greeting resumes after its pauses while a
	// person stays quiet, so a verdict on a fragment such as "hi, this is Sam" is
	// not acted on until the caller has really stopped.
	DecisionTimeout *time.Duration `validate:"omitnil,min=0"`
}

// Detector decides whether a person answered an outbound call or it went to
// voicemail.
//
// Placed after the STT service, it passes every frame through and collects what
// the other side says. After each transcription it asks its classifier, in the
// background, whether the call reached a person or a voicemail, and keeps asking
// as more is said. Once the caller has been quiet for DecisionTimeout, the
// latest answer decides and the detector acts:
//
//   - conversation: the bot's held-back speech is released and the call goes on
//     as normal, and EventConversationDetected is raised.
//   - voicemail: the held-back speech is dropped, the pipeline is interrupted,
//     no further input reaches the conversation, and EventVoicemailDetected is
//     raised once the greeting has finished, so the handler can leave a message.
//
// The pipeline places the detector after the STT service and its gate after
// the TTS service:
//
//	detector, err := voicemail.New(voicemail.Config{Classifier: c})
//	event.OnSignal(detector.Events(), voicemail.EventVoicemailDetected, func(ctx context.Context) {
//		_ = detector.PushFrame(ctx, frames.NewTTSSpeakFrame("Please call me back."), processor.Downstream)
//	})
//	pipe := pipeline.New(in, stt, detector.Detector(), userAgg, llm, tts, detector.Gate(), out, assistantAgg)
type Detector struct {
	*processor.Base
	cfg        Config
	classifier classifier.Classifier
	gate       *TTSGate

	conversation *notify.EventNotifier
	voicemail    *notify.EventNotifier

	// segments is what was heard, queued for the classify task, which owns the
	// transcript and the answer.
	segments *segmentQueue

	// ctx is what the detector's own tasks run under.
	ctx context.Context //nolint:containedctx // outlives the frame that starts a timer

	mu         sync.Mutex
	transcript []string
	lastResult *classifier.ChoiceResult
	decision   string
	// classifyTask classifies the transcript each time it grows.
	classifyTask *tasks.Task
	// Two silence timers, each a task restarted by speech. The decision task
	// acts on the latest answer once the caller has stopped; after a voicemail
	// verdict, the message task raises the event once the greeting has.
	userSpeaking bool
	decisionTask *tasks.Task
	messageTask  *tasks.Task
	messageLeft  bool
}

// New builds a voicemail detector.
func New(cfg Config) (*Detector, error) {
	if cfg.VoicemailResponseDelay == nil {
		cfg.VoicemailResponseDelay = new(defaultVoicemailResponseDelay)
	}
	if cfg.DecisionTimeout == nil {
		cfg.DecisionTimeout = new(defaultDecisionTimeout)
	}
	c := cfg.Classifier
	if c == nil {
		return nil, errNoClassifier
	}
	d := &Detector{
		cfg:          cfg,
		classifier:   c,
		conversation: notify.NewEventNotifier(),
		voicemail:    notify.NewEventNotifier(),
		segments:     newSegmentQueue(),
	}
	d.Base = processor.New("VoicemailDetector", d)
	d.gate = NewTTSGate(d.conversation, d.voicemail)
	d.Events().Register(EventConversationDetected, false)
	d.Events().Register(EventVoicemailDetected, false)
	event.On(c.Events(), classifier.EventMetrics, d.onClassifierMetrics)
	return d, nil
}

// Detector is the processor to place after the STT service: the detector itself.
func (d *Detector) Detector() *Detector { return d }

// Gate is the processor to place after the TTS service, holding speech until
// the decision is made.
func (d *Detector) Gate() *TTSGate { return d.gate }

// Classifier is what decides between a person and a voicemail.
func (d *Detector) Classifier() classifier.Classifier { return d.classifier }

// Setup sets up the processor and its classifier, and starts classifying.
func (d *Detector) Setup(ctx context.Context, s processor.Setup) error {
	if err := d.Base.Setup(ctx, s); err != nil {
		return err
	}
	if err := d.classifier.Setup(ctx); err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	// The tasks live as long as the session, and are stopped by cleaning up.
	d.ctx = context.WithoutCancel(ctx)
	d.classifyTask = d.CreateTask(d.ctx, "classify_segments", d.classifySegments)
	return nil
}

// Cleanup stops the classifying and the timers, and cleans up the classifier.
func (d *Detector) Cleanup(ctx context.Context) error {
	err := d.Base.Cleanup(ctx)
	d.mu.Lock()
	classify := d.classifyTask
	d.classifyTask = nil
	d.mu.Unlock()
	if classify != nil {
		_ = d.CancelTask(ctx, classify, processor.DefaultCancelTaskTimeout)
	}
	d.cancelDecisionTimer(ctx)
	d.cancelMessageTimer(ctx)
	return errors.Join(err, d.classifier.Cleanup(ctx))
}

// ProcessFrame collects transcriptions, keeps the silence timers, and holds
// everything but the frames that end or control the pipeline back after a
// voicemail verdict.
func (d *Detector) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := d.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}

	switch fr := f.(type) {
	case *frames.TranscriptionFrame:
		if text := strings.TrimSpace(fr.Text); text != "" {
			d.segments.put(text)
			// A transcription often lands after the caller has stopped; the
			// silence timer restarts from it.
			d.mu.Lock()
			restart := !d.userSpeaking && d.decision == ""
			d.mu.Unlock()
			if restart {
				d.restartDecisionTimer(ctx)
			}
		}
	case *frames.UserStartedSpeakingFrame:
		d.mu.Lock()
		d.userSpeaking = true
		d.mu.Unlock()
		d.cancelDecisionTimer(ctx)
		d.cancelMessageTimer(ctx)
	case *frames.UserStoppedSpeakingFrame:
		d.mu.Lock()
		d.userSpeaking = false
		decision, messageLeft := d.decision, d.messageLeft
		d.mu.Unlock()
		switch {
		case decision == "":
			d.restartDecisionTimer(ctx)
		case decision == verdictVoicemail && !messageLeft:
			d.restartMessageTimer(ctx)
		}
	}
	d.mu.Lock()
	voicemail := d.decision == verdictVoicemail
	d.mu.Unlock()

	// After a voicemail verdict nothing more should reach the conversation, only
	// the frames that end or control the pipeline.
	if voicemail && !passesClosedGate(f) {
		return nil
	}
	return d.PushFrame(ctx, f, dir)
}

// passesClosedGate reports whether a frame still flows after a voicemail
// verdict: the lifecycle frames that end or control the pipeline.
func passesClosedGate(f frames.Frame) bool {
	switch f.(type) {
	case frames.SystemFrame, *frames.EndFrame, *frames.StopFrame, frames.WorkerFrame:
		return true
	default:
		return false
	}
}

// classifySegments classifies the transcript every time it grows. Segments
// that arrive during a classification are taken together, so a burst of
// transcriptions costs one call on the full transcript.
func (d *Detector) classifySegments(ctx context.Context) {
	for {
		segments, ok := d.segments.take(ctx)
		if !ok {
			return
		}
		d.mu.Lock()
		d.transcript = append(d.transcript, segments...)
		transcript := strings.Join(d.transcript, " ")
		decided := d.decision != ""
		d.mu.Unlock()
		// Nothing to ask once the verdict is in.
		if !decided {
			d.classify(ctx, transcript)
		}
		// Lets the silence timer know the transcript is fully classified.
		d.segments.done(len(segments))
	}
}

// classify asks the classifier about the transcript and keeps its answer.
func (d *Detector) classify(ctx context.Context, transcript string) {
	// Any failure is one missed answer; the silence timer must never be left
	// waiting on a classification that will not come.
	var (
		results map[string]classifier.ChoiceResult
		err     error
	)
	// A classifier asks over the network or runs a model, which the rest of the
	// session does not wait for.
	tasks.Await(func() {
		results, err = d.classifier.Choice(ctx, transcript,
			[]classifier.Named[classifier.ChoiceQuestion]{{Name: questionName, Question: voicemailQuestion}})
	})
	if err != nil {
		slog.WarnContext(ctx, "voicemail: classification failed", "detector", d.Name(), "error", err)
		return
	}
	result := results[questionName]
	slog.DebugContext(ctx, "voicemail: classified", "detector", d.Name(),
		"choice", result.Choice, "confidence", result.Confidence, "transcript", transcript)
	// No verdict acts from here: "hi, this is Sam" is what a person says and how
	// a greeting starts, and only the silence that follows tells them apart, so
	// the silence timer decides.
	d.mu.Lock()
	d.lastResult = &result
	d.mu.Unlock()
}

// restartDecisionTimer starts the decision timer over.
func (d *Detector) restartDecisionTimer(ctx context.Context) {
	d.cancelDecisionTimer(ctx)
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.ctx == nil {
		return
	}
	d.decisionTask = d.CreateTask(d.ctx, "decide_after_silence", d.decideAfterSilence)
}

// cancelDecisionTimer stops the decision timer, if it is running, and waits
// for it.
func (d *Detector) cancelDecisionTimer(ctx context.Context) {
	d.mu.Lock()
	task := d.decisionTask
	d.decisionTask = nil
	d.mu.Unlock()
	if task != nil {
		_ = d.CancelTask(ctx, task, processor.DefaultCancelTaskTimeout)
	}
}

// decideAfterSilence acts on the latest answer once the caller has been quiet
// long enough. A greeting goes on after its pauses; a person stops and waits. So
// this is how every verdict comes to act.
func (d *Detector) decideAfterSilence(ctx context.Context) {
	if tasks.Sleep(ctx, *d.cfg.DecisionTimeout) != nil {
		return
	}
	// The answer for everything heard so far, once a call in flight is done.
	// This cannot hang: the classifier answers or fails within a timeout of its
	// own, and every segment is marked done either way.
	if !d.segments.join(ctx) {
		return
	}
	d.mu.Lock()
	if d.decision != "" || ctx.Err() != nil {
		d.mu.Unlock()
		return
	}
	verdict := verdictConversation
	if d.lastResult != nil {
		slog.DebugContext(ctx, "voicemail: deciding after silence", "detector", d.Name(),
			"choice", d.lastResult.Choice, "confidence", d.lastResult.Confidence, "after", *d.cfg.DecisionTimeout)
		if d.lastResult.Choice == verdictVoicemail {
			verdict = verdictVoicemail
		}
	} else {
		slog.WarnContext(ctx, "voicemail: no answer from the classifier after the silence, assuming a conversation",
			"detector", d.Name(), "after", *d.cfg.DecisionTimeout)
	}
	d.decision = verdict
	d.mu.Unlock()
	d.decide(ctx, verdict)
}

// decide acts on the verdict: releases the held speech, or drops it.
func (d *Detector) decide(ctx context.Context, verdict string) {
	if verdict == verdictVoicemail {
		slog.DebugContext(ctx, "voicemail: VOICEMAIL detected", "detector", d.Name())
		d.voicemail.Notify()
		if err := d.BroadcastInterruption(ctx); err != nil {
			slog.WarnContext(ctx, "voicemail: interrupting failed", "detector", d.Name(), "error", err)
		}
		d.restartMessageTimer(ctx)
		return
	}
	slog.DebugContext(ctx, "voicemail: CONVERSATION detected", "detector", d.Name())
	d.conversation.Notify()
	d.Events().Call(ctx, EventConversationDetected, d)
}

// restartMessageTimer starts the message timer over.
func (d *Detector) restartMessageTimer(ctx context.Context) {
	d.cancelMessageTimer(ctx)
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.ctx == nil {
		return
	}
	d.messageTask = d.CreateTask(d.ctx, "leave_message_after_quiet", d.leaveMessageAfterQuiet)
}

// cancelMessageTimer stops the message timer, if it is running, and waits for
// it.
func (d *Detector) cancelMessageTimer(ctx context.Context) {
	d.mu.Lock()
	task := d.messageTask
	d.messageTask = nil
	d.mu.Unlock()
	if task != nil {
		_ = d.CancelTask(ctx, task, processor.DefaultCancelTaskTimeout)
	}
}

// leaveMessageAfterQuiet raises EventVoicemailDetected once the greeting has
// been quiet for the delay. It fires once: a beep or a prompt heard while the
// message is being left does not start it over.
func (d *Detector) leaveMessageAfterQuiet(ctx context.Context) {
	if tasks.Sleep(ctx, *d.cfg.VoicemailResponseDelay) != nil {
		return
	}
	d.mu.Lock()
	if d.messageLeft || ctx.Err() != nil {
		d.mu.Unlock()
		return
	}
	d.messageLeft = true
	d.mu.Unlock()
	d.Events().Call(ctx, EventVoicemailDetected, d)
}

// onClassifierMetrics pushes the classifier's metrics into the pipeline. The
// classifier reports them from whatever goroutine it runs on, so the push is
// made as one step of the session's loop.
func (d *Detector) onClassifierMetrics(ctx context.Context, data []frames.MetricsData) {
	d.EventLoop().Run(func() {
		if err := d.PushFrame(ctx, frames.NewMetricsFrame(data...), processor.Downstream); err != nil {
			slog.DebugContext(ctx, "voicemail: pushing classifier metrics failed", "error", err)
		}
	})
}

// segmentQueue is what was heard, waiting to be classified. join waits until
// every segment put has been marked done.
type segmentQueue struct {
	items *tasks.Queue[string]

	mu         sync.Mutex
	unfinished int
	// finished is set while every segment put has been marked done.
	finished tasks.Event
}

func newSegmentQueue() *segmentQueue {
	q := &segmentQueue{items: tasks.NewQueue[string]()}
	q.finished.Set()
	return q
}

// put queues a segment.
func (q *segmentQueue) put(s string) {
	q.mu.Lock()
	q.unfinished++
	q.finished.Clear()
	q.mu.Unlock()
	q.items.Put(s)
}

// take waits for a segment and takes it together with any that arrived
// meanwhile, reporting false once ctx ends.
func (q *segmentQueue) take(ctx context.Context) ([]string, bool) {
	first, ok := q.items.Get(ctx, tasks.Current())
	if !ok {
		return nil, false
	}
	items := []string{first}
	for {
		next, ok := q.items.GetNowait()
		if !ok {
			return items, true
		}
		items = append(items, next)
	}
}

// done marks n segments as classified.
func (q *segmentQueue) done(n int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.unfinished -= n
	if q.unfinished <= 0 {
		q.finished.Set()
	}
}

// join waits until every segment put has been marked done, reporting false once
// ctx ends.
func (q *segmentQueue) join(ctx context.Context) bool {
	return q.finished.Wait(ctx, tasks.Current())
}

// TTSGate holds the bot's speech until the voicemail decision is made.
//
// Placed right after the TTS service. TTS frames are buffered while the decision
// is pending; every other frame passes through. A conversation verdict releases
// the buffered frames in order, a voicemail verdict discards them, since they
// were meant for a person.
type TTSGate struct {
	*processor.Base
	conversation notify.Notifier
	voicemail    notify.Notifier

	// conversationTask and voicemailTask each wait for their verdict.
	conversationTask *tasks.Task
	voicemailTask    *tasks.Task

	// mu is held while the buffer is released, so a frame arriving meanwhile
	// waits and goes out after the ones held ahead of it.
	mu     sync.Mutex
	buffer []heldFrame
	gating bool
}

// heldFrame is a frame the gate holds, with the direction it was going.
type heldFrame struct {
	frame frames.Frame
	dir   processor.Direction
}

// NewTTSGate builds a gate released by conversation and emptied by voicemail.
func NewTTSGate(conversation, voicemail notify.Notifier) *TTSGate {
	g := &TTSGate{conversation: conversation, voicemail: voicemail, gating: true}
	g.Base = processor.New("TTSGate", g)
	return g
}

// Setup sets up the processor and starts waiting for the verdict.
func (g *TTSGate) Setup(ctx context.Context, s processor.Setup) error {
	if err := g.Base.Setup(ctx, s); err != nil {
		return err
	}
	// The tasks live as long as the session, and are stopped by cleaning up.
	ctx = context.WithoutCancel(ctx)
	g.conversationTask = g.CreateTask(ctx, "wait_for_conversation", g.waitForConversation)
	g.voicemailTask = g.CreateTask(ctx, "wait_for_voicemail", g.waitForVoicemail)
	return nil
}

// Cleanup stops waiting for the verdict.
func (g *TTSGate) Cleanup(ctx context.Context) error {
	err := g.Base.Cleanup(ctx)
	for _, task := range []*tasks.Task{g.conversationTask, g.voicemailTask} {
		if task != nil {
			_ = g.CancelTask(ctx, task, processor.DefaultCancelTaskTimeout)
		}
	}
	g.conversationTask, g.voicemailTask = nil, nil
	return err
}

// ProcessFrame buffers TTS frames while the decision is pending, and passes the
// rest.
func (g *TTSGate) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := g.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	g.mu.Lock()
	if g.gating && isTTS(f) {
		g.buffer = append(g.buffer, heldFrame{frame: f, dir: dir})
		g.mu.Unlock()
		return nil
	}
	g.mu.Unlock()
	return g.PushFrame(ctx, f, dir)
}

// isTTS reports whether a frame is the bot's speech.
func isTTS(f frames.Frame) bool {
	switch f.(type) {
	case *frames.TTSStartedFrame, *frames.TTSStoppedFrame, *frames.TTSTextFrame, *frames.TTSAudioRawFrame:
		return true
	default:
		return false
	}
}

func (g *TTSGate) waitForConversation(ctx context.Context) {
	var notified bool
	tasks.Await(func() { notified = g.conversation.Wait(ctx) })
	if !notified {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.gating = false
	for _, h := range g.buffer {
		if err := g.PushFrame(ctx, h.frame, h.dir); err != nil {
			slog.DebugContext(ctx, "voicemail: releasing held speech failed", "error", err)
		}
	}
	g.buffer = nil
}

func (g *TTSGate) waitForVoicemail(ctx context.Context) {
	var notified bool
	tasks.Await(func() { notified = g.voicemail.Wait(ctx) })
	if !notified {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.gating = false
	g.buffer = nil
}

// Compile-time interface checks.
var (
	_ processor.Processor = (*Detector)(nil)
	_ processor.Processor = (*TTSGate)(nil)
)
