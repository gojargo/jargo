package eval

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor/rtvi"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/transport/wsserver/evalws"
)

// The bot's output as the harness sees it.
//
// EventStream turns the frames the bot-facing transport produces into the
// events scenarios assert on, queues them for the matcher, and keeps the
// bookkeeping the rest of the harness reads: every event seen, when each event
// type last arrived (for send_after), and whether the bot's next output is still
// the tail of an interrupted response.
//
// The events, and the RTVI server messages the bot emits them as:
//
//	user_started_speaking      user-started-speaking
//	user_stopped_speaking      user-stopped-speaking
//	vad_user_started_speaking  vad-user-started-speaking (raw VAD, ungated by turn detection)
//	vad_user_stopped_speaking  vad-user-stopped-speaking (raw VAD, ungated by turn detection)
//	user_transcription         user-input of type transcription (final only)
//	llm_started                bot-llm-started
//	llm_response               the LLM text: bot-llm-text joined at bot-llm-stopped
//	llm_marker                 bot-llm-marker: the sideband marker the LLM emitted in a
//	                           response, such as a turn-completion marker or the
//	                           silent mark of a reply dropped unspoken, with its
//	                           kind and the response's raw text; sent when the
//	                           response ends, only on request
//	tts_response               the TTS's spoken text, one segment per bot-tts-text
//	                           (audio modality only)
//	response                   the harness's own transcription of the bot's audio
//	                           (audio modality only); llm_response in text modality
//	function_call              llm-function-call-in-progress, which the bot also sends
//	                           for a call made outside its pipeline and reported
//	                           into it, such as a backend's
//	function_call_stopped      llm-function-call-stopped; its args carry tool_call_id
//	                           and whether it was canceled, so a scenario can tell
//	                           work that was stopped from work that finished on its own
//	image                      eval-bot-image: an image the bot output, with its
//	                           width, height and format; sent only on request
//	bot_started_speaking       bot-started-speaking
//	bot_stopped_speaking       bot-stopped-speaking
//	bot_backchannel            bot-output of type backchannel, once spoken to the end:
//	                           a short acknowledgment the bot said while the user talked
//	user_backchannel           user-input of type backchannel: a short acknowledgment
//	                           the user said while the bot talked, which neither
//	                           interrupted it nor reached the LLM
//	metrics                    metrics: what the bot's processors measured (TTFB,
//	                           processing time, usage), as sent, under "data";
//	                           kept in Metrics and out of the events seen
//	server_message             server-message: a message of the bot's own making,
//	                           with its "data" and, as "text", the data as JSON
//	flow_node                  flow-node-entered: the bot's conversation flow
//	                           entered a node, with the message's "data" and, as
//	                           "text", the node's name
//	expression                 bot-output in expressive conversation: the expression
//	                           the bot's TTS performed, in the tags the LLM writes
//
// Each event is a map. Every one has "type", the recorded event name, and "at",
// the seconds from the start of the run's stream to its arrival. The rest
// depends on the type:
//
//	llm_response               "text", which may be empty, as for a response that
//	                           only makes a function call; and "started_at", when
//	                           its first text message arrived (in the same seconds
//	                           as "at"), when any did
//	tts_response               "text"
//	response                   "text"; and "stale", true on a turn that ended
//	                           before the bot's reply to the latest send or
//	                           interruption began (see EventStream.BotTurnStopped)
//	user_transcription         "transcript"
//	function_call              "name", the function's name as the bot reports it,
//	                           or nil; "args", its arguments as reported, or {}
//	function_call_stopped      "name", as above; "args", holding "tool_call_id"
//nolint:misspell // the bot reports the field as "cancelled"
//	                           and "cancelled"
//	llm_marker                 "text", the marker's text, which may be empty;
//	                           "kind", as the bot reports it, or nil; "raw", the
//	                           response's raw text; and "markers", a list
//	image                      "width", "height", "format"
//	metrics                    "data", the measurements grouped by kind
//	server_message             "data", "text"
//	flow_node                  "data", "text"
//	bot_backchannel            "text"
//	user_backchannel           "text"
//	expression                 "text"
//
// bot_started_speaking, bot_stopped_speaking, user_started_speaking,
// user_stopped_speaking, vad_user_started_speaking, vad_user_stopped_speaking,
// llm_started and bot_interrupted have no further keys.
//
// The harness adds events of its own to the stream: bot_ended when the bot
// closes the connection; harness_error, with "text", the error, when the
// harness's pipeline reports one; and in a simulation persona_turn, with
// "text", the words sent to the bot, and end_call, with "text", "success" and
// "reason", when the persona hangs up. A run's result keeps them all, in
// arrival order, as EventsSeen, apart from metrics: those are in BotMetrics,
// each as At and Data.

// The event types the stream adds beyond the ones a scenario names in script.go.
const (
	// EventBotStartedSpeaking fires when the bot reports it started speaking.
	EventBotStartedSpeaking = "bot_started_speaking"
	// EventBotStoppedSpeaking fires when the bot reports it stopped speaking.
	EventBotStoppedSpeaking = "bot_stopped_speaking"
	// EventBotBackchannel is a short acknowledgment the bot spoke to the end
	// while the user talked, such as "Mm-hmm".
	EventBotBackchannel = "bot_backchannel"
	// EventUserBackchannel is a short acknowledgment the user said while the
	// bot talked, which neither interrupted it nor reached its LLM.
	EventUserBackchannel = "user_backchannel"
	// EventBotEnded is appended when the bot ends the call by closing the
	// connection.
	EventBotEnded = "bot_ended"
	// EventHarnessError is appended when the harness's own pipeline reported
	// an error: a service in it failed, not the bot.
	EventHarnessError = "harness_error"
)

// interruptionEvents are the bot's reports that end its current turn: what it
// produced so far is not its reply to what comes next.
//
//nolint:gochecknoglobals // fixed table, read only
var interruptionEvents = []string{EventUserStartedSpeaking, EventBotInterrupted}

// The ways a wait on the stream ends without its event.
var (
	// ErrTimeout is a wait whose deadline passed before its event arrived.
	ErrTimeout = errors.New("eval: timed out")
	// ErrBotEnded is a wait for an event that will never arrive: the bot ended
	// the call first.
	ErrBotEnded = errors.New("eval: the bot ended the call")
)

// HarnessError is a wait abandoned because a service in the harness's own
// pipeline failed, so what the bot does next is no evidence.
type HarnessError struct {
	// Reason is the pipeline's error.
	Reason string
}

func (e *HarnessError) Error() string { return e.Reason }

// FromNow is the since of a NextEvent that looks only at what arrives from now
// on, not back into the turn's log.
const FromNow = -1

// forever stands for a time the bot has not reached yet: talking over it lasts
// until it starts speaking again.
//
//nolint:gochecknoglobals // a fixed instant, read only
var forever = time.Unix(math.MaxInt32, 0)

// EventStream is the bot's output as events: a queue the drivers read, fed by
// the pipeline.
//
// The sink hands it the bot's RTVI messages, each mapped to its event (see
// RTVIMessageToEvent), and the harness appends events of its own; the drivers
// pop events as they wait for them. One rule runs through it: what the
// bot produced before the user's latest send is not the reply to it. An LLM
// response still streaming at the send, or cut by an interruption, is dropped
// until the bot's next llm-started, and a spoken turn that ends before then is
// stale: no expectation matches it, but a simulation keeps it in the
// conversation, since the persona heard it.
//
// The client's pipeline feeds it and the driver reads it, both on the loop the
// run shares with the pipeline: what one does between two waits, such as a turn
// closing and queuing its response, the other sees whole.
type EventStream struct {
	botAudio bool
	trace    *Trace

	// queue is the events for the drivers to pop.
	queue *tasks.Queue[map[string]any]

	mu sync.Mutex
	// The events popped during the current turn, in order, and which of them an
	// expectation has claimed. An expectation looks for its event from the
	// point the turn had reached when it began, or from the start of the turn
	// (check_from: turn_start), so an event popped on the way to another
	// expectation's is not lost to one that may look back for it.
	turnLog []map[string]any
	claimed map[int]bool
	// Every event in arrival order, for the result's diagnostics.
	eventsSeen []map[string]any
	// Every metrics event the bot sent, in arrival order. Kept apart from
	// eventsSeen: a bot reports several per turn, and they are measurements to
	// read rather than the behavior a failed run is diagnosed from.
	metrics []map[string]any
	// When each event type last arrived, for send_after anchoring.
	latestEventTimes map[string]time.Time
	// The bot's LLM text for the current response, emitted as one llm_response
	// segment when the response ends.
	textBuffer []string
	// Events are stamped in seconds since t0 ("at"), and a reply with the
	// arrival of its first token ("started_at"), for the timing measures.
	t0 time.Time
	// When either side last did anything: an event, or a frame that only
	// buffers toward one.
	lastActivity time.Time
	// When the persona's LLM was asked for a reply it has not finished
	// (simulations), or nil: waiting on it is the harness's wait, not a lull.
	personaAskedAt *time.Time
	llmTextAt      *float64
	// The delivery the bot last reported speaking in during the current
	// response, so an expression event marks only where the delivery changes,
	// and the event and pause segments already reported.
	expressionDelivery []string
	expressionSegments map[any]bool
	// The reply rule's flag: set by a send or an interruption, cleared at the
	// bot's next llm-started. While set, LLM text is dropped and a spoken turn
	// that ends is stale: an interrupted response can still flush a trailing
	// token after the interruption, and that straggler must not be attributed
	// to the new turn.
	awaitingReply bool
	// When the driver last sent user input, and, when that send talked over the
	// bot, when the bot started speaking again (forever until it does): its
	// speech from before then is what it was saying, not its reply, however
	// late its transcription lands (audio mode).
	inputSentAt     time.Time
	talkedOverUntil *time.Time
	// Whether the turn sends nothing and waits for the bot's next speech, which
	// is its reply whether or not the bot's LLM produced it. Cleared when the
	// bot starts speaking.
	observing bool
	// Whether the bot is quiet, by its own report: cleared when it starts
	// speaking, set when it stops or is interrupted. An event, so a driver that
	// must not talk over the bot can wait for it.
	botQuiet tasks.Event
	// Whether everything the bot has said is transcribed and closed into a
	// turn (audio mode): a segment of its speech the VAD still hears, segments
	// still to be transcribed, and whether a spoken turn is open. An event, so
	// a driver can wait for the bot's speech to be accounted for before it
	// sends.
	botSegmentOpen     bool
	botSegmentsPending int
	botTurnOpen        bool
	botTranscribed     tasks.Event
	// Whether the bot closed the connection. Kept apart from its queued
	// bot_ended event, which a drop of the bot's pending output discards.
	botEnded bool
	// The harness's first pipeline error, kept apart from its queued
	// harness_error event for the same reason.
	harnessError *string
}

// NewEventStream builds the stream of a run. botAudio says whether the scenario
// runs in audio mode, where tts_response is emitted; trace is where each event
// is logged as it arrives.
func NewEventStream(botAudio bool, trace *Trace) *EventStream {
	now := time.Now()
	s := &EventStream{
		botAudio:           botAudio,
		trace:              trace,
		queue:              tasks.NewQueue[map[string]any](),
		claimed:            map[int]bool{},
		latestEventTimes:   map[string]time.Time{},
		t0:                 now,
		lastActivity:       now,
		expressionSegments: map[any]bool{},
	}
	s.botQuiet.Set()
	s.botTranscribed.Set()
	return s
}

// BotSpeaking reports whether the bot reports itself speaking right now.
func (s *EventStream) BotSpeaking() bool {
	return !s.botQuiet.IsSet()
}

// TalkedOverUntil is when the bot started speaking again after the latest turn
// began. The bot's speech that began before then belongs to the turn before:
// what it was saying when a send talked over it, or the reply an observing turn
// waited out. It is far in the future until the bot starts speaking again, and
// ok is false when the latest send did not talk over it.
func (s *EventStream) TalkedOverUntil() (until time.Time, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.talkedOverUntil == nil {
		return time.Time{}, false
	}
	return *s.talkedOverUntil, true
}

// BotTranscribed reports whether everything the bot has said is transcribed and
// closed into a turn.
func (s *EventStream) BotTranscribed() bool {
	return s.botTranscribed.IsSet()
}

// BotHasEnded reports whether the bot ended the call (see BotEnded).
func (s *EventStream) BotHasEnded() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.botEnded
}

// HarnessError is the harness's first pipeline error, and whether there was
// one (see HarnessFailed).
func (s *EventStream) HarnessError() (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.harnessError == nil {
		return "", false
	}
	return *s.harnessError, true
}

// BotSpeechOutstanding is what of the bot's speech is not yet accounted for,
// for the trace.
func (s *EventStream) BotSpeechOutstanding() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var parts []string
	if s.botSegmentOpen {
		parts = append(parts, "a segment still being heard")
	}
	if s.botSegmentsPending > 0 {
		parts = append(parts, fmt.Sprintf("%d segment(s) awaiting transcription", s.botSegmentsPending))
	}
	if s.botTurnOpen {
		parts = append(parts, "a turn still open")
	}
	if len(parts) == 0 {
		return "nothing"
	}
	return strings.Join(parts, ", ")
}

// WaitBotTranscribed waits up to timeout for everything the bot has said to be
// transcribed and closed into a turn, and reports whether it was.
func (s *EventStream) WaitBotTranscribed(ctx context.Context, timeout time.Duration) bool {
	set, _ := s.botTranscribed.WaitFor(ctx, tasks.Current(), timeout)
	return set
}

// BotSegmentStarted notes that the VAD hears a segment of the bot's speech.
func (s *EventStream) BotSegmentStarted() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.botSegmentOpen = true
	s.botTranscribed.Clear()
}

// BotSegmentEnded notes that a segment of the bot's speech ended and awaits
// transcription.
func (s *EventStream) BotSegmentEnded() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.botSegmentOpen = false
	s.botSegmentsPending++
	s.botTranscribed.Clear()
}

// BotSegmentTranscribed notes that a segment of the bot's speech was
// transcribed, whether or not it yielded text.
func (s *EventStream) BotSegmentTranscribed() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.botSegmentsPending = max(0, s.botSegmentsPending-1)
	s.updateBotTranscribedLocked()
}

// BotTurnStarted notes that the bot began a spoken turn.
func (s *EventStream) BotTurnStarted() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.botTurnOpen = true
	s.botTranscribed.Clear()
}

// BotEnded notes that the bot closed the connection: it sends nothing more, and
// is no longer speaking.
func (s *EventStream) BotEnded() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.botEnded = true
	s.botQuiet.Set()
}

// HarnessFailed notes that a service in the harness's own pipeline failed; the
// first error is kept.
func (s *EventStream) HarnessFailed(err string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.harnessError == nil {
		s.harnessError = &err
	}
}

func (s *EventStream) updateBotTranscribedLocked() {
	if !s.botSegmentOpen && s.botSegmentsPending == 0 && !s.botTurnOpen {
		s.botTranscribed.Set()
	}
}

// WaitBotQuiet waits up to timeout for the bot to stop speaking, and reports
// whether it is quiet.
func (s *EventStream) WaitBotQuiet(ctx context.Context, timeout time.Duration) bool {
	set, _ := s.botQuiet.WaitFor(ctx, tasks.Current(), timeout)
	return set
}

// Append queues an event for the drivers. It stamps its arrival time as "at"
// (seconds since the stream began) unless it has one, records it, and logs it.
// A metrics event is recorded in Metrics rather than EventsSeen.
func (s *EventStream) Append(event map[string]any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.appendLocked(event)
}

func (s *EventStream) appendLocked(event map[string]any) {
	if _, ok := event["at"]; !ok {
		event["at"] = s.elapsedLocked()
	}
	s.lastActivity = time.Now()
	eventType, _ := event[keyType].(string)
	var preview string
	if eventType == EventMetrics {
		s.metrics = append(s.metrics, event)
		kinds, _ := event[keyData].(map[string]any)
		preview = strings.Join(slices.Sorted(maps.Keys(kinds)), ", ")
	} else {
		s.eventsSeen = append(s.eventsSeen, event)
		preview = eventPreview(event)
	}
	s.latestEventTimes[eventType] = time.Now()
	line := "event: " + eventType
	if preview != "" {
		line += fmt.Sprintf("  %q", preview)
	}
	s.trace.Log(line)
	s.queue.Put(event)
}

// eventPreview is what of an event the trace shows beside its type.
func eventPreview(event map[string]any) string {
	for _, key := range []string{keyText, keyTranscript, keyName} {
		if v, ok := event[key].(string); ok && v != "" {
			return v
		}
	}
	return ""
}

// NextAny pops the next queued event, whatever its type, waiting for one until
// deadline. It returns ErrTimeout when none arrives in time.
func (s *EventStream) NextAny(ctx context.Context, deadline time.Time) (map[string]any, error) {
	if time.Until(deadline) <= 0 {
		return nil, ErrTimeout
	}
	waitCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	event, ok := s.queue.Get(waitCtx, tasks.Current())
	if !ok {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return nil, ErrTimeout
	}
	return event, nil
}

// TurnPosition is how many events the turn has popped so far: where an
// expectation beginning now looks from.
func (s *EventStream) TurnPosition() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.turnLog)
}

// BeginTurn forgets the events popped during the previous turn.
func (s *EventStream) BeginTurn() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.turnLog = nil
	s.claimed = map[int]bool{}
}

// UnclaimedSince is the events popped from position since on that no
// expectation has claimed.
func (s *EventStream) UnclaimedSince(since int) []map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []map[string]any
	for i, event := range s.turnLog {
		if i >= since && !s.claimed[i] {
			out = append(out, event)
		}
	}
	return out
}

// NextEvent is the next unclaimed event of eventType that accept takes, looking
// from since.
//
// The turn's log is searched first, from since on (FromNow looks only at what
// arrives from now on), then the queue is popped until such an event arrives.
// Events popped on the way stay in the log, unclaimed: a scenario need not list
// every event the bot emits, and an expectation that looks back from an earlier
// point can still claim them. accept, when not nil, is a further check on an
// event of the type, such as a call's name; one it turns down is left for
// another expectation. A stale event is never matched (see BotTurnStopped).
//
// It returns ErrTimeout when none arrives before deadline, ErrBotEnded when the
// bot ended the call and none is left to arrive (the harness's transcription of
// what the bot said last, in audio mode, is waited for first, since it can land
// after the bot is gone), and a *HarnessError when the harness's own pipeline
// failed.
func (s *EventStream) NextEvent(
	ctx context.Context, eventType string, deadline time.Time, since int, accept func(map[string]any) bool,
) (map[string]any, error) {
	wanted := func(event map[string]any) bool {
		return event[keyType] == eventType && !truthy(event[keyStale]) && (accept == nil || accept(event))
	}
	if event, ok := s.claimEarlier(since, wanted); ok {
		s.trace.Log(fmt.Sprintf("match: %q from earlier in the turn", eventType))
		return event, nil
	}
	for {
		s.mu.Lock()
		harnessError, ended := s.harnessError, s.botEnded
		s.mu.Unlock()
		empty := s.queue.Len() == 0
		if harnessError != nil {
			return nil, &HarnessError{Reason: *harnessError}
		}
		if ended && empty {
			if !s.WaitBotTranscribed(ctx, time.Until(deadline)) {
				return nil, ErrTimeout
			}
			// A transcription that yields text queues its event as it closes.
			if s.queue.Len() == 0 {
				return nil, ErrBotEnded
			}
		}
		event, err := s.NextAny(ctx, deadline)
		if err != nil {
			return nil, err
		}
		s.mu.Lock()
		s.turnLog = append(s.turnLog, event)
		if wanted(event) {
			s.claimed[len(s.turnLog)-1] = true
			s.mu.Unlock()
			return event, nil
		}
		s.mu.Unlock()
	}
}

// claimEarlier claims the first unclaimed event of the turn log, from index
// since on, that wanted accepts. A negative since searches nothing.
func (s *EventStream) claimEarlier(since int, wanted func(map[string]any) bool) (map[string]any, bool) {
	if since < 0 {
		return nil, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := since; i < len(s.turnLog); i++ {
		if !s.claimed[i] && wanted(s.turnLog[i]) {
			s.claimed[i] = true
			return s.turnLog[i], true
		}
	}
	return nil, false
}

// DropPendingBotOutput drops the bot's queued output, so a later turn cannot
// match it.
//
// A queued user_transcription stays: a DTMF keypress reports its transcription
// just before the turn starts, and that is the turn's input, not stale bot
// output. The events seen and the latest event times are left as they are. why
// says what prompted the drop, for the trace.
func (s *EventStream) DropPendingBotOutput(why string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.dropPendingBotOutputLocked(why)
}

func (s *EventStream) dropPendingBotOutputLocked(why string) {
	s.textBuffer = nil
	var preserved []map[string]any
	dropped := 0
	for {
		event, ok := s.queue.GetNowait()
		if !ok {
			break
		}
		if event[keyType] == EventUserTranscription {
			preserved = append(preserved, event)
		} else {
			dropped++
		}
	}
	for _, event := range preserved {
		s.queue.Put(event)
	}
	if dropped > 0 {
		s.trace.Log(fmt.Sprintf("discard: dropped %d queued event(s) %s", dropped, why))
	}
}

// Elapsed is the seconds since the stream began, the clock the events' "at" is
// on, to the millisecond.
func (s *EventStream) Elapsed() float64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.elapsedLocked()
}

func (s *EventStream) elapsedLocked() float64 {
	return math.Round(time.Since(s.t0).Seconds()*1000) / 1000
}

// Touch notes activity that makes no event, so a lull is measured from it.
func (s *EventStream) Touch() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastActivity = time.Now()
}

// PersonaAsked notes that the persona's LLM was asked for a reply; an ask still
// unanswered keeps its time.
func (s *EventStream) PersonaAsked() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.personaAskedAt == nil {
		now := time.Now()
		s.personaAskedAt = &now
	}
}

// PersonaAnswered notes that the persona's LLM finished its reply, or the reply
// was cut off.
func (s *EventStream) PersonaAnswered() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.personaAskedAt = nil
}

// PersonaAskedAt is when the persona's LLM was asked for the reply it still
// owes, and false when it owes none.
func (s *EventStream) PersonaAskedAt() (time.Time, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.personaAskedAt == nil {
		return time.Time{}, false
	}
	return *s.personaAskedAt, true
}

// LastActivity is when either side last did anything: an event, or a frame
// that only buffers toward one.
func (s *EventStream) LastActivity() time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastActivity
}

// EventsSeen is every event in arrival order, for the result's diagnostics.
func (s *EventStream) EventsSeen() []map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.eventsSeen)
}

// Metrics is every metrics event the bot sent, in arrival order.
func (s *EventStream) Metrics() []map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.metrics)
}

// LatestEventTime is when an event of eventType last arrived, and whether one
// has at all.
func (s *EventStream) LatestEventTime(eventType string) (time.Time, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	at, ok := s.latestEventTimes[eventType]
	return at, ok
}

// InputSentAt is when the user's latest input was sent; the bot's speech from
// before it is not the reply.
func (s *EventStream) InputSentAt() time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.inputSentAt
}

// RTVIMessageToEvent translates one of the bot's RTVI messages, as the client
// received it, into the event it maps to, or nil; many map to none.
//
// The LLM text is buffered and emitted as one llm_response when the response
// ends; a marker is its own llm_marker as soon as it arrives; tts_response is
// emitted only in audio mode; the bot's reports, about its own speaking and
// interruptions and about the harness (its VAD and transcription messages),
// become their events. The audio-mode response is not made here: the turn
// aggregator appends it when the bot's spoken turn ends.
func (s *EventStream) RTVIMessageToEvent(message []byte) map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastActivity = time.Now()
	event := s.eventForRTVIMessageLocked(message)
	if event == nil {
		return nil
	}
	switch eventType, _ := event[keyType].(string); {
	case slices.Contains(interruptionEvents, eventType):
		s.interruptedLocked()
	case eventType == EventBotStartedSpeaking:
		s.botStartedSpeakingLocked()
	case eventType == EventBotStoppedSpeaking:
		s.botQuiet.Set()
	}
	return event
}

// The keys of an event's payload.
const (
	keyText       = "text"
	keyTranscript = "transcript"
	keyArgs       = "args"
	// keyData is what a metrics or server_message event carries, as the bot
	// sent it: the data of its message.
	keyData = "data"
	// keyCanceled says, in a call event's args, whether the call was canceled,
	// as the protocol spells it.
	keyCanceled = "cancelled" //nolint:misspell // the protocol's spelling
	// keyStale marks a response that is not the reply to the latest turn.
	keyStale = "stale"
)

// optionalName is a call's name as the bot reported it, or nil when it
// reported none: the name may be absent at the bot's default report level.
func optionalName(data map[string]any) any {
	if name := data["function_name"]; truthy(name) {
		return name
	}
	return nil
}

// BotTurnStopped appends the bot's finished spoken turn as a response.
//
// Speech the bot was saying when a send talked over it never reaches a turn
// (the client drops it by its audio's time). A turn that ends while the bot's
// LLM has not restarted since the send or an interruption is stale: the bot
// going on with what it was saying, which must not pass for the reply. No
// expectation matches it, but a simulation keeps it in the conversation, since
// the persona heard it. Nothing is appended for an empty text.
func (s *EventStream) BotTurnStopped(text string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.botTurnOpen = false
	s.updateBotTranscribedLocked()
	if text == "" {
		return
	}
	event := map[string]any{keyType: EventResponse, keyText: text}
	if s.awaitingReply {
		s.trace.Log(fmt.Sprintf("stale: bot turn from before the reply %q", text))
		event[keyStale] = true
	}
	s.appendLocked(event)
}

// InputSent marks the user's input as sent: the bot's reply is what it says
// from now on.
func (s *EventStream) InputSent() { s.TurnBoundary() }

// TurnBoundary starts a new turn: only what the bot says from now on belongs to
// it.
//
// When the bot is speaking at this point, the turn talks over it, and what the
// bot says until it starts speaking again, however late its transcription
// lands, is the previous turn's and is discarded.
func (s *EventStream) TurnBoundary() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.turnBoundaryLocked()
}

func (s *EventStream) turnBoundaryLocked() {
	s.awaitingReply = true
	s.inputSentAt = time.Now()
	s.talkedOverUntil = nil
	if !s.botQuiet.IsSet() {
		until := forever
		s.talkedOverUntil = &until
	}
	s.observing = false
}

// ObservingBoundary starts a turn that sends nothing: what the bot says next
// belongs to it.
//
// What the bot says until it starts speaking again, however late its
// transcription lands, is the previous turn's and is discarded. What it says
// from then on is the turn's, even when its LLM did not produce it.
func (s *EventStream) ObservingBoundary() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.turnBoundaryLocked()
	until := forever
	s.talkedOverUntil = &until
	s.observing = true
}

// interruptedLocked handles the bot reporting an interruption: its unfinished
// response is dropped and the stream waits for a fresh reply.
//
// The queue is left as it is. The bot reports the user's turn starting just
// ahead of the interruption, and a driver may not have read those reports yet.
// The interrupted response's text that still arrives is dropped, and its spoken
// turn is stale, until the bot's next response starts (see awaitingReply), and
// a send drops whatever is left before it.
func (s *EventStream) interruptedLocked() {
	s.textBuffer = nil
	s.awaitingReply = true
	s.botQuiet.Set()
}

// botStartedSpeakingLocked handles the bot reporting it started speaking: it is
// no longer quiet, and its speech now is the turn's.
func (s *EventStream) botStartedSpeakingLocked() {
	s.botQuiet.Clear()
	if s.talkedOverUntil != nil && s.talkedOverUntil.Equal(forever) {
		now := time.Now()
		s.talkedOverUntil = &now
	}
	if s.observing {
		s.observing = false
		s.awaitingReply = false
	}
}

// eventForRTVIMessageLocked maps one of the bot's reports, about its own output
// or about the harness, to its event, if any. raw is the message as it arrived.
//
//nolint:cyclop // one case per message the bot sends
func (s *EventStream) eventForRTVIMessageLocked(raw []byte) map[string]any {
	var message map[string]any
	if err := json.Unmarshal(raw, &message); err != nil {
		return nil
	}
	msgType, _ := message[keyType].(string)
	data, _ := message[keyData].(map[string]any)
	switch msgType {
	case rtvi.TypeBotStartedSpeaking:
		return map[string]any{keyType: EventBotStartedSpeaking}
	case rtvi.TypeBotStoppedSpeaking:
		return map[string]any{keyType: EventBotStoppedSpeaking}
	case rtvi.TypeBotTTSText:
		if s.botAudio {
			text, _ := data[keyText].(string)
			return segmentEvent(EventTTSResponse, text)
		}
		return nil
	case rtvi.TypeBotLLMStarted, rtvi.TypeBotLLMText, rtvi.TypeBotLLMMarker, rtvi.TypeBotLLMStopped:
		return s.llmReportToEventLocked(msgType, data)
	case rtvi.TypeLLMFunctionCall:
		// The name and arguments may be absent at the bot's default report
		// level.
		args, _ := data["arguments"].(map[string]any)
		if args == nil {
			args = map[string]any{}
		}
		return map[string]any{keyType: EventFunctionCall, keyName: optionalName(data), keyArgs: args}
	case rtvi.TypeLLMFunctionCallStop:
		// How the call ended is the assertable part, so whether it was canceled
		// sits in args beside the id: a scenario matches both through the same
		// calls:/args: check a function_call uses.
		toolCallID, _ := data["tool_call_id"].(string)
		return map[string]any{
			keyType: EventFunctionCallStopped,
			keyName: optionalName(data),
			keyArgs: map[string]any{"tool_call_id": toolCallID, keyCanceled: truthy(data[keyCanceled])},
		}
	case rtvi.TypeUserStartedSpeaking:
		return map[string]any{keyType: EventUserStartedSpeaking}
	case rtvi.TypeBotInterrupted:
		return map[string]any{keyType: EventBotInterrupted}
	case rtvi.TypeUserStoppedSpeaking:
		return map[string]any{keyType: EventUserStoppedSpeaking}
	case rtvi.TypeVADUserStarted:
		return map[string]any{keyType: EventVADUserStartedSpeaking}
	case rtvi.TypeVADUserStopped:
		return map[string]any{keyType: EventVADUserStoppedSpeaking}
	case rtvi.TypeBotOutput:
		if event := botBackchannelEvent(data); event != nil {
			return event
		}
		return s.expressionEventLocked(data)
	case rtvi.TypeUserInput:
		return userInputEvent(data)
	case rtvi.TypeMetrics:
		if data == nil {
			data = map[string]any{}
		}
		return map[string]any{keyType: EventMetrics, keyData: data}
	case rtvi.TypeServerMessage:
		return serverMessageEvent(message[keyData], raw)
	case rtvi.TypeFlowNodeEntered:
		node, _ := data["node"].(string)
		return map[string]any{keyType: EventFlowNode, keyData: maps.Clone(data), keyText: node}
	case evalws.BotImageType:
		return map[string]any{
			keyType: EventImage, "width": data["width"], "height": data["height"], "format": data["format"],
		}
	}
	return nil
}

// llmReportToEventLocked is the event for one of the bot's bot-llm-* reports,
// buffering its text until the response ends.
func (s *EventStream) llmReportToEventLocked(msgType string, data map[string]any) map[string]any {
	if msgType == rtvi.TypeBotLLMStarted {
		s.awaitingReply = false
		s.textBuffer = nil
		s.llmTextAt = nil
		s.expressionDelivery = nil
		return map[string]any{keyType: EventLLMStarted}
	}
	if s.awaitingReply {
		// A straggler of a response from before the turn's reply.
		if msgType == rtvi.TypeBotLLMStopped {
			s.textBuffer = nil
		}
		return nil
	}
	switch msgType {
	case rtvi.TypeBotLLMText:
		if len(s.textBuffer) == 0 {
			at := s.elapsedLocked()
			s.llmTextAt = &at
		}
		text, _ := data[keyText].(string)
		s.textBuffer = append(s.textBuffer, text)
		return nil
	case rtvi.TypeBotLLMMarker:
		text, _ := data[keyText].(string)
		raw, _ := data["raw"].(string)
		markers := knownMarkers(data[keyMarkers])
		if markers == nil {
			markers = []string{}
		}
		return map[string]any{
			keyType: EventLLMMarker, keyText: text, "kind": data["kind"], "raw": raw, keyMarkers: markers,
		}
	}
	event := segmentEvent(EventLLMResponse, strings.Join(s.textBuffer, ""))
	if s.llmTextAt != nil {
		event["started_at"] = *s.llmTextAt
	}
	return event
}

// serverMessageEvent is a message of the bot's own making, from a
// server-message: data, in any JSON shape, and raw, the message it came in.
//
// Its text is what a scenario's content checks read and what a match records:
// the data itself when it is a string, else the data as JSON, laid out with a
// space after each comma and colon and its keys in the order the bot sent
// them.
func serverMessageEvent(data any, raw []byte) map[string]any {
	text, ok := data.(string)
	if !ok {
		var message struct {
			Data json.RawMessage `json:"data"`
		}
		_ = json.Unmarshal(raw, &message)
		text = jsonText(message.Data)
	}
	return map[string]any{keyType: EventServerMessage, keyData: data, keyText: text}
}

// jsonText is raw JSON laid out with a space after each comma and colon, its
// keys in the order they came and its text as it is, unescaped beyond what
// JSON requires. Empty raw JSON is null.
func jsonText(raw json.RawMessage) string {
	if len(raw) == 0 {
		return "null"
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var b strings.Builder
	if err := writeJSONText(&b, dec); err != nil {
		return string(raw)
	}
	return b.String()
}

// writeJSONText writes the next JSON value dec holds to b, as jsonText lays it
// out.
func writeJSONText(b *strings.Builder, dec *json.Decoder) error {
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	switch t := tok.(type) {
	case json.Delim:
		b.WriteRune(rune(t))
		for i := 0; dec.More(); i++ {
			if i > 0 {
				b.WriteString(", ")
			}
			if t == '{' {
				key, err := dec.Token()
				if err != nil {
					return err
				}
				keyText, _ := key.(string)
				b.WriteString(jsonString(keyText) + ": ")
			}
			if err := writeJSONText(b, dec); err != nil {
				return err
			}
		}
		end, err := dec.Token()
		if err != nil {
			return err
		}
		b.WriteRune(rune(end.(json.Delim))) //nolint:forcetypeassert // the decoder closes what it opened
	case string:
		b.WriteString(jsonString(t))
	case json.Number:
		b.WriteString(t.String())
	case bool:
		b.WriteString(strconv.FormatBool(t))
	case nil:
		b.WriteString("null")
	}
	return nil
}

// jsonString is s as a JSON string, escaping only what JSON requires.
func jsonString(s string) string {
	var b strings.Builder
	b.WriteByte('"')
	for _, r := range s {
		switch {
		case r == '"':
			b.WriteString(`\"`)
		case r == '\\':
			b.WriteString(`\\`)
		case r == '\n':
			b.WriteString(`\n`)
		case r == '\r':
			b.WriteString(`\r`)
		case r == '\t':
			b.WriteString(`\t`)
		case r == '\b':
			b.WriteString(`\b`)
		case r == '\f':
			b.WriteString(`\f`)
		case r < 0x20:
			b.WriteString(`\u` + hex4(r))
		default:
			b.WriteRune(r)
		}
	}
	b.WriteByte('"')
	return b.String()
}

// userInputEvent is the user's final transcription or backchannel, from a
// user-input.
func userInputEvent(data map[string]any) map[string]any {
	text, _ := data[keyText].(string)
	switch data["input_type"] {
	case "transcription":
		if truthy(data["final"]) {
			return map[string]any{keyType: EventUserTranscription, keyTranscript: text}
		}
	case "backchannel":
		return map[string]any{keyType: EventUserBackchannel, keyText: text}
	}
	return nil
}

// botBackchannelEvent is the bot's backchannel, from the bot-output reporting it
// was spoken to the end.
func botBackchannelEvent(data map[string]any) map[string]any {
	if data["output_type"] != "backchannel" || data["spoken_status"] != "completed" {
		return nil
	}
	progress, _ := data["spoken_progress"].(map[string]any)
	text, _ := progress["accumulated_text"].(string)
	if text == "" {
		text, _ = data[keyText].(string)
	}
	return map[string]any{keyType: EventBotBackchannel, keyText: text}
}

// expressionEventLocked is the expression the bot performed, from a bot-output,
// written as the LLM writes it.
//
// Only expressive conversation reports it: an event or pause segment, once, or
// spoken text carrying a delivery, where it differs from the delivery before it
// in the response. Each is reported as it is spoken rather than announced, so
// they keep the order they were performed in.
func (s *EventStream) expressionEventLocked(data map[string]any) map[string]any {
	textType, _ := data["text_type"].(string)
	segmentID := data["segment_id"]
	if !truthy(data["will_be_spoken"]) || data["spoken_status"] == "new" {
		return nil
	}
	if textType == string(frames.TextTypeExpressionSound) || textType == string(frames.TextTypeExpressionPause) {
		if s.expressionSegments[segmentID] {
			return nil
		}
		s.expressionSegments[segmentID] = true
		text, _ := data[keyText].(string)
		tag := "[[" + text + "]]"
		if textType == string(frames.TextTypeExpressionPause) {
			tag = "[[pause " + text + "]]"
		}
		return map[string]any{keyType: EventExpression, keyText: tag}
	}
	raw, ok := data["delivery"].([]any)
	if !ok {
		return nil
	}
	delivery := make([]string, 0, len(raw))
	for _, d := range raw {
		if str, ok := d.(string); ok {
			delivery = append(delivery, str)
		}
	}
	if slices.Equal(delivery, s.expressionDelivery) {
		return nil
	}
	s.expressionDelivery = delivery
	text := strings.Join(delivery, ", ")
	if text == "" {
		text = "neutral"
	}
	return map[string]any{keyType: EventExpression, keyText: "<<" + text + ">>"}
}

// segmentEvent is one response segment; the text may be empty, as after an
// interruption.
func segmentEvent(eventType, text string) map[string]any {
	return map[string]any{keyType: eventType, keyText: text}
}
