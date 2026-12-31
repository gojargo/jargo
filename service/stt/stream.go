// Package stt is the shared base for speech-to-text services. It offers two
// shapes: StreamService for providers that transcribe continuously over a live
// connection (the result is a stream of interim and final transcriptions), and
// SegmentService for batch providers that transcribe a whole utterance at once
// (delimited by a turn detector upstream).
//
// A concrete provider supplies only the part that differs (a Connector that
// opens a session, or a Transcriber that transcribes one segment) while the
// frame contract and lifecycle live here.
//
// # The session's loop
//
// A service runs on its session's loop (see package tasks). A provider whose
// waits all let go of the loop on their own (a session over a wsutil
// connection, or a segment sent through an awaiting HTTP client, from a
// provider that says so with IOAwaiter) is called on the loop: opening,
// writing to, reading from and closing a session, and transcribing a segment,
// run as the session's tasks do, and only the I/O inside them lets go of the
// loop. Such a provider never holds a lock across one of those waits, since
// another task could be waiting on the lock while holding the loop the waiter
// needs back. A provider that starts work of its own in the background starts
// it as a task of the service (see processor.Base.CreateTask).
//
// Any other provider (a vendor SDK, a gRPC stream, a local model) is called off
// the loop with tasks.Await, as the blocking library it is: a Stream's Send,
// Recv and Close, and a whole segment's transcription. What a segment's
// transcription yields, and what it reports, take the loop as they reach the
// service.
package stt

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/gojargo/jargo/audio/resample"
	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/wsservice"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/telemetry/tracing"
)

// errNoSession is returned when a Connector reports neither a session nor an
// error, which leaves nothing to transcribe on.
//
//nolint:gochecknoglobals // sentinel error
var errNoSession = errors.New("stt: connector returned no session")

// ErrPermanent is wrapped by an error a Connector returns when a session cannot
// be opened and will not be on a retry either, for a reason the error's
// category does not already convey: credentials the provider rejected in its
// own protocol, say. The service reports it as permanent, which leaves it
// unusable, and does not retry. Wrap an error with Permanent.
//
//nolint:gochecknoglobals // sentinel error
var ErrPermanent = errors.New("stt: permanent failure")

// Permanent marks err as a failure to open a session that will recur, so the
// service reports it as permanent rather than retrying (see ErrPermanent).
func Permanent(err error) error { return fmt.Errorf("%w: %w", ErrPermanent, err) }

// Result is one transcription result from a streaming STT provider.
type Result struct {
	// Text is the transcribed text.
	Text string
	// Final reports whether this is a finalized result rather than an interim
	// partial.
	Final bool
	// EndOfTurn reports whether this result marks the end of the user's turn,
	// the point at which the aggregator may trigger the LLM.
	EndOfTurn bool
	// Language is the detected language as a BCP-47 tag, or "" when unknown.
	Language string
	// Raw is the provider's own result, which the transcript frames carry as
	// their Result; nil when the provider gives none.
	Raw any
	// Speaker is the provider's diarization label for who said the text, or ""
	// when diarization is off or the provider gave none. The service numbers
	// each label in the order it first appeared and puts the speaker on the
	// transcript (see frames.TranscriptionSpeaker).
	Speaker string
	// Speech reports a speech boundary the provider detected itself. Most
	// providers leave it unset and let the pipeline's own detection decide when
	// the user is speaking; a provider running detection server-side sets it so
	// the pipeline can defer to that instead. A result may carry a boundary and
	// no text.
	Speech SpeechState
	// EagerEndOfTurn reports that the provider predicts the turn has ended,
	// without having committed to it. The text is what it heard for the turn so
	// far, and the prediction is withdrawn with EagerEndOfTurnWithdrawn if the
	// user turns out to be mid-sentence.
	//
	// It is only acted on by a service configured for it, since answering a
	// prediction spends an inference on every one, including the withdrawn ones.
	EagerEndOfTurn bool
	// EagerEndOfTurnWithdrawn reports that a prediction the provider made has
	// turned out to be wrong, most often because the user resumed speaking.
	EagerEndOfTurnWithdrawn bool
	// FromFinalize reports that this result is the provider answering the
	// finalize it was asked for. Only a provider that confirms a flush sets it,
	// and only then is the transcript that follows the last one for the
	// utterance: a result may be final without being the end of the turn. A
	// provider that flushes without confirming leaves it unset and says what it
	// knows through EndOfTurn instead. The confirmation only counts for a
	// finalize the provider recorded with StreamService.RequestFinalize. A final
	// answer with no text confirms it all the same, which marks the next
	// transcript, unless PushFinalized says what it confirms.
	FromFinalize bool
	// PushFinalized reports that a final answer with no text confirms the
	// transcripts already pushed: the provider's own endpointing can send the
	// last of the text before it is asked to finalize, so the answer has none.
	// The confirmation then goes out as a TranscriptionFinalizedFrame of its
	// own.
	PushFinalized bool
	// KeepEmpty reports that a final result with no text is still a transcript
	// to push: the provider's word that the stretch of speech it closes held no
	// words. The empty transcript is what tells the user turn that nothing more
	// is coming for it. Most providers leave it unset, and a final result with
	// no text then pushes nothing.
	KeepEmpty bool
	// MoreRuns reports that the result is one speaker run of a final result
	// split by speaker, with more runs of it to follow (see
	// TranscriptionRuns). A finalized transcript ends the user's turn, which
	// must not happen before every run has arrived, so its transcript is never
	// the finalized one; the runs of a result share one timestamp.
	MoreRuns bool
}

// TranscriptionRuns is a final result split into one result per speaker run, in
// the order of runs. Each run takes the result's language and raw result, and
// only the last can end the turn or take a pending finalize: every run before
// it is marked with MoreRuns. A result that confirms a finalize confirms it
// with its first run, ahead of all of them. With no runs, it is the result
// whole.
func TranscriptionRuns(runs []SpeakerRun, r Result) []Result {
	if len(runs) == 0 {
		return []Result{r}
	}
	out := make([]Result, 0, len(runs))
	for i, run := range runs {
		last := i == len(runs)-1
		res := r
		res.Text = run.Text
		res.Speaker = ""
		if run.Speaker != nil {
			res.Speaker = fmt.Sprint(run.Speaker)
		}
		res.Final = true
		res.EndOfTurn = r.EndOfTurn && last
		res.FromFinalize = r.FromFinalize && i == 0
		res.MoreRuns = !last
		out = append(out, res)
	}
	return out
}

// SpeechState is a speech boundary a provider detected on its own.
type SpeechState int

const (
	// SpeechUnknown means the result says nothing about speech boundaries,
	// which is the case for every provider that leaves detection to the
	// pipeline.
	SpeechUnknown SpeechState = iota
	// SpeechStarted means the provider heard the user begin speaking.
	SpeechStarted
	// SpeechStopped means the provider heard the user stop.
	SpeechStopped
)

// Stream is a live STT session opened by a Connector. The service writes audio
// with Send and reads results with Recv until Recv returns an error (including
// io.EOF), then calls Close.
type Stream interface {
	// Send writes a chunk of 16-bit mono PCM audio to the session.
	Send(audio []byte) error
	// Recv blocks for the next batch of results, returning an error when the
	// session ends.
	Recv() ([]Result, error)
	// Close tears the session down.
	Close() error
}

// WebsocketStream is an optional interface a Stream implements when its session
// runs over a WebSocket connection. The service holds that connection in its
// websocket base from the moment the session opens until it is closed, so a
// session replaced while its connection is still open, or one whose close gave
// up partway, never leaves the connection open behind it (see
// wsservice.Base.SetWebsocket).
type WebsocketStream interface {
	Websocket() wsservice.Connection
}

// IOAwaiter is an optional interface a Connector, a Transcriber or a
// SegmentRunner implements to say whether everything it waits on lets go of the
// session's loop on its own, as a wsutil connection or an awaiting HTTP client
// does. One that reports true is called on the loop; any other is called with
// tasks.Await, so a blocking client it uses holds no other part of the session
// up.
type IOAwaiter interface {
	AwaitsIO() bool
}

// Connector opens a streaming STT session for audio at sampleRate: the rate
// every chunk the session's Send is handed is at. That is the rate the service
// sends audio at, its input rate unless the Connector implements SendRater.
type Connector interface {
	Connect(ctx context.Context, sampleRate int) (Stream, error)
}

// SendRater is an optional interface a Connector implements when its provider
// takes audio at only some rates. SendSampleRate is given the rate the service
// runs at and returns the rate the provider is sent audio at. The service
// resamples the input audio to that rate and opens the session for it. A
// Connector that does not implement it is sent audio at the service's own rate,
// input audio at any other rate being resampled to it.
type SendRater interface {
	SendSampleRate(sampleRate int) int
}

// ErrorClassifier is an optional interface a Connector implements when the
// provider signals failures through its own protocol rather than an HTTP status,
// so the shared classification has nothing to read. Returning the zero category
// leaves the shared classification to decide.
//
// The service holds it, since the service is the processor whose usability an
// error decides.
type ErrorClassifier interface {
	ClassifyError(err error) errclass.Category
}

const (
	// keepaliveSilence is how much silence one keepalive submits.
	keepaliveSilence = 100 * time.Millisecond
	// DefaultKeepaliveInterval is how often the idle check runs when a provider
	// asks for a keepalive without saying how often to look.
	DefaultKeepaliveInterval = 5 * time.Second
)

// KeepaliveOptions says how a provider wants an idle session held open.
type KeepaliveOptions struct {
	// Timeout is how long a session may carry no audio before silence is sent
	// to keep it open. Zero disables the keepalive, which is right for a
	// provider that leaves an idle session alone.
	Timeout time.Duration
	// Interval is how often the session is checked for having gone idle. Zero
	// takes DefaultKeepaliveInterval.
	Interval time.Duration
}

// Keepaliver is an optional interface a Connector implements when the provider
// closes a session that carries no audio for a while. Silence only reaches the
// service during a call when nobody is speaking, and a service switched out of
// the pipeline sends nothing at all, so an idle session is a normal thing to
// have and a closed one costs the next thing the user says. A Connector that
// does not implement this gets no keepalive, which is right for a provider that
// leaves an idle session open.
type Keepaliver interface {
	Keepalive() KeepaliveOptions
}

// KeepaliveSender is an optional interface a Stream implements when the silence
// has to be wrapped in the provider's own protocol, or replaced by a protocol
// message of its own, rather than submitted as raw audio. A Stream that does not
// implement it has the silence sent with Send, and that silence is audio the
// provider bills for, so it counts towards the session's usage. Silence a
// provider swaps for a protocol message is not audio and is not counted.
type KeepaliveSender interface {
	SendKeepalive(silence []byte) error
}

const (
	// DefaultTurnWatchdogMinTimeout is the shortest gap in the audio a provider
	// is left to sit through before silence is submitted, when a provider asks
	// for a watchdog without saying how long to wait.
	DefaultTurnWatchdogMinTimeout = 500 * time.Millisecond
	// DefaultTurnWatchdogInterval is how often the gap is measured.
	DefaultTurnWatchdogInterval = 100 * time.Millisecond
)

// TurnWatchdogOptions says how a provider wants a stalled turn nudged along.
type TurnWatchdogOptions struct {
	// MinTimeout is the shortest gap in the audio the provider is left to sit
	// through. The gap actually waited for is the larger of this and twice the
	// last chunk's duration, so a pipeline sending long chunks is not nudged
	// between two of them. Nil takes DefaultTurnWatchdogMinTimeout; zero leaves
	// only the twice-a-chunk floor.
	MinTimeout *time.Duration
	// Interval is how often the gap is measured. Zero takes
	// DefaultTurnWatchdogInterval.
	Interval time.Duration
}

// TurnWatchdoger is an optional interface a Connector implements when the
// provider decides the end of a turn from the audio it is fed, and so reports
// nothing at all if the audio stops arriving mid-turn. The turn then hangs open
// until something else closes it.
//
// Silence is submitted to close the gap, but only while a turn is open: a
// provider that has not reported one has nothing stalled, and outside a turn an
// idle session is the keepalive's business. Implementing this asks for the
// watchdog; a Connector that does not gets none, which is right for a provider
// whose turn boundary does not depend on the audio continuing to flow.
type TurnWatchdoger interface {
	TurnWatchdog() TurnWatchdogOptions
}

// SessionEnder is an optional interface a Stream implements when something it
// reports lives in one session, so a session that ends without the service
// asking leaves it open: a turn the provider started and never got to end, say.
// EndSession is called once such a session has ended, and returns the results
// that close what it left open. It is not called for a session the service
// closed itself.
type SessionEnder interface {
	EndSession() []Result
}

// Drainer is an optional interface a Stream implements when the provider is told
// the session is ending and answers with results it was still holding. Drain
// sends that request and returns how long the results already on their way
// should be waited for; the session is then torn down whether or not they
// arrived. A Stream that does not implement it is closed at once, which is right
// for a provider with nothing left to say by then.
type Drainer interface {
	Drain() (window time.Duration, err error)
}

// AudioBufferer is an optional interface a Connector implements when it keeps
// the audio that arrives while no session is open, to send it on the next one,
// rather than have it dropped. BufferAudio is handed that audio, at the rate
// sessions are opened for. Audio held while a session is being replaced on
// purpose is replayed by the service itself and does not reach it.
type AudioBufferer interface {
	BufferAudio(audio []byte)
}

// DrainTimeoutReporter is an optional interface a Drainer implements to report,
// in its own words and at the level the provider gives it, a drain whose window
// passed before the session finished. DrainTimedOut is called once the service
// stops waiting. Without it the timeout is logged at debug level.
type DrainTimeoutReporter interface {
	DrainTimedOut()
}

// Stopper is an optional interface a Stream implements when the provider is to
// be told the audio is over when the pipeline ends gracefully, and only then.
// Stop is called on an EndFrame, before the session is torn down; a CancelFrame,
// or a teardown with no frame at all, closes the session without it. A message
// every teardown sends belongs in Close instead, which the session is still open
// for.
type Stopper interface {
	Stop() error
}

// Finalizer is an optional interface a Stream implements when the provider has
// to be told the speech has ended before it flushes the transcript for it.
// Finalize is called once the VAD reports the user stopped, and the session
// carries on afterwards for the next utterance. A Stream that does not implement
// it is left to the provider's own endpointing.
//
// A provider that confirms the finalize records the request with
// StreamService.RequestFinalize when it sends one, which is what lets its
// confirmation mark the transcript that closes the utterance.
type Finalizer interface {
	Finalize() error
}

// SpeechStarter is an optional interface a Stream implements when the start of
// an utterance is something the session itself has to know about. SpeechStarted
// is called once the VAD reports the user began speaking. A segmented
// service's Transcriber or SegmentRunner may implement it too, to get ready for
// the segment the VAD just opened. It is where a session
// that builds a transcript across several results drops what it was holding: the
// utterance before it is over whether or not the provider ever closed it, and
// text left over from it would otherwise be read as the beginning of this one. A
// Stream that keeps nothing between utterances does not implement it.
type SpeechStarter interface {
	SpeechStarted()
}

// AssistantTurnProcessor is an optional interface a provider implements to act
// on each reply the assistant completes, a Connector or a Transcriber alike:
// to feed it to a provider's context carryover, say. ProcessAssistantTurn is
// called with the reply's text as an LLMContextAssistantTurnFrame passes the
// service, on the session's loop.
type AssistantTurnProcessor interface {
	ProcessAssistantTurn(ctx context.Context, text string)
}

// SettingsHolder is an optional interface a provider implements when part of
// what it was built with can change while the pipeline runs: the language it
// transcribes, the model it uses. The value returned is the provider's own
// store, a pointer to a settings value, which an update is merged into.
//
// Either kind of provider may implement it, a Connector or a Transcriber, and
// either kind of service applies an update the same way.
type SettingsHolder interface {
	Settings() any
}

// SettingsUpdater is an optional interface a provider implements to act on a
// settings change. A provider that holds settings without implementing this
// still has them updated; it simply picks them up the next time it is used.
type SettingsUpdater interface {
	SettingsHolder
	// UpdateSettings is called once the changed fields have been written to the
	// store, with what changed and what each field held before. Returning true
	// asks for the session to be reopened, which is what a provider needs when
	// the setting is fixed at the point the session opens and cannot be changed
	// on a session already running. A segmented service has no session to
	// reopen and transcribes the next segment with the settings as they stand,
	// so it ignores the request.
	UpdateSettings(ctx context.Context, changed settings.Changed) (reopen bool, err error)
}

// LanguageNamer is an optional interface a provider implements to name a
// language the way that provider does. Providers disagree on the codes, so a
// caller naming a language neutrally has it converted before it is stored,
// leaving the store holding the code the provider itself uses. Without that the
// stored value and the next update would be in different vocabularies, and a
// change would be reported for two spellings of the same language.
type LanguageNamer interface {
	ServiceLanguage(l language.Language) string
}

// SettingsPreparer is an optional interface a provider implements to see an
// update before the service names its language and applies it, the way a
// provider whose settings spell a field another way rewrites it: a language that
// replaces the provider's own language hints, say. PrepareSettings is handed the
// service's own copy of the update, never the caller's, and changes it in place.
type SettingsPreparer interface {
	PrepareSettings(delta any) error
}

// EagerEndOfTurner is an optional interface a Connector implements when its
// provider predicts the end of a turn before committing to it.
//
// Answering a prediction spends an inference on every one, including the ones
// the provider withdraws, so it is the provider's own configuration that says
// whether the service acts on them.
type EagerEndOfTurner interface {
	// EagerEndOfTurn reports whether the provider is configured to predict.
	EagerEndOfTurn() bool
}

// Metadata describes an STT service to downstream processors. A Connector or
// Transcriber implements Describer to provide it at pipeline start.
type Metadata struct {
	// UserTurnStrategies are the user turn strategies the service recommends. A
	// service that does its own server-side end-of-turn detection returns
	// turns.ExternalStrategies here, so the user aggregator adopts them unless
	// the application configured its own.
	//
	// It holds a turns.UserTurnStrategies, carried untyped for the same reason
	// frames.ServiceMetadataFrame carries it untyped.
	UserTurnStrategies any
	// TTFSP99 is the time-to-final-segment P99 latency reported on the metadata
	// frame (see frames.STTMetadataFrame). Nil describes the service with
	// DefaultTTFSP99; zero describes it with no wait at all.
	TTFSP99 *time.Duration
	// SupportsTTFS reports whether TTFS means anything for this service; nil
	// defaults to true. A service whose server defines the turn boundary sets it
	// false, and is described with no wait at all rather than a measured one.
	SupportsTTFS *bool
	// Model is the provider's model identifier, e.g. "nova-3". It labels the
	// metrics and is what a cost-tracking backend prices the transcription
	// against, so it should be the identifier the provider bills under.
	Model string
}

// ttfs is the latency a described service is published with: none when TTFS
// does not apply to it, its own measurement when it carries one, and the
// fallback when it does not.
func (m Metadata) ttfs(service string) time.Duration {
	if m.SupportsTTFS != nil && !*m.SupportsTTFS {
		return 0
	}
	if m.TTFSP99 != nil {
		return *m.TTFSP99
	}
	slog.Warn("stt: no TTFS p99 latency measured for this service, using the fallback",
		"service", service, "fallback", DefaultTTFSP99)
	return DefaultTTFSP99
}

// TTFSP99Or is the latency a provider describes itself with: the configured
// one when set, zero included, and the provider's measured default otherwise.
func TTFSP99Or(configured *time.Duration, def time.Duration) *time.Duration {
	if configured != nil {
		return configured
	}
	return &def
}

// Describer is an optional interface a Connector or Transcriber implements to
// describe its STT service. When unimplemented, the base broadcasts a plain
// STTMetadataFrame carrying only the service name.
type Describer interface {
	Metadata() Metadata
}

// SpeakerFormatter is an optional interface a Connector implements to label a
// transcript with its speaker in a format of its own, in place of the
// speaker_format setting. It is called on the session's loop, where settings
// change, for every result with text; ok false leaves the text to
// speaker_format.
type SpeakerFormatter interface {
	FormatSpeaker(r Result, speaker *frames.TranscriptionSpeaker) (text string, ok bool)
}

// formatSpeaker is a result's text labeled with its speaker: by the Connector
// when it formats speakers itself, and by speaker_format otherwise.
func (s *StreamService) formatSpeaker(r Result, speaker *frames.TranscriptionSpeaker) string {
	if f, ok := s.conn.(SpeakerFormatter); ok {
		if text, ok := f.FormatSpeaker(r, speaker); ok {
			return text
		}
	}
	return s.ApplySpeakerFormat(r.Text, speaker)
}

// StreamService is the shared processor for streaming STT providers. It manages
// the session lifecycle, forwards input audio to the Stream, and turns results
// into InterimTranscriptionFrames and TranscriptionFrames.
//
// The session is held open for the length of the call, so it can drop while the
// call carries on. The service reopens it rather than transcribing nothing for
// the rest of the call: see service/wsservice, which runs the read loop and the
// reconnection around it. A dropped session costs the audio spoken during the
// gap, which is why the reconnect is immediate rather than waiting for the next
// utterance.
type StreamService struct {
	*service.Base
	// diarization numbers the speakers the provider's diarization told apart
	// and formats what they said.
	diarization
	// textTransforms rewrites each transcript before it is pushed.
	textTransforms
	// audioPassthrough passes the audio on downstream once it is taken in.
	audioPassthrough bool
	conn             Connector
	cfgRate          int
	model            string
	ws               *wsservice.Base
	ttfb             *ttfbTracker
	tracer           *segmentTracer

	// eagerEndOfTurn reports whether this service answers a predicted end of
	// turn ahead of the committed one, and eagerPending whether a prediction is
	// outstanding. Both are read and written on the read loop, which is the only
	// goroutine that emits results.
	eagerEndOfTurn bool
	eagerPending   bool

	sampleRate int
	// sendRate is the rate the provider is sent audio at: sampleRate unless the
	// Connector asks for another through SendRater.
	sendRate int
	mu       sync.Mutex
	stream   Stream
	// sendResampler converts the input audio to sendRate, and resampleFrom is
	// the rate of the audio it converts. Only the frame path uses them.
	sendResampler *resample.Resampler
	resampleFrom  int
	// sessionCancel ends the current session, replaced on every reconnect.
	sessionCancel context.CancelFunc
	// readCancel ends the read loop, and with it the whole connection. It
	// outlives any one session, so a reconnect does not stop the loop.
	readCancel context.CancelFunc
	// receiveTask is the read loop started with readCancel. A drain waits for
	// it to end, bounded by its window.
	receiveTask *tasks.Task
	// receiving is whether the read loop hands what it reads on. It stops as
	// the session is closed, ahead of the read itself.
	receiving bool
	// audioBytes is the audio submitted since usage was last reported.
	audioBytes int64
	// speaking tracks the boundary a provider that runs its own detection last
	// reported, so the frames go out in pairs however the provider repeats
	// itself.
	speaking bool

	// The finalize asked of the provider and the answer that came back. A
	// provider that confirms the flush it was asked for is the only one that
	// says which transcript closes the utterance, so the request is recorded and
	// matched against the confirmation rather than read off any one result.
	//
	// finalizeRequested is set by a provider that confirms its finalizes, when
	// it asks for one (see RequestFinalize).
	finalizeRequested bool
	// finalizePending is set once the provider confirms, and marks the next
	// transcript as the last one for the utterance.
	finalizePending bool
	// moreRuns is set while the transcript being pushed is a speaker run with
	// more runs of its result to follow, which keeps a pending finalize for
	// the last of them.
	moreRuns bool
	// runTimestamp is the timestamp the runs of a result share, set from the
	// first of them until the last is pushed.
	runTimestamp string

	// keepalive is what the provider asked for; a zero Timeout means none.
	keepalive KeepaliveOptions
	// watchdog is what the provider asked for to keep a turn from stalling, and
	// watchdogWanted whether it asked at all.
	watchdog       TurnWatchdogOptions
	watchdogWanted bool
	// watchdogTask is the turn watchdog, nil when none is running.
	watchdogTask *tasks.Task
	// lastChunk is how long the last chunk of audio submitted plays for. The
	// watchdog waits out at least two of them, so a pipeline sending long chunks
	// is not nudged in the gap between two ordinary ones.
	lastChunk time.Duration
	// lastAudio is when audio last went to the provider, which is what says
	// whether the session has gone idle.
	lastAudio time.Time
	// keepaliveTask is the keepalive, nil when none is running.
	keepaliveTask *tasks.Task

	// Reopening the session for a settings change. Doing it while the user is
	// mid-sentence would drop what they are saying, so it waits for the turn to
	// end, and the audio that arrives in the gap is held rather than sent to a
	// session that is being replaced.
	//
	// canReopen is false from the moment speech is detected until the turn ends.
	canReopen bool
	// needReopen records a reopen asked for while the user was speaking.
	needReopen bool
	// reopening is set while the session is being replaced, which is what says
	// to hold incoming audio rather than send it.
	reopening bool
	// held is the audio that arrived while the session was being replaced, sent
	// on once the new one is up so the words spoken across the gap are not lost.
	held []heldAudio

	// muted records that an STTMuteFrame asked for the audio to go
	// untranscribed. The audio arriving while it stands is dropped rather than
	// sent, so it is neither transcribed nor billed.
	muted bool
	// userID is the user the audio last sent was attributed to, "" when it
	// named nobody. The transcripts the service emits carry it.
	userID string

	// settingsMu serializes reading the provider's settings against changing
	// them. A session is opened from the read loop when one drops, and an update
	// set applies settings updates to the provider's own store.
	set *providerSettings
}

// heldAudio is a chunk held while the session is being replaced, with its
// sample rate and the user it was attributed to.
type heldAudio struct {
	audio  []byte
	rate   int
	userID string
}

// audioUserID is the user an input audio frame is attributed to, "" for audio
// that names nobody.
func audioUserID(f frames.InputAudioFrame) string {
	if u, ok := f.(*frames.UserAudioRawFrame); ok {
		return u.UserID
	}
	return ""
}

// CurrentSettings is the service's current settings, for code outside the
// service to read, or nil when its provider keeps none. They are still changed
// through an STTUpdateSettingsFrame.
func (s *StreamService) CurrentSettings() any { return s.set.settings() }

// NewStream builds a streaming STT service named name driven by conn. A non-zero
// sampleRate overrides the transport's input rate.
func NewStream(name string, conn Connector, sampleRate int, opts ...Option) *StreamService {
	s := &StreamService{conn: conn, cfgRate: sampleRate}
	if d, ok := conn.(Describer); ok {
		s.model = d.Metadata().Model
	}
	if e, ok := conn.(EagerEndOfTurner); ok {
		s.eagerEndOfTurn = e.EagerEndOfTurn()
	}
	if k, ok := conn.(Keepaliver); ok {
		s.keepalive = k.Keepalive()
		if s.keepalive.Interval <= 0 {
			s.keepalive.Interval = DefaultKeepaliveInterval
		}
	}
	if w, ok := conn.(TurnWatchdoger); ok {
		s.watchdogWanted = true
		s.watchdog = w.TurnWatchdog()
		if s.watchdog.MinTimeout == nil {
			s.watchdog.MinTimeout = new(DefaultTurnWatchdogMinTimeout)
		}
		if s.watchdog.Interval <= 0 {
			s.watchdog.Interval = DefaultTurnWatchdogInterval
		}
	}
	s.canReopen = true
	s.Base = service.New(name, selfOr(s, opts))
	s.Events().Register(service.EventConnected, false)
	s.Events().Register(service.EventDisconnected, false)
	s.SyncModelNameToMetrics(s.model)
	s.audioPassthrough = !buildOptions(opts).noPassthrough
	s.set = &providerSettings{
		provider: conn, name: s.Name, onModel: s.setModel, onChanged: s.SettingsUpdated,
		call: s.callProvider,
	}
	s.set.nameInitialLanguage()
	s.diarization = diarization{set: s.set, name: s.Name}
	// The connection's reconnection settings come from the provider's
	// configuration, where it has any.
	var wsCfg wsservice.Config
	if o, ok := conn.(wsservice.Optioner); ok {
		wsCfg = o.WebsocketOptions().Config()
	}
	s.ws = wsservice.New(s, wsCfg)
	s.ttfb = newTTFBTracker(s.Base.Base)
	s.tracer = newSegmentTracer(s.Base.Base, func() tracing.STTAttributes {
		return tracing.STTAttributes{
			Service:  s.TypeName(),
			Model:    s.modelName(),
			Settings: s.traceSettings(),
		}
	})
	// A wait stopped at the last transcript closes the segment at that moment.
	s.ttfb.onStoppedAt = s.tracer.stoppedAt
	return s
}

// STTService marks this processor as a speech-to-text service.
//
// It says what a type assertion cannot: that the processor transcribes speech
// rather than merely handling transcripts. An observer outside this package
// asserts for it to tell a transcript a transcriber produced from one that
// arrived some other way.
func (s *StreamService) STTService() {}

// traceSettings renders the provider's settings for a transcription span. A
// provider that keeps no settings of its own contributes none.
func (s *StreamService) traceSettings() map[string]any { return s.set.traceSettings() }

// setModel relabels what this service reports with the model now in force.
func (s *StreamService) setModel(model string) {
	s.mu.Lock()
	s.model = model
	s.mu.Unlock()
	s.SyncModelNameToMetrics(model)
}

// SetTTFBTimeout sets how long the service waits after the speech ends for the
// transcript that closes it, before reporting the latency against whatever
// arrived in the meantime. Zero restores DefaultTTFBTimeout. Raise it for a
// provider whose final transcript regularly takes longer than the default, which
// would otherwise be timed against an interim.
func (s *StreamService) SetTTFBTimeout(d time.Duration) { s.ttfb.setTimeout(d) }

// modelName is the model the transcription is measured and priced against.
func (s *StreamService) modelName() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.model
}

// Setup resolves the rate the service transcribes at and opens the connection. A
// rate configured on the service wins; otherwise it takes the pipeline's input
// rate, which it knows from the moment it is set up rather than when the
// StartFrame arrives. The provider is sent audio at that rate, or at the one it
// asks for through SendRater.
func (s *StreamService) Setup(ctx context.Context, st processor.Setup) error {
	if err := s.Base.Setup(ctx, st); err != nil {
		return err
	}
	s.sampleRate = s.cfgRate
	if s.sampleRate == 0 {
		s.sampleRate = st.AudioInSampleRate
	}
	s.sendRate = s.sampleRate
	if r, ok := s.conn.(SendRater); ok {
		s.sendRate = r.SendSampleRate(s.sampleRate)
	}
	if s.sendRate != s.sampleRate {
		slog.Debug("resampling the input audio to the rate the provider takes",
			"service", s.Name(), "from", s.sampleRate, "to", s.sendRate)
	}
	// Dialing here rather than on the StartFrame is what keeps it off the frame
	// path: a pipeline sets its processors up at once, so several services
	// connect together instead of one after another as the frame reaches them,
	// and a service that cannot connect is reported before the pipeline starts.
	// A refusal that will recur (a rejected key) leaves it unusable in time for a
	// switcher to move off it; anything else is retried by the read loop.
	s.connect(ctx)
	return nil
}

// handleAudio sends the audio to the session, and on downstream unless the
// service keeps it.
func (s *StreamService) handleAudio(ctx context.Context, f frames.InputAudioFrame, dir processor.Direction) error {
	data := f.AudioData()
	if err := s.sendAudio(data.Audio, data.SampleRate, audioUserID(f)); err != nil {
		return err
	}
	if !s.audioPassthrough {
		return nil
	}
	return s.PushFrame(ctx, f, dir)
}

// ProcessFrame manages the connection lifecycle and streams audio.
func (s *StreamService) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := s.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	switch fr := f.(type) {
	case *frames.StartFrame:
		return s.PushFrame(ctx, f, dir)
	case frames.InputAudioFrame:
		return s.handleAudio(ctx, fr, dir)
	case *frames.STTUpdateSettingsFrame:
		if !fr.TargetsService(s.Self()) {
			// Meant for another service; leave it untouched for that one.
			return s.PushFrame(ctx, f, dir)
		}
		return s.updateSettings(ctx, fr)
	case *frames.STTMuteFrame:
		// Consumed here: the mute is addressed to this service, and nothing
		// after it has anything to do with it.
		s.setMuted(fr.Mute)
		return nil
	case *frames.VADUserStartedSpeakingFrame:
		s.mu.Lock()
		s.canReopen = false
		// A finalize left over from the utterance before it would mark the
		// first transcript of this one as the last, so the pair starts clean.
		s.finalizeRequested = false
		s.finalizePending = false
		s.mu.Unlock()
		s.speechStarted()
		s.ttfb.speechStarted()
		s.tracer.speechStarted(fr.SpeechStart())
		return s.PushFrame(ctx, f, dir)
	case *frames.VADUserStoppedSpeakingFrame:
		return s.handleVADUserStoppedSpeaking(ctx, fr, dir)
	case *frames.InterruptionFrame:
		// The utterance being measured is not the one that matters any more.
		s.ttfb.interrupted()
		return s.PushFrame(ctx, f, dir)
	case *frames.UserStoppedSpeakingFrame:
		return s.handleUserStoppedSpeaking(ctx, fr, dir)
	case *frames.EndFrame:
		// The audio no final transcript has reported yet, before the session
		// closes.
		s.EmitSTTUsageMetrics(ctx)
		s.disconnect(ctx, true)
		return s.PushFrame(ctx, f, dir)
	case *frames.CancelFrame:
		s.EmitSTTUsageMetrics(ctx)
		s.disconnect(ctx, false)
		return s.PushFrame(ctx, f, dir)
	default:
		s.callAssistantTurn(ctx, s.conn, f)
		return s.PushFrame(ctx, f, dir)
	}
}

// callAssistantTurn hands a reply the assistant completed to a provider that
// acts on it (see AssistantTurnProcessor), as the frame carrying it passes.
func (s *StreamService) callAssistantTurn(ctx context.Context, provider any, f frames.Frame) {
	turn, ok := f.(*frames.LLMContextAssistantTurnFrame)
	if !ok {
		return
	}
	if p, ok := provider.(AssistantTurnProcessor); ok {
		s.callProvider(func() { p.ProcessAssistantTurn(ctx, turn.Text) })
	}
}

// Cleanup tears down the session and the processor.
func (s *StreamService) Cleanup(ctx context.Context) error {
	s.disconnect(ctx, false)
	s.ttfb.close()
	return s.Base.Cleanup(ctx)
}

// PushFrame pushes a frame on, timing the transcripts on their way out. A
// transcript answering a finalize the provider confirmed is marked as the one
// that closes the utterance, and the transcript that closes it ends the wait the
// VAD started when it reported the speech over. A TranscriptionFinalizedFrame
// ends the wait the same way a finalized transcript does, and closes the span
// holding the text it confirms.
//
// A transcription going downstream is rewritten with the text transforms
// first, so nothing after this service sees the text as heard.
func (s *StreamService) PushFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if dir == processor.Downstream {
		if err := s.transformTranscription(ctx, f); err != nil {
			return err
		}
	}
	switch fr := f.(type) {
	case *frames.TranscriptionFrame:
		if !s.pushingMoreRuns() && s.takeFinalizePending() {
			fr.Finalized = true
		}
		// Opened before the push so that the metrics frame the timing raises,
		// which is pushed from inside this call, finds its span already open.
		s.tracer.open()
		s.ttfb.transcript(ctx, fr.Finalized)
		err := s.Base.PushFrame(ctx, f, dir)
		s.tracer.record(fr)
		return err
	case *frames.TranscriptionFinalizedFrame:
		// The service has confirmed nothing more is coming, so the wait for the
		// final transcript ends here.
		s.ttfb.reportNow(ctx)
		err := s.Base.PushFrame(ctx, f, dir)
		s.tracer.finalized()
		return err
	case *frames.MetricsFrame:
		err := s.Base.PushFrame(ctx, f, dir)
		recordMetrics(ctx, s.Base.Base, s.tracer, fr)
		return err
	default:
		return s.Base.PushFrame(ctx, f, dir)
	}
}

// awaitsIO reports whether the provider's waits let go of the session's loop
// on their own (see IOAwaiter).
func (s *StreamService) awaitsIO() bool {
	a, ok := s.conn.(IOAwaiter)
	return ok && a.AwaitsIO()
}

// callProvider runs fn, a call into the provider: on the loop for a provider
// whose waits let go of it on their own (see IOAwaiter), and off it, through
// tasks.Await, for one that blocks.
func (s *StreamService) callProvider(fn func()) {
	if s.awaitsIO() {
		fn()
		return
	}
	tasks.Await(fn)
}

// ClassifyError asks the provider what one of its own failures means, so a
// failure signaled in the provider's protocol rather than an HTTP status still
// costs the service its usability when that is what it means. A provider that
// says nothing leaves the shared classification to decide.
func (s *StreamService) ClassifyError(err error) errclass.Category {
	classifier, ok := s.conn.(ErrorClassifier)
	if !ok {
		return errclass.Unset
	}
	return classifier.ClassifyError(err)
}

// ServiceMetadataFrame implements service.MetadataDescriber, describing this
// transcriber to the rest of the pipeline, enriched from the Connector when it
// implements Describer.
func (s *StreamService) ServiceMetadataFrame() frames.ServiceMetadata {
	mf := frames.NewSTTMetadataFrame(s.Name(), 0)
	var m Metadata
	if d, ok := s.conn.(Describer); ok {
		m = d.Metadata()
		mf.UserTurnStrategies = m.UserTurnStrategies
	}
	mf.TTFSP99Latency = m.ttfs(s.Name())
	return mf
}

// connect opens the session and starts the read loop that owns it from here on.
// The loop outlives any one session: when the session drops it opens another,
// which is why the loop context is separate from the session's.
//
// A session that fails to open is reported, and the read loop starts all the
// same: it is what retries, so a failed dial is recovered from the way a dropped
// session is, with the same backoff and the same limit on attempts.
//
// The read loop is the service's receive task. It runs on the session's loop,
// and lets go of it while it waits on the provider (see callProvider).
func (s *StreamService) connect(ctx context.Context) {
	// The session outlives the call that opens it, so it is not tied to a
	// context that ends with that call: the one a settings update reopens it
	// under is the frame's, which the next interruption cancels.
	readCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	s.ws.Connect()
	s.mu.Lock()
	s.readCancel = cancel
	s.receiving = true
	s.mu.Unlock()
	if err := s.ConnectWebsocket(readCtx); err != nil {
		var opts []processor.ErrorOption
		if errors.Is(err, ErrPermanent) {
			opts = append(opts, processor.ForceTreatAsPermanent())
		}
		s.PushError(readCtx, "stt: unable to connect", err, opts...)
	}
	s.startKeepalive(readCtx)
	task := s.CreateTask(readCtx, "receive", func(ctx context.Context) {
		// The session opened above reads under readCtx, which a cancel of this
		// task alone does not end. A read cannot be interrupted from outside,
		// so the cancel ends readCtx, and the read with it. A session the loop
		// reopens reads under this task's context already.
		defer context.AfterFunc(ctx, cancel)()
		s.ws.ReceiveTaskHandler(ctx, s.reportConnectionError)
	})
	s.mu.Lock()
	s.receiveTask = task
	s.mu.Unlock()
}

// disconnect closes the session. stopping says the pipeline is ending
// gracefully, which is when a provider that asks for it is told the audio is
// over (see Stopper); a cancel or a bare teardown closes without that.
//
// The order is what lets a message the provider writes as the session closes
// reach the server. The read loop stops handing results on first, as a receive
// task is stopped, but its read is left pending: the session is closed while the
// connection is still up, and only then is the read loop ended. Ending the read
// first would drop the connection under the read, and with it whatever the
// session meant to send as it closed.
func (s *StreamService) disconnect(ctx context.Context, stopping bool) {
	// Marking the disconnect deliberate first is what tells the read loop that
	// the session ending is the shutdown it asked for, not one to reconnect.
	s.ws.Disconnect()
	s.mu.Lock()
	cancel := s.readCancel
	s.readCancel = nil
	stream := s.stream
	s.mu.Unlock()
	if cancel == nil {
		return
	}
	if st, ok := stream.(Stopper); ok && stopping {
		var err error
		s.callProvider(func() { err = st.Stop() })
		if err != nil {
			slog.Debug("telling the transcription session the audio is over failed",
				"service", s.Name(), "err", err)
		}
	}
	// Asked for while the read loop is still alive, since what the provider
	// answers with reaches the pipeline through it. Canceling first would tear
	// the reader down before the answer arrived.
	s.drainSession()
	s.stopKeepalive()
	s.mu.Lock()
	s.receiving = false
	s.mu.Unlock()
	_ = s.DisconnectWebsocket(ctx)
	cancel()
	s.mu.Lock()
	task := s.receiveTask
	s.receiveTask = nil
	s.mu.Unlock()
	_ = s.CancelTask(context.WithoutCancel(ctx), task, 0)
	// A session the read loop opened while this one was closing, as a reconnect
	// it was partway through, is closed too.
	_ = s.DisconnectWebsocket(ctx)
}

// drainSession tells a provider that answers the end of a session that it is
// ending, and gives the read loop the window the provider asked for to deliver
// what comes back. It returns as soon as the loop ends on its own, which is what
// the provider closing the socket looks like from here. Nothing it starts
// outlives the window: the read loop is ended and waited for by disconnect,
// before a reopen starts another.
func (s *StreamService) drainSession() {
	s.mu.Lock()
	stream := s.stream
	task := s.receiveTask
	s.mu.Unlock()
	d, ok := stream.(Drainer)
	if !ok || task == nil {
		return
	}
	var (
		window time.Duration
		err    error
	)
	s.callProvider(func() { window, err = d.Drain() })
	if err != nil {
		slog.Debug("asking the transcription session to finish failed",
			"service", s.Name(), "err", err)
		return
	}
	if window <= 0 {
		return
	}
	// Shielded: the window running out leaves the read loop to disconnect,
	// which ends it. Woken a turn after the loop ends, as a wait on a shielded
	// task is.
	if tasks.Wait(context.Background(), window, task) {
		return
	}
	if r, ok := stream.(DrainTimeoutReporter); ok {
		s.callProvider(r.DrainTimedOut)
		return
	}
	slog.Debug("the transcription session did not finish within its drain window",
		"service", s.Name(), "window", window)
}

// ConnectWebsocket opens a transcription session. The read loop calls it for
// every reconnect, so it replaces whatever session was there before.
func (s *StreamService) ConnectWebsocket(ctx context.Context) error {
	// The provider dials with the options it was given, so failed handshakes
	// hold back the next ones wherever it dials from.
	sessionCtx, cancel := context.WithCancel(wsservice.WithConnectGate(ctx, s.ws, s.reportConnectionError))
	// Held across the dial: the provider reads its settings to build the
	// session, and a session opened from settings changing underneath it would
	// be neither the old configuration nor the new one.
	var (
		stream Stream
		err    error
	)
	//
	// A provider called on the loop reads its settings and dials in one step no
	// update can come between, and must not hold the lock across the dial,
	// which lets go of the loop.
	if s.awaitsIO() {
		stream, err = s.conn.Connect(sessionCtx, s.sendRate)
	} else {
		tasks.Await(func() {
			s.set.hold(func() { stream, err = s.conn.Connect(sessionCtx, s.sendRate) })
		})
	}
	if err != nil {
		cancel()
		return err
	}
	if stream == nil {
		cancel()
		return errNoSession
	}
	s.mu.Lock()
	s.stream = stream
	s.sessionCancel = cancel
	s.mu.Unlock()
	// The base holds the session's connection, and aborts the one it replaces
	// if that is still open.
	var conn wsservice.Connection
	if ws, ok := stream.(WebsocketStream); ok {
		conn = ws.Websocket()
	}
	s.ws.SetWebsocket(conn)
	s.startTurnWatchdog(ctx)
	return nil
}

// WebsocketDisconnecter is an optional interface a Connector implements to be
// told of every disconnect. The service calls DisconnectWebsocket at the end of
// each of its own, after the session (if there was one) is closed, including
// the disconnect ahead of each redial, so a provider can do there what belongs
// at the end of any disconnect, firing service.EventDisconnected say.
type WebsocketDisconnecter interface {
	DisconnectWebsocket(ctx context.Context)
}

// DisconnectWebsocket closes the current transcription session, if there is one.
// The session is closed before its context ends, so whatever it sends as it
// closes goes out on a connection that is still up. A session that has already
// dropped cannot be closed cleanly, and that says nothing about whether the next
// one will open, so the failure is logged rather than failing the reconnect
// attempt that is about to redial.
func (s *StreamService) DisconnectWebsocket(ctx context.Context) error {
	s.stopTurnWatchdog()
	s.mu.Lock()
	stream := s.stream
	cancel := s.sessionCancel
	s.stream = nil
	s.sessionCancel = nil
	s.mu.Unlock()
	if stream != nil {
		var err error
		s.callProvider(func() { err = stream.Close() })
		if err != nil {
			slog.Debug("closing the transcription session failed", "service", s.Name(), "err", err)
		}
		// What the session submitted and no report has counted yet is still
		// the call's usage, reported once the pipeline stops.
		if r, ok := stream.(AudioUsageReporter); ok {
			s.mu.Lock()
			s.audioBytes += r.TakeAudioUsage()
			s.mu.Unlock()
		}
	}
	// Cleared after the session's own close, which closes its connection
	// gracefully; a connection that close left open is aborted here.
	s.ws.SetWebsocket(nil)
	if cancel != nil {
		cancel()
	}
	if d, ok := s.conn.(WebsocketDisconnecter); ok {
		d.DisconnectWebsocket(ctx)
	}
	return nil
}

// ReceiveMessages reads results until the session ends, pushing each one
// downstream. It returns the failure that ended the session, leaving the read
// loop to decide whether to open another.
func (s *StreamService) ReceiveMessages(ctx context.Context) error {
	s.mu.Lock()
	stream := s.stream
	s.mu.Unlock()
	if stream == nil {
		return errNoSession
	}
	for {
		var (
			results []Result
			err     error
		)
		s.callProvider(func() { results, err = stream.Recv() })
		if err != nil {
			if ender, ok := stream.(SessionEnder); ok && !s.ws.Disconnecting() {
				var ended []Result
				s.callProvider(func() { ended = ender.EndSession() })
				for _, r := range ended {
					_ = s.emit(ctx, r)
				}
			}
			return err
		}
		if !s.isReceiving() {
			// The session is being closed. The read carries on, so the close
			// completes, but what it brings in is not handed on.
			continue
		}
		for _, r := range results {
			// A transcript that cannot be pushed, a text transform failing on
			// it say, ends the read the way a message that cannot be read
			// does.
			if err := s.emit(ctx, r); err != nil {
				return err
			}
		}
	}
}

// isReceiving reports whether the read loop hands what it reads on, which it
// stops doing once the session is being closed.
func (s *StreamService) isReceiving() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.receiving
}

// Connected reports whether there is a session to transcribe on.
func (s *StreamService) Connected() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stream != nil
}

// Muted reports whether the service is muted, and so leaves the audio it is
// given untranscribed.
func (s *StreamService) Muted() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.muted
}

// setMuted applies an STTMuteFrame. The audio arriving while muted is dropped,
// so the audio after the unmute must not start with the end of the audio before
// it: the resampler starts afresh.
func (s *StreamService) setMuted(mute bool) {
	s.mu.Lock()
	s.muted = mute
	s.mu.Unlock()
	if mute {
		if s.sendResampler != nil {
			s.sendResampler.Clear()
		}
		slog.Debug("stt service muted", "service", s.Name())
	} else {
		slog.Debug("stt service unmuted", "service", s.Name())
	}
}

// sendAudio hands a chunk to the provider.
//
// Audio arriving while the session is being replaced is held, and goes through
// here again once the new one is up. Otherwise the chunk is dropped while the
// service is muted, and when it can no longer do its job: one that cannot
// transcribe anything would drop the chunk anyway, and one that connects on
// demand would attempt a handshake per chunk to do it. A chunk that is sent is
// resampled to the rate the provider is sent audio at, and attributes the
// transcripts after it to userID. It fails, sending nothing, when the chunk
// cannot be resampled.
func (s *StreamService) sendAudio(audio []byte, rate int, userID string) error {
	s.mu.Lock()
	if s.reopening {
		s.held = append(s.held, heldAudio{audio: audio, rate: rate, userID: userID})
		s.mu.Unlock()
		return nil
	}
	muted := s.muted
	s.mu.Unlock()
	if muted {
		return nil
	}
	if !s.Usable() {
		return nil
	}
	s.mu.Lock()
	s.userID = userID
	s.mu.Unlock()
	if len(audio) == 0 {
		// Nothing to transcribe. Reported, since a transport handing over
		// empty frames is one whose audio is not reaching the service.
		slog.Warn("empty audio frame received", "service", s.Name())
		return nil
	}
	resampled, err := s.resampleAudio(audio, rate)
	if err != nil {
		return err
	}
	if resampled == nil {
		// The audio could not be brought to the provider's rate and was dropped.
		return nil
	}
	s.send(resampled)
	return nil
}

// resampleAudio returns a chunk of input audio at rate as audio at the rate the
// provider is sent audio at. The audio is resampled as one stream, so a chunk
// carries on from the one before it; audio at another rate than the last
// chunk's starts a new stream. Audio whose rate is not known is sent as it is.
// Audio no resampler can be built for is dropped, and nil returned for it.
// Audio that is not a whole number of samples fails with
// resample.ErrPartialFrame.
func (s *StreamService) resampleAudio(audio []byte, rate int) ([]byte, error) {
	if rate <= 0 || s.sendRate <= 0 || rate == s.sendRate {
		return audio, nil
	}
	if s.sendResampler == nil || s.resampleFrom != rate {
		r, err := resample.New(rate, s.sendRate, 1)
		if err != nil {
			slog.Warn("cannot resample the input audio to the rate the provider takes, dropping it",
				"service", s.Name(), "from", rate, "to", s.sendRate, "err", err)
			return nil, nil
		}
		s.sendResampler, s.resampleFrom = r, rate
	}
	return s.sendResampler.Process(audio)
}

// Connector is the provider's Connector the service was built with, for a
// provider package that offers calls of its own on the service it built.
func (s *StreamService) Connector() Connector { return s.conn }

// transcriptUserID is the user the transcripts emitted now are attributed to.
func (s *StreamService) transcriptUserID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.userID
}

// reportConnectionError puts a lost provider connection on the pipeline. It is
// not fatal: the call continues, and the application decides what losing
// transcription for part of it means.
func (s *StreamService) reportConnectionError(
	ctx context.Context, ef *frames.ErrorFrame, forceTreatAsPermanent bool,
) {
	// A session the provider says cannot be opened is not retried.
	permanent := forceTreatAsPermanent || errors.Is(ef.Err, ErrPermanent)
	s.ReportConnectionError(ctx, ef, permanent)
}

// EmitSTTUsageMetrics reports the audio submitted since the last report as
// usage, and adds it to the transcription span open for it. Streaming providers
// bill for every second of audio a session carries, silence included, and the
// service reports it once per billing event: ahead of each final transcript,
// and a last time when the pipeline stops, for the audio no transcript
// reported. It does nothing when there is no audio to report.
func (s *StreamService) EmitSTTUsageMetrics(ctx context.Context) {
	s.mu.Lock()
	pending := s.audioBytes
	if r, ok := s.stream.(AudioUsageReporter); ok {
		pending += r.TakeAudioUsage()
	}
	s.audioBytes = 0
	s.mu.Unlock()
	audio := pcmDuration(pending, s.sendRate)
	if audio == 0 {
		return
	}
	usage := frames.STTUsage{AudioSeconds: audio.Seconds()}
	s.StartSTTUsageMetrics(ctx, usage)
	s.tracer.addUsage(usage)
}

// updateSettings merges an update into the provider's own settings and lets it
// act on what changed, reopening the session when the provider says the change
// cannot take effect on the one already running.
//
// The reopen is taken after the merge has released its lock, or it would
// deadlock against the dial it goes on to make.
//
// It fails when audio held across the reopen cannot be sent to the new session.
func (s *StreamService) updateSettings(ctx context.Context, f *frames.STTUpdateSettingsFrame) error {
	reopen, err := s.set.apply(ctx, f)
	if err != nil {
		s.PushError(ctx, "stt: settings update", err)
		return nil
	}
	if reopen {
		return s.requestReopen(ctx)
	}
	return nil
}

// requestReopen replaces the session now, or as soon as the user has finished
// speaking. Reopening mid-sentence would drop what is being said, and the words
// lost are exactly the ones the change was meant to transcribe better. It fails
// as reopen does.
func (s *StreamService) requestReopen(ctx context.Context) error {
	s.mu.Lock()
	can := s.canReopen
	if !can {
		s.needReopen = true
	}
	s.mu.Unlock()
	if can {
		return s.reopen(ctx)
	}
	return nil
}

// handleVADUserStoppedSpeaking passes the frame on, then asks the provider to
// finalize, so the transcript answering it cannot overtake the frame.
func (s *StreamService) handleVADUserStoppedSpeaking(
	ctx context.Context, f *frames.VADUserStoppedSpeakingFrame, dir processor.Direction,
) error {
	s.ttfb.speechEnded(ctx, f)
	if err := s.PushFrame(ctx, f, dir); err != nil {
		return err
	}
	s.finalize()
	return nil
}

// handleUserStoppedSpeaking runs a reopen deferred while the user spoke, passes
// the end of the turn on, then closes the segment no finalized transcript
// closed.
func (s *StreamService) handleUserStoppedSpeaking(
	ctx context.Context, f *frames.UserStoppedSpeakingFrame, dir processor.Direction,
) error {
	if err := s.reopenIfDeferred(ctx); err != nil {
		return err
	}
	if err := s.PushFrame(ctx, f, dir); err != nil {
		return err
	}
	s.tracer.userTurnEnded(ctx, s.ttfb)
	return nil
}

// reopenIfDeferred runs a reopen that waited for the user to stop speaking. It
// fails as reopen does.
func (s *StreamService) reopenIfDeferred(ctx context.Context) error {
	s.mu.Lock()
	s.canReopen = true
	deferred := s.needReopen
	s.mu.Unlock()
	if deferred {
		return s.reopen(ctx)
	}
	return nil
}

// reopen replaces the session with one carrying the new settings, holding the
// audio that arrives in between and sending it on once the new session is up, so
// the words spoken across the gap still reach the provider.
//
// It fails when a held chunk cannot be resampled, leaving the chunks after it
// unsent.
func (s *StreamService) reopen(ctx context.Context) error {
	s.mu.Lock()
	s.held = nil
	s.reopening = true
	s.needReopen = false
	s.mu.Unlock()

	slog.Info("reopening the transcription session", "service", s.Name())
	s.disconnect(ctx, false)
	// A session that fails to open here is reported and retried by the read
	// loop, as on the first connect.
	s.connect(ctx)

	s.mu.Lock()
	s.reopening = false
	held := s.held
	s.held = nil
	s.mu.Unlock()

	for _, h := range held {
		if err := s.sendAudio(h.audio, h.rate, h.userID); err != nil {
			return err
		}
	}
	return nil
}

func (s *StreamService) send(audio []byte) {
	s.mu.Lock()
	if s.reopening {
		// The session is being replaced. Hold the audio rather than send it to
		// one that is going away, or the words spoken across the gap are lost.
		// It is already at the rate the provider is sent audio at.
		s.held = append(s.held, heldAudio{audio: audio, rate: s.sendRate, userID: s.userID})
		s.mu.Unlock()
		return
	}
	stream := s.stream
	// Stamped whether or not there is a session to send on: audio arriving is
	// what says the call is not idle, and a session that opens a moment later
	// has no catching up to do.
	s.lastAudio = time.Now()
	s.lastChunk = pcmDuration(int64(len(audio)), s.sendRate)
	// Audio counts as submitted whether or not a session is there to take it.
	if _, counts := stream.(AudioUsageReporter); !counts {
		s.audioBytes += int64(len(audio))
	}
	s.mu.Unlock()
	if stream == nil {
		if b, ok := s.conn.(AudioBufferer); ok {
			s.callProvider(func() { b.BufferAudio(audio) })
		}
		return
	}
	var err error
	s.callProvider(func() { err = stream.Send(audio) })
	if err != nil {
		// Only this audio is given up on. The next chunk is sent again, and
		// reopening a session that is gone is the read loop's job.
		slog.Warn("sending audio to the transcription session failed",
			"service", s.Name(), "err", err)
		// A provider that reports a failed send has it pushed as an error too.
		if r, ok := stream.(SendErrorReporter); ok {
			s.PushError(context.Background(), r.SendErrorMessage(err), err)
		}
	}
}

// AudioUsageReporter is an optional interface a Stream implements when not every
// chunk it is sent reaches the provider: a Stream that holds the audio back
// until speech starts, say, and submits only the stretches of speech. The audio
// it holds back is not billed, so the Stream counts what it submits and the
// service reports that as usage, rather than every chunk it handed over.
type AudioUsageReporter interface {
	// TakeAudioUsage returns how many bytes of audio, at the rate the session
	// was opened for, the Stream has submitted since it was last called.
	TakeAudioUsage() int64
}

// SendErrorReporter is an optional interface a Stream implements when a failed
// send of audio is to be reported upstream as a non-fatal error, rather than
// only logged. SendErrorMessage is the error's message.
type SendErrorReporter interface {
	SendErrorMessage(err error) string
}

// speechStarted tells the session a new utterance has begun, for a provider that
// carries text from one result to the next and has to be told the utterance it
// was building is over. It is a no-op for a provider that holds nothing between
// utterances, and for a session that is being replaced: the one that takes over
// starts empty anyway.
func (s *StreamService) speechStarted() {
	s.mu.Lock()
	stream := s.stream
	reopening := s.reopening
	s.mu.Unlock()
	if stream == nil || reopening {
		return
	}
	if ss, ok := stream.(SpeechStarter); ok {
		s.callProvider(ss.SpeechStarted)
	}
}

// finalize tells the session the speech has ended, for a provider that flushes
// the transcript for an utterance only when asked. It is a no-op for a provider
// that does its own endpointing, and for a session that is being replaced: what
// the finalize would flush is held audio the new session has not been given yet.
func (s *StreamService) finalize() {
	s.mu.Lock()
	stream := s.stream
	reopening := s.reopening
	s.mu.Unlock()
	if stream == nil || reopening {
		return
	}
	fin, ok := stream.(Finalizer)
	if !ok {
		return
	}
	var err error
	s.callProvider(func() { err = fin.Finalize() })
	if err != nil {
		slog.Debug("stt finalize failed", "service", s.Name(), "err", err)
	}
}

// RequestFinalize records that the provider has been asked to finalize the
// utterance and will confirm it, so the transcript answering it is marked as
// the one that closes the utterance. A provider that confirms its finalizes
// calls it when it sends one, from Finalize or on a signal of its own, and
// then reports the confirmation with Result.FromFinalize. A provider without
// confirmation does not call it, and is left to the TTFB timeout. A request no
// confirmation answers is cleared when the user next starts speaking.
func (s *StreamService) RequestFinalize() {
	s.mu.Lock()
	s.finalizeRequested = true
	s.mu.Unlock()
}

// confirmFinalize takes the provider's word that it flushed what it was asked
// to, which marks the next transcript as the last one for the utterance. When
// the confirmation comes with no text to push and says it confirms the
// transcripts already pushed, it is followed by pushTranscriptionFinalized. A
// confirmation for a finalize that was never asked for says nothing and is
// ignored.
func (s *StreamService) confirmFinalize() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.finalizeRequested {
		s.finalizePending = true
		s.finalizeRequested = false
	}
}

// takeFinalizePending reports whether a confirmed finalize is waiting for the
// transcript it belongs to, and clears it so it marks only that one.
func (s *StreamService) takeFinalizePending() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	pending := s.finalizePending
	s.finalizePending = false
	return pending
}

// pushTranscriptionFinalized pushes a confirmed finalization that has no
// transcript to carry it.
//
// A provider's own endpointing can deliver the last of the text before the
// service asks it to finalize, so its confirmation arrives empty. It is called
// after confirmFinalize in that case, for a result the provider marks with
// PushFinalized: the transcripts already pushed are
// confirmed with a TranscriptionFinalizedFrame, which the pipeline treats as it
// does a finalized transcript.
//
// It only has effect while a confirmed finalization is waiting for a
// transcript, so a confirmation that arrives after the user started speaking
// again finalizes nothing.
func (s *StreamService) pushTranscriptionFinalized(ctx context.Context) {
	if !s.takeFinalizePending() {
		return
	}
	f := frames.NewTranscriptionFinalizedFrame(s.transcriptUserID(), frames.NowTimestamp())
	_ = s.PushFrame(ctx, f, processor.Downstream)
}

// startKeepalive replaces the running keepalive task, if any, with one for the
// connection just opened. It runs across the sessions the read loop reopens,
// and does nothing when the provider asked for none.
func (s *StreamService) startKeepalive(ctx context.Context) {
	if s.keepalive.Timeout <= 0 {
		return
	}
	s.stopKeepalive()
	s.mu.Lock()
	s.lastAudio = time.Now()
	s.mu.Unlock()
	task := s.CreateTask(ctx, "keepalive", s.keepaliveTaskHandler)
	s.mu.Lock()
	s.keepaliveTask = task
	s.mu.Unlock()
}

// stopKeepalive cancels the running keepalive task and waits for it.
func (s *StreamService) stopKeepalive() {
	s.mu.Lock()
	task := s.keepaliveTask
	s.keepaliveTask = nil
	s.mu.Unlock()
	if task == nil {
		return
	}
	_ = s.CancelTask(context.Background(), task, processor.DefaultCancelTaskTimeout)
}

// keepaliveTaskHandler submits silence to a session that has carried no audio
// for long enough that the provider might close it. A failed send is logged and
// the task keeps going, so the next keepalive goes out on schedule.
func (s *StreamService) keepaliveTaskHandler(ctx context.Context) {
	for {
		if tasks.Sleep(ctx, s.keepalive.Interval) != nil {
			return
		}
		if !s.Connected() {
			continue
		}
		s.mu.Lock()
		idle := time.Since(s.lastAudio)
		s.mu.Unlock()
		if idle < s.keepalive.Timeout {
			continue
		}
		if err := s.sendKeepalive(); err != nil {
			slog.Warn("keeping the transcription session alive failed",
				"service", s.Name(), "err", err)
			continue
		}
		s.mu.Lock()
		s.lastAudio = time.Now()
		s.mu.Unlock()
	}
}

// sendKeepalive submits one stretch of silence on the current session.
func (s *StreamService) sendKeepalive() error {
	s.mu.Lock()
	stream := s.stream
	rate := s.sendRate
	s.mu.Unlock()
	if stream == nil {
		return errNoSession
	}

	// 16-bit mono silence, which is what every provider is fed.
	silence := make([]byte, int(float64(rate)*keepaliveSilence.Seconds())*2)

	var err error
	if ks, ok := stream.(KeepaliveSender); ok {
		// The provider swapped the silence for something of its own, so there
		// is no audio to bill for.
		s.callProvider(func() { err = ks.SendKeepalive(silence) })
		return err
	}
	s.callProvider(func() { err = stream.Send(silence) })
	if err != nil {
		return err
	}
	// Silence submitted as audio is audio the provider bills for.
	s.mu.Lock()
	s.audioBytes += int64(len(silence))
	s.mu.Unlock()
	return nil
}

// startTurnWatchdog replaces the running watchdog task, if any, with one for
// the session just opened. It does nothing when the provider asked for none.
func (s *StreamService) startTurnWatchdog(ctx context.Context) {
	if !s.watchdogWanted {
		return
	}
	s.stopTurnWatchdog()
	task := s.CreateTask(ctx, "turn_watchdog", s.turnWatchdogTaskHandler)
	s.mu.Lock()
	s.watchdogTask = task
	s.mu.Unlock()
}

// stopTurnWatchdog cancels the running watchdog task and waits for it.
func (s *StreamService) stopTurnWatchdog() {
	s.mu.Lock()
	task := s.watchdogTask
	s.watchdogTask = nil
	s.mu.Unlock()
	if task == nil {
		return
	}
	_ = s.CancelTask(context.Background(), task, processor.DefaultCancelTaskTimeout)
}

// turnWatchdogLoop submits silence when the audio stops arriving in the middle
// of a turn the provider reported. Such a provider decides the end of a turn
// from the audio it is fed, so a gap leaves the turn open with nothing coming;
// the silence stands in for the audio that stopped and lets the provider reach
// its own conclusion.
//
// Nothing is submitted outside a turn: an idle session with no turn open has
// nothing stalled, and holding one open is the keepalive's business.
func (s *StreamService) turnWatchdogTaskHandler(ctx context.Context) {
	for {
		if tasks.Sleep(ctx, s.watchdog.Interval) != nil {
			return
		}
		if !s.Connected() {
			continue
		}
		s.mu.Lock()
		speaking := s.speaking
		last := s.lastAudio
		threshold := max(2*s.lastChunk, *s.watchdog.MinTimeout)
		s.mu.Unlock()
		if !speaking || last.IsZero() {
			continue
		}
		gap := time.Since(last)
		if gap <= threshold {
			continue
		}
		slog.Warn("no audio for a turn the provider is still listening to, "+
			"submitting silence so the turn can end", "service", s.Name(), "gap", gap)
		// As long as the gap itself, so the provider hears the pause that
		// actually happened rather than a fixed stretch of it.
		if err := s.sendSilence(gap); err != nil {
			slog.Warn("submitting silence to the transcription session failed",
				"service", s.Name(), "err", err)
			return
		}
	}
}

// sendSilence submits d of 16-bit mono silence on the current session, through
// the same path the call's own audio takes so it is billed for the same way.
func (s *StreamService) sendSilence(d time.Duration) error {
	s.mu.Lock()
	rate := s.sendRate
	stream := s.stream
	s.mu.Unlock()
	if stream == nil {
		return errNoSession
	}
	samples := int(d.Seconds() * float64(rate))
	if samples <= 0 {
		return nil
	}
	s.send(make([]byte, samples*2))
	return nil
}

// emit turns one provider result into the frames it stands for: the speech
// boundary it reports and the text it carries.
//
// The two are ordered around each other. A proposed start goes out ahead of the
// text, because resolving it broadcasts an interruption and that has to preempt
// what is already queued. A proposed stop goes out behind it, because the
// strategy resolving it closes the turn on the transcript and needs that text in
// hand; the proposal is a control frame, so it keeps the order it was sent in.
//
// It fails when the text cannot be pushed, leaving the rest of the result
// unsent.
func (s *StreamService) emit(ctx context.Context, r Result) error {
	if r.Speech == SpeechStarted {
		s.emitSpeech(ctx, r)
	}
	if err := s.emitEagerEndOfTurn(ctx, r); err != nil {
		return err
	}
	if err := s.emitTranscript(ctx, r); err != nil {
		return err
	}
	if r.Speech == SpeechStopped {
		s.emitSpeech(ctx, r)
	}
	return nil
}

// emitEagerEndOfTurn reports a prediction the provider made about the turn
// ending, or withdraws one.
//
// Both are inert unless the service was configured for eager end of turn, so a
// connector can report what its protocol says without guarding each call: a
// provider that predicts is not the same as a pipeline that wants the prediction
// answered.
//
// At most one prediction is outstanding at a time, so neither frame names which
// one it means.
func (s *StreamService) emitEagerEndOfTurn(ctx context.Context, r Result) error {
	if !s.eagerEndOfTurn {
		return nil
	}
	switch {
	case r.EagerEndOfTurn:
		s.eagerPending = true
		slog.DebugContext(ctx, "eager end of turn", "service", s.Name(), "text", r.Text)
		speaker := s.Speaker(r.Speaker)
		text := s.formatSpeaker(r, speaker)
		f := frames.NewEagerTranscriptionFrame(text, s.transcriptUserID(), frames.NowTimestamp())
		f.Language = r.Language
		f.Result = r.Raw
		f.Speaker = speaker
		return s.PushFrame(ctx, f, processor.Downstream)
	case r.EagerEndOfTurnWithdrawn:
		if !s.eagerPending {
			return nil
		}
		s.eagerPending = false
		slog.DebugContext(ctx, "eager end of turn withdrawn", "service", s.Name())
		_ = s.PushFrame(ctx, frames.NewUserTurnResponseCancelFrame(), processor.Downstream)
	case r.Final && r.EndOfTurn, r.Speech == SpeechStopped:
		// The turn ended, so the prediction is resolved without being
		// withdrawn: whatever was generated from it is settled by what closed
		// the turn rather than by anything here. A turn ends with its committed
		// transcript, and also with the provider reporting the speech over
		// without committing one, as for a turn its connection cut short or
		// one whose words fell below a confidence floor.
		s.eagerPending = false
	}
	return nil
}

// EagerEndOfTurnEnabled reports whether predicted ends of turn are answered
// ahead of committed ones.
func (s *StreamService) EagerEndOfTurnEnabled() bool { return s.eagerEndOfTurn }

// EagerEndOfTurnPending reports whether a prediction is awaiting a committed end
// of turn.
func (s *StreamService) EagerEndOfTurnPending() bool { return s.eagerPending }

// emitTranscript pushes the text a result carries, and settles the finalize it
// answers.
func (s *StreamService) emitTranscript(ctx context.Context, r Result) error {
	// A predicted end of turn carries the text it predicts on, which is the
	// prediction's, not a transcript: it goes out as the eager frame, when eager
	// end of turn is on, and as nothing otherwise.
	if r.EagerEndOfTurn {
		return nil
	}
	// Taken before the text is, since a provider with nothing left to say still
	// answers the finalize it was asked for, and that answer is what says the
	// transcript already sent closed the utterance.
	answered := r.Final && r.FromFinalize
	if answered {
		s.confirmFinalize()
	}
	if r.Text == "" && (!r.Final || !r.KeepEmpty) {
		if r.PushFinalized {
			// The provider's own endpointing already sent the transcript as a
			// final result, before it was asked to finalize, so the confirmation
			// has no text to mark as finalized. It is pushed on its own: that
			// finalizes those transcripts for the pipeline and reports the TTFB.
			s.pushTranscriptionFinalized(ctx)
		}
		return nil
	}
	ts := s.transcriptTimestamp(r)
	speaker := s.Speaker(r.Speaker)
	text := s.formatSpeaker(r, speaker)
	if !r.Final {
		f := frames.NewInterimTranscriptionFrame(text, s.transcriptUserID(), ts)
		f.Language = r.Language
		f.Result = r.Raw
		f.Speaker = speaker
		return s.PushFrame(ctx, f, processor.Downstream)
	}
	f := frames.NewTranscriptionFrame(text, s.transcriptUserID(), ts)
	f.Finalized = r.EndOfTurn
	f.Language = r.Language
	f.Result = r.Raw
	f.Speaker = speaker
	// A final transcript is the billing event: the audio since the last one is
	// reported ahead of it, so the span the transcript closes carries it.
	s.EmitSTTUsageMetrics(ctx)
	s.setMoreRuns(r.MoreRuns)
	err := s.PushFrame(ctx, f, processor.Downstream)
	s.setMoreRuns(false)
	return err
}

// transcriptTimestamp is the timestamp of a result's transcript: now, or for a
// speaker run the one the runs of its result share.
func (s *StreamService) transcriptTimestamp(r Result) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	ts := s.runTimestamp
	if ts == "" {
		ts = frames.NowTimestamp()
	}
	if r.Final && r.MoreRuns {
		s.runTimestamp = ts
	} else {
		s.runTimestamp = ""
	}
	return ts
}

// setMoreRuns records whether the transcript being pushed has more runs of
// its result to follow.
func (s *StreamService) setMoreRuns(more bool) {
	s.mu.Lock()
	s.moreRuns = more
	s.mu.Unlock()
}

// pushingMoreRuns reports whether the transcript being pushed has more runs of
// its result to follow.
func (s *StreamService) pushingMoreRuns() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.moreRuns
}

// emitSpeech broadcasts the speech boundary a provider reported, as a proposal
// rather than as the turn itself.
//
// The provider heard where the speech begins and ends; whether that is where the
// turn begins and ends is the pipeline's to decide, and so is whether the bot is
// barged in on. The turn strategies this service recommends through its metadata
// resolve the proposal, and they carry the interruption setting the service was
// configured with.
//
// The frames go out in pairs and only on a change: a provider repeating itself,
// or reporting a stop for speech that never started here, must not leave the
// pipeline holding a start that nothing closes.
//
// They are broadcast rather than pushed downstream because a turn beginning
// concerns both directions, and the barge-in that follows from it has to reach
// the output to stop the bot as well as the aggregator to open the turn.
func (s *StreamService) emitSpeech(ctx context.Context, r Result) {
	switch r.Speech {
	case SpeechStarted:
		s.mu.Lock()
		already := s.speaking
		s.speaking = true
		s.mu.Unlock()
		if already {
			return
		}
		_ = s.BroadcastFrame(ctx, func() frames.Frame { return frames.NewProposedUserStartedSpeakingFrame() })
	case SpeechStopped:
		s.mu.Lock()
		speaking := s.speaking
		s.speaking = false
		s.mu.Unlock()
		if !speaking {
			return
		}
		_ = s.BroadcastFrame(ctx, func() frames.Frame { return frames.NewProposedUserStoppedSpeakingFrame() })
	case SpeechUnknown:
		// The provider leaves speech detection to the pipeline.
	}
}

// ProposeSpeech proposes a speech boundary the provider learned of outside its
// results, as a result carrying only that boundary would: the pipeline's own
// VAD hearing the user start, for a provider that opens its turns on it. Like
// one from a result it goes out only on a change, so the provider's results
// reporting the same boundary later propose nothing more. It runs on the
// session's loop.
func (s *StreamService) ProposeSpeech(ctx context.Context, state SpeechState) {
	s.emitSpeech(ctx, Result{Speech: state})
}

// pcmDuration is how long n bytes of 16-bit mono PCM play for at sampleRate.
func pcmDuration(n int64, sampleRate int) time.Duration {
	if n <= 0 || sampleRate <= 0 {
		return 0
	}
	return time.Duration(n) * time.Second / time.Duration(2*sampleRate)
}

// CanGenerateMetrics reports that this service times transcription and reports
// the result, so the pipeline counts it when it collects the processors that
// report metrics.
func (s *StreamService) CanGenerateMetrics() bool { return true }
