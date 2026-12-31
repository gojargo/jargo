package stt

import (
	"context"
	"iter"
	"log/slog"
	"sync"
	"time"

	"github.com/gojargo/jargo/audio"
	"github.com/gojargo/jargo/audio/resample"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/telemetry/tracing"
)

// Transcriber turns a complete audio segment into text. The audio is a WAV file
// of 16-bit mono PCM at sampleRate, or the PCM alone for a Transcriber that
// says it wants no WAV segments (see WAVSegmentWanter).
type Transcriber interface {
	Transcribe(ctx context.Context, audio []byte, sampleRate int) (string, error)
}

// LanguageTranscriber is an optional interface a Transcriber implements when it
// knows the language of what it transcribed. The service transcribes through
// TranscribeLanguage instead of Transcribe, and labels the transcript with the
// language it returns: a BCP-47 tag, or "" for none.
type LanguageTranscriber interface {
	TranscribeLanguage(ctx context.Context, audio []byte, sampleRate int) (text, lang string, err error)
}

// SegmentResult is a segment's transcript as a ResultTranscriber returns it.
type SegmentResult struct {
	// Text is the transcript, "" when the segment held no words.
	Text string
	// Language is the transcript's language as a BCP-47 tag, or "" for none.
	Language string
	// Raw is the provider's own result, which the transcript carries as its
	// Result; nil when the provider gives none.
	Raw any
}

// ResultTranscriber is an optional interface a Transcriber implements when its
// provider answers with a result an application may want to read beyond the
// text. The service transcribes through TranscribeResult instead of Transcribe
// or TranscribeLanguage, and the transcript carries the language and the
// result it returns.
type ResultTranscriber interface {
	TranscribeResult(ctx context.Context, audio []byte, sampleRate int) (SegmentResult, error)
}

// SegmentRater is an optional interface a Transcriber implements when its model
// reads one sample rate. SegmentSampleRate is given the rate the service runs at
// and returns the rate the segments are handed over at; each segment is
// resampled to it. A Transcriber that does not implement it is handed segments
// at the service's own rate.
type SegmentRater interface {
	SegmentSampleRate(sampleRate int) int
}

// WAVSegmentWanter is an optional interface a Transcriber implements to say
// whether its segments are handed over as a WAV file. The service wraps every
// segment in one by default, for a provider whose upload takes a WAV file; a
// local model that reads the buffer as raw 16-bit PCM returns false, or it would
// read the WAV header as audio.
type WAVSegmentWanter interface {
	WantsWAVSegments() bool
}

// SegmentRunner transcribes a segment into the frames of its transcript itself,
// for a provider whose result carries more than text: one frame per speaker run
// of a diarized transcript, say, or the provider's raw result on the frame. A
// service built with NewSegmentRunner hands each segment, a WAV file of 16-bit
// mono PCM at sampleRate (or the PCM alone, see WAVSegmentWanter), to RunSTT
// and pushes what it yields as it does its own
// transcripts: a TranscriptionFrame per transcript (one per speaker run for a
// diarized one, of which only the last is finalized) and an ErrorFrame for a
// failure, which the service reports, classified, as its own error.
//
// The run builds its frames with the service's help: UserID is who the
// transcripts are attributed to, StartProcessingMetrics and
// StopProcessingMetrics time the provider's request, and DiarizedRuns splits a
// diarized result by speaker. Yielding nothing transcribes nothing.
type SegmentRunner interface {
	RunSTT(ctx context.Context, audio []byte, sampleRate int) iter.Seq[frames.Frame]
}

// DefaultTrailingSilence is how much silence is appended to each segment before
// it is transcribed. A segment ends right where the detector stopped, and models
// tend to drop or garble the final word when the audio ends that abruptly.
const DefaultTrailingSilence = 500 * time.Millisecond

// SegmentService transcribes speech a segment at a time, using the VAD to find
// the segments: it buffers the audio between VADUserStartedSpeakingFrame and
// VADUserStoppedSpeakingFrame and hands each segment to a Transcriber whole. It
// requires voice activity detection in the pipeline; without the VAD frames it
// never transcribes.
//
// The VAD reports the start of speech a little after it began, so while the
// user is not speaking the service keeps the last second of audio, and a
// segment starts with it.
//
// A segment ends right where the VAD stopped, so each one is padded with
// trailing silence before transcription and the model hears the end of speech.
//
// Transcription runs off the audio path. When the VAD stops, the segment is
// queued and one background task transcribes the queued segments in order,
// pushing each transcript as it completes, while audio and other frames keep
// flowing through the service. An EndFrame transcribes what is queued before it
// goes on; a CancelFrame drops it.
type SegmentService struct {
	*service.Base
	// diarization numbers the speakers a provider's diarization told apart and
	// formats what they said.
	diarization
	// textTransforms rewrites each transcript before it is pushed.
	textTransforms
	// audioPassthrough passes the audio on downstream once it is taken in.
	audioPassthrough bool
	// provider is the Transcriber or SegmentRunner the service was built
	// with. The optional interfaces are asked of it.
	provider any
	// tr transcribes a segment to text, nil for a service built with a
	// SegmentRunner.
	tr Transcriber
	// runner transcribes a segment into frames, nil for a service built with
	// a Transcriber.
	runner  SegmentRunner
	cfgRate int
	model   string

	ttfb   *ttfbTracker
	tracer *segmentTracer

	// set applies settings updates to the provider's own store.
	set *providerSettings

	sampleRate int
	// segmentRate is the rate segments are handed to the Transcriber at:
	// sampleRate unless it asks for another through SegmentRater.
	segmentRate int
	// wantsWAV is whether segments are handed over as a WAV file: true unless
	// the Transcriber says otherwise through WAVSegmentWanter.
	wantsWAV bool
	// trailingSilence is how much silence is appended to a segment before it is
	// transcribed. It is settable so a caller can turn the padding off.
	trailingSilence time.Duration

	mu sync.Mutex
	// speech is the audio of the segment being gathered, with the second of
	// audio before it.
	speech *audio.SpeechSegmentBuffer

	// segmentCount numbers the user's speech segments, so a transcript can tell
	// whether its segment is still the latest; transcribingSegment is the number
	// of the one being transcribed.
	segmentCount        int
	transcribingSegment int
	// hasMoreTranscripts is set while a segment's transcript has more frames to
	// come, so the one being pushed is not finalized.
	hasMoreTranscripts bool
	// runSTT is how a segment is transcribed, nil for the Transcriber's own run.
	// See SetRunSTT.
	runSTT RunSTTFunc
	// queue holds the segments waiting to be transcribed, with their numbers,
	// in the order they were cut. queued is set when one is added.
	queue  []queuedSegment
	queued tasks.Event
	// finishing tells the segment task to stop once the queue is empty.
	finishing bool
	// segmentTask transcribes the queued segments, nil when none is running.
	segmentTask *tasks.Task

	// muted records the last STTMuteFrame. Audio received while it is set is
	// dropped.
	muted bool
	// userID is the user the audio last buffered was attributed to, "" when it
	// named nobody. The transcripts the service emits carry it.
	userID string
}

// CurrentSettings is the service's current settings, for code outside the
// service to read, or nil when its provider keeps none. They are still changed
// through an STTUpdateSettingsFrame.
func (s *SegmentService) CurrentSettings() any { return s.set.settings() }

// NewSegment builds a segmented STT service named name driven by tr. A non-zero
// sampleRate overrides the transport's input rate.
func NewSegment(name string, tr Transcriber, sampleRate int, opts ...Option) *SegmentService {
	return newSegment(name, tr, tr, nil, sampleRate, opts)
}

// NewSegmentRunner builds a segmented STT service named name whose segments are
// transcribed by r's RunSTT. A non-zero sampleRate overrides the transport's
// input rate.
func NewSegmentRunner(name string, r SegmentRunner, sampleRate int, opts ...Option) *SegmentService {
	return newSegment(name, r, nil, r, sampleRate, opts)
}

// newSegment builds a segmented STT service for provider, which is tr or
// runner.
func newSegment(
	name string, provider any, tr Transcriber, runner SegmentRunner, sampleRate int, opts []Option,
) *SegmentService {
	s := &SegmentService{
		provider: provider, tr: tr, runner: runner,
		cfgRate: sampleRate, trailingSilence: DefaultTrailingSilence,
		speech: audio.NewSpeechSegmentBuffer(audio.DefaultPreSpeech, nil),
	}
	if d, ok := provider.(Describer); ok {
		s.model = d.Metadata().Model
	}
	s.Base = service.New(name, selfOr(s, opts))
	s.Events().Register(service.EventConnected, false)
	s.Events().Register(service.EventDisconnected, false)
	s.SyncModelNameToMetrics(s.model)
	s.audioPassthrough = !buildOptions(opts).noPassthrough
	s.set = &providerSettings{
		provider: provider, name: s.Name, onModel: s.setModel, onChanged: s.SettingsUpdated,
		call: s.callProvider,
	}
	s.set.nameInitialLanguage()
	s.diarization = diarization{set: s.set, name: s.Name}
	s.ttfb = newTTFBTracker(s.Base.Base)
	s.tracer = newSegmentTracer(s.Base.Base, func() tracing.STTAttributes {
		return tracing.STTAttributes{
			Service:  s.TypeName(),
			Model:    s.modelName(),
			Settings: s.set.traceSettings(),
		}
	})
	// A wait stopped at the last transcript closes the segment at that moment.
	s.ttfb.onStoppedAt = s.tracer.stoppedAt
	return s
}

// Muted reports whether the last STTMuteFrame the service was given muted it.
func (s *SegmentService) Muted() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.muted
}

// SetTrailingSilence sets how much silence is appended to each segment before it
// is transcribed, so the model hears the end of speech and can finish the last
// word. Set it to zero to send the segment exactly as it was cut.
//
// The padding is part of what the provider receives, so it is part of what usage
// is measured on.
func (s *SegmentService) SetTrailingSilence(d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if d < 0 {
		d = 0
	}
	s.trailingSilence = d
}

// SetTTFBTimeout sets how long the service waits after the speech ends for the
// transcript that closes it, before reporting the latency against whatever
// arrived in the meantime. Zero restores DefaultTTFBTimeout.
func (s *SegmentService) SetTTFBTimeout(d time.Duration) { s.ttfb.setTimeout(d) }

// STTService marks this processor as a speech-to-text service. See
// StreamService.STTService.
func (s *SegmentService) STTService() {}

// modelName is the model in force, which labels what this service reports.
func (s *SegmentService) modelName() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.model
}

// setModel relabels what this service reports with the model now in force.
func (s *SegmentService) setModel(model string) {
	s.mu.Lock()
	s.model = model
	s.mu.Unlock()
	s.SyncModelNameToMetrics(model)
}

// handleSettings applies an update meant for this service. One naming another
// service is left untouched and travels on, so the service it was meant for
// gets it.
func (s *SegmentService) handleSettings(
	ctx context.Context, f *frames.STTUpdateSettingsFrame, dir processor.Direction,
) error {
	if !f.TargetsService(s.Self()) {
		return s.PushFrame(ctx, f, dir)
	}
	s.updateSettings(ctx, f)
	return nil
}

// updateSettings merges an update into the provider's own settings and lets it
// act on what changed.
//
// A provider may ask for its session to be replaced, which a streaming service
// does by reopening the connection. There is no session here: each segment is
// transcribed on its own, so the next one simply reads the settings as they now
// stand, and the request is nothing this service has to act on.
func (s *SegmentService) updateSettings(ctx context.Context, f *frames.STTUpdateSettingsFrame) {
	if _, err := s.set.apply(ctx, f); err != nil {
		s.PushError(ctx, "stt: settings update", err)
	}
}

// Setup resolves the rate the service transcribes at. A rate configured on the
// service wins; otherwise it takes the pipeline's input rate, which it knows
// from the moment it is set up rather than when the StartFrame arrives.
func (s *SegmentService) Setup(ctx context.Context, st processor.Setup) error {
	if err := s.Base.Setup(ctx, st); err != nil {
		return err
	}
	s.sampleRate = s.cfgRate
	if s.sampleRate == 0 {
		s.sampleRate = st.AudioInSampleRate
	}
	s.segmentRate = s.sampleRate
	if r, ok := s.provider.(SegmentRater); ok {
		s.segmentRate = r.SegmentSampleRate(s.sampleRate)
	}
	s.wantsWAV = true
	if w, ok := s.provider.(WAVSegmentWanter); ok {
		s.wantsWAV = w.WantsWAVSegments()
	}
	s.mu.Lock()
	s.speech.SetSampleRate(s.sampleRate)
	s.mu.Unlock()
	return nil
}

// ProcessFrame buffers speech audio and queues each completed segment for
// transcription.
func (s *SegmentService) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := s.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	switch fr := f.(type) {
	case *frames.StartFrame:
		s.startSegmentTask(ctx)
		return s.PushFrame(ctx, f, dir)
	case *frames.EndFrame:
		// What was queued is transcribed before the service stops.
		s.stopSegmentTask(ctx, true)
		return s.PushFrame(ctx, f, dir)
	case *frames.CancelFrame:
		s.stopSegmentTask(ctx, false)
		return s.PushFrame(ctx, f, dir)
	case *frames.STTUpdateSettingsFrame:
		return s.handleSettings(ctx, fr, dir)
	case *frames.STTMuteFrame:
		// Consumed here: the mute is addressed to this service, and nothing
		// after it has anything to do with it.
		s.setMuted(fr.Mute)
		return nil
	case frames.InputAudioFrame:
		s.bufferAudio(fr.AudioData().Audio, audioUserID(fr))
		if !s.audioPassthrough {
			return nil
		}
		return s.PushFrame(ctx, f, dir)
	case *frames.VADUserStartedSpeakingFrame:
		s.ttfb.speechStarted()
		s.tracer.speechStarted(fr.SpeechStart())
		s.mu.Lock()
		s.speech.Start()
		s.segmentCount++
		s.mu.Unlock()
		s.providerSpeechStarted()
		return s.PushFrame(ctx, f, dir)
	case *frames.VADUserStoppedSpeakingFrame:
		s.ttfb.speechEnded(ctx, fr)
		if err := s.PushFrame(ctx, f, dir); err != nil {
			return err
		}
		return s.endSegment(ctx)
	case *frames.InterruptionFrame:
		// The utterance being measured is not the one that matters any more.
		s.ttfb.interrupted()
		return s.PushFrame(ctx, f, dir)
	case *frames.UserStoppedSpeakingFrame:
		return s.handleUserStoppedSpeaking(ctx, fr, dir)
	default:
		s.callAssistantTurn(ctx, f)
		return s.PushFrame(ctx, f, dir)
	}
}

// handleUserStoppedSpeaking passes the end of the turn on, then closes the
// segment no finalized transcript closed.
func (s *SegmentService) handleUserStoppedSpeaking(
	ctx context.Context, f *frames.UserStoppedSpeakingFrame, dir processor.Direction,
) error {
	if err := s.PushFrame(ctx, f, dir); err != nil {
		return err
	}
	s.tracer.userTurnEnded(ctx, s.ttfb)
	return nil
}

// setMuted mutes or unmutes the service.
func (s *SegmentService) setMuted(mute bool) {
	s.mu.Lock()
	s.muted = mute
	// Outside a segment, the buffer holds the audio from before speech, which
	// would open the next segment: a turn spoken entirely while muted would
	// still be transcribed. A segment already under way keeps what was said
	// before the mute.
	if mute && !s.speech.Speaking() {
		s.speech.Stop()
	}
	s.mu.Unlock()
	slog.Debug("stt service mute changed", "service", s.Name(), "muted", mute)
}

// providerSpeechStarted lets a provider get ready for the segment the VAD just
// opened (see SpeechStarter).
func (s *SegmentService) providerSpeechStarted() {
	if ss, ok := s.provider.(SpeechStarter); ok {
		s.callProvider(ss.SpeechStarted)
	}
}

// callAssistantTurn hands a reply the assistant completed to a provider that
// acts on it (see AssistantTurnProcessor), as the frame carrying it passes.
func (s *SegmentService) callAssistantTurn(ctx context.Context, f frames.Frame) {
	turn, ok := f.(*frames.LLMContextAssistantTurnFrame)
	if !ok {
		return
	}
	if p, ok := s.provider.(AssistantTurnProcessor); ok {
		s.callProvider(func() { p.ProcessAssistantTurn(ctx, turn.Text) })
	}
}

// bufferAudio adds audio to the segment being gathered. While the user is
// speaking the buffer keeps growing; while they are not, only the last second
// is kept, to cover the delay between the speech starting and the VAD
// reporting it. The transcripts after it are attributed to userID. Audio
// received while the service is muted is dropped.
func (s *SegmentService) bufferAudio(pcm []byte, userID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.muted {
		return
	}
	s.userID = userID
	s.speech.Append(pcm)
}

// endSegment closes the segment the VAD just ended and queues it, padded with
// trailing silence, for the segment task to transcribe. It fails, queueing
// nothing, when the segment cannot be resampled to the rate the model reads.
func (s *SegmentService) endSegment(ctx context.Context) error {
	s.mu.Lock()
	segment := s.speech.Stop()
	// No audio was kept, e.g. the whole turn was spoken while muted. The
	// trailing silence alone is nothing to transcribe, and with no segment
	// queued for this turn, the one before it is still the latest.
	if len(segment) == 0 {
		s.segmentCount--
		s.mu.Unlock()
		return nil
	}
	// A service that can no longer work cannot transcribe this segment. The
	// buffered audio is released above rather than growing for the rest of the
	// session.
	if !s.Usable() {
		s.mu.Unlock()
		return nil
	}
	segment = append(segment, silence(s.trailingSilence, s.sampleRate)...)
	rate := s.sampleRate
	s.mu.Unlock()

	// The padded segment is what the provider receives, so it is what usage is
	// measured on. It is reported before the segment is queued, against the
	// span the transcript it produces will open and close.
	played := pcmDuration(int64(len(segment)), rate)
	usage := frames.STTUsage{AudioSeconds: played.Seconds()}
	s.StartSTTUsageMetrics(ctx, usage)
	s.tracer.addUsage(usage)

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.segmentRate > 0 && s.segmentRate != s.sampleRate {
		// A model that reads one rate is handed the segment at that rate, the
		// whole segment converted at once.
		resampled, err := resample.Resample(segment, s.sampleRate, s.segmentRate, 1)
		if err != nil {
			return err
		}
		segment, rate = resampled, s.segmentRate
	}
	if s.wantsWAV {
		segment = audio.PCMToWAV(segment, rate, 1)
	}
	s.queue = append(s.queue, queuedSegment{audio: segment, rate: rate, number: s.segmentCount})
	s.queued.Set()
	return nil
}

// queuedSegment is a segment waiting to be transcribed, with its sample rate
// and the number of the speech it was cut from.
type queuedSegment struct {
	audio  []byte
	rate   int
	number int
}

// startSegmentTask starts the task that transcribes queued segments, replacing
// any still running.
func (s *SegmentService) startSegmentTask(ctx context.Context) {
	s.stopSegmentTask(ctx, false)
	s.mu.Lock()
	s.finishing = false
	s.mu.Unlock()
	task := s.CreateTask(ctx, "segment", s.segmentTaskHandler)
	s.mu.Lock()
	s.segmentTask = task
	s.mu.Unlock()
}

// stopSegmentTask stops the segment task and waits for it. Draining, the task
// first transcribes every segment already queued; otherwise they are dropped
// and the task is canceled.
func (s *SegmentService) stopSegmentTask(ctx context.Context, drain bool) {
	s.mu.Lock()
	task := s.segmentTask
	s.segmentTask = nil
	s.finishing = true
	if !drain {
		s.queue = nil
	}
	s.mu.Unlock()
	if task == nil {
		return
	}
	s.queued.Set()
	if drain {
		_ = task.Wait(context.WithoutCancel(ctx))
		return
	}
	_ = s.CancelTask(ctx, task, processor.DefaultCancelTaskTimeout)
}

// segmentTaskHandler transcribes queued segments one at a time, in the order
// they were cut, until it is told to finish and the queue is empty.
func (s *SegmentService) segmentTaskHandler(ctx context.Context) {
	t := tasks.Current()
	for {
		s.mu.Lock()
		if len(s.queue) == 0 {
			finishing := s.finishing
			s.mu.Unlock()
			if finishing {
				return
			}
			if !s.queued.Wait(ctx, t) {
				return
			}
			s.queued.Clear()
			continue
		}
		segment := s.queue[0]
		s.queue = s.queue[1:]
		s.transcribingSegment = segment.number
		s.mu.Unlock()
		s.transcribe(ctx, segment.audio, segment.rate)
		if ctx.Err() != nil {
			return
		}
	}
}

// PushFrame pushes a frame on, timing the transcripts on their way out: a
// segment's transcript closes the utterance it was cut from, and ends the wait
// the VAD started when it reported the speech over.
//
// A transcript is marked finalized when its segment is the latest. Once the
// user speaks again, the transcript of an earlier segment covers only the words
// before they resumed, so it is not finalized, the same way a streaming service
// drops a pending finalize when the user starts speaking. When a segment's
// transcript arrives as several diarized TranscriptionFrames (one per speaker
// run), only the last one can be.
//
// The segment's span is opened before the transcript is pushed and written after
// it. Opening first is what lets the metrics frame that the timing raises, which
// is pushed from inside this call, find the span it belongs to already open. A
// TranscriptionFinalizedFrame ends the wait and closes the span the way a
// finalized transcript does.
//
// A transcription going downstream is rewritten with the text transforms
// first, so nothing after this service sees the text as heard.
//
// A provider run off the session's loop (see the package documentation) pushes
// from there, so a frame it pushes takes the loop for the push. Called on the
// loop, the push just runs.
func (s *SegmentService) PushFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	var err error
	s.EventLoop().Run(func() { err = s.pushFrame(ctx, f, dir) })
	return err
}

// PushError reports a failure as the processor's PushError does, taking the
// session's loop for it: a SegmentRunner run off the loop reports failures
// from there.
func (s *SegmentService) PushError(
	ctx context.Context, msg string, err error, opts ...processor.ErrorOption,
) {
	s.EventLoop().Run(func() { s.Base.PushError(ctx, msg, err, opts...) })
}

// PushErrorFrame pushes an error frame as the processor's PushErrorFrame does,
// taking the session's loop for it.
func (s *SegmentService) PushErrorFrame(ctx context.Context, ef *frames.ErrorFrame, forceTreatAsPermanent bool) {
	s.EventLoop().Run(func() { s.Base.PushErrorFrame(ctx, ef, forceTreatAsPermanent) })
}

// pushFrame is PushFrame on the loop.
func (s *SegmentService) pushFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if dir == processor.Downstream {
		if err := s.transformTranscription(ctx, f); err != nil {
			return err
		}
	}
	switch fr := f.(type) {
	case *frames.TranscriptionFrame:
		s.mu.Lock()
		fr.Finalized = s.transcribingSegment == s.segmentCount && !s.hasMoreTranscripts
		s.mu.Unlock()
		s.tracer.open()
		s.ttfb.transcript(ctx, fr.Finalized)
		err := s.Base.PushFrame(ctx, f, dir)
		s.tracer.record(fr)
		return err
	case *frames.TranscriptionFinalizedFrame:
		// A confirmation that nothing more is coming ends the wait and the span
		// the way a finalized transcript does.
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

// ServiceMetadataFrame implements service.MetadataDescriber, describing this
// transcriber to the rest of the pipeline, enriched from the Transcriber when it
// implements Describer.
func (s *SegmentService) ServiceMetadataFrame() frames.ServiceMetadata {
	mf := frames.NewSTTMetadataFrame(s.Name(), 0)
	var m Metadata
	if d, ok := s.provider.(Describer); ok {
		m = d.Metadata()
		mf.UserTurnStrategies = m.UserTurnStrategies
	}
	mf.TTFSP99Latency = m.ttfs(s.Name())
	return mf
}

// Cleanup stops the segment task before tearing down.
func (s *SegmentService) Cleanup(ctx context.Context) error {
	s.stopSegmentTask(ctx, false)
	s.ttfb.close()
	s.tracer.close()
	return s.Base.Cleanup(ctx)
}

// RunSTTFunc transcribes one segment, 16-bit mono PCM at sampleRate, and yields
// the frames of its transcript in order: a TranscriptionFrame per transcript
// (one per speaker run for a diarized one), and an ErrorFrame for a failure.
type RunSTTFunc func(ctx context.Context, audio []byte, sampleRate int) iter.Seq[frames.Frame]

// RunSTT is how the service transcribes a segment: through its SegmentRunner
// or its Transcriber, unless SetRunSTT replaced it.
func (s *SegmentService) RunSTT() RunSTTFunc {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.runSTT != nil {
		return s.runSTT
	}
	if s.runner != nil {
		return s.runner.RunSTT
	}
	return s.transcriberRun
}

// UserID is the user the audio last buffered was attributed to, "" when it
// named nobody. A SegmentRunner attributes the transcripts it yields to it.
func (s *SegmentService) UserID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.userID
}

// SetRunSTT replaces how the service transcribes a segment. A caller that tags
// or adds to what each segment yields wraps the run RunSTT returned, which it
// calls from its own. The service pushes what the run yields, as it does its
// own transcripts. The run is called as the provider is: on the session's loop
// for one that says so through IOAwaiter, so a wrapping run does not block
// there. Set it before the pipeline starts.
func (s *SegmentService) SetRunSTT(run RunSTTFunc) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.runSTT = run
}

// transcribe transcribes one segment and pushes what its run yields.
func (s *SegmentService) transcribe(ctx context.Context, audio []byte, rate int) {
	s.pushSegmentFrames(ctx, s.RunSTT()(ctx, audio, rate))
}

// pushSegmentFrames pushes the frames a segment's run yields, in order.
//
// A diarized transcription frame (one with a Speaker) is held until the next
// frame arrives, so that only the last of a segment's speaker runs is
// finalized. Any other frame is pushed as soon as it is yielded.
//
// A provider whose waits let go of the loop on their own (see IOAwaiter) runs
// on it, and pushes what it yields as it yields it. Any other is the blocking
// library it is, so its run goes off the session's loop, and each frame it
// yields takes the loop to be pushed.
func (s *SegmentService) pushSegmentFrames(ctx context.Context, run iter.Seq[frames.Frame]) {
	var (
		held *frames.TranscriptionFrame
		err  error
	)
	s.callProvider(func() {
		for f := range run {
			if f == nil {
				continue
			}
			s.EventLoop().Run(func() { held, err = s.pushSegmentFrame(ctx, f, held) })
			if err != nil {
				return
			}
		}
	})
	if err == nil && held != nil {
		err = s.PushFrame(ctx, held, processor.Downstream)
	}
	// A transcript that cannot be pushed, a text transform failing on it say,
	// costs the segment the rest of its frames, and is reported.
	if err != nil && ctx.Err() == nil {
		s.PushError(ctx, "stt transcription failed", err)
	}
}

// pushSegmentFrame pushes one frame a segment's run yielded, given the diarized
// transcription frame held back from before it, and returns the one held now.
// It fails when a frame cannot be pushed.
func (s *SegmentService) pushSegmentFrame(
	ctx context.Context, f frames.Frame, held *frames.TranscriptionFrame,
) (*frames.TranscriptionFrame, error) {
	if held != nil {
		_, more := f.(*frames.TranscriptionFrame)
		s.setHasMoreTranscripts(more)
		err := s.PushFrame(ctx, held, processor.Downstream)
		s.setHasMoreTranscripts(false)
		if err != nil {
			return nil, err
		}
		held = nil
	}
	switch fr := f.(type) {
	case *frames.TranscriptionFrame:
		if fr.Speaker != nil {
			return fr, nil
		}
		return held, s.PushFrame(ctx, fr, processor.Downstream)
	case frames.ErrorReport:
		if e := fr.ErrorInfo().Err; e != nil {
			// The segment produced no words, and its span says why.
			s.tracer.recordError(e)
		}
		s.PushErrorFrame(ctx, fr.ErrorInfo(), false)
	default:
		return held, s.PushFrame(ctx, f, processor.Downstream)
	}

	return held, nil
}

// awaitsIO reports whether the provider's waits let go of the session's loop
// on their own (see IOAwaiter).
func (s *SegmentService) awaitsIO() bool {
	a, ok := s.provider.(IOAwaiter)
	return ok && a.AwaitsIO()
}

// callProvider runs fn, a call into the provider: on the loop for a provider
// whose waits let go of it on their own (see IOAwaiter), and off it, through
// tasks.Await, for one that blocks.
func (s *SegmentService) callProvider(fn func()) {
	if s.awaitsIO() {
		fn()
		return
	}
	tasks.Await(fn)
}

// setHasMoreTranscripts records whether the transcript being pushed has more
// frames to come.
func (s *SegmentService) setHasMoreTranscripts(more bool) {
	s.mu.Lock()
	s.hasMoreTranscripts = more
	s.mu.Unlock()
}

// transcriberRun is the Transcriber's run: it hands the segment over whole and
// yields its transcript, nothing when it heard none. A failure is reported
// here, with the segment's span.
func (s *SegmentService) transcriberRun(ctx context.Context, audio []byte, rate int) iter.Seq[frames.Frame] {
	return func(yield func(frames.Frame) bool) {
		s.StartProcessingMetrics(time.Time{})
		res, err := s.transcribeSegment(ctx, audio, rate)
		if err != nil {
			if ctx.Err() == nil {
				s.tracer.recordError(err)
				s.PushError(ctx, "stt transcription failed", err)
			}
			return
		}
		s.StopProcessingMetrics(ctx, time.Time{})
		if res.Text == "" {
			return
		}
		tf := frames.NewTranscriptionFrame(res.Text, s.UserID(), frames.NowTimestamp())
		tf.Language = res.Language
		tf.Result = res.Raw
		yield(tf)
	}
}

// transcribeSegment hands one segment to the Transcriber, asking it for the
// language of the transcript and its own result too when it can say.
func (s *SegmentService) transcribeSegment(ctx context.Context, audio []byte, rate int) (SegmentResult, error) {
	if rt, ok := s.tr.(ResultTranscriber); ok {
		return rt.TranscribeResult(ctx, audio, rate)
	}
	if lt, ok := s.tr.(LanguageTranscriber); ok {
		text, lang, err := lt.TranscribeLanguage(ctx, audio, rate)
		return SegmentResult{Text: text, Language: lang}, err
	}
	text, err := s.tr.Transcribe(ctx, audio, rate)
	return SegmentResult{Text: text}, err
}

// silence is d of 16-bit mono silence at rate, as the samples a segment is
// padded with. A rate that is not known yet pads nothing: the length would be
// meaningless, and the transcriber is about to be handed audio it can measure
// for itself.
func silence(d time.Duration, rate int) []byte {
	if d <= 0 || rate <= 0 {
		return nil
	}
	samples := int(float64(rate) * d.Seconds())
	if samples <= 0 {
		return nil
	}
	return make([]byte, samples*2)
}

// CanGenerateMetrics reports that this service times transcription and reports
// the result, so the pipeline counts it when it collects the processors that
// report metrics.
func (s *SegmentService) CanGenerateMetrics() bool { return true }
