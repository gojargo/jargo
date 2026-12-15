package transport

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/gojargo/jargo/audio"
	"github.com/gojargo/jargo/audio/resample"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
)

// mediaSender streams one outgoing destination. Everything it holds is per
// destination: the buffer audio is chunked out of, the resampler feeding it, the
// mixer blended into it, and whether the bot currently holds the floor on it. A
// transport carrying several outgoing streams has one sender each, so a turn on
// one stream neither shares a buffer with nor silences another.
//
// Its work runs as three tasks of the session: the audio task paces the audio
// queue out to the transport, the clock task delivers the frames waiting for
// their timestamp, and the video task sends the outgoing video. They are
// created, canceled and waited for from the output's frame handling, and the
// state they share with it needs no more protection than the loop gives.
type mediaSender struct {
	out         *BaseOutput
	destination string

	sampleRate int
	channels   int
	chunkSize  int
	mixer      audio.Mixer
	// filter runs over the audio taken from the queue, before the mixer and
	// the write. Only the default destination has one.
	filter audio.Filter
	// volume (VolumeFrame) and volumeGain (VolumeGainFrame) scale the audio
	// taken from the queue, after the filter and before the mixer. They are
	// updated in order with the audio, and only the audio task touches them.
	volume     float64
	volumeGain float64

	// resampleMu guards the resampler. Converting happens on the process task,
	// and the audio task ends a turn and resets it, so the two are kept apart
	// even when they are not taking turns on a loop.
	resampleMu sync.Mutex
	resampler  *resample.Resampler
	resampleIn int

	bufMu sync.Mutex
	// audioRuns is the incoming audio waiting to be cut into chunks, as runs of
	// audio that came from frames with the same interruptible flag, so a chunk
	// keeps the flag of the audio it holds.
	audioRuns []audioRun
	// newChunk rebuilds a buffered chunk as the same frame type as the audio it
	// was buffered from, so TTS audio stays a TTSAudioRawFrame and a speech
	// stream stays a SpeechOutputAudioRawFrame. The bot-speaking bookkeeping
	// reads that type to tell which of the two it is pacing out.
	newChunk func(pcm []byte, sampleRate, numChannels int) frames.Frame
	// bufferChannels is the channel count of the audio buffered last, which a
	// flushed partial chunk keeps.
	bufferChannels int

	// audioQueue holds the frames the audio task paces out, in order: the
	// chunks of audio, and the frames that wait behind them. It is made anew
	// each time the audio task is created.
	audioQueue *frameQueue
	audioTask  *tasks.Task
	// clockQueue holds the frames carrying a presentation timestamp until the
	// clock task delivers them at the moment it names. See clockqueue.go.
	clockQueue *clockQueue
	clockTask  *tasks.Task
	// clockFrame is the frame the clock task is waiting to push, if any.
	clockFrame frames.Frame

	// Bot-speaking detection: BotStartedSpeakingFrame is broadcast when the
	// bot's audio starts flowing on this destination and BotStoppedSpeakingFrame
	// once it ends, so the turn and idle controllers know when the bot holds the
	// floor.
	botMu sync.Mutex
	// botSpeaking is whether the bot currently holds the floor.
	botSpeaking bool
	// ttsAudioReceived gates ending a turn on TTSStoppedFrame: a stop only
	// counts once TTS audio has actually arrived for the turn.
	ttsAudioReceived bool
	// botSpeakingFrameAt is when the last periodic BotSpeakingFrame went out.
	botSpeakingFrameAt time.Time
	// botSpeechLastAt is when the bot was last audibly speaking.
	botSpeechLastAt time.Time

	// video is the outgoing video: the images shown and the task sending them.
	video videoOut
}

// newMediaSender builds the sender for one destination, taking the audio shape
// the transport settled on when it started.
func newMediaSender(out *BaseOutput, destination string) *mediaSender {
	return &mediaSender{
		out:         out,
		destination: destination,
		sampleRate:  out.sampleRate,
		channels:    out.channels,
		chunkSize:   out.chunkSize,
		// Until audio arrives, a chunk has the channels the transport sends.
		bufferChannels: out.channels,
		mixer:          out.mixerFor(destination),
		filter:         out.filterFor(destination),
		volume:         out.params.AudioOutStartVolume(),
		volumeGain:     1.0,
		clockQueue:     newClockQueue(),
	}
}

// start brings the sender up: its tasks, and the mixer blended into its audio.
func (s *mediaSender) start(ctx context.Context) error {
	s.bufMu.Lock()
	s.clearAudioBuffer()
	s.bufMu.Unlock()

	s.createVideoTask(ctx)
	s.createClockTask(ctx)
	s.createAudioTask(ctx)

	if s.mixer != nil {
		if err := s.mixer.Start(ctx, s.sampleRate); err != nil {
			return fmt.Errorf("start the audio mixer: %w", err)
		}
	}
	return nil
}

// stop ends the sender for a graceful end: the audio task and the clock task
// work through what is queued up to f, which ends them, and are waited for.
// What the pipeline produced before it ended so still goes out, the audio at
// its pace and the timed frames each at its time, ahead of the end. The video
// task goes last, since it may still be drawing what the others waited on.
//
// A bot still holding the floor is not reported as stopping: the session is
// ending, not the bot's turn, and nothing downstream is left to act on it.
func (s *mediaSender) stop(ctx context.Context, f *frames.EndFrame) error {
	// Let the tasks process their queues until they reach the EndFrame.
	s.clockQueue.put(endPTS, f)
	if s.audioQueue != nil {
		s.audioQueue.push(f)
	}
	if s.audioTask != nil {
		_ = s.audioTask.Wait(ctx)
	}
	if s.clockTask != nil {
		_ = s.clockTask.Wait(ctx)
	}
	s.forgetBotSpeaking()

	if s.mixer != nil {
		if err := s.mixer.Stop(ctx); err != nil {
			return fmt.Errorf("stop the audio mixer: %w", err)
		}
	}

	// The video task can go now.
	s.cancelVideoTask(ctx)
	return nil
}

// cancel ends the sender at once, for a CancelFrame: whatever is still queued
// is dropped.
func (s *mediaSender) cancel(ctx context.Context) error {
	return s.cleanup(ctx)
}

// cleanup cancels the sender's tasks and stops its mixer, so it generates
// nothing more. Since everything is being canceled, the order does not matter.
func (s *mediaSender) cleanup(ctx context.Context) error {
	s.forgetBotSpeaking()
	s.cancelAudioTask(ctx)
	s.cancelClockTask(ctx)
	s.cancelVideoTask(ctx)
	if s.mixer != nil {
		if err := s.mixer.Stop(ctx); err != nil {
			return fmt.Errorf("stop the audio mixer: %w", err)
		}
	}
	return nil
}

// forgetBotSpeaking clears the bot-speaking state without reporting it, for a
// sender that is ending.
func (s *mediaSender) forgetBotSpeaking() {
	s.botMu.Lock()
	s.botSpeaking = false
	s.ttsAudioReceived = false
	s.botMu.Unlock()
}

// closeResampler frees the native resampler handle, if one was created.
func (s *mediaSender) closeResampler() {
	s.resampleMu.Lock()
	defer s.resampleMu.Unlock()
	if s.resampler != nil {
		s.resampler.Close()
		s.resampler = nil
	}
}

// flushResampler returns the audio the resampler is still holding in its filter
// and clears it, for a run of speech that has ended. See resample for why the
// resampler never clears itself.
func (s *mediaSender) flushResampler() []byte {
	s.resampleMu.Lock()
	defer s.resampleMu.Unlock()
	if s.resampler == nil {
		return nil
	}
	return s.resampler.Flush()
}

// resetResampler discards the audio the resampler is still holding, for a run of
// speech that was abandoned rather than finished.
func (s *mediaSender) resetResampler() {
	s.resampleMu.Lock()
	defer s.resampleMu.Unlock()
	if s.resampler != nil {
		s.resampler.Clear()
	}
}

// handleAudioFrame resamples incoming audio to the output rate, buffers it, and
// emits fixed-size chunks, each rebuilt as the frame type it was buffered from
// and addressed to this sender's destination. It fails, buffering nothing,
// when the audio cannot be resampled.
func (s *mediaSender) handleAudioFrame(f frames.Frame) error {
	if !s.out.params.AudioOutEnabled || s.chunkSize == 0 {
		return nil
	}
	pcm, sampleRate, channels := outputAudio(f)
	pcm, err := s.resample(pcm, sampleRate, channels)
	if err != nil {
		return err
	}

	s.bufMu.Lock()
	s.newChunk = chunkBuilder(f)
	s.bufferChannels = channels
	build := s.newChunk
	s.bufferAudio(pcm, !frames.Interruptible(f))
	var chunks []frames.Frame
	for s.bufferedAudioBytes() >= s.chunkSize {
		audio, uninterruptible := s.takeAudioChunk()
		chunk := s.address(build(audio, s.sampleRate, channels))
		chunk.Base().SetInterruptible(!uninterruptible)
		chunks = append(chunks, chunk)
	}
	s.bufMu.Unlock()

	if s.audioQueue == nil {
		return nil
	}
	for _, chunk := range chunks {
		s.audioQueue.push(chunk)
	}
	return nil
}

// address stamps a frame this sender produced with its destination, so anything
// reading it downstream can tell which outgoing stream it belongs to.
func (s *mediaSender) address(f frames.Frame) frames.Frame {
	f.Base().SetTransportDestination(s.destination)
	return f
}

// handleTTSStopped queues a TTSStoppedFrame behind the audio it ends, flushing
// the trailing partial chunk first. handleAudioFrame only queues whole chunks,
// so up to one chunk of a turn's audio can still be sitting in the buffer;
// queueing it now plays it before the stop frame is handled, instead of leaving
// it to be discarded when the buffer is cleared.
func (s *mediaSender) handleTTSStopped(ctx context.Context, f *frames.TTSStoppedFrame) error {
	s.enqueueFlushedAudioBuffer()
	if s.audioTask == nil {
		return s.out.PushFrame(ctx, f, processor.Downstream)
	}
	// The audio task forwards it downstream once it reaches it, so that the stop
	// lands after the audio it ends rather than ahead of it.
	s.audioQueue.push(f)
	return nil
}

// handleSyncFrame queues a frame that carries no audio behind the audio already
// queued for this stream, so it is forwarded in step with playback rather than
// as it arrives. A text frame that belongs with the words being spoken, say,
// would otherwise overtake the audio it describes by however much is buffered.
func (s *mediaSender) handleSyncFrame(ctx context.Context, f frames.Frame) {
	if s.audioTask == nil {
		// Nothing is pacing anything, so there is nothing to wait behind.
		_ = s.out.PushFrame(ctx, f, processor.Downstream)
		return
	}
	s.audioQueue.push(f)
}

// handleImmediateFrame writes a frame to the transport right away: a system
// frame, or a frame that came from downstream. A failed write is returned, for
// the output to report.
func (s *mediaSender) handleImmediateFrame(ctx context.Context, f frames.Frame) error {
	_, err := s.writeFrame(ctx, f)
	return err
}

// handleTimedFrame queues a frame carrying a presentation timestamp on the
// clock, to be written and pushed downstream when the clock reaches it.
func (s *mediaSender) handleTimedFrame(pts int64, f frames.Frame) {
	s.clockQueue.put(time.Duration(pts), f)
}

// enqueueFlushedAudioBuffer queues every bit of audio still held back at the end
// of a run of speech: what the resampler is holding in its filter, and what is
// left in the buffer, padded out to a full chunk with silence. Each goes out as
// the same frame type as the audio it was buffered from, through the normal
// playback path (write, error handling, bot-speaking bookkeeping) like any other
// chunk, keeping its order relative to whatever is queued after it.
func (s *mediaSender) enqueueFlushedAudioBuffer() {
	if s.chunkSize == 0 {
		return
	}
	// The resampler holds the tail of the audio it was fed, which belongs at the
	// end of this run of speech, with the last run's flag.
	tail := s.flushResampler()

	s.bufMu.Lock()
	lastUninterruptible := false
	if n := len(s.audioRuns); n > 0 {
		lastUninterruptible = s.audioRuns[n-1].uninterruptible
	}
	s.bufferAudio(tail, lastUninterruptible)
	if len(s.audioRuns) == 0 {
		s.bufMu.Unlock()
		return
	}
	build := s.newChunk
	if build == nil {
		build = chunkBuilder(nil)
	}
	// The flushed tail can be longer than a chunk, so queue whole chunks first
	// and pad only what is left over.
	var flushed []frames.Frame
	enqueue := func(audio []byte, uninterruptible bool) {
		chunk := s.address(build(audio, s.sampleRate, s.bufferChannels))
		chunk.Base().SetInterruptible(!uninterruptible)
		flushed = append(flushed, chunk)
	}
	for s.bufferedAudioBytes() >= s.chunkSize {
		enqueue(s.takeAudioChunk())
	}
	if len(s.audioRuns) > 0 {
		audio, uninterruptible := s.takeAudioChunk()
		enqueue(padChunk(audio, s.chunkSize), uninterruptible)
	}
	s.bufMu.Unlock()

	if s.audioQueue == nil {
		return
	}
	for _, chunk := range flushed {
		s.audioQueue.push(chunk)
	}
}

// audioRun is audio waiting in the buffer that came from frames with the same
// interruptible flag.
type audioRun struct {
	audio           []byte
	uninterruptible bool
}

// bufferAudio adds output-rate audio to the buffer, noting whether it came from
// uninterruptible frames. The caller holds bufMu.
func (s *mediaSender) bufferAudio(audio []byte, uninterruptible bool) {
	if len(audio) == 0 {
		return
	}
	if n := len(s.audioRuns); n > 0 && s.audioRuns[n-1].uninterruptible == uninterruptible {
		s.audioRuns[n-1].audio = append(s.audioRuns[n-1].audio, audio...)
		return
	}
	s.audioRuns = append(s.audioRuns, audioRun{
		audio: append([]byte(nil), audio...), uninterruptible: uninterruptible,
	})
}

// bufferedAudioBytes is how much audio the buffer holds. The caller holds bufMu.
func (s *mediaSender) bufferedAudioBytes() int {
	n := 0
	for _, run := range s.audioRuns {
		n += len(run.audio)
	}
	return n
}

// takeAudioChunk cuts up to a chunk from the front of the buffer, and reports
// whether any of it is uninterruptible. The caller holds bufMu.
func (s *mediaSender) takeAudioChunk() ([]byte, bool) {
	chunk := make([]byte, 0, s.chunkSize)
	uninterruptible := false
	for len(chunk) < s.chunkSize && len(s.audioRuns) > 0 {
		run := &s.audioRuns[0]
		uninterruptible = uninterruptible || run.uninterruptible
		needed := s.chunkSize - len(chunk)
		if len(run.audio) <= needed {
			chunk = append(chunk, run.audio...)
			s.audioRuns = s.audioRuns[1:]
		} else {
			chunk = append(chunk, run.audio[:needed]...)
			run.audio = run.audio[needed:]
		}
	}
	return chunk, uninterruptible
}

// clearAudioBuffer drops the buffered audio. The caller holds bufMu.
func (s *mediaSender) clearAudioBuffer() { s.audioRuns = nil }

// keepUninterruptibleAudio drops the buffered audio that came from interruptible
// frames, keeping the rest in order. The caller holds bufMu.
func (s *mediaSender) keepUninterruptibleAudio() {
	kept := s.audioRuns[:0:0]
	for _, run := range s.audioRuns {
		if run.uninterruptible {
			kept = append(kept, run)
		}
	}
	s.audioRuns = kept
}

// resample converts audio at sampleRate to the transport output rate. The
// resampler is created lazily and reused across frames.
//
// It is built never to clear its own filter history. The boundaries of a run of
// speech are signaled explicitly, by flushResampler when one ends and
// resetResampler when one is abandoned, and the output runs ahead of playback,
// so a resampler left to decide for itself would read the pause between two TTS
// chunks as the end of the stream and throw away the tail of what it was given.
//
// Audio that is not a whole number of frames fails with
// resample.ErrPartialFrame.
func (s *mediaSender) resample(pcm []byte, sampleRate, channels int) ([]byte, error) {
	if sampleRate == s.sampleRate {
		return pcm, nil
	}
	s.resampleMu.Lock()
	defer s.resampleMu.Unlock()
	if s.resampler == nil || s.resampleIn != sampleRate {
		if s.resampler != nil {
			s.resampler.Close()
			s.resampler = nil
		}
		slog.Debug("resampling output audio", "processor", s.out.Name(),
			"destination", s.destination, "from", sampleRate, "to", s.sampleRate)
		r, err := resample.NewWithConfig(sampleRate, s.sampleRate, channels,
			resample.Config{ClearAfter: resample.NeverClear})
		if err != nil {
			slog.Error("transport: create resampler",
				"from", sampleRate, "to", s.sampleRate, "destination", s.destination, "err", err)
			return pcm, nil
		}
		s.resampler = r
		s.resampleIn = sampleRate
	}
	return s.resampler.Process(pcm)
}

// handleInterruption drops what the bot had yet to say on a barge-in, keeping
// whatever has to be delivered through one.
//
// The audio task keeps running and only its queue is drained of interruptible
// frames, so the frame being written and the uninterruptible ones still pending
// are delivered. Canceling the task instead would cut short the write in
// flight, which a transport may not survive (a WebSocket closes the whole
// connection on a write abandoned halfway), and with a mixer it would also stop
// the mixer's own output while the task restarted, leaving an audible gap in
// the background audio.
func (s *mediaSender) handleInterruption(ctx context.Context) {
	if s.audioQueue != nil {
		s.audioQueue.reset()
	}
	// The same goes for the audio still waiting to fill a chunk.
	s.bufMu.Lock()
	s.keepUninterruptibleAudio()
	audioLeft := len(s.audioRuns) > 0
	s.bufMu.Unlock()

	// Likewise, the clock task keeps running and only its interruptible frames
	// are dropped, since they belong to audio that will never play. The task is
	// canceled if the frame it is waiting to push is one of them.
	s.clockQueue.reset()
	if s.clockFrame != nil && frames.Interruptible(s.clockFrame) {
		s.cancelClockTask(ctx)
	}

	// Live images still queued are dropped with the rest of the turn; the
	// images being repeated stay.
	s.cancelVideoTask(ctx)

	s.createVideoTask(ctx)
	s.createClockTask(ctx)

	// The bot keeps the floor while uninterruptible audio is still to play, and
	// after the reset everything left in the queue is uninterruptible.
	if !audioLeft && (s.audioQueue == nil || !s.audioQueue.hasAudio()) {
		s.botStoppedSpeaking(ctx)
	}
}

// handleBotSpeech updates the bot-speaking state from one chunk of outgoing
// audio. The two kinds of audio end a turn differently: TTS output is ended by
// its TTSStoppedFrame, while a speech stream carries its own silence and has to
// be measured.
func (s *mediaSender) handleBotSpeech(ctx context.Context, f frames.Frame) error {
	switch fr := f.(type) {
	case *frames.TTSAudioRawFrame:
		// A TTSStoppedFrame only ends the turn once TTS audio has arrived for it.
		s.botMu.Lock()
		s.ttsAudioReceived = true
		s.botMu.Unlock()
		s.botCurrentlySpeaking(ctx)
	case *frames.SpeechOutputAudioRawFrame:
		return s.maybeBotCurrentlySpeaking(ctx, fr)
	}
	return nil
}

// maybeBotCurrentlySpeaking tracks a speech stream, which carries silence
// between utterances: audible audio holds the floor, and silence for longer than
// botVADStop gives it up.
func (s *mediaSender) maybeBotCurrentlySpeaking(ctx context.Context, f *frames.SpeechOutputAudioRawFrame) error {
	silent, err := audio.IsSilence(f.Audio)
	if err != nil {
		return err
	}
	if !silent {
		s.botCurrentlySpeaking(ctx)
		return nil
	}
	s.botMu.Lock()
	last := s.botSpeechLastAt
	s.botMu.Unlock()
	if time.Since(last) > botVADStop {
		s.botStoppedSpeaking(ctx)
	}
	return nil
}

// botCurrentlySpeaking marks the bot as holding the floor and broadcasts a
// BotSpeakingFrame at most once per botSpeakingFramePeriod while it does.
func (s *mediaSender) botCurrentlySpeaking(ctx context.Context) {
	s.botStartedSpeaking(ctx)

	now := time.Now()
	s.botMu.Lock()
	due := now.Sub(s.botSpeakingFrameAt) >= botSpeakingFramePeriod
	if due {
		s.botSpeakingFrameAt = now
	}
	s.botSpeechLastAt = now
	s.botMu.Unlock()

	if due {
		s.writeAndBroadcast(ctx, func() frames.Frame { return frames.NewBotSpeakingFrame() })
	}
}

// botStartedSpeaking broadcasts that the bot took the floor on this destination,
// once per run of speech.
func (s *mediaSender) botStartedSpeaking(ctx context.Context) {
	s.botMu.Lock()
	if s.botSpeaking {
		s.botMu.Unlock()
		return
	}
	s.botSpeaking = true
	s.botMu.Unlock()

	slog.DebugContext(ctx, "bot started speaking", "processor", s.out.Name(), "destination", s.destination)
	s.writeAndBroadcast(ctx, func() frames.Frame { return frames.NewBotStartedSpeakingFrame() })
}

// botStoppedSpeaking broadcasts that the bot gave up the floor. Whatever is left
// buffered is dropped rather than flushed: after an interruption, or once a turn
// has ended, that audio is no longer wanted. The same goes for what the
// resampler is still holding, which would otherwise be prepended to whatever the
// bot says next.
func (s *mediaSender) botStoppedSpeaking(ctx context.Context) {
	s.botMu.Lock()
	if !s.botSpeaking {
		s.botMu.Unlock()
		return
	}
	s.botSpeaking = false
	s.ttsAudioReceived = false
	s.botMu.Unlock()

	s.bufMu.Lock()
	s.clearAudioBuffer()
	s.bufMu.Unlock()
	s.resetResampler()

	slog.DebugContext(ctx, "bot stopped speaking", "processor", s.out.Name(), "destination", s.destination)
	s.writeAndBroadcast(ctx, func() frames.Frame { return frames.NewBotStoppedSpeakingFrame() })
}

// writeAndBroadcast writes one of the bot speaking frames to the transport,
// then sends it both ways, each copy addressed to this sender's destination.
func (s *mediaSender) writeAndBroadcast(ctx context.Context, build func() frames.Frame) {
	down, up := s.address(build()), s.address(build())
	down.Base().SetBroadcastSiblingID(up.ID())
	up.Base().SetBroadcastSiblingID(down.ID())

	s.writeQueued(ctx, down)
	_ = s.out.PushFrame(ctx, down, processor.Downstream)
	_ = s.out.PushFrame(ctx, up, processor.Upstream)
}

// ttsStopped writes a TTSStoppedFrame taken from the queue and ends the bot's
// turn on it, but only when TTS audio actually arrived for that turn.
func (s *mediaSender) ttsStopped(ctx context.Context, f *frames.TTSStoppedFrame) {
	s.writeQueued(ctx, f)
	s.botMu.Lock()
	received := s.ttsAudioReceived
	s.botMu.Unlock()
	if received {
		slog.DebugContext(ctx, "bot stopped speaking based on TTSStoppedFrame", "processor", s.out.Name())
		s.botStoppedSpeaking(ctx)
	}
}

// createAudioTask starts the audio task with an empty queue, unless it is
// running already.
func (s *mediaSender) createAudioTask(ctx context.Context) {
	if s.audioTask != nil {
		return
	}
	s.audioQueue = newFrameQueue()
	s.audioTask = s.out.CreateTask(context.WithoutCancel(ctx), "audio", s.audioTaskHandler)
}

// cancelAudioTask stops the audio task and waits for it.
func (s *mediaSender) cancelAudioTask(ctx context.Context) {
	if s.audioTask == nil {
		return
	}
	_ = s.out.CancelTask(ctx, s.audioTask, processor.DefaultCancelTaskTimeout)
	s.audioTask = nil
}

// audioTaskHandler paces the queued frames out to the transport. An EndFrame
// ends it, once a short run of silence has followed the last of the audio. A
// mixer changes how the gaps between frames are handled, so the two cases take
// their frames differently.
func (s *mediaSender) audioTaskHandler(ctx context.Context) {
	next := s.nextFrameWithoutMixer
	if s.mixer != nil {
		next = s.nextFrameWithMixer()
	}
	t := tasks.Current()
	for {
		f, ok := next(ctx, t)
		if !ok {
			return
		}
		// The EndFrame is not pushed from here: the output pushes it once the
		// sender has stopped.
		if _, end := f.(*frames.EndFrame); end {
			// Send some final silence, so the closing words are not clipped.
			s.sendEndSilence(ctx)
			return
		}
		if !s.handleQueuedFrame(ctx, f) {
			return
		}
	}
}

// nextFrameWithoutMixer takes the next queued frame, filtered and at its
// volume. Receiving nothing at all for botVADStopFallback is the fallback that
// ends the bot's turn when no explicit stop reaches the output. It reports
// false once ctx is done.
func (s *mediaSender) nextFrameWithoutMixer(ctx context.Context, t *tasks.Task) (frames.Frame, bool) {
	for {
		f, ok, err := s.audioQueue.get(ctx, t, botVADStopFallback)
		if err != nil {
			return nil, false
		}
		if !ok {
			s.botStoppedSpeaking(ctx)
			continue
		}
		s.filterAudio(ctx, f)
		if err := s.applyVolume(f); err != nil {
			audioTaskFailed(err)
			return nil, false
		}
		return f, true
	}
}

// nextFrameWithMixer returns a source of frames that blends the mixer into the
// queued audio and fills the gaps between frames with the mixer's own audio.
// Without that filling, auxiliary audio would only be audible while the bot
// speaks and would cut out between turns. The generated audio is plain output
// audio, so it paces the task through the transport without ever marking the
// bot as speaking.
func (s *mediaSender) nextFrameWithMixer() func(ctx context.Context, t *tasks.Task) (frames.Frame, bool) {
	silence := make([]byte, s.chunkSize)
	var lastFrameAt time.Time
	// generated says the last frame was the mixer's own audio.
	generated := false
	return func(ctx context.Context, t *tasks.Task) (frames.Frame, bool) {
		if generated {
			// Let the other tasks run after each frame of the mixer's own
			// audio. A transport that takes audio as fast as it comes, or a
			// write that returns at once because the task is being canceled,
			// would otherwise have the task go round without ever letting go
			// of the loop.
			generated = false
			t.Yield()
		}
		if ctx.Err() != nil {
			return nil, false
		}
		if f, ok := s.audioQueue.tryGet(); ok {
			blended, err := s.prepareMixed(ctx, f)
			if err != nil {
				return nil, false
			}
			if blended {
				lastFrameAt = time.Now()
			}
			return f, true
		}
		// Nothing is queued. The bot has stopped speaking once it has been quiet
		// for long enough, and the mixer plays on regardless.
		if time.Since(lastFrameAt) > botVADStopFallback {
			s.botStoppedSpeaking(ctx)
		}
		mixed, err := s.mixer.Mix(ctx, silence)
		if err != nil {
			if !canceled(ctx) {
				audioTaskFailed(err)
			}
			return nil, false
		}
		generated = true
		return s.address(frames.NewOutputAudioRawFrame(mixed, s.sampleRate, s.channels)), true
	}
}

// filterAudio runs the output filter over a frame taken from the queue, in
// place. Only audio frames are filtered. A filter that fails leaves the audio
// as it was, so the bot is still heard.
func (s *mediaSender) filterAudio(ctx context.Context, f frames.Frame) {
	if s.filter == nil {
		return
	}
	pcm, _, _ := outputAudio(f)
	if pcm == nil {
		return
	}
	filtered, err := s.filter.Filter(ctx, pcm)
	if err != nil {
		// The frame keeps its original audio. Audio the filter was still
		// holding from earlier frames (less than one block) is lost.
		s.filter = nil
		s.out.disableAudioOutFilter(ctx, "Audio output filter failed", err)
		return
	}
	setOutputAudio(f, filtered)
}

// applyVolume scales an audio frame taken from the queue by the volume and its
// gain, in place. Queued audio is always whole chunks, so the error, for audio
// that is not a whole number of samples, is not expected.
func (s *mediaSender) applyVolume(f frames.Frame) error {
	volume := s.volume * s.volumeGain
	if volume == 1.0 {
		return nil
	}
	if pcm, _, _ := outputAudio(f); pcm != nil {
		scaled, err := audio.ScaleAudio(pcm, volume)
		if err != nil {
			return err
		}
		setOutputAudio(f, scaled)
	}
	return nil
}

// audioTaskFailed logs the error that ends the audio task, the way a task that
// fails is reported.
func audioTaskFailed(err error) {
	name := ""
	if t := tasks.Current(); t != nil {
		name = t.Name()
	}
	slog.Error("unexpected error in task", "task", name, "err", err)
}

// prepareMixed filters a frame taken from the queue, sets its volume and
// blends the mixer into it, in place, reporting whether it carried audio to mix
// into. An error ends the audio task, and is logged unless the task is being
// canceled.
func (s *mediaSender) prepareMixed(ctx context.Context, f frames.Frame) (bool, error) {
	s.filterAudio(ctx, f)
	if err := s.applyVolume(f); err != nil {
		audioTaskFailed(err)
		return false, err
	}
	blended, err := s.blendMixer(ctx, f)
	if err != nil && !canceled(ctx) {
		audioTaskFailed(err)
	}
	return blended, err
}

// blendMixer mixes the mixer's audio into a queued frame, in place. It reports
// whether the frame carried any audio to mix into, which is how the task knows
// when audio last flowed. A mix that fails returns its error, which ends the
// audio task.
func (s *mediaSender) blendMixer(ctx context.Context, f frames.Frame) (bool, error) {
	pcm, _, _ := outputAudio(f)
	if pcm == nil {
		return false, nil
	}
	mixed, err := s.mixer.Mix(ctx, pcm)
	if err != nil {
		return false, err
	}
	setOutputAudio(f, mixed)
	return true, nil
}

// sendEndSilence writes a short run of silence after the last of the audio, so
// the closing words are not clipped by whatever closes on top of them. It is
// bounded by a timeout: a transport that cannot take the silence must not hold
// the shutdown up behind it.
func (s *mediaSender) sendEndSilence(ctx context.Context) {
	secs := s.out.params.AudioOutEndSilence()
	if secs <= 0 {
		return
	}
	const sampleWidth = 2 // 16-bit samples
	silence := frames.NewOutputAudioRawFrame(
		make([]byte, s.sampleRate*sampleWidth*secs), s.sampleRate, 1)
	silence.SetTransportDestination(s.destination)

	s.writeQueued(ctx, silence)
}

// writeFrame hands one frame to the transport, bounded, and reports whether the
// transport wrote it, and the error it failed with.
//
// A peer that stops reading blocks the write on socket buffers that never drain.
// Nothing about that is an error the transport can report, so the only signal
// available is that the write never returns, and by then the connection is no
// longer usable. Left unbounded the audio task parks: the bot goes silent, the
// queue grows without limit, and the frame that ends the session is stranded
// inside the transport, since it is forwarded only once the stop returns.
//
// Reporting the timeout costs the transport its usability, and a write is
// skipped while it is unusable, so a peer is written off once however much is
// still queued behind it rather than once per frame.
func (s *mediaSender) writeFrame(ctx context.Context, f frames.Frame) (bool, error) {
	if !s.out.Usable() {
		return false, nil
	}
	timeout := s.out.params.EffectiveWriteTimeout()
	writeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	written, err := s.routeWrite(writeCtx, f)
	if errors.Is(writeCtx.Err(), context.DeadlineExceeded) && !canceled(ctx) {
		s.out.PushError(ctx, fmt.Sprintf(
			"%s timed out after %s writing %s to the transport; the peer has stopped reading",
			s.out.Name(), timeout, f.Name()), writeCtx.Err(), processor.ForceTreatAsPermanent())
		return false, nil
	}
	if err != nil {
		if canceled(ctx) {
			return false, nil
		}
		return false, err
	}
	return written, nil
}

// writeQueued writes a frame one of the sender's tasks took over, logging a
// write that failed: there is no caller to report it to.
func (s *mediaSender) writeQueued(ctx context.Context, f frames.Frame) bool {
	written, err := s.writeFrame(ctx, f)
	if err != nil {
		slog.Error("error writing frame to transport", "processor", s.out.Name(),
			"destination", s.destination, "frame", f.Name(), "err", err)
	}
	return written
}

// routeWrite writes a frame: the DTMF frames through the DTMF handling, every
// other frame through the transport's WriteFrame.
func (s *mediaSender) routeWrite(ctx context.Context, f frames.Frame) (bool, error) {
	if d, ok := f.(frames.DTMFOutput); ok {
		if w, ok := s.out.self.(DTMFWriter); ok {
			return true, w.WriteDTMF(ctx, d)
		}
		return true, s.out.handleDTMFFrame(ctx, d)
	}
	return s.out.writeFrameOrOverride(ctx, f)
}

// setVolume applies a volume frame taken from the queue: a VolumeFrame sets the
// volume, and a VolumeGainFrame the gain on it.
func (s *mediaSender) setVolume(f frames.Frame) {
	switch fr := f.(type) {
	case *frames.VolumeFrame:
		s.volume = fr.Volume
	case *frames.VolumeGainFrame:
		s.volumeGain = fr.Gain
	}
}

// handleQueuedFrame plays one queued frame: it applies the frame's own effect
// or writes it to the transport, and forwards it downstream. Audio the
// transport did not write is not forwarded, so nothing downstream treats it as
// having been heard.
//
// It reports whether the task that called it should carry on. Cancellation ends
// it: the task is being torn down by a stop, so the frame it was holding will
// never be heard. That frame is abandoned where it stands, unreported and
// unforwarded, and the task ends with it. A barge-in does not cancel the task,
// so a frame already handed to the transport is always seen through.
func (s *mediaSender) handleQueuedFrame(ctx context.Context, f frames.Frame) bool {
	// A frame left with no audio (a filter buffering it, say) has nothing to
	// write.
	if pcm, _, _ := outputAudio(f); pcm != nil && len(pcm) == 0 {
		return true
	}

	if err := s.handleFrame(ctx, f); err != nil {
		audioTaskFailed(err)
		return false
	}

	pushDownstream := true
	if _, ok := f.(frames.OutputAudioFrame); ok {
		// The mixer has already been blended in where this frame was taken from
		// the queue, so what the frame carries is what goes out.
		pushDownstream = s.writeQueued(ctx, f)
	}

	// Whichever of those calls the cancellation landed in, and whether or not it
	// reported anything back, the frame goes no further: one the transport never
	// finished sending is not forwarded as though it had been heard.
	if canceled(ctx) {
		return false
	}
	if pushDownstream {
		_ = s.out.PushFrame(ctx, f, processor.Downstream)
	}
	return true
}

// handleFrame applies a frame taken from the queue once the audio ahead of it
// has been sent: audio updates the bot speaking state, an image is shown, the
// audio control frames take effect, and any other frame is written to the
// transport. Only the bot speaking state can fail, for audio that is not a whole
// number of samples, which queued audio never is.
func (s *mediaSender) handleFrame(ctx context.Context, f frames.Frame) error {
	switch fr := f.(type) {
	case frames.OutputAudioFrame:
		return s.handleBotSpeech(ctx, f)
	case frames.OutputImageFrame, *frames.SpriteFrame:
		s.showQueuedImage(f)
	case *frames.TTSStoppedFrame:
		s.ttsStopped(ctx, fr)
	case frames.FilterControlFrame:
		if s.filter != nil {
			if err := s.filter.ProcessFrame(ctx, fr); err != nil && !canceled(ctx) {
				slog.Error("audio output filter control",
					"processor", s.out.Name(), "frame", f.Name(), "err", err)
			}
		}
	case frames.MixerControlFrame:
		if s.mixer != nil {
			if err := s.mixer.ProcessFrame(ctx, fr); err != nil && !canceled(ctx) {
				slog.Error("audio output mixer control",
					"processor", s.out.Name(), "frame", f.Name(), "err", err)
			}
		}
	case *frames.VolumeFrame, *frames.VolumeGainFrame:
		s.setVolume(f)
	default:
		s.writeQueued(ctx, f)
	}
	return nil
}

// canceled reports whether ctx is done, which is how a stop tearing the audio
// task down cuts short whatever send is in flight at the time. That is the
// teardown doing its job rather than the transport failing, so the send it
// caught is abandoned instead of being reported.
//
// It tests the caller's own context rather than the error the send returned, so
// that a context.Canceled surfacing from inside a transport (its connection
// going away mid-send, say) is still reported as the failure it is.
func canceled(ctx context.Context) bool { return ctx.Err() != nil }
