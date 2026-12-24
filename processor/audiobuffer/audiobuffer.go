// Package audiobuffer records a conversation's audio. A Processor taps the audio
// flowing through the pipeline (the user's InputAudioRawFrames and the bot's
// Output/TTS audio), keeps the two tracks time-aligned by padding silence for
// wall-clock gaps, and hands the recording over through events: a merged mix
// (mono) or interleaved stereo (user left, bot right), and the separate tracks.
//
// Recording is off until started, either automatically at pipeline start
// (AutoStart) or by StartRecording / an AudioBufferStartRecordingFrame. It is
// stopped by StopRecording, an AudioBufferStopRecordingFrame, the pipeline
// ending or being canceled, or the processor being cleaned up, which flushes
// the final audio and raises EventRecordingStopped.
package audiobuffer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/gojargo/jargo/audio"
	"github.com/gojargo/jargo/audio/recording"
	"github.com/gojargo/jargo/audio/resample"
	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/observers"
	"github.com/gojargo/jargo/processor"
)

// storageBufferSecs is how often audio is handed to the storage when no
// BufferSize is given, in seconds of audio.
const storageBufferSecs = 30

// silenceGapThreshold is the wall-clock gap, beyond a frame's own duration, that
// triggers silence padding. It sits safely above normal jitter.
const silenceGapThreshold = 200 * time.Millisecond

// Events a Processor raises. Each handler runs as a task of its own, with the
// processor as its source, so a slow handler (writing a file, uploading) does
// not hold up the frames behind it.
const (
	// EventAudioData fires with the merged recording (mono mix or interleaved
	// stereo) at each BufferSize boundary and once more when recording stops.
	// It carries an AudioData.
	//
	//	event.On(rec.Events(), audiobuffer.EventAudioData,
	//	    func(ctx context.Context, d audiobuffer.AudioData) { … })
	EventAudioData = "on_audio_data"
	// EventTrackAudioData fires with the separate, time-aligned user and bot
	// tracks at each BufferSize boundary and once more when recording stops. It
	// carries a TrackAudioData.
	EventTrackAudioData = "on_track_audio_data"
	// EventUserTurnAudio fires with everything the user said during one turn,
	// mono, once that turn ends. It carries a TurnAudioData, and fires only with
	// Config.EnableTurnAudio.
	EventUserTurnAudio = "on_user_turn_audio"
	// EventBotTurnAudio fires with everything the bot said during one turn,
	// mono, once that turn ends. It carries a TurnAudioData, and fires only with
	// Config.EnableTurnAudio.
	EventBotTurnAudio = "on_bot_turn_audio"
	// EventRecordingStarted fires when recording becomes active. It carries
	// nothing.
	EventRecordingStarted = "on_recording_started"
	// EventRecordingStopped fires once recording has stopped and the final
	// audio has been handed to EventAudioData and EventTrackAudioData. It
	// carries nothing.
	EventRecordingStopped = "on_recording_stopped"
	// EventRecordingStored fires once a recording is stored, with where it was
	// stored, as a string. It fires only with Config.Storage.
	EventRecordingStored = "on_recording_stored"

	// EventUserTurnAudioData fires with one run of the user's speech, mono,
	// each time they stop speaking. A turn can hold several runs, so it fires
	// more than once per turn and says nothing about which turn the audio
	// belongs to. It carries an AudioData, and fires only with
	// Config.EnableTurnAudio.
	//
	// Deprecated: use EventUserTurnAudio, which reports the turn whole.
	EventUserTurnAudioData = "on_user_turn_audio_data"
	// EventBotTurnAudioData fires with one run of the bot's speech, mono, each
	// time it stops speaking. See EventUserTurnAudioData.
	//
	// Deprecated: use EventBotTurnAudio, which reports the turn whole.
	EventBotTurnAudioData = "on_bot_turn_audio_data"
)

// deprecatedTurnAudioEvents maps each deprecated per-run event to the event
// that replaces it.
//
//nolint:gochecknoglobals // a fixed table of event names
var deprecatedTurnAudioEvents = [...][2]string{
	{EventUserTurnAudioData, EventUserTurnAudio},
	{EventBotTurnAudioData, EventBotTurnAudio},
}

// errResamplerRates reports audio at another rate than the one a track's
// resampler converts from.
var errResamplerRates = errors.New("audiobuffer: a resampler cannot be reused with different sample rates")

// Config configures a recording Processor.
type Config struct {
	// SampleRate overrides the recording sample rate in Hz; 0 uses the pipeline
	// output rate from the StartFrame.
	SampleRate int
	// NumChannels is 1 for a mono mix of user and bot, or 2 for stereo with the
	// user on the left and the bot on the right; 0 uses 1.
	NumChannels int
	// BufferSize is how many bytes both tracks must reach for EventAudioData and
	// EventTrackAudioData to fire with the audio accumulated so far; 0 emits only
	// when recording stops, or every 30 seconds of audio when Storage is set.
	BufferSize int
	// AutoStart begins recording as soon as the pipeline starts.
	AutoStart bool

	// EnableTurnAudio reports each turn's audio on its own, as that turn ends,
	// through EventUserTurnAudio and EventBotTurnAudio. It is off by default:
	// the session tracks are what a recording wants, and a turn's audio is for
	// something that works turn by turn, scoring one utterance or handing it to
	// a classifier. The session tracks cannot be cut into turns afterwards,
	// since nothing in them marks where a turn began.
	//
	// It needs the worker to be tracking turns, which it does by default, since
	// the turn tracker is what says where a turn ended.
	EnableTurnAudio bool

	// Storage stores each recording while the call runs, such as an
	// s3.Storage from provider/aws/s3. It gets every recording from when
	// recording starts until it stops, including when the pipeline ends or is
	// canceled. Audio is handed to it every BufferSize bytes, or every 30
	// seconds when BufferSize is 0, which is also when EventAudioData and
	// EventTrackAudioData fire. Uploads run in the background, so stopping does
	// not wait for them, and EventRecordingStored fires once each recording is
	// stored. Cleanup waits up to the storage's cleanup timeout (60 seconds by
	// default) for the last one, then aborts it. If the storage fails, the
	// recording is discarded and a non-fatal error is pushed upstream.
	//
	// A storage serves one processor: give each its own.
	Storage recording.Storage
}

// AudioData is audio handed over by EventAudioData, EventUserTurnAudioData and
// EventBotTurnAudioData.
type AudioData struct {
	// Audio is raw PCM.
	Audio []byte
	// SampleRate is the rate of the audio, in Hz.
	SampleRate int
	// NumChannels is how many channels the audio has.
	NumChannels int
}

// TrackAudioData is the two tracks handed over by EventTrackAudioData.
type TrackAudioData struct {
	// User is the user's track, as raw mono PCM.
	User []byte
	// Bot is the bot's track, as raw mono PCM, as long as User.
	Bot []byte
	// SampleRate is the rate of the tracks, in Hz.
	SampleRate int
	// NumChannels is how many channels the merged recording has.
	NumChannels int
}

// TurnAudioData is one speaker's audio for one conversation turn.
type TurnAudioData struct {
	// TurnNumber is the turn this audio belongs to.
	TurnNumber int
	// Audio is everything the speaker said during the turn, as raw PCM, with the
	// pauses between their runs of speech left out.
	Audio []byte
	// SampleRate is the rate of the audio, in Hz.
	SampleRate int
	// NumChannels is how many channels the audio has.
	NumChannels int
}

// Processor records the pipeline's audio. It is placed downstream, typically
// after the output transport, so it sees both the user's input audio and the
// bot's output audio.
//
// It reports what it records through its events (see EventAudioData and the
// others), which any number of handlers can subscribe to:
//
//	event.On(rec.Events(), audiobuffer.EventTrackAudioData,
//	    func(ctx context.Context, d audiobuffer.TrackAudioData) { … })
//	event.OnSignal(rec.Events(), audiobuffer.EventRecordingStopped,
//	    func(ctx context.Context) { … })
type Processor struct {
	*processor.Base
	cfg Config

	mu         sync.Mutex
	recording  bool
	sampleRate int
	bufSize    int
	channels   int

	userBuf      []byte
	botBuf       []byte
	userSpeaking bool
	botSpeaking  bool
	lastUser     *time.Time
	lastBot      *time.Time

	// userTurnBuf and botTurnBuf hold the audio of the turn being spoken, kept
	// apart from the session tracks so a turn can be handed over on its own.
	userTurnBuf []byte
	botTurnBuf  []byte
	// userTurnAudio and botTurnAudio hold everything each speaker has said so far
	// in the turn being spoken: a run of speech is folded in when the speaker
	// stops, and the lot is reported when the turn ends.
	userTurnAudio []byte
	botTurnAudio  []byte
	// turnTrackerAttached makes the subscription happen once.
	turnTrackerAttached bool
	// oneSecond is what a second of the recording weighs. The user's audio is
	// buffered continuously and trimmed to this while they are not known to be
	// speaking, because the report that they started comes after they did: the
	// run-up is what keeps the first syllable of a turn.
	oneSecond int

	// inRes and outRes convert each track to the recording rate. Each converts
	// from the first rate it is given a frame at that needs converting, and
	// refuses audio at another one.
	inRes   *resample.Resampler
	inRate  int
	outRes  *resample.Resampler
	outRate int
}

// New builds a recording Processor.
func New(cfg Config) *Processor {
	if cfg.NumChannels == 0 {
		cfg.NumChannels = 1
	}
	p := &Processor{cfg: cfg, channels: cfg.NumChannels, bufSize: cfg.BufferSize}
	p.Base = processor.New("AudioBuffer", p)
	ev := p.Events()
	ev.Register(EventAudioData, false)
	ev.Register(EventTrackAudioData, false)
	ev.Register(EventUserTurnAudioData, false)
	ev.Register(EventBotTurnAudioData, false)
	ev.Register(EventUserTurnAudio, false)
	ev.Register(EventBotTurnAudio, false)
	ev.Register(EventRecordingStarted, false)
	ev.Register(EventRecordingStopped, false)
	ev.Register(EventRecordingStored, false)
	for _, d := range deprecatedTurnAudioEvents {
		ev.Deprecate(d[0], fmt.Sprintf(
			"audiobuffer: %s is deprecated and will be removed. Use %s instead.", d[0], d[1]))
	}
	if cfg.Storage != nil {
		event.On(cfg.Storage.Events(), recording.EventRecordingStored, p.onRecordingStored)
		event.On(cfg.Storage.Events(), recording.EventRecordingError, p.onRecordingError)
	}
	return p
}

// Setup resolves the rate the recording is kept at. A rate configured on the
// processor wins; otherwise it takes the pipeline's output rate, which it knows
// from the moment it is set up. It also sets up the storage, which fails when
// the storage is already in use by another processor.
func (p *Processor) Setup(ctx context.Context, s processor.Setup) error {
	if err := p.Base.Setup(ctx, s); err != nil {
		return err
	}
	p.mu.Lock()
	p.sampleRate = p.cfg.SampleRate
	if p.sampleRate == 0 {
		p.sampleRate = s.AudioOutSampleRate
	}
	p.oneSecond = p.sampleRate * 2
	if p.cfg.Storage != nil && p.bufSize == 0 {
		// Without a buffer size, audio is emitted only when recording stops,
		// so storage would receive the whole call at once.
		p.bufSize = p.oneSecond * storageBufferSecs
	}
	p.mu.Unlock()
	if p.cfg.Storage != nil {
		return p.cfg.Storage.Setup(ctx, s.TaskManager)
	}
	return nil
}

// ProcessFrame taps audio for recording and forwards every frame untouched.
func (p *Processor) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := p.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}

	if _, ok := f.(*frames.StartFrame); ok {
		if p.cfg.EnableTurnAudio {
			p.attachTurnTracker()
		}
		if p.cfg.AutoStart {
			p.startRecording(ctx)
		}
	}

	switch f.(type) {
	case *frames.AudioBufferStartRecordingFrame:
		p.startRecording(ctx)
	case *frames.AudioBufferStopRecordingFrame:
		if err := p.stopRecording(ctx); err != nil {
			return err
		}
	}

	if err := p.record(ctx, f); err != nil {
		return err
	}

	switch f.(type) {
	case *frames.CancelFrame, *frames.EndFrame:
		if err := p.stopRecording(ctx); err != nil {
			return err
		}
	}

	return p.PushFrame(ctx, f, dir)
}

// Cleanup stops the recording, which hands over the audio still buffered and
// raises EventRecordingStopped, waits for the recordings the storage is still
// storing (as long as its cleanup timeout), then waits for the event handlers
// still running and releases the resamplers. A pipeline torn down without an
// EndFrame or a CancelFrame reaching the processor still delivers its last
// audio this way.
//
// The processor is cleaned up whatever stopping returns; an error from either
// is returned.
func (p *Processor) Cleanup(ctx context.Context) error {
	stopErr := p.stopRecording(ctx)
	var storageErr error
	if p.cfg.Storage != nil {
		storageErr = p.cfg.Storage.Cleanup(ctx)
	}
	err := errors.Join(stopErr, storageErr, p.Base.Cleanup(ctx))
	p.mu.Lock()
	if p.inRes != nil {
		p.inRes.Close()
		p.inRes = nil
	}
	if p.outRes != nil {
		p.outRes.Close()
		p.outRes = nil
	}
	p.mu.Unlock()
	return err
}

// StartRecording begins recording: it clears the tracks, starts the resamplers
// afresh and raises EventRecordingStarted. It does nothing if already
// recording.
func (p *Processor) StartRecording(ctx context.Context) { p.startRecording(ctx) }

// StopRecording hands the buffered audio to EventAudioData and
// EventTrackAudioData, stops recording and raises EventRecordingStopped. It
// does nothing if not recording. It fails, and leaves the recording running,
// when the buffered tracks cannot be merged (see MergeAudioBuffers).
//
// It stops at once, so bot audio still queued in the pipeline is not recorded.
// To stop after the queued audio has played, push an
// AudioBufferStopRecordingFrame instead.
func (p *Processor) StopRecording(ctx context.Context) error { return p.stopRecording(ctx) }

// Recording reports whether recording is active.
func (p *Processor) Recording() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.recording
}

// SampleRate is the rate the recording is kept at, in Hz.
func (p *Processor) SampleRate() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.sampleRate
}

// NumChannels is how many channels the merged recording has: 1 mixes the two
// tracks, 2 puts the user on the left and the bot on the right.
func (p *Processor) NumChannels() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.channels
}

// HasAudio reports whether either track holds audio.
func (p *Processor) HasAudio() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.userBuf) > 0 || len(p.botBuf) > 0
}

// MergeAudioBuffers merges the two tracks as they stand into one stream: mixed
// for a mono recording, the user on the left and the bot on the right for a
// stereo one. It returns no audio for any other channel count. A track that
// is not a whole number of 16-bit samples is rejected with
// audio.ErrPartialSample.
func (p *Processor) MergeAudioBuffers() ([]byte, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.mergeLocked(p.userBuf, p.botBuf)
}

// mergeLocked merges two tracks into one stream for the recording's channel
// count. The caller holds p.mu.
func (p *Processor) mergeLocked(user, bot []byte) ([]byte, error) {
	switch p.channels {
	case 1:
		return audio.MixAudio(user, bot)
	case 2:
		return audio.InterleaveStereo(user, bot)
	default:
		return []byte{}, nil
	}
}

func (p *Processor) startRecording(ctx context.Context) {
	p.mu.Lock()
	if p.recording {
		p.mu.Unlock()
		return
	}
	p.recording = true
	p.resetRecording(true)
	// A recording starts its tracks clean rather than with the end of the
	// audio converted before it.
	p.resetResamplersLocked(true, true)
	// Queued under the lock, so the storage gets the recording's start, audio
	// and stop in the order they happened.
	if p.cfg.Storage != nil {
		p.cfg.Storage.StartRecording(p.sampleRate, p.channels)
	}
	p.mu.Unlock()
	p.Events().Call(ctx, EventRecordingStarted, p)
}

func (p *Processor) stopRecording(ctx context.Context) error {
	p.mu.Lock()
	if !p.recording {
		p.mu.Unlock()
		return nil
	}
	snap, err := p.snapshot()
	if err != nil {
		p.mu.Unlock()
		return err
	}
	p.writeToStorage(snap)
	// The turn buffers are kept: a turn still open when the recording stops is
	// reported whole once it ends.
	p.resetRecording(false)
	p.recording = false
	if p.cfg.Storage != nil {
		p.cfg.Storage.StopRecording()
	}
	p.mu.Unlock()

	p.deliver(ctx, snap)
	p.Events().Call(ctx, EventRecordingStopped, p)
	return nil
}

// record buffers one frame's audio when recording, keeping the user and bot
// tracks time-aligned, and flushes once both have reached BufferSize. It runs
// under the lock; the events are raised after it is released.
func (p *Processor) record(ctx context.Context, f frames.Frame) error {
	p.mu.Lock()
	if !p.recording {
		p.mu.Unlock()
		return nil
	}
	p.trackSpeakingLocked(f)

	audio, rate, ch, kind := classify(f)
	var (
		res []byte
		err error
	)
	switch kind {
	case kindUser:
		if res, err = p.resampleInput(audio, rate, ch); err == nil && len(res) > 0 {
			p.addUserAudio(res)
		}
	case kindBot:
		if res, err = p.resampleOutput(audio, rate, ch); err == nil && len(res) > 0 {
			p.addBotAudio(res)
		}
	case kindNone:
		// Not an audio frame; nothing to buffer.
	}
	if err != nil {
		p.mu.Unlock()
		return err
	}

	snap, err := p.takeFullBuffers()
	if err != nil {
		p.mu.Unlock()
		return err
	}
	p.writeToStorage(snap)

	var turn *turnRecording
	if p.cfg.EnableTurnAudio {
		turn = p.recordTurn(f, kind, res)
	}
	p.mu.Unlock()

	p.deliver(ctx, snap)
	p.deliverTurn(ctx, turn)
	return nil
}

// turnRecording is one turn's audio, ready to hand over.
type turnRecording struct {
	user       bool
	audio      []byte
	sampleRate int
}

// recordTurn folds one frame into the turn buffers and reports a turn that has
// just ended. It runs with the lock held; the event is raised after it is
// released.
//
// The user's audio is buffered whether or not they are known to be speaking,
// and trimmed to the last second while they are not: the report that they
// started arrives after they did, so a buffer that only began filling then
// would have lost the beginning of the turn. The bot's is buffered only while it
// speaks, since nothing precedes a turn it decides to take.
func (p *Processor) recordTurn(f frames.Frame, kind audioKind, res []byte) *turnRecording {
	var ended *turnRecording
	switch f.(type) {
	case *frames.UserStoppedSpeakingFrame:
		ended = &turnRecording{user: true, audio: p.userTurnBuf, sampleRate: p.sampleRate}
		p.endUserRun()
	case *frames.BotStoppedSpeakingFrame:
		ended = &turnRecording{audio: p.botTurnBuf, sampleRate: p.sampleRate}
		p.endBotRun()
	}

	switch {
	case kind == kindUser && len(res) > 0:
		p.userTurnBuf = append(p.userTurnBuf, res...)
		if !p.userSpeaking && p.oneSecond > 0 && len(p.userTurnBuf) > p.oneSecond {
			p.userTurnBuf = p.userTurnBuf[len(p.userTurnBuf)-p.oneSecond:]
		}
	case p.botSpeaking && kind == kindBot && len(res) > 0:
		p.botTurnBuf = append(p.botTurnBuf, res...)
	}
	return ended
}

// endUserRun folds the user's finished run of speech into the current turn. It
// runs with the lock held.
func (p *Processor) endUserRun() {
	p.userTurnAudio = append(p.userTurnAudio, p.userTurnBuf...)
	p.userTurnBuf = nil
}

// endBotRun folds the bot's finished run of speech into the current turn. It
// runs with the lock held.
func (p *Processor) endBotRun() {
	p.botTurnAudio = append(p.botTurnAudio, p.botTurnBuf...)
	p.botTurnBuf = nil
}

// attachTurnTracker reports each turn's audio when the tracker ends a turn.
//
// The turn number comes from the same callback that defines the boundary, which
// is what makes it reliable: a barge-in ends one turn and starts the next in the
// same moment, so a number read when the audio arrives is the wrong one.
func (p *Processor) attachTurnTracker() {
	if p.turnTrackerAttached {
		return
	}
	running := p.PipelineWorker()
	var tracker processor.TurnTracker
	if running != nil {
		tracker = running.TurnTracker()
	}
	if tracker == nil {
		slog.Warn("EnableTurnAudio is set but turn tracking is off, so no turn audio will be "+
			"reported. Construct the pipeline worker with EnableTurnTracking set to true.",
			"processor", p.Name())
		return
	}
	tracker.Add(observers.EventTurnEnded, func(ctx context.Context, _ any, args ...any) {
		turn, _ := args[0].(int)
		p.emitTurnAudio(ctx, turn)
	})
	p.turnTrackerAttached = true
}

// emitTurnAudio reports each speaker's audio for a turn that has just ended.
func (p *Processor) emitTurnAudio(ctx context.Context, turn int) {
	p.mu.Lock()
	// A barge-in ends the turn before the bot stops, so the bot's last run is
	// closed here. Closing the user's would pull the start of their interruption
	// into the turn it interrupted.
	p.endBotRun()
	user, bot := p.userTurnAudio, p.botTurnAudio
	rate := p.sampleRate
	p.userTurnAudio, p.botTurnAudio = nil, nil
	p.mu.Unlock()

	if len(user) > 0 {
		p.Events().Call(ctx, EventUserTurnAudio, p, TurnAudioData{
			TurnNumber: turn, Audio: user, SampleRate: rate, NumChannels: 1,
		})
	}
	if len(bot) > 0 {
		p.Events().Call(ctx, EventBotTurnAudio, p, TurnAudioData{
			TurnNumber: turn, Audio: bot, SampleRate: rate, NumChannels: 1,
		})
	}
}

// deliverTurn hands one run of speech over, outside the lock. A run that
// produced no audio is still reported, so a consumer counting runs sees them
// all.
func (p *Processor) deliverTurn(ctx context.Context, r *turnRecording) {
	if r == nil {
		return
	}
	name := EventBotTurnAudioData
	if r.user {
		name = EventUserTurnAudioData
	}
	p.Events().Call(ctx, name, p, AudioData{Audio: r.audio, SampleRate: r.sampleRate, NumChannels: 1})
}

// addUserAudio appends resampled user audio, padding the silence gap since the
// last write and syncing the bot track to the same timestamp (unless the bot is
// speaking). It runs with the lock held.
func (p *Processor) addUserAudio(res []byte) {
	now := time.Now()
	p.userBuf = p.fillSilenceGap(p.userBuf, p.lastUser, now, len(res))
	p.lastUser = new(now)
	if !p.botSpeaking {
		p.botBuf = padTo(p.botBuf, len(p.userBuf))
		p.lastBot = new(time.Now())
	}
	p.userBuf = append(p.userBuf, res...)
}

// addBotAudio appends resampled bot audio, padding the silence gap and syncing
// the user track (unless the user is speaking). It runs with the lock held.
func (p *Processor) addBotAudio(res []byte) {
	now := time.Now()
	p.botBuf = p.fillSilenceGap(p.botBuf, p.lastBot, now, len(res))
	p.lastBot = new(now)
	if !p.userSpeaking {
		p.userBuf = padTo(p.userBuf, len(p.botBuf))
		p.lastUser = new(time.Now())
	}
	p.botBuf = append(p.botBuf, res...)
}

// writeToStorage hands a snapshot's merged audio to the storage, ahead of the
// audio-data events. It runs with the lock held, so the storage gets the audio
// in the order it was recorded.
func (p *Processor) writeToStorage(r *audioSnapshot) {
	if r != nil && p.cfg.Storage != nil {
		p.cfg.Storage.WriteAudio(r.merged)
	}
}

// onRecordingStored reports a recording the storage has stored.
func (p *Processor) onRecordingStored(ctx context.Context, location string) {
	p.Events().Call(ctx, EventRecordingStored, p, location)
}

// onRecordingError reports a recording the storage failed to store.
func (p *Processor) onRecordingError(ctx context.Context, err error) {
	// Only this recording is lost, so the processor stays usable whatever
	// category the error would get.
	p.PushError(ctx, fmt.Sprintf("Recording storage failed: %v", err), err,
		processor.WithErrorCategory(errclass.Unknown))
}

// deliver raises the audio-data events for a snapshot outside the lock.
func (p *Processor) deliver(ctx context.Context, r *audioSnapshot) {
	if r == nil {
		return
	}
	p.Events().Call(ctx, EventAudioData, p, AudioData{
		Audio: r.merged, SampleRate: r.sampleRate, NumChannels: r.channels,
	})
	p.Events().Call(ctx, EventTrackAudioData, p, TrackAudioData{
		User: r.user, Bot: r.bot, SampleRate: r.sampleRate, NumChannels: r.channels,
	})
}

// audioSnapshot is a snapshot of the buffered audio to hand to the events.
type audioSnapshot struct {
	merged     []byte
	user       []byte
	bot        []byte
	sampleRate int
	channels   int
}

// snapshot aligns the two tracks and copies them out. It returns nil when there
// is no audio, and fails when the tracks cannot be merged. It must be called
// with the lock held.
func (p *Processor) snapshot() (*audioSnapshot, error) {
	if len(p.userBuf) == 0 && len(p.botBuf) == 0 {
		return nil, nil //nolint:nilnil // no audio means no recording to hand over
	}
	// Pad the shorter track so both end at the same timestamp.
	target := max(len(p.userBuf), len(p.botBuf))
	user := padTo(append([]byte(nil), p.userBuf...), target)
	bot := padTo(append([]byte(nil), p.botBuf...), target)
	merged, err := p.mergeLocked(user, bot)
	if err != nil {
		return nil, err
	}
	return &audioSnapshot{merged: merged, user: user, bot: bot, sampleRate: p.sampleRate, channels: p.channels}, nil
}

// takeFullBuffers takes the buffered audio once both tracks have reached the
// buffer size, and returns nil until then.
//
// The tracks fill up in turns, so one is usually a frame or so behind the other.
// Padding it here would put silence in the middle of its audio, so both are cut
// where the shorter one ends, and what the longer one has beyond that is kept
// for next time. A speaker who is quiet doesn't hold the audio back, since their
// track is kept in sync with silence.
//
// It must be called with the lock held.
func (p *Processor) takeFullBuffers() (*audioSnapshot, error) {
	end := min(len(p.userBuf), len(p.botBuf))
	if p.bufSize <= 0 || end < p.bufSize {
		return nil, nil //nolint:nilnil // the tracks are not full, so there is nothing to hand over
	}
	userRest, botRest := slices.Clone(p.userBuf[end:]), slices.Clone(p.botBuf[end:])
	p.userBuf, p.botBuf = p.userBuf[:end], p.botBuf[:end]
	snap, err := p.snapshot()
	p.userBuf, p.botBuf = userRest, botRest
	return snap, err
}

// resetRecording clears the session tracks and forgets when each was last
// written, so the first audio of the next recording injects no silence in front
// of itself. clearTurnAudio says whether the turn buffers go with them.
//
// Starting a recording clears them: a turn half-heard before the recording
// began belongs to nothing this recording will report. Stopping one keeps them,
// so a turn still open when the recording stops is reported whole once it ends
// rather than losing whatever had been gathered by then.
//
// It must be called with the lock held.
func (p *Processor) resetRecording(clearTurnAudio bool) {
	p.userBuf = nil
	p.botBuf = nil
	if clearTurnAudio {
		p.resetTurnAudio()
	}
	p.lastUser = nil
	p.lastBot = nil
}

// resetTurnAudio clears both the run of speech in progress and everything each
// speaker has said so far in the current turn. It must be called with the lock
// held.
func (p *Processor) resetTurnAudio() {
	p.userTurnBuf = nil
	p.botTurnBuf = nil
	p.userTurnAudio = nil
	p.botTurnAudio = nil
}

// fillSilenceGap pads buf with silence for any wall-clock gap since it was last
// written, beyond the incoming frame's own duration. It must be called with the
// lock held.
func (p *Processor) fillSilenceGap(buf []byte, last *time.Time, now time.Time, frameBytes int) []byte {
	if last == nil || p.sampleRate == 0 {
		return buf
	}
	elapsed := now.Sub(*last)
	frameDur := time.Duration(float64(frameBytes) / float64(p.sampleRate*2) * float64(time.Second))
	gap := elapsed - frameDur
	if gap > silenceGapThreshold {
		sb := int(gap.Seconds() * float64(p.sampleRate) * 2)
		sb -= sb % 2 // keep 16-bit alignment
		if sb > 0 {
			buf = append(buf, make([]byte, sb)...)
		}
	}
	return buf
}

// trackSpeakingLocked follows who is speaking, which decides where silence is
// written, and starts a track's resampler afresh where its audio resumes after a
// pause. The caller holds p.mu.
func (p *Processor) trackSpeakingLocked(f frames.Frame) {
	switch f.(type) {
	case *frames.UserStartedSpeakingFrame:
		p.userSpeaking = true
	case *frames.UserStoppedSpeakingFrame:
		p.userSpeaking = false
	case *frames.BotStartedSpeakingFrame:
		p.botSpeaking = true
		// No bot audio arrives between replies, so each reply starts the
		// resampler clean instead of with the end of the previous one.
		p.resetResamplersLocked(false, true)
	case *frames.BotStoppedSpeakingFrame:
		p.botSpeaking = false
	case *frames.UserMuteStoppedFrame:
		// Likewise for user audio, which does not arrive while the user is
		// muted.
		p.resetResamplersLocked(true, false)
	}
}

// resetResamplersLocked discards the audio the input and output resamplers
// hold, as asked. The caller holds p.mu.
func (p *Processor) resetResamplersLocked(input, output bool) {
	if input && p.inRes != nil {
		p.inRes.Clear()
	}
	if output && p.outRes != nil {
		p.outRes.Clear()
	}
}

// resampleInput mixes a frame's audio down to mono and resamples it to the
// recording sample rate. Audio the resampler rejects, or cannot convert, fails
// the frame.
func (p *Processor) resampleInput(pcm []byte, rate, channels int) ([]byte, error) {
	return p.resampleTrack(&p.inRes, &p.inRate, audio.MixChannels(pcm, channels), rate)
}

// resampleOutput mixes a frame's audio down to mono and resamples it to the
// recording sample rate. Audio the resampler rejects, or cannot convert, fails
// the frame.
func (p *Processor) resampleOutput(pcm []byte, rate, channels int) ([]byte, error) {
	return p.resampleTrack(&p.outRes, &p.outRate, audio.MixChannels(pcm, channels), rate)
}

// resampleTrack converts one track's mono audio from rate to the recording
// rate. Audio already at the recording rate is returned as it is. The track's
// resampler is built on the first audio that needs converting and converts
// from that rate only: audio at another rate fails, as does a pair of rates no
// resampler can be built for. The caller holds p.mu.
func (p *Processor) resampleTrack(res **resample.Resampler, from *int, pcm []byte, rate int) ([]byte, error) {
	if rate == p.sampleRate {
		return pcm, nil
	}
	if *res == nil {
		r, err := resample.New(rate, p.sampleRate, 1)
		if err != nil {
			return nil, err
		}
		*res, *from = r, rate
	} else if *from != rate {
		return nil, fmt.Errorf("%w: expected %d->%d, got %d->%d",
			errResamplerRates, *from, p.sampleRate, rate, p.sampleRate)
	}
	return (*res).Process(pcm)
}

type audioKind int

const (
	kindNone audioKind = iota
	kindUser
	kindBot
)

// classify reports whether a frame carries user or bot audio, returning the raw
// PCM, its sample rate and channel count.
func classify(f frames.Frame) (audio []byte, rate, channels int, kind audioKind) {
	switch fr := f.(type) {
	case frames.InputAudioFrame:
		a := fr.AudioData()
		return a.Audio, a.SampleRate, a.NumChannels, kindUser
	case frames.OutputAudioFrame:
		a := fr.AudioData()
		return a.Audio, a.SampleRate, a.NumChannels, kindBot
	default:
		return nil, 0, 0, kindNone
	}
}

// padTo appends silence to buf until it reaches at least target bytes.
func padTo(buf []byte, target int) []byte {
	if len(buf) < target {
		buf = append(buf, make([]byte, target-len(buf))...)
	}
	return buf
}
