package transport

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/gojargo/jargo/audio"
	"github.com/gojargo/jargo/audio/dtmf"
	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline/capabilities"
	"github.com/gojargo/jargo/processor"
)

const (
	// botVADStop is how long a speech stream has to stay silent before the
	// bot counts as having stopped speaking. It applies only to a speech stream,
	// which carries silence between utterances; TTS output is ended by its
	// TTSStoppedFrame instead.
	botVADStop = 350 * time.Millisecond

	// botVADStopFallback is the fallback, used when nothing reaches the
	// output at all: with no audio and no stop frame for this long, the bot
	// counts as having stopped speaking.
	botVADStopFallback = 3 * time.Second

	// botSpeakingFramePeriod is how often a BotSpeakingFrame is broadcast while
	// the bot holds the floor. It only has an effect while it stays longer than
	// one chunk's duration.
	botSpeakingFramePeriod = 200 * time.Millisecond
)

// defaultDestination is the sender that serves frames carrying no destination of
// their own. A transport that exposes only one outgoing stream uses just this
// one.
const defaultDestination = ""

// defaultOut10msChunks is how many 10 ms chunks of audio are written at a time
// when the parameters name no number.
const defaultOut10msChunks = 4

// BaseOutput is the tail of a pipeline: it routes each outgoing frame to the
// sender for the destination the frame names, and each sender buffers audio,
// slices it into fixed-size chunks, and hands each chunk to the concrete
// transport to send. Chunking into small, uniform pieces keeps output latency
// low and makes interruptions responsive. A concrete transport embeds it and
// implements OutputDriver to send the audio.
//
// The per-destination state lives on mediaSender rather than here, so a
// transport that carries several outgoing streams (several tracks, say) keeps
// one buffer, one mixer and one speaking state per stream instead of sharing
// one set between them.
type BaseOutput struct {
	*processor.Base
	params Params
	self   OutputDriver

	sampleRate int
	channels   int
	chunkSize  int

	// filter is the output audio filter while it works. It is cleared when the
	// filter fails to start or fails while filtering, so audio passes through
	// unfiltered.
	filter audio.Filter

	sendersMu sync.RWMutex
	senders   map[string]*mediaSender
	// senderOrder is the destinations of senders, the default one first.
	senderOrder []string
}

// NewBaseOutput builds a BaseOutput. self is the embedding transport, used to
// write frames and to process them. opts are the processor's,
// processor.WithName among them.
func NewBaseOutput(name string, params Params, self OutputDriver, opts ...processor.Option) *BaseOutput {
	bo := &BaseOutput{params: params, self: self, filter: params.AudioOutFilter, senders: map[string]*mediaSender{}}
	bo.Base = processor.New(name, self, opts...)
	warnDeprecatedHooks(self)
	return bo
}

// PlaysOutput marks this processor as a transport's output end.
//
// A frame pushed from here has been through the playback clock, so it carries
// the timing of what the caller actually hears; the same frame on its way in has
// not. Something reporting what the bot is saying keys on that difference, and
// the marker is how it recognizes the output end without depending on which
// transport it is.
func (bo *BaseOutput) PlaysOutput() {}

// Capabilities is the media this transport sends to the user: audio and video
// as the parameters enable them.
func (bo *BaseOutput) Capabilities() capabilities.BotCapabilities {
	return capabilities.BotCapabilities{
		AudioOut: new(bo.params.AudioOutEnabled),
		VideoOut: new(bo.params.VideoOutEnabled),
	}
}

// SampleRate is the output sample rate in Hz, set when the transport starts.
func (bo *BaseOutput) SampleRate() int { return bo.sampleRate }

// ChunkSize is the size in bytes of the audio chunks the output writes, set when
// the transport starts.
func (bo *BaseOutput) ChunkSize() int { return bo.chunkSize }

// Params returns the transport parameters.
func (bo *BaseOutput) Params() Params { return bo.params }

// WriteFrame is the default for a base with no transport under it: it writes
// nothing, so it reports every frame as unwritten.
func (bo *BaseOutput) WriteFrame(context.Context, frames.Frame) (bool, error) {
	return false, nil
}

// SupportsNativeDTMF reports whether the transport signals a keypress itself.
// The default is false, so the keys are sounded as audio instead. A transport
// whose protocol carries keypresses overrides this and writes the DTMF frames
// it is given in WriteFrame, which keeps the keys out of the audio a recording
// would capture.
func (bo *BaseOutput) SupportsNativeDTMF() bool { return false }

// writeFrameOrOverride writes f through WriteFrame, or through the deprecated
// per-kind hook the transport still implements for it.
func (bo *BaseOutput) writeFrameOrOverride(ctx context.Context, f frames.Frame) (bool, error) {
	audio, isAudio := f.(frames.OutputAudioFrame)
	image, isVideo := f.(*frames.OutputImageRawFrame)
	message, isMessage := f.(frames.OutputTransportMessage)
	if isAudio {
		if w, ok := bo.self.(AudioFrameWriter); ok {
			return w.WriteAudio(ctx, audio)
		}
	}
	if isVideo {
		if w, ok := bo.self.(VideoFrameWriter); ok {
			return w.WriteVideoFrame(ctx, image)
		}
	}
	if isMessage {
		if w, ok := bo.self.(MessageSender); ok {
			return true, w.SendMessage(ctx, message)
		}
	}
	if !isAudio && !isVideo && !isMessage {
		if w, ok := bo.self.(TransportFrameWriter); ok {
			return true, w.WriteTransportFrame(ctx, f)
		}
	}
	return bo.self.WriteFrame(ctx, f)
}

// handleDTMFFrame sends the keys a DTMF frame carries, natively when the
// transport can and as audio when it cannot.
func (bo *BaseOutput) handleDTMFFrame(ctx context.Context, f frames.DTMFOutput) error {
	if bo.self.SupportsNativeDTMF() {
		return bo.writeDTMFNative(ctx, f)
	}
	return bo.writeDTMFAudio(ctx, f)
}

// writeDTMFNative hands the DTMF frame to the transport's WriteFrame, warning
// when the transport claims native DTMF but does not write it.
func (bo *BaseOutput) writeDTMFNative(ctx context.Context, f frames.DTMFOutput) error {
	written, err := bo.self.WriteFrame(ctx, f)
	if err != nil {
		return err
	}
	if !written {
		slog.Warn("transport supports native DTMF, but WriteFrame didn't write the frame",
			"processor", bo.Name(), "frame", f.Name())
	}
	return nil
}

// writeDTMFAudio sounds each key in turn as a tone and writes it like any other
// audio, which is how a keypress reaches a call that has only an audio path.
func (bo *BaseOutput) writeDTMFAudio(ctx context.Context, f frames.DTMFOutput) error {
	for _, button := range f.Keys() {
		pcm, err := dtmf.LoadAudio(button, bo.sampleRate)
		if err != nil {
			return err
		}
		audio := frames.NewOutputAudioRawFrame(pcm, bo.sampleRate, 1)
		if _, err := bo.writeFrameOrOverride(ctx, audio); err != nil {
			return err
		}
	}
	return nil
}

// SendAudio queues an audio frame into the output, as if it had come down the
// pipeline. It may be called from any goroutine.
func (bo *BaseOutput) SendAudio(ctx context.Context, f frames.OutputAudioFrame) error {
	return bo.queueOnLoop(ctx, f)
}

// SendImage queues an image frame (an image or a sprite) into the output, as if
// it had come down the pipeline. It may be called from any goroutine.
func (bo *BaseOutput) SendImage(ctx context.Context, f frames.Frame) error {
	return bo.queueOnLoop(ctx, f)
}

// queueOnLoop queues f downstream as one step of the session's loop.
func (bo *BaseOutput) queueOnLoop(ctx context.Context, f frames.Frame) error {
	var err error
	bo.EventLoop().Run(func() { err = bo.QueueFrame(ctx, f, processor.Downstream) })
	return err
}

// StartWriting is the default no-op; a concrete transport overrides it to open
// its outgoing media path.
func (bo *BaseOutput) StartWriting(context.Context) error { return nil }

// StopWriting is the default no-op; a concrete transport overrides it to end
// its outgoing media path on a graceful end.
func (bo *BaseOutput) StopWriting(context.Context, *frames.EndFrame) error { return nil }

// CancelWriting is the default no-op; a concrete transport overrides it to end
// its outgoing media path on a cancel.
func (bo *BaseOutput) CancelWriting(context.Context, *frames.CancelFrame) error { return nil }

// RegisterAudioDestination is the default no-op; a concrete transport overrides
// it to open the outgoing stream a destination names.
func (bo *BaseOutput) RegisterAudioDestination(context.Context, string) error { return nil }

// RegisterVideoDestination is the default no-op; a concrete transport overrides
// it to open the outgoing video stream a destination names.
func (bo *BaseOutput) RegisterVideoDestination(context.Context, string) error { return nil }

// Setup resolves the rate the transport writes at. A rate configured on the
// transport wins; otherwise it takes the pipeline's output rate, which it knows
// from the moment it is set up rather than when the StartFrame arrives.
func (bo *BaseOutput) Setup(ctx context.Context, s processor.Setup) error {
	if err := bo.Base.Setup(ctx, s); err != nil {
		return err
	}
	if err := bo.params.Validate(); err != nil {
		return err
	}
	bo.sampleRate = pick(bo.params.AudioOutSampleRate, s.AudioOutSampleRate)
	if bo.params.AudioOutEnabled {
		source := "pipeline"
		if bo.params.AudioOutSampleRate != 0 {
			source = "transport params"
		}
		slog.DebugContext(ctx, "output audio sample rate", "processor", bo.Name(),
			"sample_rate", bo.sampleRate, "from", source)
	}

	// The audio shape is settled here rather than when the pipeline starts,
	// because it is known as soon as the transport is set up and every sender
	// built later is sized to it.
	bo.channels = bo.params.AudioOutChannels
	if bo.channels == 0 {
		bo.channels = 1
	}
	chunks := bo.params.AudioOut10msChunks
	if chunks == 0 {
		chunks = defaultOut10msChunks
	}
	bytesPer10ms := bo.sampleRate / 100 * bo.channels * 2
	bo.chunkSize = bytesPer10ms * chunks

	// The filter starts here and stops in Cleanup, the only two calls guaranteed
	// to happen exactly once.
	if bo.filter != nil {
		if err := bo.filter.Start(ctx, bo.sampleRate); err != nil {
			bo.disableAudioOutFilter(ctx, "Audio output filter failed to start", err)
		}
	}
	return nil
}

// ProcessFrame handles the transport lifecycle and routes frames to the sender
// for the destination they name.
func (bo *BaseOutput) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := bo.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	_, isSystem := f.(frames.SystemFrame)
	_, isOutput := f.(frames.OutputFrame)
	_, isInput := f.(frames.InputFrame)
	switch fr := f.(type) {
	case *frames.StartFrame:
		return bo.handleStart(ctx, f, dir)
	case *frames.EndFrame:
		return bo.handleEnd(ctx, fr, dir)
	case *frames.CancelFrame:
		return bo.handleCancel(ctx, fr, dir)
	case *frames.InterruptionFrame:
		if err := bo.PushFrame(ctx, f, dir); err != nil {
			return err
		}
		return bo.handleFrame(ctx, f)
	}
	switch {
	case isOutput && isSystem:
		// Written from either direction, so a processor after the transport can
		// reach it by pushing one upstream. It goes no further.
		return bo.handleFrame(ctx, f)
	case isInput:
		return bo.PushFrame(ctx, f, dir)
	case dir == processor.Upstream:
		if err := bo.PushFrame(ctx, f, dir); err != nil {
			return err
		}
		return bo.handleUpstreamFrame(ctx, f)
	case passesRightAway(f):
		if err := bo.PushFrame(ctx, f, dir); err != nil {
			return err
		}
		return bo.handleFrame(ctx, f)
	default:
		return bo.handleFrame(ctx, f)
	}
}

// handleFrame routes a frame to the sender for the destination it names. An
// interruption cuts that stream, a system frame or heartbeat is written right
// away, audio is buffered and chunked, a frame carrying a presentation
// timestamp waits on the clock, and anything else is queued behind the audio
// already there, so it is written and forwarded in step with playback rather
// than as it arrives.
func (bo *BaseOutput) handleFrame(ctx context.Context, f frames.Frame) error {
	s := bo.senderFor(f)
	if s == nil {
		return nil
	}
	if _, ok := f.(*frames.InterruptionFrame); ok {
		s.handleInterruption(ctx)
		return nil
	}
	if passesRightAway(f) {
		return s.handleImmediateFrame(ctx, f)
	}
	switch fr := f.(type) {
	case frames.OutputAudioFrame:
		return s.handleAudioFrame(f)
	case frames.OutputImageFrame, *frames.SpriteFrame:
		s.handleImageFrame(f)
		if _, ok := f.(*frames.AssistantImageRawFrame); ok {
			// It goes on, to be written into the conversation by the assistant
			// aggregator.
			s.handleSyncFrame(ctx, f)
		}
	case *frames.TTSStoppedFrame:
		return s.handleTTSStopped(ctx, fr)
	default:
		if pts, timed := f.Base().PTS(); timed {
			s.handleTimedFrame(pts, f)
			return nil
		}
		s.handleSyncFrame(ctx, f)
	}
	return nil
}

// passesRightAway reports whether a frame going downstream is passed on and
// written as it arrives, rather than in step with the audio queued before it:
// a system frame, or a heartbeat, since heartbeats track processor progress
// independently of audio playout.
func passesRightAway(f frames.Frame) bool {
	switch f.(type) {
	case frames.SystemFrame, *frames.HeartbeatFrame:
		return true
	}
	return false
}

// handleUpstreamFrame writes a frame that came from downstream right away.
// Output frames from upstream go on unwritten unless they are system frames
// (those were written already), as do the audio control frames, which only
// mean something in order with the audio going downstream.
func (bo *BaseOutput) handleUpstreamFrame(ctx context.Context, f frames.Frame) error {
	if _, ok := f.(frames.OutputFrame); ok {
		return nil
	}
	switch f.(type) {
	case frames.MixerControlFrame, frames.FilterControlFrame, *frames.VolumeFrame, *frames.VolumeGainFrame:
		return nil
	}
	if s := bo.senderFor(f); s != nil {
		return s.handleImmediateFrame(ctx, f)
	}
	return nil
}

// Cleanup stops the senders, the output filter and the processor.
//
// The senders are torn down on the session's loop, as one step among its
// tasks: the pipeline cleans up from a goroutine of its own, and the frame
// that ended the session may still be stopping the same tasks.
func (bo *BaseOutput) Cleanup(ctx context.Context) error {
	var senderErr error
	bo.EventLoop().Run(func() {
		bo.eachSender(func(s *mediaSender) { senderErr = errors.Join(senderErr, s.cleanup(ctx)) })
		// Paired with the start in Setup, and made even when the filter
		// failed, to release whatever its Start acquired before failing. The
		// audio tasks have finished by now, so no Filter call can race with
		// this Stop.
		if bo.params.AudioOutFilter != nil {
			_ = bo.params.AudioOutFilter.Stop(ctx)
		}
	})
	// Free the resampler handles after the base stops the process goroutine, so
	// no in-flight resample touches a freed native resampler.
	err := bo.Base.Cleanup(ctx)
	bo.eachSender(func(s *mediaSender) { s.closeResampler() })
	return errors.Join(senderErr, err)
}

// senderFor returns the sender serving the destination f names. A frame for a
// destination that was never registered is dropped with a warning rather than
// being sent somewhere it was not addressed to.
func (bo *BaseOutput) senderFor(f frames.Frame) *mediaSender {
	dest := f.Base().TransportDestination()

	bo.sendersMu.RLock()
	s, ok := bo.senders[dest]
	bo.sendersMu.RUnlock()

	if !ok {
		slog.Warn("transport: destination not registered",
			"processor", bo.Name(), "destination", dest, "frame", f.Name())
		return nil
	}
	return s
}

// allSenders returns every sender, the default one first and the others in the
// order their destinations were registered.
func (bo *BaseOutput) allSenders() []*mediaSender {
	bo.sendersMu.RLock()
	defer bo.sendersMu.RUnlock()
	senders := make([]*mediaSender, 0, len(bo.senderOrder))
	for _, d := range bo.senderOrder {
		senders = append(senders, bo.senders[d])
	}
	return senders
}

// eachSender runs fn over every sender.
func (bo *BaseOutput) eachSender(fn func(*mediaSender)) {
	for _, s := range bo.allSenders() {
		fn(s)
	}
}

// mixerFor returns the mixer serving a destination. A per-destination mapping
// picks by name; a single mixer serves the default destination only, so a
// transport with several streams does not silently mix the same auxiliary audio
// into all of them.
func (bo *BaseOutput) mixerFor(destination string) audio.Mixer {
	if m, ok := bo.params.AudioOutMixers[destination]; ok {
		return m
	}
	if destination == defaultDestination {
		return bo.params.AudioOutMixer
	}
	return nil
}

// filterFor returns the output filter a destination runs. The filter belongs to
// the default destination, like a single mixer.
func (bo *BaseOutput) filterFor(destination string) audio.Filter {
	if destination != defaultDestination {
		return nil
	}
	return bo.filter
}

// disableAudioOutFilter reports a failed output filter and passes audio
// through for the rest of the session.
func (bo *BaseOutput) disableAudioOutFilter(ctx context.Context, msg string, err error) {
	bo.filter = nil
	// A broken filter says nothing about the transport, so the error is
	// reported without a category that would mark the transport unusable.
	bo.PushError(ctx, msg, err, processor.WithErrorCategory(errclass.Unknown))
}

// handleStart forwards the StartFrame before starting, so every processor is
// initialized before anything else is processed. Opening the outgoing media path
// can take a while, and nothing downstream should wait behind it. The audio
// shape the senders are sized to was settled in Setup.
func (bo *BaseOutput) handleStart(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := bo.PushFrame(ctx, f, dir); err != nil {
		return err
	}
	if err := bo.startStreaming(ctx); err != nil {
		return err
	}
	// Report ready only once the senders exist, so nothing released by it can
	// queue audio for a stream that cannot carry it yet.
	return bo.PushFrame(ctx, frames.NewOutputTransportReadyFrame(), processor.Upstream)
}

// handleEnd stops the output on a graceful end. What is still due is delivered
// first: the audio queued, and the frames held for their timestamp, each at its
// time, so the last words of a goodbye reach the conversation and the
// transcripts ahead of the end. The transport then ends its own media path, and
// only once it has is the EndFrame pushed on, so the whole pipeline stops in
// order and nothing the transport sends as it ends races the pipeline's
// teardown.
func (bo *BaseOutput) handleEnd(ctx context.Context, f *frames.EndFrame, dir processor.Direction) error {
	for _, s := range bo.allSenders() {
		if err := s.stop(ctx, f); err != nil {
			return err
		}
	}
	if err := bo.self.StopWriting(ctx, f); err != nil {
		return err
	}
	return bo.PushFrame(ctx, f, dir)
}

// handleCancel cancels the senders, lets the transport end its media path, and
// only then pushes the CancelFrame on.
func (bo *BaseOutput) handleCancel(ctx context.Context, f *frames.CancelFrame, dir processor.Direction) error {
	for _, s := range bo.allSenders() {
		if err := s.cancel(ctx); err != nil {
			return err
		}
	}
	if err := bo.self.CancelWriting(ctx, f); err != nil {
		return err
	}
	return bo.PushFrame(ctx, f, dir)
}

// startStreaming opens the transport's own media path, then makes the transport
// ready. A failure leaves the transport not ready: no sender is started and no
// OutputTransportReadyFrame is sent.
func (bo *BaseOutput) startStreaming(ctx context.Context) error {
	if err := bo.self.StartWriting(ctx); err != nil {
		return fmt.Errorf("open the outgoing media path: %w", err)
	}
	return bo.setTransportReady(ctx)
}

// setTransportReady registers the outgoing streams and starts a sender for each.
// It runs once the media path is open, so nothing is queued for a stream that
// cannot carry it yet. Reporting the transport ready is separate, because that
// has to wait for the StartFrame to have gone downstream first.
func (bo *BaseOutput) setTransportReady(ctx context.Context) error {
	// The default sender always exists: it serves every frame that names no
	// destination of its own.
	//
	// A sender carries both audio and video, so a name listed as both an audio
	// and a video destination gets one sender.
	destinations := []string{defaultDestination}
	addDestination := func(d string) {
		if !slices.Contains(destinations, d) {
			destinations = append(destinations, d)
		}
	}
	for _, d := range bo.params.AudioOutDestinations {
		if d == defaultDestination {
			continue
		}
		if err := bo.self.RegisterAudioDestination(ctx, d); err != nil {
			return fmt.Errorf("register audio destination %s: %w", d, err)
		}
		addDestination(d)
	}
	for _, d := range bo.params.VideoOutDestinations {
		if d == defaultDestination {
			continue
		}
		if err := bo.self.RegisterVideoDestination(ctx, d); err != nil {
			return fmt.Errorf("register video destination %s: %w", d, err)
		}
		addDestination(d)
	}

	bo.sendersMu.Lock()
	bo.senders = make(map[string]*mediaSender, len(destinations))
	for _, d := range destinations {
		bo.senders[d] = newMediaSender(bo, d)
	}
	bo.senderOrder = destinations
	bo.sendersMu.Unlock()

	for _, s := range bo.allSenders() {
		if err := s.start(ctx); err != nil {
			return err
		}
	}
	return nil
}

// outputAudio extracts the PCM, sample rate and channel count from a bot audio
// frame.
func outputAudio(f frames.Frame) (pcm []byte, sampleRate, channels int) {
	if fr, ok := f.(frames.OutputAudioFrame); ok {
		a := fr.AudioData()
		return a.Audio, a.SampleRate, a.NumChannels
	}
	return nil, 0, 0
}

// isOutputAudio reports whether f is a bot audio frame, whatever audio it
// carries: a filter still buffering leaves it with none.
func isOutputAudio(f frames.Frame) bool {
	_, ok := f.(frames.OutputAudioFrame)
	return ok
}

// setOutputAudio replaces the PCM a bot audio frame carries, leaving everything
// else about the frame alone.
func setOutputAudio(f frames.Frame, pcm []byte) {
	if fr, ok := f.(frames.OutputAudioFrame); ok {
		fr.AudioData().Audio = pcm
	}
}

// chunkBuilder returns the constructor for f's own frame type, so a chunk sliced
// out of f is rebuilt as the same kind of frame rather than flattened to a plain
// OutputAudioRawFrame.
func chunkBuilder(f frames.Frame) func(pcm []byte, sampleRate, numChannels int) frames.Frame {
	switch f.(type) {
	case *frames.TTSAudioRawFrame:
		return func(pcm []byte, rate, ch int) frames.Frame {
			return frames.NewTTSAudioRawFrame(pcm, rate, ch)
		}
	case *frames.SpeechOutputAudioRawFrame:
		return func(pcm []byte, rate, ch int) frames.Frame {
			return frames.NewSpeechOutputAudioRawFrame(pcm, rate, ch)
		}
	default:
		return func(pcm []byte, rate, ch int) frames.Frame {
			return frames.NewOutputAudioRawFrame(pcm, rate, ch)
		}
	}
}

// padChunk copies b into a fresh chunk of size bytes, zero-padding the remainder
// with silence (a zero S16LE sample is silent). A turn's trailing sub-chunk is
// always shorter than a full chunk; padding it lets it flush through downstream
// encoders that only emit whole frames (Opus), instead of stalling there until
// the next turn supplies the missing bytes. If b already fills a chunk it is
// returned unchanged.
func padChunk(b []byte, size int) []byte {
	if len(b) >= size {
		return b
	}
	chunk := make([]byte, size)
	copy(chunk, b)
	return chunk
}
