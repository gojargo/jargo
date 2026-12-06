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

// errNativeDTMFUnimplemented is returned by a transport that reports native DTMF
// support without providing it.
//
//nolint:gochecknoglobals // sentinel error
var errNativeDTMFUnimplemented = errors.New("transport: native DTMF reported as supported but not implemented")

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
	// filterStarted reports whether Setup started the output filter, which
	// Cleanup then stops, whether or not it came up.
	filterStarted bool

	sendersMu sync.RWMutex
	senders   map[string]*mediaSender
}

// NewBaseOutput builds a BaseOutput. self is the embedding transport, used to
// dispatch WriteAudio and to process frames.
func NewBaseOutput(name string, params Params, self OutputDriver) *BaseOutput {
	bo := &BaseOutput{params: params, self: self, filter: params.AudioOutFilter, senders: map[string]*mediaSender{}}
	bo.Base = processor.New(name, self)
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

// WriteAudio is the default no-op; a concrete transport overrides it. A base
// with no transport under it sends nothing, so it reports the audio as unsent.
func (bo *BaseOutput) WriteAudio(context.Context, frames.OutputAudioFrame) (bool, error) {
	return false, nil
}

// SendMessage is the default no-op; a concrete transport overrides it.
func (bo *BaseOutput) SendMessage(context.Context, frames.OutputTransportMessage) error {
	return nil
}

// SupportsNativeDTMF reports whether the transport signals a keypress itself.
// The default is false, so the keys are sounded as audio instead. A transport
// whose protocol carries keypresses overrides this and WriteDTMFNative, which
// keeps the keys out of the audio a recording would capture.
func (bo *BaseOutput) SupportsNativeDTMF() bool { return false }

// WriteDTMFNative signals the keys over the transport's own protocol. A
// transport that answers true to SupportsNativeDTMF overrides this; the default
// says it did not, which is what makes claiming support without implementing it
// an error rather than silence.
func (bo *BaseOutput) WriteDTMFNative(context.Context, frames.DTMFOutput) error {
	return errNativeDTMFUnimplemented
}

// WriteDTMF sends the keys the frame carries, natively when the transport can
// and as audio when it cannot.
func (bo *BaseOutput) WriteDTMF(ctx context.Context, f frames.DTMFOutput) error {
	if bo.self.SupportsNativeDTMF() {
		return bo.self.WriteDTMFNative(ctx, f)
	}
	return bo.writeDTMFAudio(ctx, f)
}

// writeDTMFAudio sounds each key in turn as a tone and writes it like any other
// audio, which is how a keypress reaches a call that has only an audio path.
func (bo *BaseOutput) writeDTMFAudio(ctx context.Context, f frames.DTMFOutput) error {
	for _, button := range f.Keys() {
		pcm, err := dtmf.Tone(button, bo.sampleRate)
		if err != nil {
			return err
		}
		audio := frames.NewOutputAudioRawFrame(pcm, bo.sampleRate, 1)
		if _, err := bo.self.WriteAudio(ctx, audio); err != nil {
			return err
		}
	}
	return nil
}

// WriteTransportFrame is the default no-op; a concrete transport overrides it.
func (bo *BaseOutput) WriteTransportFrame(context.Context, frames.Frame) error { return nil }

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

// WriteVideoFrame is the default no-op; a concrete transport that sends video
// overrides it. A base with no transport under it sends nothing, so it reports
// the image as unsent.
func (bo *BaseOutput) WriteVideoFrame(context.Context, *frames.OutputImageRawFrame) (bool, error) {
	return false, nil
}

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
		bo.filterStarted = true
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
		// The barge-in cuts the stream the frame names. Another destination is
		// carrying something else (background audio, say), and cutting that too
		// would silence what the interruption was never about.
		if s := bo.senderFor(f); s != nil {
			s.handleInterruption(ctx)
		}
		return nil
	case *frames.OutputDTMFUrgentFrame:
		// Urgent, so the keys go out ahead of the audio already queued, for a
		// keypress answering a prompt that is still playing.
		if err := bo.WriteDTMF(ctx, fr); err != nil {
			return err
		}
		return nil
	case *frames.OutputTransportMessageUrgentFrame:
		// Urgent, so it goes out at once, ahead of whatever is queued, and is
		// not forwarded on.
		bo.sendTransportMessage(ctx, fr)
		return nil
	case frames.SystemFrame:
		// A system frame outranks the queue and is forwarded as it arrives.
		return bo.PushFrame(ctx, f, dir)
	default:
		if dir != processor.Downstream {
			return bo.PushFrame(ctx, f, dir)
		}
		return bo.handleFrame(ctx, f)
	}
}

// handleFrame routes one downstream frame to the sender for the destination it
// names. Audio is buffered and chunked, a mixer control reaches that stream's
// mixer, a frame carrying a presentation timestamp waits on the clock, and
// anything else is queued behind the audio already there so it is forwarded in
// step with playback rather than as it arrives.
func (bo *BaseOutput) handleFrame(ctx context.Context, f frames.Frame) error {
	s := bo.senderFor(f)
	if s == nil {
		return nil
	}
	switch fr := f.(type) {
	case frames.OutputAudioFrame:
		s.handleAudioFrame(f)
	case frames.OutputImageFrame, *frames.SpriteFrame:
		s.handleImageFrame(f)
		if _, ok := f.(*frames.AssistantImageRawFrame); ok {
			// It goes on, to be written into the conversation by the assistant
			// aggregator.
			s.handleSyncFrame(ctx, f)
		}
	case frames.MixerControlFrame:
		if s.mixer != nil {
			_ = s.mixer.ProcessFrame(ctx, fr)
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

// Cleanup stops the senders, the output filter and the processor.
//
// The senders are torn down on the session's loop, as one step among its
// tasks: the pipeline cleans up from a goroutine of its own, and the frame
// that ended the session may still be stopping the same tasks.
func (bo *BaseOutput) Cleanup(ctx context.Context) error {
	bo.EventLoop().Run(func() {
		bo.eachSender(func(s *mediaSender) { s.cleanup(ctx) })
		// Paired with the start in Setup, and made even when the filter
		// failed, to release whatever its Start acquired before failing. The
		// audio tasks have finished by now, so no Filter call can race with
		// this Stop.
		if bo.filterStarted {
			bo.filterStarted = false
			_ = bo.params.AudioOutFilter.Stop(ctx)
		}
	})
	// Free the resampler handles after the base stops the process goroutine, so
	// no in-flight resample touches a freed native resampler.
	err := bo.Base.Cleanup(ctx)
	bo.eachSender(func(s *mediaSender) { s.closeResampler() })
	return err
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

// eachSender runs fn over every sender.
func (bo *BaseOutput) eachSender(fn func(*mediaSender)) {
	bo.sendersMu.RLock()
	senders := make([]*mediaSender, 0, len(bo.senders))
	for _, s := range bo.senders {
		senders = append(senders, s)
	}
	bo.sendersMu.RUnlock()

	for _, s := range senders {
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
	bo.eachSender(func(s *mediaSender) { s.stop(ctx, f) })
	if err := bo.self.StopWriting(ctx, f); err != nil {
		return err
	}
	return bo.PushFrame(ctx, f, dir)
}

// handleCancel cancels the senders, lets the transport end its media path, and
// only then pushes the CancelFrame on.
func (bo *BaseOutput) handleCancel(ctx context.Context, f *frames.CancelFrame, dir processor.Direction) error {
	bo.eachSender(func(s *mediaSender) { s.cancel(ctx) })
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
	senders := make([]*mediaSender, 0, len(bo.senders))
	for _, s := range bo.senders {
		senders = append(senders, s)
	}
	bo.sendersMu.Unlock()

	for _, s := range senders {
		s.start(ctx)
	}
	return nil
}

// sendTransportMessage hands a message frame to the concrete transport, which
// encodes it. It serves both message frames: the ordered one, which reaches here
// in step with the surrounding audio, and the urgent one, which is a system
// frame and so arrives ahead of anything queued.
//
// The frame travels rather than an encoded payload, so a transport whose wire
// format is supplied as a serializer can hand the frame to it. That is also
// where a message the wire does not carry is dropped: the RTVI protocol a
// browser client speaks means nothing on a telephony provider's media stream,
// and only the serializer knows which of the two it is writing to.
//
// A failure is logged, not returned. A returned error becomes an ErrorFrame, and
// anything that reports errors to the client turns that into another message to
// send: if the connection is what failed, sending the report fails too and the
// pipeline feeds itself errors until it runs out of memory. A connection that
// cannot carry a message cannot carry the complaint about it either.
func (bo *BaseOutput) sendTransportMessage(ctx context.Context, f frames.OutputTransportMessage) {
	if err := bo.self.SendMessage(ctx, f); err != nil && !canceled(ctx) {
		slog.Error("send transport message", "processor", bo.Name(), "err", err)
	}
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
