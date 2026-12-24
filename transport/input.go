package transport

import (
	"context"
	"encoding/json"
	"log/slog"
	"slices"
	"sync"

	"github.com/gojargo/jargo/audio"
	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline/capabilities"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
)

// BaseInput is the head of a pipeline: it turns received audio into
// InputAudioRawFrames and pushes them downstream. A concrete transport embeds
// it and implements InputDriver to supply the media reading; the driver calls
// PushAudioFrame for each chunk of audio it receives.
//
// The audio received is queued, and a task of the session (the audio task)
// takes it from there, runs it through the input filter and pushes it on.
type BaseInput struct {
	*processor.Base
	params Params
	self   InputDriver
	// filter is the input audio filter while it works. It is cleared when the
	// filter fails to start or fails while filtering, so audio passes through
	// unfiltered.
	filter audio.Filter

	sampleRate int

	// audioTask is the audio task. It is created and canceled from the frame
	// handling only.
	audioTask *tasks.Task

	// mu guards what a driver reads from wherever it delivers audio.
	mu     sync.Mutex
	paused bool
	// audioInQueue is the audio waiting for the audio task. It is made anew
	// each time the task is created, so a restart does not replay audio from
	// before it.
	audioInQueue *tasks.Queue[frames.InputAudioFrame]
}

// NewBaseInput builds a BaseInput. self is the embedding transport, used to
// dispatch StartReading/StopReading and to process frames. opts are the
// processor's, processor.WithName among them.
func NewBaseInput(name string, params Params, self InputDriver, opts ...processor.Option) *BaseInput {
	bi := &BaseInput{params: params, self: self, filter: params.AudioInFilter}
	bi.Base = processor.New(name, self, opts...)

	var unsupported []string
	for source := range params.VideoInSources {
		if !self.SupportsVideoInSource(source) {
			unsupported = append(unsupported, source)
		}
	}
	if len(unsupported) > 0 {
		slices.Sort(unsupported)
		slog.Warn("video_in_sources aren't supported and will be ignored",
			"processor", name, "sources", unsupported)
	}
	return bi
}

// SupportsVideoInSource reports whether this transport captures a video source
// listed in Params.VideoInSources as its user connects. A transport that does
// overrides it; a listed source it reports false for is ignored, with a
// warning. The default captures none.
//
// It is called while the transport is being built, so an override must answer
// from the source alone.
func (bi *BaseInput) SupportsVideoInSource(string) bool { return false }

// PushVideoFrame pushes an image read from the user's video downstream, when
// video input is enabled and the transport is not paused.
func (bi *BaseInput) PushVideoFrame(ctx context.Context, f frames.InputImageFrame) {
	if !bi.params.VideoInEnabled {
		return
	}
	bi.mu.Lock()
	paused := bi.paused
	bi.mu.Unlock()
	if paused {
		return
	}
	_ = bi.PushFrame(ctx, f, processor.Downstream)
}

// AnswerImageRequests completes image requests that no frame will answer, with
// an error result naming why. The tool call that made each request would
// otherwise never finish.
func (bi *BaseInput) AnswerImageRequests(
	ctx context.Context, requests []*frames.UserImageRequestFrame, reason string,
) {
	if len(requests) == 0 {
		return
	}
	slog.Warn(reason, "processor", bi.Name())
	result, err := json.Marshal(map[string]string{"error": reason})
	if err != nil {
		slog.Error("encode an image request error", "processor", bi.Name(), "err", err)
		return
	}
	for _, request := range requests {
		if request.ResultCallback == nil {
			continue
		}
		if err := request.ResultCallback(ctx, string(result), nil); err != nil {
			slog.Warn("image request result callback failed", "processor", bi.Name(), "err", err)
		}
	}
}

// SampleRate is the input sample rate in Hz, set when the transport starts.
func (bi *BaseInput) SampleRate() int { return bi.sampleRate }

// Params returns the transport parameters.
func (bi *BaseInput) Params() Params { return bi.params }

// AudioInFilter is the input audio filter while it works: nil when none is
// set, and once it fails, when audio passes through unfiltered.
func (bi *BaseInput) AudioInFilter() audio.Filter { return bi.filter }

// SetAudioInFilter replaces the input audio filter, nil for none. Set it before
// the transport starts: the filter is started with the transport and stopped
// with it.
func (bi *BaseInput) SetAudioInFilter(f audio.Filter) {
	// The params hold the filter to stop with the transport, even after it
	// fails and stops being applied.
	bi.params.AudioInFilter = f
	bi.filter = f
}

// StartReading is the default no-op; a concrete transport overrides it.
func (bi *BaseInput) StartReading(context.Context) error { return nil }

// StopReading is the default no-op; a concrete transport overrides it.
func (bi *BaseInput) StopReading(context.Context, *frames.EndFrame) error { return nil }

// CancelReading is the default no-op; a concrete transport overrides it.
func (bi *BaseInput) CancelReading(context.Context, *frames.CancelFrame) error { return nil }

// SetTransportReady makes the input ready for the audio it reads: it starts
// the audio task, with an empty queue, if audio input is enabled. A transport
// calls it once it is connected, at the end of its StartReading; the base calls
// it again as StartReading returns, which does nothing if the transport did.
// Audio pushed before it is dropped.
func (bi *BaseInput) SetTransportReady(ctx context.Context) {
	bi.createAudioTask(ctx)
}

// StartAudioStreaming is the default no-op; a concrete transport overrides it to
// begin streaming audio from its source.
func (bi *BaseInput) StartAudioStreaming(context.Context) error { return nil }

// EnableAudioInStreamOnStart sets whether the transport streams audio as soon as
// it starts. A transport that reads Params.AudioInStreamsOnStart when it starts
// can be told otherwise through this, up until then.
func (bi *BaseInput) EnableAudioInStreamOnStart(enabled bool) {
	slog.Debug("audio streaming on start", "processor", bi.Name(), "enabled", enabled)
	bi.params.AudioInStreamOnStart = &enabled
}

// PushAudioFrame queues a received audio frame to be pushed downstream by the
// audio task. The driver calls it for each chunk of audio it reads from the
// transport. It never blocks, so it can be called from anywhere, a goroutine
// reading the transport included.
func (bi *BaseInput) PushAudioFrame(_ context.Context, f frames.InputAudioFrame) {
	if !bi.params.AudioInEnabled {
		return
	}
	bi.mu.Lock()
	paused, queue := bi.paused, bi.audioInQueue
	bi.mu.Unlock()
	if paused || queue == nil {
		return
	}
	queue.Put(f)
}

// Capabilities is the media this transport receives from the user: audio and
// video as the parameters enable them, and screen shares.
//
// Whether screen shares are received is unknown when video input is enabled
// with no VideoInSources, since the application then decides which sources to
// capture, and when the transport does not capture screen shares through
// VideoInSources.
func (bi *BaseInput) Capabilities() capabilities.BotCapabilities {
	var screenIn *bool
	switch {
	case !bi.params.VideoInEnabled:
		screenIn = new(false)
	case bi.self.SupportsVideoInSource(ScreenVideoSource) && len(bi.params.VideoInSources) > 0:
		_, listed := bi.params.VideoInSources[ScreenVideoSource]
		screenIn = new(listed)
	}
	return capabilities.BotCapabilities{
		AudioIn:  new(bi.params.AudioInEnabled),
		VideoIn:  new(bi.params.VideoInEnabled),
		ScreenIn: screenIn,
	}
}

// PushTransportMessage emits a message received from the client as an
// InputTransportMessageFrame. A concrete transport calls it when an application
// message arrives (for example off a data channel).
//
// It is broadcast rather than pushed one way, so whatever handles client
// messages hears them wherever it sits: a processor placed ahead of the input
// transport reads them traveling upstream, one placed behind it reads them
// traveling downstream. Only the copy going its way reaches it, so it handles
// the message once.
func (bi *BaseInput) PushTransportMessage(ctx context.Context, raw []byte) {
	bi.PushParticipantMessage(ctx, raw, "")
}

// PushParticipantMessage is PushTransportMessage for a transport that knows who
// sent the message. The frame carries participantID as its ParticipantID, so
// whatever handles the message can tell whose it was.
func (bi *BaseInput) PushParticipantMessage(ctx context.Context, raw []byte, participantID string) {
	_ = bi.BroadcastFrame(ctx, func() frames.Frame {
		f := frames.NewInputTransportMessageFrame(raw)
		f.ParticipantID = participantID
		return f
	})
}

// PushClientConnected reports that a remote participant has connected. A
// concrete transport calls it where its own connection tells it one arrived; on
// a transport a client dials into, that has already happened by the time the
// pipeline runs, so it is reported as the transport starts reading.
//
// It goes downstream from the head of the pipeline, in order with the StartFrame
// that opened the run, which is what lets an observer time how long the call
// took to become answerable.
func (bi *BaseInput) PushClientConnected(ctx context.Context) {
	_ = bi.PushFrame(ctx, frames.NewClientConnectedFrame(), processor.Downstream)
}

// PushClientDisconnected reports that a client has left: clientID names the
// participant on a transport with several, and is empty on one with a single
// client. A concrete transport calls it as it learns of it, before anything that
// waits, so whatever forgets the client has the frame ahead of the messages of
// the next one.
//
// It is broadcast, as the client's messages are, so it reaches whatever handles
// them on either side of the transport.
func (bi *BaseInput) PushClientDisconnected(ctx context.Context, clientID string) {
	_ = bi.BroadcastFrame(ctx, func() frames.Frame { return frames.NewClientDisconnectedFrame(clientID) })
}

// PushBotConnected reports that the bot itself has joined the session. Only a
// transport where the bot joins something has this to report: a room on a media
// server, where the bot is a participant like any other. On a transport a client
// dials into directly there is nothing to join, and nothing is reported.
func (bi *BaseInput) PushBotConnected(ctx context.Context) {
	_ = bi.PushFrame(ctx, frames.NewBotConnectedFrame(), processor.Downstream)
}

// Setup resolves the rate the transport reads at. A rate configured on the
// transport wins; otherwise it takes the pipeline's input rate, which it knows
// from the moment it is set up rather than when the StartFrame arrives.
func (bi *BaseInput) Setup(ctx context.Context, s processor.Setup) error {
	if err := bi.Base.Setup(ctx, s); err != nil {
		return err
	}
	if err := bi.params.Validate(); err != nil {
		return err
	}
	bi.sampleRate = pick(bi.params.AudioInSampleRate, s.AudioInSampleRate)

	// The filter starts here and stops in Cleanup, the only two calls guaranteed
	// to happen exactly once. Started from the StartFrame instead, a session that
	// is stopped and started again would start it twice without an intervening
	// stop, which a filter holding a shared resource pays for by taking that
	// resource twice.
	if bi.filter != nil {
		if err := bi.filter.Start(ctx, bi.sampleRate); err != nil {
			bi.disableAudioInFilter(ctx, "Audio input filter failed to start", err)
		}
	}
	return nil
}

// ProcessFrame handles the transport lifecycle and forwards frames.
func (bi *BaseInput) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := bi.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	switch fr := f.(type) {
	case *frames.StartFrame:
		// Push StartFrame before starting so every processor downstream is
		// initialized before audio begins to flow.
		if err := bi.PushFrame(ctx, f, dir); err != nil {
			return err
		}
		return bi.startStreaming(ctx)
	case *frames.CancelFrame:
		if err := bi.cancel(ctx, fr); err != nil {
			return err
		}
		return bi.PushFrame(ctx, f, dir)
	case frames.InputAudioFrame:
		// Audio pushed in from upstream (by the RTVI processor, say) goes down
		// the same filtering path as audio read from the transport itself,
		// rather than being forwarded on as a plain frame.
		//
		// It travels as a copy. The filter writes its output back into the
		// frame it is given, and this frame arrived by being pushed, so an
		// observer was handed it and reads it on its own goroutine: the write
		// and that read are the same field. Audio the transport read itself
		// has never been pushed when it reaches the filter, so it needs none
		// of this.
		bi.PushAudioFrame(ctx, unshared(fr))
		return nil
	case *frames.EndFrame:
		// Push EndFrame before stopping, because stopping waits for the audio
		// task to finish.
		if err := bi.PushFrame(ctx, f, dir); err != nil {
			return err
		}
		return bi.stop(ctx, fr)
	case *frames.StopFrame:
		if err := bi.PushFrame(ctx, f, dir); err != nil {
			return err
		}
		bi.pause(ctx)
		return nil
	case *frames.InputTransportStartAudioStreamingFrame:
		return bi.self.StartAudioStreaming(ctx)
	case frames.FilterControlFrame:
		// Every filter control (switching the filter on or off, or changing its
		// settings) is the input filter's to apply. With no filter here it is
		// meant for one further down, so it travels on.
		if bi.filter == nil {
			return bi.PushFrame(ctx, f, dir)
		}
		return bi.filter.ProcessFrame(ctx, fr)
	default:
		return bi.PushFrame(ctx, f, dir)
	}
}

// Cleanup cleans the processor up, then stops the audio task and the input
// filter. It does not stop the transport's reading: a transport with a
// connection to tear down at cleanup does so in a Cleanup of its own, after
// this one.
//
// The audio task and the filter stop on the session's loop, as one step among
// its tasks: the pipeline cleans up from a goroutine of its own, and the frame
// that ended the session may still be stopping the same task.
func (bi *BaseInput) Cleanup(ctx context.Context) error {
	err := bi.Base.Cleanup(ctx)
	bi.EventLoop().Run(func() {
		bi.cancelAudioTask(ctx)

		// Paired with the start in Setup, and made even when the filter
		// failed, to release whatever its Start acquired before failing. The
		// audio task has finished by now, so no Filter call can race with this
		// Stop.
		if bi.params.AudioInFilter != nil {
			_ = bi.params.AudioInFilter.Stop(ctx)
		}
	})
	return err
}

// startStreaming starts the transport: the driver's reading, which connects
// it, then the audio task, once the transport is ready for the audio it reads.
func (bi *BaseInput) startStreaming(ctx context.Context) error {
	bi.mu.Lock()
	bi.paused = false
	bi.mu.Unlock()

	if err := bi.self.StartReading(ctx); err != nil {
		return err
	}
	bi.SetTransportReady(ctx)
	return nil
}

// pause stops received audio from reaching the pipeline while leaving the
// transport reading, so the pipeline can be stopped and started again without
// tearing the connection down. Canceling the audio task and starting a fresh
// one also drops whatever was already queued, so a restart does not replay
// audio from before the stop.
func (bi *BaseInput) pause(ctx context.Context) {
	bi.mu.Lock()
	bi.paused = true
	bi.mu.Unlock()

	// Cancel the task, so the queue is cleared, and start it again.
	bi.cancelAudioTask(ctx)
	bi.createAudioTask(ctx)
}

// stop ends the input on a graceful end: the audio task, then the driver's
// reading.
func (bi *BaseInput) stop(ctx context.Context, f *frames.EndFrame) error {
	bi.cancelAudioTask(ctx)
	return bi.self.StopReading(ctx, f)
}

// cancel ends the input on a cancel: the audio task, then the driver's
// reading.
func (bi *BaseInput) cancel(ctx context.Context, f *frames.CancelFrame) error {
	bi.cancelAudioTask(ctx)
	return bi.self.CancelReading(ctx, f)
}

// createAudioTask starts the audio task with an empty queue, if audio input is
// enabled and the task is not running already.
func (bi *BaseInput) createAudioTask(ctx context.Context) {
	if bi.audioTask != nil || !bi.params.AudioInEnabled {
		return
	}
	queue := tasks.NewQueue[frames.InputAudioFrame]()
	bi.mu.Lock()
	bi.audioInQueue = queue
	bi.mu.Unlock()
	bi.audioTask = bi.CreateTask(context.WithoutCancel(ctx), "audio", func(ctx context.Context) {
		bi.audioTaskHandler(ctx, queue)
	})
}

// cancelAudioTask stops the audio task and waits for it.
func (bi *BaseInput) cancelAudioTask(ctx context.Context) {
	if bi.audioTask == nil {
		return
	}
	_ = bi.CancelTask(ctx, bi.audioTask, processor.DefaultCancelTaskTimeout)
	bi.audioTask = nil
}

// audioTaskHandler takes the received audio off the queue, runs it through
// the input filter, and pushes it downstream when passthrough is set.
//
// The filter runs whatever passthrough is set to. It is stateful, so feeding it
// only the audio that happens to be forwarded would leave it working from a
// signal with holes in it.
func (bi *BaseInput) audioTaskHandler(ctx context.Context, queue *tasks.Queue[frames.InputAudioFrame]) {
	t := tasks.Current()
	for {
		f, ok := queue.Get(ctx, t)
		if !ok {
			return
		}
		// Skip a frame left with no audio (the filter buffering it, say).
		if !bi.applyFilter(ctx, f) {
			continue
		}
		if bi.params.AudioInPassesThrough() {
			_ = bi.PushFrame(ctx, f, processor.Downstream)
		}
	}
}

// applyFilter runs the input filter over the frame's audio, in place, and
// reports whether there is anything left to push. It returns false when the
// filter buffered the audio with nothing to emit yet.
//
// The audio is replaced on the frame rather than copied onto a new one, so what
// travels on is the frame the transport produced: the source it names and the
// moment it carries belong to that frame and are not the filter's to drop.
func (bi *BaseInput) applyFilter(ctx context.Context, f frames.InputAudioFrame) bool {
	audio := f.AudioData()
	if bi.filter == nil {
		return len(audio.Audio) > 0
	}
	filtered, err := bi.filter.Filter(ctx, audio.Audio)
	if err != nil {
		// The frame keeps its original audio. Audio the filter was still
		// holding from earlier frames (less than one block) is lost.
		bi.disableAudioInFilter(ctx, "Audio input filter failed", err)
		return len(audio.Audio) > 0
	}
	audio.Audio = filtered
	return len(filtered) > 0
}

// disableAudioInFilter reports a failed input filter and passes audio through
// for the rest of the session.
func (bi *BaseInput) disableAudioInFilter(ctx context.Context, msg string, err error) {
	bi.filter = nil
	// A broken filter says nothing about the transport, so the error is
	// reported without a category that would mark the transport unusable.
	bi.PushError(ctx, msg, err, processor.WithErrorCategory(errclass.Unknown))
}

// unshared returns a frame the filtering path may write into, for one that
// something else is already holding.
//
// It keeps the frame's identity, so what travels on is still the frame that was
// pushed in rather than a new one appearing mid-pipeline, and it shares the
// audio rather than duplicating it, which a filter only ever reads.
func unshared(f frames.InputAudioFrame) frames.InputAudioFrame {
	switch fr := f.(type) {
	case *frames.UserAudioRawFrame:
		cp := *fr
		return &cp
	case *frames.InputAudioRawFrame:
		cp := *fr
		return &cp
	default:
		return f
	}
}

func pick(a, b int) int {
	if a != 0 {
		return a
	}
	return b
}
