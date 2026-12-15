// Package controller drives a voice-activity detector and reports what it hears.
// It owns the detection state and the watch for audio that stops arriving, and
// it reports speech starting, continuing and stopping through handlers the
// caller supplies.
//
// It is separate from the pipeline processor that usually hosts it (see
// processor/vadproc) so that anything else needing the same detection can drive
// it too: a speech-to-speech service running its own detection alongside the
// provider's, say. It sits beside the detector rather than inside a processor
// for that reason.
//
// It is its own package rather than part of audio/vad because it works in
// frames, and the frames package refers to vad.Params.
package controller

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/gojargo/jargo/audio/vad"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
)

// DefaultAudioIdleTimeout is how long the audio can stop arriving mid-speech
// before the user is taken to have stopped.
const DefaultAudioIdleTimeout = time.Second

// DefaultSpeechActivityPeriod is the least time between two reports that the
// user is still speaking.
const DefaultSpeechActivityPeriod = 200 * time.Millisecond

// Handlers receives what the controller decides. Any of them may be nil.
type Handlers struct {
	// OnSpeechStarted reports that the user began speaking.
	OnSpeechStarted func(ctx context.Context)
	// OnSpeechStopped reports that the user stopped speaking, including when the
	// audio stopped arriving rather than going quiet.
	OnSpeechStopped func(ctx context.Context)
	// OnSpeechActivity reports that the user is still speaking. It fires while
	// speech is being heard, at most once per SpeechActivityPeriod.
	OnSpeechActivity func(ctx context.Context)
	// OnPushFrame sends a frame through whatever hosts the controller.
	OnPushFrame func(ctx context.Context, f frames.Frame, dir processor.Direction)
	// OnBroadcastFrame sends a frame both ways through whatever hosts the
	// controller. build is called once per direction.
	OnBroadcastFrame func(ctx context.Context, build func() frames.Frame)
}

// Config configures a Controller.
type Config struct {
	// AudioIdleTimeout is how long to wait, with the user speaking and no audio
	// arriving at all, before taking the speech to have stopped. It covers the
	// audio going away mid-utterance, a muted microphone being the usual case:
	// the detector never sees the silence that would have ended the speech, so
	// without this the user is left speaking for good.
	//
	// Leave it nil for DefaultAudioIdleTimeout. A zero duration turns the watch
	// off, so it is a pointer rather than a plain value: the two have to be told
	// apart, and a struct field cannot say which of them it was left as.
	AudioIdleTimeout *time.Duration

	// SpeechActivityPeriod is the least time between two OnSpeechActivity
	// reports. Speech is heard one short chunk at a time, and whatever is
	// counting on the user still being there needs to hear about it far less
	// often than that, so the report is paced rather than made per chunk.
	//
	// Leave it nil for DefaultSpeechActivityPeriod. A zero duration reports
	// every chunk, so it is a pointer rather than a plain value: the two have to
	// be told apart, and a struct field cannot say which of them it was left as.
	SpeechActivityPeriod *time.Duration
}

// Controller drives a detector over incoming audio and reports what it hears.
type Controller struct {
	analyzer       vad.Analyzer
	handlers       Handlers
	idleTimeout    time.Duration
	activityPeriod time.Duration

	// taskManager creates the audio idle task. It is the one the controller
	// was set up with.
	taskManager *tasks.Manager

	// mu guards the speaking state, which the audio idle task reads and writes
	// alongside whatever is feeding in audio, and the task itself, which Stop
	// reaches from the teardown as well as from the frame handling.
	mu          sync.Mutex
	speaking    bool
	lastAudioAt time.Time
	// activityAt is when the last OnSpeechActivity went out, which is what paces
	// the next one.
	activityAt time.Time
	// audioIdleTask ends the speech when the audio stops arriving.
	audioIdleTask *tasks.Task
}

// New builds a Controller around analyzer. The analyzer is required.
func New(analyzer vad.Analyzer, handlers Handlers, cfg Config) *Controller {
	idle := DefaultAudioIdleTimeout
	if cfg.AudioIdleTimeout != nil {
		idle = *cfg.AudioIdleTimeout
	}
	activity := DefaultSpeechActivityPeriod
	if cfg.SpeechActivityPeriod != nil {
		activity = *cfg.SpeechActivityPeriod
	}
	return &Controller{
		analyzer:       analyzer,
		handlers:       handlers,
		idleTimeout:    idle,
		activityPeriod: activity,
	}
}

// Analyzer returns the detector the controller runs.
func (c *Controller) Analyzer() vad.Analyzer { return c.analyzer }

// Params returns the detection parameters in force.
func (c *Controller) Params() vad.Params { return c.analyzer.Params() }

// ProcessFrame drives the detector from one frame. It acts on incoming audio and
// on a request to change the parameters; anything else it ignores. Its owner
// starts and stops it around the session with Start and Stop. It returns the
// error of an analysis that failed, with nothing reported for that audio, and
// of parameters the detector could not take, which are then not reported.
func (c *Controller) ProcessFrame(ctx context.Context, f frames.Frame) error {
	switch fr := f.(type) {
	case frames.InputAudioFrame:
		return c.handleAudio(ctx, fr.AudioData())
	case *frames.VADParamsUpdateFrame:
		if err := c.analyzer.SetParams(fr.Params); err != nil {
			return err
		}
		c.ReportParams(ctx)
	}
	return nil
}

// Start announces the parameters the detector runs with and starts the audio
// idle task, which watches for the audio going missing. Its owner calls it on
// the StartFrame. It pairs with Stop.
//
// The task runs from here rather than from Setup because it looks for audio
// going missing mid-turn, and there is no audio to miss until the session starts.
func (c *Controller) Start(ctx context.Context) {
	c.ReportParams(ctx)
	c.createAudioIdleTask(ctx)
}

// Stop cancels the audio idle task and waits for it, leaving the detector
// alone. Its owner calls it at the end of the session: left running, the task
// reports what ending looks like rather than anything real, since no audio
// arrives once the session is over. The detector may be shared, so releasing
// it waits for Cleanup.
func (c *Controller) Stop() { c.cancelAudioIdleTask() }

// Cleanup stops the audio idle task and releases the detector.
func (c *Controller) Cleanup() {
	c.Stop()
	if c.analyzer != nil {
		_ = c.analyzer.Close()
	}
}

// PushFrame sends a frame through whatever hosts the controller.
func (c *Controller) PushFrame(ctx context.Context, f frames.Frame, dir processor.Direction) {
	if c.handlers.OnPushFrame != nil {
		c.handlers.OnPushFrame(ctx, f, dir)
	}
}

// BroadcastFrame sends a frame both ways through whatever hosts the controller.
func (c *Controller) BroadcastFrame(ctx context.Context, build func() frames.Frame) {
	if c.handlers.OnBroadcastFrame != nil {
		c.handlers.OnBroadcastFrame(ctx, build)
	}
}

// ReportParams broadcasts the detection parameters in force, so a processor
// downstream can size its own behavior to them.
func (c *Controller) ReportParams(ctx context.Context) {
	params := c.analyzer.Params()
	c.BroadcastFrame(ctx, func() frames.Frame {
		vp := params
		return frames.NewSpeechControlParamsFrame(&vp, nil)
	})
}

// Setup sets the detector to the pipeline's input rate, which is known from the
// moment the controller is set up, and keeps the task manager the audio idle
// task is created with. The audio idle watch counts from here until the first
// audio arrives.
//
// The detector analyzes the input audio as it arrives, at the input rate. One
// that does not support that rate (Silero takes only 8000 and 16000 Hz) fails
// the setup with its error: run the pipeline input at a rate it supports.
func (c *Controller) Setup(s processor.Setup) error {
	c.mu.Lock()
	c.taskManager = s.TaskManager
	c.lastAudioAt = time.Now()
	c.mu.Unlock()
	return c.analyzer.SetSampleRate(s.AudioInSampleRate)
}

// handleAudio runs detection over one chunk and reports what it heard.
//
// The audio is stamped as arrived before it is analyzed, so the idle watch does
// not take the audio to have stopped while a chunk is still being analyzed. The
// verdict is weighed against the speaking state from before the analysis.
func (c *Controller) handleAudio(ctx context.Context, f *frames.AudioRawData) error {
	c.mu.Lock()
	c.lastAudioAt = time.Now()
	wasSpeaking := c.speaking
	c.mu.Unlock()

	state, err := c.analyzer.AnalyzeAudio(f.Audio)
	if err != nil {
		return err
	}

	now := time.Now()

	c.mu.Lock()
	started := state == vad.StateSpeaking && !wasSpeaking
	stopped := state == vad.StateQuiet && wasSpeaking
	c.speaking = wasSpeaking
	switch {
	case started:
		c.speaking = true
	case stopped:
		c.speaking = false
	}
	// Speech arrives one short chunk at a time, and nothing counting on the user
	// still being there needs telling that often, so the report is paced.
	activityDue := c.speaking && now.Sub(c.activityAt) >= c.activityPeriod
	if activityDue {
		c.activityAt = now
	}
	c.mu.Unlock()

	switch {
	case started:
		if c.handlers.OnSpeechStarted != nil {
			c.handlers.OnSpeechStarted(ctx)
		}
	case stopped:
		if c.handlers.OnSpeechStopped != nil {
			c.handlers.OnSpeechStopped(ctx)
		}
	}

	if activityDue && c.handlers.OnSpeechActivity != nil {
		c.handlers.OnSpeechActivity(ctx)
	}
	return nil
}

// createAudioIdleTask starts the audio idle task, unless it is turned off or
// running already.
func (c *Controller) createAudioIdleTask(ctx context.Context) {
	if c.idleTimeout <= 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.audioIdleTask != nil {
		return
	}
	// Detached from the frame's context, which does not outlive the frame.
	c.audioIdleTask = c.taskManager.CreateTask(context.WithoutCancel(ctx),
		"VADController::audio_idle_handler", c.audioIdleHandler)
}

// cancelAudioIdleTask cancels the audio idle task and waits for it.
//
// It waits whether or not it was the one to cancel: a second stop returning
// while the task is still running would let the cleanup behind it go ahead
// with the task still reporting.
func (c *Controller) cancelAudioIdleTask() {
	c.mu.Lock()
	task, tm := c.audioIdleTask, c.taskManager
	c.mu.Unlock()
	if task == nil {
		return
	}
	_ = tm.CancelTask(context.Background(), task, processor.DefaultCancelTaskTimeout)
	c.mu.Lock()
	if c.audioIdleTask == task {
		c.audioIdleTask = nil
	}
	c.mu.Unlock()
}

// audioIdleHandler ends the user's speech when no audio has arrived for the
// idle timeout. The detector only ever hears silence as speech ending, so
// audio that stops mid-utterance (a microphone muted part-way through,
// typically) would otherwise leave the user speaking for good, and the turn
// would never close.
func (c *Controller) audioIdleHandler(ctx context.Context) {
	for {
		c.mu.Lock()
		deadline := c.lastAudioAt.Add(c.idleTimeout)
		c.mu.Unlock()

		if remaining := time.Until(deadline); remaining > 0 {
			// Audio is still recent, so wait out only what is left of the window.
			if tasks.Sleep(ctx, remaining) != nil {
				return
			}
			continue
		}

		c.mu.Lock()
		idled := c.speaking
		if idled {
			c.speaking = false
		}
		c.mu.Unlock()

		if idled {
			slog.Warn("vad: no audio while the user was speaking, ending the speech",
				"timeout", c.idleTimeout)
			if c.handlers.OnSpeechStopped != nil {
				c.handlers.OnSpeechStopped(ctx)
			}
		}

		// Wait for the next idle window.
		if tasks.Sleep(ctx, c.idleTimeout) != nil {
			return
		}
	}
}
