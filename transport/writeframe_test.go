package transport_test

import (
	"bytes"
	"context"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/audio"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/transport"
	"github.com/gojargo/jargo/workers"
)

// Frames reach WriteFrame when they take effect.

// writingOutput records every frame it is asked to write, in order. Audio
// writes wait for holdAudio when it is set, and take as long as the audio
// plays, as a real transport's do: an output with a mixer writes silence
// whenever its queue is empty, and the bubble's clock only moves while every
// goroutine waits.
type writingOutput struct {
	*transport.BaseOutput
	native bool
	// declines makes WriteFrame report every frame as not written.
	declines  bool
	holdAudio chan struct{}

	mu      sync.Mutex
	written []frames.Frame
}

func newWritingOutput(p transport.Params) *writingOutput {
	o := &writingOutput{}
	o.BaseOutput = transport.NewBaseOutput("WritingOutput", p, o)
	return o
}

func (o *writingOutput) SupportsNativeDTMF() bool { return o.native }

func (o *writingOutput) WriteFrame(ctx context.Context, f frames.Frame) (bool, error) {
	o.mu.Lock()
	o.written = append(o.written, f)
	hold := o.holdAudio
	o.mu.Unlock()
	af, audio := f.(frames.OutputAudioFrame)
	if !audio {
		return !o.declines, nil
	}
	if hold != nil {
		var err error
		tasks.Await(func() {
			select {
			case <-hold:
			case <-ctx.Done():
				err = ctx.Err()
			}
		})
		if err != nil {
			return false, err
		}
	}
	d := af.AudioData()
	if err := tasks.Sleep(ctx, audioDuration(len(d.Audio), d.SampleRate, d.NumChannels)); err != nil {
		return false, err
	}
	return !o.declines, nil
}

// audioDuration is how long n bytes of 16-bit PCM play for.
func audioDuration(n, sampleRate, channels int) time.Duration {
	if sampleRate <= 0 || channels <= 0 {
		return 0
	}
	return time.Duration(n/(2*channels)) * time.Second / time.Duration(sampleRate)
}

func (o *writingOutput) writtenFrames() []frames.Frame {
	o.mu.Lock()
	defer o.mu.Unlock()
	return slices.Clone(o.written)
}

func (o *writingOutput) wrote(f frames.Frame) bool {
	return slices.Contains(o.writtenFrames(), f)
}

func (o *writingOutput) writtenAudio() []frames.Frame {
	var audio []frames.Frame
	for _, f := range o.writtenFrames() {
		if _, ok := f.(frames.OutputAudioFrame); ok {
			audio = append(audio, f)
		}
	}
	return audio
}

// passedFrame is a frame that left the output, and the way it went.
type passedFrame struct {
	frame frames.Frame
	dir   processor.Direction
}

// outputRun is an output running alone in a pipeline, with the frames that
// left it either way.
type outputRun struct {
	worker *pipeline.Worker

	mu     sync.Mutex
	passed []passedFrame
}

func (r *outputRun) add(f frames.Frame, dir processor.Direction) {
	r.mu.Lock()
	r.passed = append(r.passed, passedFrame{f, dir})
	r.mu.Unlock()
}

// pushes is how many times f left the output in direction dir.
func (r *outputRun) pushes(f frames.Frame, dir processor.Direction) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, p := range r.passed {
		if p.frame == f && p.dir == dir {
			n++
		}
	}
	return n
}

func (r *outputRun) pushed(f frames.Frame) bool {
	return r.pushes(f, processor.Downstream)+r.pushes(f, processor.Upstream) > 0
}

// runWriting runs o alone in a pipeline until the test ends. RTVI is off, so
// the only frames written are the ones the test sends and the output makes.
func runWriting(t *testing.T, o processor.Processor) *outputRun {
	t.Helper()
	run := &outputRun{}
	run.worker = pipeline.NewWorker(pipeline.New(o), pipeline.WorkerConfig{
		Params:                  pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
		EnableRTVI:              new(false),
		ReachedDownstreamFilter: pipeline.AnyFrame,
		ReachedUpstreamFilter:   pipeline.AnyFrame,
	})
	event.On(&run.worker.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
		run.add(f, processor.Downstream)
	})
	event.On(&run.worker.Registry, pipeline.EventFrameReachedUpstream, func(_ context.Context, f frames.Frame) {
		run.add(f, processor.Upstream)
	})
	runDone := make(chan error, 1)
	go func() { runDone <- run.worker.Run(context.Background(), workers.Params{}) }()
	t.Cleanup(func() {
		run.worker.Cancel(context.Background(), "")
		select {
		case <-runDone:
		case <-time.After(5 * time.Second):
			t.Error("the output did not shut down")
		}
	})
	// Let the output start before anything is sent.
	time.Sleep(100 * time.Millisecond)
	return run
}

// writeTestParams outputs at 16 kHz with no end silence.
func writeTestParams() transport.Params {
	params := transport.DefaultParams()
	params.AudioOutSampleRate = 16000
	params.AudioOutEndSilenceSecs = new(0)
	return params
}

// writeTestChunk is the size of the chunks an output with writeTestParams
// writes: 40 ms of 16 kHz mono. It is spelled out rather than read from the
// output, whose setup sets it on a goroutine of its own.
const writeTestChunk = 16000 / 100 * 2 * 4

// chunkOf returns one chunk of 16 kHz audio of the output, every byte set to
// fill.
func chunkOf(_ *writingOutput, fill byte) *frames.OutputAudioRawFrame {
	return frames.NewOutputAudioRawFrame(bytes.Repeat([]byte{fill}, writeTestChunk), 16000, 1)
}

func TestBaseOutputDownstreamSystemFramesAreWrittenRightAway(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := newWritingOutput(writeTestParams())
		run := runWriting(t, o)

		frame := frames.NewUserStartedSpeakingFrame()
		run.worker.QueueFrame(frame)
		synctest.Wait()
		if !o.wrote(frame) {
			t.Error("the system frame was not written")
		}
	})
}

func TestBaseOutputHeartbeatPassesQueuedAudioWhileOtherControlFramesWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := newWritingOutput(writeTestParams())
		release := make(chan struct{})
		o.holdAudio = release
		run := runWriting(t, o)

		run.worker.QueueFrame(frames.NewOutputAudioRawFrame(make([]byte, 16000*2), 16000, 1))
		time.Sleep(50 * time.Millisecond)

		nextTurn := frames.NewTTSStartedFrame()
		heartbeat := frames.NewHeartbeatFrame(0)
		run.worker.QueueFrame(nextTurn)
		run.worker.QueueFrame(heartbeat)
		synctest.Wait()
		if !run.pushed(heartbeat) {
			t.Error("the heartbeat waited behind the audio before going on")
		}
		if !o.wrote(heartbeat) {
			t.Error("the heartbeat was not written right away")
		}
		if o.wrote(nextTurn) {
			t.Error("the control frame was written before the audio ahead of it")
		}

		close(release)
		time.Sleep(2 * time.Second)
		if !o.wrote(nextTurn) {
			t.Error("the control frame was not written once the audio was sent")
		}
		if n := countFrame(o.writtenFrames(), heartbeat); n != 1 {
			t.Errorf("the heartbeat was written %d times, want once", n)
		}
		run.mu.Lock()
		var order []frames.Frame
		for _, p := range run.passed {
			if p.frame == heartbeat || p.frame == nextTurn {
				order = append(order, p.frame)
			}
		}
		run.mu.Unlock()
		if !slices.Equal(order, []frames.Frame{heartbeat, nextTurn}) {
			t.Errorf("pushed %v, want the heartbeat ahead of the control frame", order)
		}
	})
}

func TestBaseOutputInputFramesAreNotWritten(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := newWritingOutput(writeTestParams())
		run := runWriting(t, o)

		frame := frames.NewInputAudioRawFrame(make([]byte, 320), 16000, 1)
		run.worker.QueueFrame(frame)
		time.Sleep(100 * time.Millisecond)
		if got := o.writtenFrames(); len(got) != 0 {
			t.Errorf("written %v, want nothing", got)
		}
		if run.pushes(frame, processor.Downstream) != 1 {
			t.Error("the input frame was not passed on")
		}
	})
}

func TestBaseOutputUpstreamFramesAreWrittenRightAwayAndPassedOn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := newWritingOutput(writeTestParams())
		run := runWriting(t, o)

		for _, frame := range []frames.Frame{frames.NewErrorFrame("error"), frames.NewTextFrame("hello")} {
			run.worker.QueueFrame(frame, processor.Upstream)
			time.Sleep(100 * time.Millisecond)
			if n := countFrame(o.writtenFrames(), frame); n != 1 {
				t.Errorf("%s written %d times, want once", frame.Name(), n)
			}
			if n := run.pushes(frame, processor.Upstream); n != 1 {
				t.Errorf("%s passed on upstream %d times, want once", frame.Name(), n)
			}
			if run.pushes(frame, processor.Downstream) != 0 {
				t.Errorf("%s was passed on downstream", frame.Name())
			}
		}
	})
}

func countFrame(fs []frames.Frame, f frames.Frame) int {
	n := 0
	for _, g := range fs {
		if g == f {
			n++
		}
	}
	return n
}

func TestBaseOutputUpstreamOutputAndAudioControlFramesArePassedOnUnwritten(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		params := writeTestParams()
		params.AudioOutMixer = &recordingMixer{}
		params.AudioOutFilter = &invertingFilter{}
		o := newWritingOutput(params)
		run := runWriting(t, o)

		image := frames.NewOutputImageRawFrame(make([]byte, 12), 2, 2, "RGB")
		dtmf, err := frames.NewOutputDTMFFrame(frames.KeypadOne)
		if err != nil {
			t.Fatal(err)
		}
		sent := []frames.Frame{
			frames.NewTTSAudioRawFrame(bytes.Repeat([]byte{1}, writeTestChunk), 16000, 1),
			image,
			frames.NewSpriteFrame([]*frames.OutputImageRawFrame{image}),
			frames.NewOutputTransportMessageFrame(map[string]any{"hello": "world"}),
			dtmf,
			frames.NewMixerEnableFrame(false),
			frames.NewFilterEnableFrame(false),
			frames.NewVolumeFrame(0.5),
			frames.NewVolumeGainFrame(0.5),
		}
		for _, f := range sent {
			run.worker.QueueFrame(f, processor.Upstream)
		}
		time.Sleep(100 * time.Millisecond)

		for _, f := range sent {
			if o.wrote(f) {
				t.Errorf("%s from upstream was written", f.Name())
			}
			if run.pushes(f, processor.Upstream) != 1 {
				t.Errorf("%s from upstream was not passed on", f.Name())
			}
		}
		for _, f := range o.writtenFrames() {
			if _, ok := f.(*frames.BotStartedSpeakingFrame); ok {
				t.Error("audio from upstream started the bot speaking")
			}
		}
	})
}

func TestBaseOutputStartEndCancelAndInterruptionFramesAreNotWritten(t *testing.T) {
	for _, last := range []func() frames.Frame{
		func() frames.Frame { return frames.NewEndFrame() },
		func() frames.Frame { return frames.NewCancelFrame() },
	} {
		synctest.Test(t, func(t *testing.T) {
			o := newWritingOutput(writeTestParams())
			run := runWriting(t, o)

			run.worker.QueueFrame(frames.NewInterruptionFrame())
			run.worker.QueueFrame(last())
			time.Sleep(100 * time.Millisecond)

			for _, f := range o.writtenFrames() {
				switch f.(type) {
				case *frames.StartFrame, *frames.EndFrame, *frames.CancelFrame, *frames.InterruptionFrame:
					t.Errorf("%s was written", f.Name())
				}
			}
		})
	}
}

func TestBaseOutputTimedFramesAreWrittenWhenDue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := newWritingOutput(writeTestParams())
		run := runWriting(t, o)

		frame := frames.NewTTSTextFrame("hello", frames.TextTypeSentence)
		frame.SetPTS(int64(o.Clock().Time() + 100*time.Millisecond))
		run.worker.QueueFrame(frame)
		time.Sleep(50 * time.Millisecond)
		if o.wrote(frame) {
			t.Fatal("the timed frame was written before it was due")
		}
		time.Sleep(100 * time.Millisecond)
		if !o.wrote(frame) {
			t.Error("the timed frame was not written once due")
		}
	})
}

func TestBaseOutputBotSpeakingFramesAreWrittenAroundTheAudio(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := newWritingOutput(writeTestParams())
		run := runWriting(t, o)

		run.worker.QueueFrame(frames.NewTTSAudioRawFrame(bytes.Repeat([]byte{1}, writeTestChunk), 16000, 1))
		run.worker.QueueFrame(frames.NewTTSStoppedFrame())
		time.Sleep(100 * time.Millisecond)

		var got []string
		for _, f := range o.writtenFrames() {
			got = append(got, f.Name())
		}
		want := []string{
			"BotStartedSpeakingFrame", "BotSpeakingFrame", "TTSAudioRawFrame",
			"TTSStoppedFrame", "BotStoppedSpeakingFrame",
		}
		if !slices.Equal(stripNumbers(got), want) {
			t.Errorf("written %v, want %v", got, want)
		}
	})
}

// stripNumbers drops the instance number from frame names ("TextFrame#3").
func stripNumbers(names []string) []string {
	out := make([]string, len(names))
	for i, n := range names {
		out[i], _, _ = strings.Cut(n, "#")
	}
	return out
}

func TestBaseOutputMixerFilterAndVolumeFramesAreNotWritten(t *testing.T) {
	for _, withControls := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			params := writeTestParams()
			if withControls {
				params.AudioOutMixer = &recordingMixer{}
				params.AudioOutFilter = &invertingFilter{}
			}
			o := newWritingOutput(params)
			run := runWriting(t, o)

			sent := []frames.Frame{
				frames.NewMixerEnableFrame(true),
				frames.NewFilterEnableFrame(true),
				frames.NewVolumeFrame(1.0),
				frames.NewVolumeGainFrame(1.0),
			}
			for _, f := range sent {
				run.worker.QueueFrame(f)
			}
			time.Sleep(100 * time.Millisecond)
			for _, f := range sent {
				if o.wrote(f) {
					t.Errorf("%s was written", f.Name())
				}
			}
		})
	}
}

func TestBaseOutputTransportMessagesAreWritten(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := newWritingOutput(writeTestParams())
		run := runWriting(t, o)

		queued := frames.NewOutputTransportMessageFrame(map[string]any{"urgent": false})
		urgent := frames.NewOutputTransportMessageUrgentFrame(map[string]any{"urgent": true})
		run.worker.QueueFrame(queued)
		run.worker.QueueFrame(urgent)
		time.Sleep(100 * time.Millisecond)
		if !o.wrote(queued) || !o.wrote(urgent) {
			t.Errorf("written %v, want both messages", o.writtenFrames())
		}
	})
}

func newNativeWritingOutput() *writingOutput {
	o := newWritingOutput(writeTestParams())
	o.native = true
	return o
}

func TestBaseOutputDTMFIsWrittenWithNativeDTMF(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := newNativeWritingOutput()
		run := runWriting(t, o)

		queued, err := frames.NewOutputDTMFFrame(frames.KeypadOne)
		if err != nil {
			t.Fatal(err)
		}
		urgent, err := frames.NewOutputDTMFUrgentFrame(frames.KeypadTwo)
		if err != nil {
			t.Fatal(err)
		}
		run.worker.QueueFrame(queued)
		run.worker.QueueFrame(urgent)
		time.Sleep(100 * time.Millisecond)
		if !o.wrote(queued) || !o.wrote(urgent) {
			t.Errorf("written %v, want both DTMF frames", o.writtenFrames())
		}
	})
}

func TestBaseOutputUrgentFramesAreWrittenFromEitherDirectionAndGoNoFurther(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := newNativeWritingOutput()
		run := runWriting(t, o)

		for _, dir := range []processor.Direction{processor.Downstream, processor.Upstream} {
			message := frames.NewOutputTransportMessageUrgentFrame(map[string]any{"hello": "world"})
			dtmf, err := frames.NewOutputDTMFUrgentFrame(frames.KeypadOne)
			if err != nil {
				t.Fatal(err)
			}
			run.worker.QueueFrame(message, dir)
			run.worker.QueueFrame(dtmf, dir)
			time.Sleep(100 * time.Millisecond)

			for _, f := range []frames.Frame{message, dtmf} {
				if !o.wrote(f) {
					t.Errorf("%s from %v was not written", f.Name(), dir)
				}
				if run.pushed(f) {
					t.Errorf("%s from %v was passed on", f.Name(), dir)
				}
			}
		}
	})
}

// captureWarnings records the warnings logged while the test runs.
func captureWarnings(t *testing.T) *syncBuffer {
	t.Helper()
	buf := &syncBuffer{}
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return buf
}

func TestBaseOutputNativeDTMFThatWriteFrameDoesNotTakeIsLogged(t *testing.T) {
	logs := captureWarnings(t)
	synctest.Test(t, func(t *testing.T) {
		o := newNativeWritingOutput()
		o.declines = true
		run := runWriting(t, o)

		dtmf, err := frames.NewOutputDTMFUrgentFrame(frames.KeypadOne)
		if err != nil {
			t.Fatal(err)
		}
		run.worker.QueueFrame(dtmf)
		time.Sleep(100 * time.Millisecond)
		if !strings.Contains(logs.String(), "supports native DTMF, but WriteFrame didn't write") {
			t.Errorf("logged %q, want the native DTMF warning", logs.String())
		}
	})
}

func TestBaseOutputDTMFIsWrittenAsTonesWithoutNativeDTMF(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := newWritingOutput(writeTestParams())
		run := runWriting(t, o)

		dtmf, err := frames.NewOutputDTMFUrgentFrame(frames.KeypadOne)
		if err != nil {
			t.Fatal(err)
		}
		run.worker.QueueFrame(dtmf)
		time.Sleep(100 * time.Millisecond)
		if o.wrote(dtmf) {
			t.Error("the DTMF frame was written without native DTMF")
		}
		if len(o.writtenAudio()) == 0 {
			t.Error("no tone was written")
		}
	})
}

// Mixer control frames take effect in order with the audio, then go on.

// controlMixer records its control frames and the bot audio it mixes, in
// order.
type controlMixer struct {
	mu    sync.Mutex
	calls []string
}

func (*controlMixer) Start(context.Context, int) error { return nil }
func (*controlMixer) Stop(context.Context) error       { return nil }

func (m *controlMixer) Mix(_ context.Context, pcm []byte) ([]byte, error) {
	// Skip the silent chunks mixed on each pass with an empty queue.
	if slices.ContainsFunc(pcm, func(b byte) bool { return b != 0 }) {
		m.record(fingerprint(pcm))
	}
	return pcm, nil
}

func (m *controlMixer) ProcessFrame(_ context.Context, f frames.MixerControlFrame) error {
	m.record(f.Name())
	return nil
}

func (m *controlMixer) record(call string) {
	m.mu.Lock()
	m.calls = append(m.calls, call)
	m.mu.Unlock()
}

func (m *controlMixer) recorded() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.calls)
}

// heldMixerOutput is an output with mixer whose audio writes wait until the
// returned channel is closed. The mixer writes silence while the queue is
// empty, so it waits for that write to be held.
func heldMixerOutput(t *testing.T, mixer *controlMixer) (*writingOutput, *outputRun, chan struct{}) {
	t.Helper()
	params := writeTestParams()
	params.AudioOutMixer = mixer
	o := newWritingOutput(params)
	release := make(chan struct{})
	o.holdAudio = release
	run := runWriting(t, o)
	return o, run, release
}

func TestBaseOutputMixerControlFramesReachTheMixerInOrderWithTheAudio(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mixer := &controlMixer{}
		o, run, release := heldMixerOutput(t, mixer)

		first, second := chunkOf(o, 1), chunkOf(o, 2)
		audio := []string{fingerprint(first.Audio), fingerprint(second.Audio)}
		controls := []frames.Frame{
			frames.NewMixerEnableFrame(false),
			frames.NewMixerUpdateSettingsFrame(map[string]any{}),
		}
		for _, f := range []frames.Frame{first, controls[0], controls[1], second} {
			run.worker.QueueFrame(f)
		}
		time.Sleep(100 * time.Millisecond)
		if got := mixer.recorded(); len(got) != 0 {
			t.Fatalf("mixer calls = %q before the held write ended, want none", got)
		}

		close(release)
		time.Sleep(100 * time.Millisecond)
		want := []string{audio[0], controls[0].Name(), controls[1].Name(), audio[1]}
		if got := mixer.recorded(); !slices.Equal(got, want) {
			t.Errorf("mixer calls = %q, want %q", got, want)
		}
	})
}

func TestBaseOutputMixerControlFramesArePassedOn(t *testing.T) {
	for _, withMixer := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			params := writeTestParams()
			if withMixer {
				params.AudioOutMixer = &controlMixer{}
			}
			o := newWritingOutput(params)
			run := runWriting(t, o)

			frame := frames.NewMixerEnableFrame(false)
			run.worker.QueueFrame(frame)
			time.Sleep(100 * time.Millisecond)
			if run.pushes(frame, processor.Downstream) != 1 {
				t.Errorf("with mixer %t: the control frame was not passed on", withMixer)
			}
		})
	}
}

func TestBaseOutputMixerInterruptionKeepsTheControlFrames(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mixer := &controlMixer{}
		o, run, release := heldMixerOutput(t, mixer)

		controls := []frames.Frame{frames.NewMixerEnableFrame(false), frames.NewMixerEnableFrame(true)}
		// The control frames and the chunk between them are still queued when
		// the user interrupts.
		for _, f := range []frames.Frame{controls[0], chunkOf(o, 1), controls[1]} {
			run.worker.QueueFrame(f)
		}
		time.Sleep(50 * time.Millisecond)
		run.worker.QueueFrame(frames.NewInterruptionFrame())
		time.Sleep(50 * time.Millisecond)
		close(release)
		time.Sleep(100 * time.Millisecond)

		want := []string{controls[0].Name(), controls[1].Name()}
		if got := mixer.recorded(); !slices.Equal(got, want) {
			t.Errorf("mixer calls = %q, want %q", got, want)
		}
	})
}

func TestBaseOutputFilterInterruptionKeepsTheControlFrames(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		filter := &invertingFilter{}
		params := writeTestParams()
		params.AudioOutFilter = filter
		o := newWritingOutput(params)
		release := make(chan struct{})
		o.holdAudio = release
		run := runWriting(t, o)

		first, second := chunkOf(o, 1), chunkOf(o, 2)
		controls := []frames.Frame{
			frames.NewFilterEnableFrame(false),
			frames.NewFilterUpdateSettingsFrame(map[string]any{}),
		}
		// The first chunk holds the write, so the control frames and the chunk
		// between them are still queued when the user interrupts.
		run.worker.QueueFrame(first)
		time.Sleep(100 * time.Millisecond)
		for _, f := range []frames.Frame{controls[0], second, controls[1]} {
			run.worker.QueueFrame(f)
		}
		time.Sleep(50 * time.Millisecond)
		run.worker.QueueFrame(frames.NewInterruptionFrame())
		time.Sleep(50 * time.Millisecond)
		close(release)
		time.Sleep(100 * time.Millisecond)

		want := []string{fingerprint(first.Audio), controls[0].Name(), controls[1].Name()}
		if got := filter.recorded(); !slices.Equal(got, want) {
			t.Errorf("filter calls = %q, want %q", got, want)
		}
	})
}

// wedgedWriter never finishes a write until its context ends.
type wedgedWriter struct {
	*transport.BaseOutput

	mu      sync.Mutex
	written []frames.Frame
}

func (o *wedgedWriter) WriteFrame(ctx context.Context, f frames.Frame) (bool, error) {
	o.mu.Lock()
	o.written = append(o.written, f)
	o.mu.Unlock()
	tasks.Await(func() { <-ctx.Done() })
	return false, ctx.Err()
}

func TestBaseOutputAStuckWriteOfAnyFrameWritesOffThePeer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		params := writeTestParams()
		params.WriteTimeout = 300 * time.Millisecond
		o := &wedgedWriter{}
		o.BaseOutput = transport.NewBaseOutput("WedgedWriter", params, o)
		run := runWriting(t, o)

		message := frames.NewOutputTransportMessageUrgentFrame(map[string]any{"hello": "world"})
		run.worker.QueueFrame(message)
		run.worker.QueueFrame(frames.NewOutputAudioRawFrame(make([]byte, 16000*2), 16000, 1))
		time.Sleep(time.Second)

		o.mu.Lock()
		written := slices.Clone(o.written)
		o.mu.Unlock()
		if len(written) != 1 || written[0] != message {
			t.Errorf("written %v, want only the message", written)
		}
		if o.Usable() {
			t.Error("the transport is still usable")
		}
	})
}

func TestBaseOutputDeprecatedAudioOutWriteTimeoutSetsWriteTimeout(t *testing.T) {
	t.Parallel()
	params := transport.Params{AudioOutWriteTimeout: 3 * time.Second}
	if got := params.EffectiveWriteTimeout(); got != 3*time.Second {
		t.Errorf("write timeout = %v, want the deprecated field's 3s", got)
	}
}

// Transports that implement the deprecated write hooks keep working.

type deprecatedAudioOutput struct {
	*transport.BaseOutput

	mu      sync.Mutex
	written []frames.Frame
}

func (o *deprecatedAudioOutput) WriteAudio(_ context.Context, f frames.OutputAudioFrame) (bool, error) {
	o.mu.Lock()
	o.written = append(o.written, f)
	o.mu.Unlock()
	return true, nil
}

func TestBaseOutputAudioReachesAnOverrideOfWriteAudio(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := &deprecatedAudioOutput{}
		o.BaseOutput = transport.NewBaseOutput("DeprecatedAudioOutput", writeTestParams(), o)
		run := runWriting(t, o)

		run.worker.QueueFrame(frames.NewOutputAudioRawFrame(make([]byte, 16000*2), 16000, 1))
		time.Sleep(100 * time.Millisecond)

		o.mu.Lock()
		written := slices.Clone(o.written)
		o.mu.Unlock()
		if len(written) == 0 {
			t.Fatal("no audio reached WriteAudio")
		}
		if run.pushes(written[0], processor.Downstream) != 1 {
			t.Error("the written audio was not passed on")
		}
	})
}

type deprecatedTransportFrameOutput struct {
	*transport.BaseOutput

	mu      sync.Mutex
	handled []frames.Frame
}

func (o *deprecatedTransportFrameOutput) WriteTransportFrame(_ context.Context, f frames.Frame) error {
	o.mu.Lock()
	o.handled = append(o.handled, f)
	o.mu.Unlock()
	return nil
}

func TestBaseOutputOtherFramesReachAnOverrideOfWriteTransportFrame(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := &deprecatedTransportFrameOutput{}
		o.BaseOutput = transport.NewBaseOutput("DeprecatedFrameOutput", writeTestParams(), o)
		run := runWriting(t, o)

		text := frames.NewTextFrame("hello")
		run.worker.QueueFrame(text)
		time.Sleep(100 * time.Millisecond)

		o.mu.Lock()
		handled := slices.Clone(o.handled)
		o.mu.Unlock()
		if !slices.Equal(handled, []frames.Frame{text}) {
			t.Errorf("handled %v, want only the text frame", handled)
		}
	})
}

type deprecatedMessageOutput struct {
	*transport.BaseOutput

	mu   sync.Mutex
	sent []frames.Frame
}

func (o *deprecatedMessageOutput) SendMessage(_ context.Context, f frames.OutputTransportMessage) error {
	o.mu.Lock()
	o.sent = append(o.sent, f)
	o.mu.Unlock()
	return nil
}

func TestBaseOutputMessagesReachAnOverrideOfSendMessage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := &deprecatedMessageOutput{}
		o.BaseOutput = transport.NewBaseOutput("DeprecatedMessageOutput", writeTestParams(), o)
		run := runWriting(t, o)

		queued := frames.NewOutputTransportMessageFrame(map[string]any{"urgent": false})
		urgent := frames.NewOutputTransportMessageUrgentFrame(map[string]any{"urgent": true})
		run.worker.QueueFrame(queued)
		run.worker.QueueFrame(urgent)
		time.Sleep(100 * time.Millisecond)

		o.mu.Lock()
		sent := slices.Clone(o.sent)
		o.mu.Unlock()
		if len(sent) != 2 || !slices.Contains(sent, frames.Frame(queued)) || !slices.Contains(sent, frames.Frame(urgent)) {
			t.Errorf("sent %v, want both messages", sent)
		}
	})
}

type deprecatedDTMFOutput struct {
	*writingOutput

	mu      sync.Mutex
	handled []frames.Frame
}

func (o *deprecatedDTMFOutput) WriteDTMF(_ context.Context, f frames.DTMFOutput) error {
	o.mu.Lock()
	o.handled = append(o.handled, f)
	o.mu.Unlock()
	return nil
}

func TestBaseOutputDTMFReachesAnOverrideOfWriteDTMF(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := &deprecatedDTMFOutput{writingOutput: &writingOutput{}}
		o.BaseOutput = transport.NewBaseOutput("DeprecatedDTMFOutput", writeTestParams(), o)
		run := runWriting(t, o)

		queued, err := frames.NewOutputDTMFFrame(frames.KeypadOne)
		if err != nil {
			t.Fatal(err)
		}
		urgent, err := frames.NewOutputDTMFUrgentFrame(frames.KeypadTwo)
		if err != nil {
			t.Fatal(err)
		}
		run.worker.QueueFrame(queued)
		run.worker.QueueFrame(urgent)
		time.Sleep(100 * time.Millisecond)

		o.mu.Lock()
		handled := slices.Clone(o.handled)
		o.mu.Unlock()
		if len(handled) != 2 || !slices.Contains(handled, frames.Frame(queued)) ||
			!slices.Contains(handled, frames.Frame(urgent)) {
			t.Errorf("handled %v, want both DTMF frames", handled)
		}
	})
}

// skipPacingTurn is 100 ms of audio, then 50 ms the user can't interrupt.
func skipPacingTurn() []frames.Frame {
	first := frames.NewTTSAudioRawFrame(bytes.Repeat([]byte{1, 2}, 1600), 16000, 1)
	second := frames.NewTTSAudioRawFrame(bytes.Repeat([]byte{3, 4}, 800), 16000, 1)
	second.SetInterruptible(false)
	return []frames.Frame{first, second, frames.NewTTSStoppedFrame()}
}

func TestBaseOutputAudioIsWrittenInChunksWhetherPacedOrNot(t *testing.T) {
	for _, skipPacing := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			params := writeTestParams()
			params.AudioOutSkipPacing = skipPacing
			o := newWritingOutput(params)
			run := runWriting(t, o)
			for _, f := range skipPacingTurn() {
				run.worker.QueueFrame(f)
			}
			time.Sleep(time.Second)

			// 40 ms chunks, each with the flag of its audio, the last one padded
			// with silence.
			var sizes []int
			var interruptible []bool
			for _, f := range o.writtenAudio() {
				sizes = append(sizes, len(f.(frames.AudioFrame).AudioData().Audio)) //nolint:forcetypeassert // audio only
				interruptible = append(interruptible, frames.Interruptible(f))
			}
			if want := []int{1280, 1280, 1280, 1280}; !slices.Equal(sizes, want) {
				t.Errorf("skip pacing %v: chunk sizes = %v, want %v", skipPacing, sizes, want)
			}
			if want := []bool{true, true, false, false}; !slices.Equal(interruptible, want) {
				t.Errorf("skip pacing %v: interruptible = %v, want %v", skipPacing, interruptible, want)
			}
		})
	}
}

func TestBaseOutputUnpacedAudioCannotBeMixed(t *testing.T) {
	params := writeTestParams()
	params.AudioOutSkipPacing = true
	params.AudioOutMixer = &controlMixer{}
	if err := params.Validate(); err == nil {
		t.Error("unpaced audio output with a mixer was accepted")
	}
	params.AudioOutMixer = nil
	params.AudioOutMixers = map[string]audio.Mixer{"": &controlMixer{}}
	if err := params.Validate(); err == nil {
		t.Error("unpaced audio output with destination mixers was accepted")
	}
}
