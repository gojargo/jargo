package vadproc_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/gojargo/jargo/audio/vad"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/pipeline/pipelinetest"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/vadproc"
	"github.com/gojargo/jargo/workers"
)

// fakeVAD returns scripted states, one per AnalyzeAudio call.
type fakeVAD struct {
	vad.Base

	states []vad.State
	i      int
	params vad.Params
}

func newFakeVAD(states ...vad.State) *fakeVAD {
	return &fakeVAD{states: states, params: vad.DefaultParams()}
}

func (f *fakeVAD) SetSampleRate(int) error { return nil }
func (f *fakeVAD) AnalyzeAudio([]byte) (vad.State, error) {
	s := f.states[min(f.i, len(f.states)-1)]
	f.i++
	return s, nil
}
func (f *fakeVAD) Params() vad.Params     { return f.params }
func (f *fakeVAD) SetParams(p vad.Params) { f.params = p }
func (f *fakeVAD) Reset()                 {}
func (f *fakeVAD) Close() error           { return nil }

// runVAD drives a VAD processor with the scripted states (one per 20 ms frame at
// 16 kHz) and returns the ordered names of the VAD frames it emitted. period is
// the pacing of the speaking report, nil for the processor's own default.
func runVAD(t *testing.T, states []vad.State, nframes int, period *time.Duration) []string {
	t.Helper()
	p := vadproc.New(vadproc.Config{VAD: newFakeVAD(states...), SpeechActivityPeriod: period})

	var mu sync.Mutex
	var seen []string
	task := pipeline.NewWorker(pipeline.New(p), pipeline.WorkerConfig{
		ReachedDownstreamFilter: pipeline.AnyFrame,
	})
	event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
		mu.Lock()
		defer mu.Unlock()
		switch f.(type) {
		case *frames.VADUserStartedSpeakingFrame:
			seen = append(seen, "started")
		case *frames.VADUserStoppedSpeakingFrame:
			seen = append(seen, "stopped")
		case *frames.UserSpeakingFrame:
			seen = append(seen, "speaking")
		}
	})

	runDone := make(chan error, 1)
	go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()
	for range nframes {
		task.QueueFrame(frames.NewInputAudioRawFrame(make([]byte, 640), 16000, 1)) // 320 samples = 20 ms
	}
	task.StopWhenDone()

	select {
	case <-runDone:
	case <-time.After(3 * time.Second):
		t.Fatal("task did not finish")
	}
	mu.Lock()
	defer mu.Unlock()
	return seen
}

func TestVADStartStop(t *testing.T) {
	states := []vad.State{vad.StateQuiet, vad.StateSpeaking, vad.StateSpeaking, vad.StateQuiet}
	got := runVAD(t, states, 4, everyChunk())
	// With the pacing off, every chunk heard as speech is reported, the one that
	// started it included.
	assertEvents(t, got, []string{"started", "speaking", "speaking", "stopped"})
}

func TestVADReportsEverySpeakingChunk(t *testing.T) {
	states := []vad.State{vad.StateSpeaking, vad.StateSpeaking, vad.StateSpeaking, vad.StateSpeaking, vad.StateQuiet}
	got := runVAD(t, states, 5, everyChunk())
	assertEvents(t, got, []string{"started", "speaking", "speaking", "speaking", "speaking", "stopped"})
}

// everyChunk turns the pacing off, so the speaking report goes out per chunk.
func everyChunk() *time.Duration {
	var d time.Duration
	return &d
}

// TestVADPacesTheSpeakingReport covers the default pacing. Speech arrives in
// chunks of a few tens of milliseconds, and the frame saying the user is still
// there is worth far less often than that: it is broadcast both ways and read by
// everything watching the turn, so one per chunk is work nothing asked for.
func TestVADPacesTheSpeakingReport(t *testing.T) {
	states := []vad.State{
		vad.StateSpeaking, vad.StateSpeaking, vad.StateSpeaking, vad.StateSpeaking, vad.StateQuiet,
	}
	// Four 20 ms chunks back to back fit inside one default period, so the turn
	// is reported as speaking once rather than four times.
	got := runVAD(t, states, 5, nil)
	assertEvents(t, got, []string{"started", "speaking", "stopped"})
}

// TestVADAudioIdleForcesSpeechStop covers audio that stops arriving mid-speech,
// a muted microphone being the usual case. The detector only ever hears silence
// as speech ending, so without a timeout the user is left speaking for good and
// the turn never closes.
func TestVADAudioIdleForcesSpeechStop(t *testing.T) {
	const idle = 150 * time.Millisecond
	p := vadproc.New(vadproc.Config{
		VAD:              newFakeVAD(vad.StateSpeaking),
		AudioIdleTimeout: new(idle),
	})

	stopped := make(chan struct{}, 4)
	task := pipeline.NewWorker(pipeline.New(p), pipeline.WorkerConfig{
		ReachedDownstreamFilter: pipeline.AnyFrame,
	})
	event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
		if _, ok := f.(*frames.VADUserStoppedSpeakingFrame); ok {
			stopped <- struct{}{}
		}
	})
	runDone := make(chan error, 1)
	go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()

	// One frame of speech, and then the audio stops altogether.
	task.QueueFrame(frames.NewInputAudioRawFrame(make([]byte, 640), 16000, 1))

	select {
	case <-stopped:
	case <-time.After(3 * time.Second):
		t.Fatal("the speech never ended after the audio stopped arriving")
	}

	task.StopWhenDone()
	<-runDone
}

// TestVADAudioIdleStaysQuiet is the other half: with the user not speaking, the
// idle timeout has nothing to end and must stay silent.
func TestVADAudioIdleStaysQuiet(t *testing.T) {
	const idle = 100 * time.Millisecond
	p := vadproc.New(vadproc.Config{
		VAD:              newFakeVAD(vad.StateQuiet),
		AudioIdleTimeout: new(idle),
	})

	stopped := make(chan struct{}, 4)
	task := pipeline.NewWorker(pipeline.New(p), pipeline.WorkerConfig{
		ReachedDownstreamFilter: pipeline.AnyFrame,
	})
	event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
		if _, ok := f.(*frames.VADUserStoppedSpeakingFrame); ok {
			stopped <- struct{}{}
		}
	})
	runDone := make(chan error, 1)
	go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()

	task.QueueFrame(frames.NewInputAudioRawFrame(make([]byte, 640), 16000, 1))

	select {
	case <-stopped:
		t.Error("the idle timeout ended a speech that had never started")
	case <-time.After(4 * idle):
	}

	task.StopWhenDone()
	<-runDone
}

// TestVADReportsParamsOnStart covers the parameters being reported when the
// pipeline starts, so a processor downstream can size its own behavior to them.
func TestVADReportsParamsOnStart(t *testing.T) {
	p := vadproc.New(vadproc.Config{VAD: newFakeVAD(vad.StateQuiet)})

	got := make(chan *frames.SpeechControlParamsFrame, 4)
	task := pipeline.NewWorker(pipeline.New(p), pipeline.WorkerConfig{
		ReachedDownstreamFilter: pipeline.AnyFrame,
	})
	event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
		if sc, ok := f.(*frames.SpeechControlParamsFrame); ok {
			got <- sc
		}
	})
	runDone := make(chan error, 1)
	go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()

	select {
	case sc := <-got:
		if sc.VADParams == nil {
			t.Fatal("the reported parameters carried no VAD params")
		}
		if sc.VADParams.StopSecs != vad.DefaultParams().StopSecs {
			t.Errorf("StopSecs = %v, want %v", sc.VADParams.StopSecs, vad.DefaultParams().StopSecs)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the parameters were never reported")
	}

	task.StopWhenDone()
	<-runDone
}

// TestVADParamsUpdateTakesEffect covers changing the detection parameters on a
// running pipeline: the analyzer adopts them, and the new values are reported so
// anything sized to the old ones can follow.
func TestVADParamsUpdateTakesEffect(t *testing.T) {
	fake := newFakeVAD(vad.StateQuiet)
	p := vadproc.New(vadproc.Config{VAD: fake})

	got := make(chan *frames.SpeechControlParamsFrame, 8)
	task := pipeline.NewWorker(pipeline.New(p), pipeline.WorkerConfig{
		ReachedDownstreamFilter: pipeline.AnyFrame,
	})
	event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
		if sc, ok := f.(*frames.SpeechControlParamsFrame); ok {
			got <- sc
		}
	})
	runDone := make(chan error, 1)
	go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()

	<-got // the report made on start

	updated := vad.DefaultParams()
	updated.StopSecs = 1.25
	task.QueueFrame(frames.NewVADParamsUpdateFrame(updated))

	select {
	case sc := <-got:
		if sc.VADParams == nil || sc.VADParams.StopSecs != 1.25 {
			t.Errorf("reported params = %+v, want StopSecs 1.25", sc.VADParams)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the updated parameters were never reported")
	}

	if fake.Params().StopSecs != 1.25 {
		t.Errorf("analyzer StopSecs = %v, want 1.25: the update never reached it", fake.Params().StopSecs)
	}

	task.StopWhenDone()
	<-runDone
}

func assertEvents(t *testing.T, got, want []string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("events = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("events = %v, want %v", got, want)
		}
	}
}

// errRateUnsupported stands in for a detector refusing a sample rate.
var errRateUnsupported = errors.New("unsupported sample rate")

// sixteenKHzVAD is a detector that only runs at 16 kHz.
type sixteenKHzVAD struct{ fakeVAD }

func (*sixteenKHzVAD) SetSampleRate(rate int) error {
	if rate != 16000 {
		return errRateUnsupported
	}
	return nil
}

func TestVADSetupFailsAtAnInputRateTheDetectorRejects(t *testing.T) {
	p := vadproc.New(vadproc.Config{VAD: &sixteenKHzVAD{fakeVAD: *newFakeVAD(vad.StateQuiet)}})
	t.Cleanup(func() { _ = p.Cleanup(context.Background()) })

	err := p.Setup(context.Background(), processor.Setup{AudioInSampleRate: 48000})
	if !errors.Is(err, errRateUnsupported) {
		t.Errorf("setup err = %v, want %v", err, errRateUnsupported)
	}
}

// sequenceVAD returns the scripted states, one per AnalyzeAudio call, and quiet
// once they run out.
type sequenceVAD struct {
	fakeVAD
}

func newSequenceVAD(states ...vad.State) *sequenceVAD {
	return &sequenceVAD{fakeVAD: fakeVAD{states: states, params: vad.DefaultParams()}}
}

func (s *sequenceVAD) AnalyzeAudio([]byte) (vad.State, error) {
	if s.i >= len(s.states) {
		return vad.StateQuiet, nil
	}
	state := s.states[s.i]
	s.i++
	return state, nil
}

// audioFrame is 512 samples of silence at 16 kHz; the scripted detector decides
// what it is heard as.
func audioFrame() frames.Frame { return frames.NewInputAudioRawFrame(make([]byte, 1024), 16000, 1) }

// runOrder runs a VAD processor over the frames with the detector hearing the
// states, and checks every frame that comes out of it, in order: the
// parameters reported on start, each audio frame forwarded before what the
// detector made of it, and the speaking frames.
func runOrder(t *testing.T, states []vad.State, send []frames.Frame, want []frames.Frame) {
	t.Helper()
	p := vadproc.New(vadproc.Config{VAD: newSequenceVAD(states...)})
	pipelinetest.RunTest(t, p, pipelinetest.Options{FramesToSend: send, ExpectedDownFrames: want})
}

func TestVADProcessorForwardsAudioFrames(t *testing.T) {
	runOrder(t, []vad.State{vad.StateQuiet},
		[]frames.Frame{audioFrame()},
		[]frames.Frame{&frames.SpeechControlParamsFrame{}, &frames.InputAudioRawFrame{}})
}

func TestVADProcessorPushesStartedSpeakingAfterTheAudio(t *testing.T) {
	runOrder(t, []vad.State{vad.StateQuiet, vad.StateSpeaking},
		[]frames.Frame{audioFrame(), audioFrame()},
		[]frames.Frame{
			&frames.SpeechControlParamsFrame{},
			&frames.InputAudioRawFrame{},
			&frames.InputAudioRawFrame{},
			&frames.VADUserStartedSpeakingFrame{},
			&frames.UserSpeakingFrame{},
		})
}

func TestVADProcessorPushesStoppedSpeakingAfterTheAudio(t *testing.T) {
	runOrder(t, []vad.State{vad.StateSpeaking, vad.StateQuiet},
		[]frames.Frame{audioFrame(), audioFrame()},
		[]frames.Frame{
			&frames.SpeechControlParamsFrame{},
			&frames.InputAudioRawFrame{},
			&frames.VADUserStartedSpeakingFrame{},
			&frames.UserSpeakingFrame{},
			&frames.InputAudioRawFrame{},
			&frames.VADUserStoppedSpeakingFrame{},
		})
}

func TestVADProcessorPushesUserSpeakingAfterTheAudio(t *testing.T) {
	runOrder(t, []vad.State{vad.StateSpeaking},
		[]frames.Frame{audioFrame()},
		[]frames.Frame{
			&frames.SpeechControlParamsFrame{},
			&frames.InputAudioRawFrame{},
			&frames.VADUserStartedSpeakingFrame{},
			&frames.UserSpeakingFrame{},
		})
}

func TestVADProcessorPushesNoVADFramesWhileStarting(t *testing.T) {
	runOrder(t, []vad.State{vad.StateStarting},
		[]frames.Frame{audioFrame()},
		[]frames.Frame{&frames.SpeechControlParamsFrame{}, &frames.InputAudioRawFrame{}})
}

func TestVADProcessorPushesNoVADFramesWhileStopping(t *testing.T) {
	runOrder(t, []vad.State{vad.StateStopping},
		[]frames.Frame{audioFrame()},
		[]frames.Frame{&frames.SpeechControlParamsFrame{}, &frames.InputAudioRawFrame{}})
}

func TestVADProcessorPushesNoVADFramesWhenQuiet(t *testing.T) {
	runOrder(t, []vad.State{vad.StateQuiet, vad.StateQuiet},
		[]frames.Frame{audioFrame(), audioFrame()},
		[]frames.Frame{&frames.SpeechControlParamsFrame{}, &frames.InputAudioRawFrame{}, &frames.InputAudioRawFrame{}})
}
