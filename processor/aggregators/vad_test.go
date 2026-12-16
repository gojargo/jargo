package aggregators_test

import (
	"context"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/audio/vad"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor/aggregators"
	"github.com/gojargo/jargo/processor/turns"
	"github.com/gojargo/jargo/workers"
)

// Tests for the voice-activity detection a user aggregator can run itself,
// instead of taking it from a detector sitting earlier in the pipeline.

// scriptedVAD returns scripted states, one per AnalyzeAudio call, holding the
// last one once the script runs out.
type scriptedVAD struct {
	vad.Base

	mu     sync.Mutex
	states []vad.State
	i      int
	params vad.Params
}

func newScriptedVAD(states ...vad.State) *scriptedVAD {
	return &scriptedVAD{states: states, params: vad.DefaultParams()}
}

func (f *scriptedVAD) SetSampleRate(int) error { return nil }

func (f *scriptedVAD) AnalyzeAudio([]byte) (vad.State, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.states[min(f.i, len(f.states)-1)]
	f.i++
	return s, nil
}

func (f *scriptedVAD) Params() vad.Params { return f.params }
func (f *scriptedVAD) SetParams(p vad.Params) error {
	f.params = p
	return nil
}
func (f *scriptedVAD) Reset()       {}
func (f *scriptedVAD) Close() error { return nil }

// audioChunk is 20 ms of silence at 16 kHz, which is what a transport delivers.
func audioChunk() *frames.InputAudioRawFrame {
	return frames.NewInputAudioRawFrame(make([]byte, 640), 16000, 1)
}

// TestAggregatorDetectsSpeechItself checks that an aggregator given an analyzer
// raises the speaking frames itself, with no detector upstream of it.
func TestAggregatorDetectsSpeechItself(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("system")
		pair := aggregators.New(convo, aggregators.WithVAD(aggregators.VADConfig{
			Analyzer: newScriptedVAD(vad.StateSpeaking, vad.StateSpeaking, vad.StateQuiet),
		}))

		seen := make(chan frames.Frame, 64)
		task := pipeline.NewWorker(pipeline.New(pair.User()), pipeline.WorkerConfig{
			Params:                  pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
			ReachedDownstreamFilter: pipeline.AnyFrame,
		})
		event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
			select {
			case seen <- f:
			default:
			}
		})
		runDone := make(chan error, 1)
		go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()

		for range 3 {
			task.QueueFrame(audioChunk())
		}

		awaitFrame(t, seen, func(f frames.Frame) bool {
			_, ok := f.(*frames.VADUserStartedSpeakingFrame)
			return ok
		}, "the speech-started frame")
		awaitFrame(t, seen, func(f frames.Frame) bool {
			_, ok := f.(*frames.VADUserStoppedSpeakingFrame)
			return ok
		}, "the speech-stopped frame")

		task.StopWhenDone()
		<-runDone
	})
}

// TestDetectedSpeechIsBroadcastAsSiblings checks that the two copies of each
// speaking frame the aggregator raises, the one queued back into itself and the
// one sent upstream, are marked as a pair, so an observer reading both reports
// the moment once.
func TestDetectedSpeechIsBroadcastAsSiblings(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("system")
		pair := aggregators.New(convo, aggregators.WithVAD(aggregators.VADConfig{
			Analyzer: newScriptedVAD(vad.StateSpeaking, vad.StateSpeaking, vad.StateQuiet),
		}))

		var mu sync.Mutex
		var down, up []frames.Frame
		task := pipeline.NewWorker(pipeline.New(pair.User()), pipeline.WorkerConfig{
			Params:                  pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
			ReachedDownstreamFilter: pipeline.AnyFrame,
			ReachedUpstreamFilter:   pipeline.AnyFrame,
		})
		event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
			mu.Lock()
			down = append(down, f)
			mu.Unlock()
		})
		event.On(&task.Registry, pipeline.EventFrameReachedUpstream, func(_ context.Context, f frames.Frame) {
			mu.Lock()
			up = append(up, f)
			mu.Unlock()
		})
		runDone := make(chan error, 1)
		go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()

		for range 3 {
			task.QueueFrame(audioChunk())
		}
		flushPipeline(t, task)
		task.StopWhenDone()
		<-runDone

		mu.Lock()
		defer mu.Unlock()
		checkPaired := func(name string, is func(frames.Frame) bool) {
			t.Helper()
			d, u := slices.IndexFunc(down, is), slices.IndexFunc(up, is)
			if d < 0 || u < 0 {
				t.Fatalf("%s: downstream copy %t, upstream copy %t, want both", name, d >= 0, u >= 0)
			}
			dSibling, dOK := down[d].Base().BroadcastSiblingID()
			uSibling, uOK := up[u].Base().BroadcastSiblingID()
			if !dOK || !uOK || dSibling != up[u].ID() || uSibling != down[d].ID() {
				t.Errorf("%s: the two copies are not marked as each other's sibling", name)
			}
		}
		checkPaired("VADUserStartedSpeakingFrame", func(f frames.Frame) bool {
			_, ok := f.(*frames.VADUserStartedSpeakingFrame)
			return ok
		})
		checkPaired("VADUserStoppedSpeakingFrame", func(f frames.Frame) bool {
			_, ok := f.(*frames.VADUserStoppedSpeakingFrame)
			return ok
		})
		checkPaired("UserSpeakingFrame", func(f frames.Frame) bool {
			_, ok := f.(*frames.UserSpeakingFrame)
			return ok
		})
	})
}

// TestDetectedSpeechDrivesTheTurn is what detecting inside the aggregator is
// for: the frames it raises are queued back into this processor, so the turn
// strategies running here see them and a turn opens on the user's voice alone.
func TestDetectedSpeechDrivesTheTurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("system")
		pair := aggregators.New(convo,
			aggregators.WithVAD(aggregators.VADConfig{
				Analyzer: newScriptedVAD(vad.StateSpeaking),
			}),
			aggregators.WithTurns(turns.Config{
				Strategies: turns.UserTurnStrategies{
					Start: []turns.StartStrategy{turns.NewVADStart()},
					Stop:  []turns.StopStrategy{newCompletionStop()},
				},
			}),
		)

		started := make(chan struct{}, 1)
		event.On(pair.User().Events(), aggregators.EventUserTurnStarted,
			func(context.Context, turns.StartStrategy) {
				select {
				case started <- struct{}{}:
				default:
				}
			})

		task := pipeline.NewWorker(pipeline.New(pair.User()), pipeline.WorkerConfig{
			Params: pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
		})
		runDone := make(chan error, 1)
		go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()

		for range 3 {
			task.QueueFrame(audioChunk())
		}

		select {
		case <-started:
		case <-time.After(3 * time.Second):
			t.Fatal("the detected speech never opened a turn")
		}

		task.StopWhenDone()
		<-runDone
	})
}

// TestMutedAudioNeverReachesTheDetector checks that input the user is not
// allowed to give is dropped before detection runs over it, so a muted
// microphone cannot read as speech.
func TestMutedAudioNeverReachesTheDetector(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("system")
		analyzer := newScriptedVAD(vad.StateSpeaking)
		pair := aggregators.New(convo,
			aggregators.WithVAD(aggregators.VADConfig{Analyzer: analyzer}),
			// Muted for as long as the bot is speaking, which it is throughout.
			aggregators.WithMuteStrategies(turns.NewAlwaysUserMute()),
		)

		seen := make(chan frames.Frame, 64)
		task := pipeline.NewWorker(pipeline.New(pair.User()), pipeline.WorkerConfig{
			Params:                  pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
			ReachedDownstreamFilter: pipeline.AnyFrame,
		})
		event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
			select {
			case seen <- f:
			default:
			}
		})
		runDone := make(chan error, 1)
		go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()

		task.QueueFrame(frames.NewBotStartedSpeakingFrame())
		for range 3 {
			task.QueueFrame(audioChunk())
		}

		if sawFrame(seen, func(f frames.Frame) bool {
			_, ok := f.(*frames.VADUserStartedSpeakingFrame)
			return ok
		}) {
			t.Error("muted audio was analyzed and read as speech")
		}

		task.StopWhenDone()
		<-runDone
	})
}

// TestNoAnalyzerMeansNoDetection checks that an aggregator built without one
// runs no detection, leaving it to a detector elsewhere in the pipeline.
func TestNoAnalyzerMeansNoDetection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("system")
		task, seen, runDone := runAggregator(t, convo)

		for range 3 {
			task.QueueFrame(audioChunk())
		}

		if sawFrame(seen, func(f frames.Frame) bool {
			_, ok := f.(*frames.VADUserStartedSpeakingFrame)
			return ok
		}) {
			t.Error("an aggregator with no analyzer raised a speaking frame")
		}

		task.StopWhenDone()
		<-runDone
	})
}

// TestUserAudioIsDetectedAndMuted checks that audio attributed to a user is
// input audio like any other: detection runs over it, and a mute drops it
// before the detector sees it.
func TestUserAudioIsDetectedAndMuted(t *testing.T) {
	run := func(t *testing.T, muted bool) (detected bool, analyzed int) {
		t.Helper()
		analyzer := newScriptedVAD(vad.StateSpeaking)
		opts := []aggregators.Option{aggregators.WithVAD(aggregators.VADConfig{Analyzer: analyzer})}
		if muted {
			opts = append(opts, aggregators.WithMuteStrategies(turns.NewAlwaysUserMute()))
		}
		pair := aggregators.New(frames.NewLLMContext("system"), opts...)

		seen := make(chan frames.Frame, 64)
		task := pipeline.NewWorker(pipeline.New(pair.User()), pipeline.WorkerConfig{
			Params:                  pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
			ReachedDownstreamFilter: pipeline.AnyFrame,
		})
		event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
			select {
			case seen <- f:
			default:
			}
		})
		runDone := make(chan error, 1)
		go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()
		defer func() { task.StopWhenDone(); <-runDone }()

		if muted {
			task.QueueFrame(frames.NewBotStartedSpeakingFrame())
		}
		for range 3 {
			task.QueueFrame(frames.NewUserAudioRawFrame("user-1", make([]byte, 640), 16000, 1))
		}
		detected = sawFrame(seen, func(f frames.Frame) bool {
			_, ok := f.(*frames.VADUserStartedSpeakingFrame)
			return ok
		})
		analyzer.mu.Lock()
		defer analyzer.mu.Unlock()
		return detected, analyzer.i
	}

	t.Run("heard", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			if detected, _ := run(t, false); !detected {
				t.Error("user audio was never analyzed, so its speech was not detected")
			}
		})
	})
	t.Run("muted", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			if _, analyzed := run(t, true); analyzed != 0 {
				t.Errorf("the detector analyzed %d muted user audio chunks, want 0", analyzed)
			}
		})
	})
}
