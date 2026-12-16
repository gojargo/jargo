package transport_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/transport"
	"github.com/gojargo/jargo/workers"
)

// syncBuffer is a log destination shared by the goroutines of a pipeline.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// A turn that produced no audio writes nothing and starts no bot turn. The end of
// every turn flushes the resampler, which has to give nothing back when no audio
// went in since the last flush.
func TestBaseOutputATurnWithoutAudioWritesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		params := transport.DefaultParams()
		params.AudioOutSampleRate = 8000
		params.AudioOutEndSilenceSecs = new(0)

		o := newFakeOutput(params)
		task := pipeline.NewWorker(pipeline.New(o), pipeline.WorkerConfig{
			Params:                  pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
			ReachedUpstreamFilter:   pipeline.AnyFrame,
			ReachedDownstreamFilter: pipeline.AnyFrame,
		})
		var (
			mu       sync.Mutex
			speaking []string
		)
		record := func(_ context.Context, f frames.Frame) {
			switch f.(type) {
			case *frames.BotStartedSpeakingFrame:
				mu.Lock()
				speaking = append(speaking, "started")
				mu.Unlock()
			case *frames.BotStoppedSpeakingFrame:
				mu.Lock()
				speaking = append(speaking, "stopped")
				mu.Unlock()
			}
		}
		event.On(&task.Registry, pipeline.EventFrameReachedDownstream, record)
		event.On(&task.Registry, pipeline.EventFrameReachedUpstream, record)
		runDone := make(chan error, 1)
		go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()

		task.QueueFrame(frames.NewTTSAudioRawFrame(dcPCM(6400), 16000, 1))
		task.QueueFrame(frames.NewTTSStoppedFrame())
		if got := drainStream(t, o, 800*time.Millisecond); len(got) == 0 {
			t.Fatal("the first turn wrote nothing")
		}
		mu.Lock()
		before := len(speaking)
		mu.Unlock()

		task.QueueFrame(frames.NewTTSStartedFrame())
		task.QueueFrame(frames.NewTTSStoppedFrame())
		if got := drainWrites(t, o, 800*time.Millisecond); len(got) != 0 {
			t.Errorf("a turn without audio wrote %d bytes", len(got))
		}

		task.StopWhenDone()
		select {
		case <-runDone:
		case <-time.After(3 * time.Second):
			t.Fatal("the output task did not shut down")
		}
		mu.Lock()
		defer mu.Unlock()
		if after := speaking[before:]; len(after) != 0 {
			t.Errorf("a turn without audio reported the bot speaking: %v", after)
		}
	})
}

// The output says once that it resamples, and never for audio already at its
// rate, and says where its rate came from.
func TestBaseOutputLogsResamplingOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &syncBuffer{}
		previous := slog.Default()
		slog.SetDefault(slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
		t.Cleanup(func() { slog.SetDefault(previous) })

		params := transport.DefaultParams()
		params.AudioOutSampleRate = 8000
		params.AudioOutEndSilenceSecs = new(0)

		o := newFakeOutput(params)
		task, stop := startFakeOutput(t, o)
		defer stop()

		for _, rate := range []int{16000, 8000, 16000} {
			for range 5 {
				task.QueueFrame(frames.NewTTSAudioRawFrame(dcPCM(1280), rate, 1))
			}
		}
		task.QueueFrame(frames.NewTTSStoppedFrame())
		drainStream(t, o, 300*time.Millisecond)

		var resampling []string
		for line := range strings.Lines(logs.String()) {
			if strings.Contains(line, "resampling output audio") {
				resampling = append(resampling, line)
			}
		}
		if len(resampling) != 1 {
			t.Fatalf("resampling logged %d times, want once: %q", len(resampling), resampling)
		}
		if !strings.Contains(resampling[0], "from=16000") || !strings.Contains(resampling[0], "to=8000") {
			t.Errorf("the resampling log does not name both rates: %q", resampling[0])
		}
		if out := logs.String(); !strings.Contains(out, "output audio sample rate") ||
			!strings.Contains(out, `from="transport params"`) {
			t.Errorf("the output does not say where its rate came from: %q", out)
		}
	})
}
