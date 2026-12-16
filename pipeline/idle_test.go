package pipeline_test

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
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
)

// finishedWith records the frame that ended a worker's run.
func finishedWith(task *pipeline.Worker) func() frames.Frame {
	var (
		mu   sync.Mutex
		last frames.Frame
	)
	event.On(&task.Registry, pipeline.EventPipelineFinished, func(_ context.Context, f frames.Frame) {
		mu.Lock()
		last = f
		mu.Unlock()
	})
	return func() frames.Frame {
		mu.Lock()
		defer mu.Unlock()
		return last
	}
}

// A StopFrame ending the run is the frame the finished handler is given.
func TestPipelineFinishedReportsTheStopFrame(t *testing.T) {
	task := pipeline.NewWorker(pipeline.New(newEcho()), pipeline.WorkerConfig{
		Params: pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
	})
	ended := finishedWith(task)

	done := runTask(t, task)
	task.QueueFrame(frames.NewStopFrame())
	waitDone(t, done)

	if _, ok := ended().(*frames.StopFrame); !ok {
		t.Errorf("the run ended on %v, want a StopFrame", ended())
	}
}

// Heartbeats cross the pipeline whether or not anything is happening, so they do
// not count as activity: an idle pipeline sending them is still canceled.
func TestHeartbeatsDoNotHoldOffTheIdleTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		task := pipeline.NewWorker(pipeline.New(newEcho()), pipeline.WorkerConfig{
			Params: pipeline.Params{
				EnableHeartbeats: true,
				HeartbeatPeriod:  30 * time.Millisecond,
			},
			IdleTimeout: 150 * time.Millisecond,
		})
		ended := finishedWith(task)

		waitDone(t, runTask(t, task))

		if _, ok := ended().(*frames.CancelFrame); !ok {
			t.Errorf("the run ended on %v, want the CancelFrame of the idle timeout", ended())
		}
	})
}

// User audio that keeps coming in is not activity, so the timeout fires while it
// flows. A timeout then waits a whole idle period before it fires again, however
// long the pipeline takes to end, rather than firing on the next frame.
func TestQuietUserAudioIsNotActivity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const idleTimeout = 200 * time.Millisecond
		task := pipeline.NewWorker(pipeline.New(newEcho()), pipeline.WorkerConfig{
			Params:              pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
			IdleTimeout:         idleTimeout,
			CancelOnIdleTimeout: new(bool),
		})
		var (
			mu      sync.Mutex
			firedAt []time.Time
		)
		event.OnSignal(&task.Registry, pipeline.EventIdleTimeout, func(ctx context.Context) {
			mu.Lock()
			firedAt = append(firedAt, time.Now())
			first := len(firedAt) == 1
			mu.Unlock()
			if first {
				// Wrap up while the audio keeps coming, as a bot saying goodbye
				// would, then end the pipeline.
				_ = tasks.Sleep(ctx, 100*time.Millisecond)
				task.QueueFrame(frames.NewEndFrame())
			}
		})

		done := runTask(t, task)
		finished := make(chan struct{})
		audioDone := make(chan struct{})
		go func() {
			defer close(audioDone)
			for {
				select {
				case <-finished:
					return
				case <-time.After(10 * time.Millisecond):
					task.QueueFrame(frames.NewInputAudioRawFrame([]byte{0, 0}, 16000, 1))
				}
			}
		}()
		waitDoneWithin(t, done, 5*time.Second)
		close(finished)
		<-audioDone

		mu.Lock()
		defer mu.Unlock()
		if len(firedAt) == 0 {
			t.Fatal("the idle timeout never fired while only user audio came in")
		}
		for i := 1; i < len(firedAt); i++ {
			if gap := firedAt[i].Sub(firedAt[i-1]); gap < idleTimeout {
				t.Errorf("the idle timeout fired again after %v, want at least %v", gap, idleTimeout)
			}
		}
	})
}

// on_idle_timeout does not fire again until its running handler finishes.
func TestIdleTimeoutSkippedWhileHandlerRunning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		task := pipeline.NewWorker(pipeline.New(newEcho()), pipeline.WorkerConfig{
			Params:              pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
			IdleTimeout:         50 * time.Millisecond,
			CancelOnIdleTimeout: new(bool),
		})
		firstStarted := make(chan struct{})
		// The handler waits on the session's loop, as a handler awaiting
		// something would, so the loop goes on running meanwhile.
		releaseFirst := &tasks.Event{}
		secondStarted := make(chan struct{})
		var (
			mu    sync.Mutex
			calls int
		)
		event.OnSignal(&task.Registry, pipeline.EventIdleTimeout, func(ctx context.Context) {
			mu.Lock()
			calls++
			n := calls
			mu.Unlock()
			switch n {
			case 1:
				close(firstStarted)
				releaseFirst.Wait(ctx, tasks.Current())
			case 2:
				close(secondStarted)
			}
		})

		done := runTask(t, task)
		select {
		case <-firstStarted:
		case <-time.After(2 * time.Second):
			t.Fatal("the idle timeout never fired")
		}
		// Several idle periods pass while the first handler is running.
		time.Sleep(200 * time.Millisecond)
		mu.Lock()
		got := calls
		mu.Unlock()
		if got != 1 {
			t.Errorf("idle timeout handlers started = %d while the first ran, want 1", got)
		}

		releaseFirst.Set()
		select {
		case <-secondStarted:
		case <-time.After(2 * time.Second):
			t.Error("the idle timeout did not fire again once its handler finished")
		}
		task.QueueFrame(frames.NewEndFrame())
		waitDone(t, done)
	})
}

// keepBusy queues a text frame every half idle period, three times, and reports
// how long the run lasted.
func keepBusy(t *testing.T, task *pipeline.Worker, idleTimeout time.Duration) time.Duration {
	t.Helper()
	start := time.Now()
	done := runTask(t, task)
	for range 3 {
		time.Sleep(idleTimeout / 2)
		task.QueueFrame(frames.NewTextFrame("Hello jargo!"))
	}
	waitDone(t, done)
	return time.Since(start)
}

// The frames a caller names as activity hold the idle timeout off.
func TestTheFramesNamedAsActivityHoldTheIdleTimeoutOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const idleTimeout = 200 * time.Millisecond
		task := pipeline.NewWorker(pipeline.New(newEcho()), pipeline.WorkerConfig{
			Params:            pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
			IdleTimeout:       idleTimeout,
			IdleTimeoutFrames: pipeline.FrameTypes(&frames.TextFrame{}),
		})

		if lasted := keepBusy(t, task, idleTimeout); lasted <= 3*idleTimeout/2 {
			t.Errorf("the run lasted %v, want it kept alive past %v by the text frames", lasted, 3*idleTimeout/2)
		}
	})
}

// A frame counts as activity once it is pushed, even when a processor swallows
// it before it reaches the end of the pipeline.
func TestSwallowedFramesStillCountAsActivity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const idleTimeout = 200 * time.Millisecond
		task := pipeline.NewWorker(pipeline.New(processor.NewFrameFilter("Filter")), pipeline.WorkerConfig{
			Params:            pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
			IdleTimeout:       idleTimeout,
			IdleTimeoutFrames: pipeline.FrameTypes(&frames.TextFrame{}),
		})

		if lasted := keepBusy(t, task, idleTimeout); lasted <= 3*idleTimeout/2 {
			t.Errorf("the run lasted %v, want it kept alive past %v by the text frames", lasted, 3*idleTimeout/2)
		}
	})
}

// The heartbeat monitor waits the timeout it was configured with, and says so
// when it reports the heartbeats missing.
func TestTheHeartbeatMonitorUsesTheConfiguredTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var (
			mu  sync.Mutex
			buf bytes.Buffer
		)
		previous := slog.Default()
		slog.SetDefault(slog.New(slog.NewTextHandler(&lockedWriter{mu: &mu, w: &buf},
			&slog.HandlerOptions{Level: slog.LevelWarn})))
		t.Cleanup(func() { slog.SetDefault(previous) })

		task := pipeline.NewWorker(pipeline.New(newHeartbeatEater()), pipeline.WorkerConfig{
			Params: pipeline.Params{
				EnableHeartbeats:        true,
				HeartbeatPeriod:         100 * time.Millisecond,
				HeartbeatMonitorTimeout: 300 * time.Millisecond,
			},
			IdleTimeout: -1,
		})
		reported := make(chan time.Time, 1)
		event.OnSignal(&task.Registry, pipeline.EventHeartbeatTimeout, func(context.Context) {
			select {
			case reported <- time.Now():
			default:
			}
		})

		start := time.Now()
		done := runTask(t, task)
		var at time.Time
		select {
		case at = <-reported:
		case <-time.After(3 * time.Second):
			t.Fatal("the missing heartbeats were never reported")
		}
		task.StopWhenDone()
		waitDone(t, done)

		if waited := at.Sub(start); waited < 300*time.Millisecond {
			t.Errorf("the missing heartbeats were reported after %v, before the configured 300ms", waited)
		}
		mu.Lock()
		defer mu.Unlock()
		if !strings.Contains(buf.String(), "timeout=300ms") {
			t.Errorf("the report does not name the configured timeout: %q", buf.String())
		}
	})
}

// lockedWriter serializes the writes of a logger shared by goroutines.
type lockedWriter struct {
	mu *sync.Mutex
	w  *bytes.Buffer
}

func (l *lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}
