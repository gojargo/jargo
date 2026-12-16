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

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/workers"
)

// lingerer starts a task on the StartFrame that runs until release is
// canceled, which nothing in the pipeline does.
type lingerer struct {
	*processor.Base
	release context.Context //nolint:containedctx // the test's handle on the task
}

func newLingerer(release context.Context) *lingerer {
	l := &lingerer{release: release}
	l.Base = processor.New("Lingerer", l)
	return l
}

func (l *lingerer) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := l.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	if _, ok := f.(*frames.StartFrame); ok {
		l.TaskManager().CreateTask(l.release, "forgotten", func(ctx context.Context) {
			_ = tasks.Sleep(ctx, time.Hour)
		})
	}
	return l.PushFrame(ctx, f, dir)
}

// syncBuffer is a buffer safe to write from the logger and read from the test.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// A task still running when the worker finishes is reported, unless the worker
// was told not to look.
func TestDanglingTasksAreReported(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, check := range []bool{true, false} {
			var logs syncBuffer
			previous := slog.Default()
			slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))

			release, cancel := context.WithCancel(context.Background())
			w := pipeline.NewWorker(pipeline.New(newLingerer(release)), pipeline.WorkerConfig{
				Params:             pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
				CheckDanglingTasks: &check,
			})
			done := make(chan error, 1)
			go func() { done <- w.Run(context.Background(), workers.Params{}) }()
			w.StopWhenDone()
			<-done
			cancel()
			slog.SetDefault(previous)

			reported := strings.Contains(logs.String(), "dangling tasks detected") &&
				strings.Contains(logs.String(), "forgotten")
			if reported != check {
				t.Errorf("check %v: dangling task reported: %v\n%s", check, reported, logs.String())
			}
		}
	})
}

// taskManagerProbe records the task manager it was set up with.
type taskManagerProbe struct {
	*processor.Base
	mu sync.Mutex
	tm *tasks.Manager
}

func newTaskManagerProbe() *taskManagerProbe {
	p := &taskManagerProbe{}
	p.Base = processor.New("TaskManagerProbe", p)
	return p
}

func (p *taskManagerProbe) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := p.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	if _, ok := f.(*frames.StartFrame); ok {
		p.mu.Lock()
		p.tm = p.TaskManager()
		p.mu.Unlock()
	}
	return p.PushFrame(ctx, f, dir)
}

// A worker given a task manager runs its session on it, whatever it is run
// with, and reports the tasks left on it.
func TestWorkerRunsOnTheTaskManagerItIsGiven(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logs syncBuffer
		previous := slog.Default()
		slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
		defer slog.SetDefault(previous)

		loop := tasks.New(tasks.Config{})
		defer loop.Close()
		tm := tasks.NewManager(loop)
		release, cancel := context.WithCancel(context.Background())
		defer cancel()

		probe := newTaskManagerProbe()
		w := pipeline.NewWorker(pipeline.New(probe, newLingerer(release)), pipeline.WorkerConfig{
			Params:      pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
			TaskManager: tm,
		})
		if w.TaskManager() != tm {
			t.Error("the worker built a task manager of its own")
		}

		done := make(chan error, 1)
		go func() { done <- w.Run(context.Background(), workers.Params{TaskManager: tasks.NewManager(nil)}) }()
		w.StopWhenDone()
		<-done

		probe.mu.Lock()
		got := probe.tm
		probe.mu.Unlock()
		if got != tm {
			t.Error("the processors were not set up with the task manager the worker was given")
		}
		if !strings.Contains(logs.String(), "dangling tasks detected") {
			t.Errorf("the task left on the given task manager was not reported\n%s", logs.String())
		}
	})
}

// A worker built with no task manager runs its session on the runner's, so the
// workers of a runner take turns on one loop. The tasks left on it are the
// runner's to report, not the worker's.
func TestWorkerRunsOnTheRunnersTaskManager(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logs syncBuffer
		previous := slog.Default()
		slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
		defer slog.SetDefault(previous)

		release, cancel := context.WithCancel(context.Background())
		defer cancel()
		probe := newTaskManagerProbe()
		w := pipeline.NewWorker(pipeline.New(probe, newLingerer(release)), pipeline.WorkerConfig{
			Params: pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
		})
		off := false
		runner := workers.NewRunner(workers.RunnerConfig{HandleInterrupt: &off})
		runner.AddWorkers(t.Context(), w)

		done := make(chan error, 1)
		go func() { done <- runner.Run(t.Context(), workers.RunOptions{}) }()
		w.StopWhenDone()
		if err := <-done; err != nil {
			t.Fatal(err)
		}

		probe.mu.Lock()
		got := probe.tm
		probe.mu.Unlock()
		if got != runner.TaskManager() {
			t.Error("the processors were not set up with the runner's task manager")
		}
		if w.TaskManager() != runner.TaskManager() {
			t.Error("the worker's own tasks are not on the runner's task manager")
		}
		for line := range strings.Lines(logs.String()) {
			if strings.Contains(line, "dangling tasks detected") && strings.Contains(line, "worker=") {
				t.Errorf("the worker reported tasks left on the runner's task manager: %s", line)
			}
		}
		if !strings.Contains(logs.String(), "runner=") || !strings.Contains(logs.String(), "forgotten") {
			t.Errorf("the runner did not report the task left on its task manager\n%s", logs.String())
		}
	})
}
