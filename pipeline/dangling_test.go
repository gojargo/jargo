package pipeline_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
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
	for _, check := range []bool{true, false} {
		var logs syncBuffer
		previous := slog.Default()
		slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))

		release, cancel := context.WithCancel(context.Background())
		w := pipeline.NewWorker(pipeline.New(newLingerer(release)), pipeline.WorkerConfig{CheckDanglingTasks: &check})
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
}
