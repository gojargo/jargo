package workers_test

import (
	"bytes"
	"context"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gojargo/jargo/bus"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/workers"
)

// The task managers workers run on, and the report of the tasks left on them.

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

// captureLogs sends the default logger to a buffer until the test ends. The
// logger is global, so a test using it must not run in parallel.
func captureLogs(t *testing.T) *syncBuffer {
	t.Helper()
	logs := &syncBuffer{}
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return logs
}

// forget starts a task on tm that runs until release ends, which nothing the
// test runs does.
func forget(tm *tasks.Manager, release context.Context, name string) {
	tm.CreateTask(release, name, func(ctx context.Context) {
		_ = tasks.Sleep(ctx, time.Hour)
	})
}

// reported reports whether the logs name task as a dangling one.
func reported(logs *syncBuffer, task string) bool {
	out := logs.String()
	return strings.Contains(out, "dangling tasks detected") && strings.Contains(out, task)
}

func TestRunnerRunsItsWorkersOnItsTaskManager(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	runner, _ := newTestRunner(t)
	worker := newStubWorker("worker_a")
	runner.AddWorkers(ctx, worker)

	done := runInBackground(t, ctx, runner)
	eventually(t, "the worker starts", func() bool { return worker.StartedAt() != 0 })

	var names []string
	for _, task := range runner.TaskManager().CurrentTasks() {
		names = append(names, task.Name())
	}
	if !slices.Contains(names, "task_worker_a") {
		t.Errorf("the runner's tasks are %v, want the worker's among them", names)
	}

	runner.End(ctx, "")
	awaitRun(t, done)
}

// A task left on the runner's task manager is reported once every worker has
// finished, unless the runner was told not to look.
func TestRunnerReportsDanglingTasks(t *testing.T) {
	for _, check := range []bool{true, false} {
		logs := captureLogs(t)
		noSignals := false
		runner := workers.NewRunner(workers.RunnerConfig{
			HandleInterrupt:    &noSignals,
			CheckDanglingTasks: &check,
		})
		release, cancel := context.WithCancel(context.Background())
		forget(runner.TaskManager(), release, "forgotten")

		runner.Add(workers.EventRunnerReady, func(ctx context.Context, _ any, _ ...any) {
			runner.End(ctx, "")
		})
		awaitRun(t, runInBackground(t, t.Context(), runner))
		cancel()

		if got := reported(logs, "forgotten"); got != check {
			t.Errorf("check %v: dangling task reported: %v\n%s", check, got, logs.String())
		}
	}
}

// The runner runs on the task manager it is given.
func TestRunnerUsesTheTaskManagerItIsGiven(t *testing.T) {
	t.Parallel()
	tm := tasks.NewManager(nil)
	runner := workers.NewRunner(workers.RunnerConfig{TaskManager: tm})
	if runner.TaskManager() != tm {
		t.Error("the runner built a task manager of its own")
	}
}

// A worker built with no task manager runs on the one the runner hands it, so
// the runner tracks the tasks it starts.
func TestWorkerRunsOnTheRunnersTaskManager(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	runner, _ := newTestRunner(t)
	worker := newStubWorker("worker_a")
	runner.AddWorkers(ctx, worker)

	done := runInBackground(t, ctx, runner)
	eventually(t, "the worker starts", func() bool { return worker.StartedAt() != 0 })
	if worker.TaskManager() != runner.TaskManager() {
		t.Error("the worker is not running on the runner's task manager")
	}

	runner.End(ctx, "")
	awaitRun(t, done)
}

// A worker built with a task manager keeps it, whatever it is run with.
func TestWorkerKeepsTheTaskManagerItIsBuiltWith(t *testing.T) {
	t.Parallel()
	own, other := tasks.NewManager(nil), tasks.NewManager(nil)
	w := &stubWorker{}
	w.Base = workers.New(workers.Config{Name: "worker_a", TaskManager: own}, w)
	newTestEnv(t).setup(w)

	done := make(chan error, 1)
	go func() { done <- w.Run(t.Context(), workers.Params{TaskManager: other}) }()
	eventually(t, "the worker starts", func() bool { return w.StartedAt() != 0 })
	if w.TaskManager() != own {
		t.Error("the worker swapped its own task manager for the one it was run with")
	}
	w.Stop(t.Context())
	<-done
}

// A worker reports the tasks left on the task manager it was built with when it
// finishes, unless it was told not to look. One running on the task manager it
// was run with leaves that to the runner.
func TestWorkerReportsDanglingTasks(t *testing.T) {
	cases := []struct {
		name  string
		owns  bool
		check bool
		want  bool
	}{
		{name: "owned", owns: true, check: true, want: true},
		{name: "owned, not checked", owns: true, check: false, want: false},
		{name: "shared", owns: false, check: true, want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			logs := captureLogs(t)
			tm := tasks.NewManager(nil)
			cfg := workers.Config{Name: "worker_a", CheckDanglingTasks: &tc.check}
			params := workers.Params{TaskManager: tm}
			if tc.owns {
				cfg.TaskManager, params.TaskManager = tm, nil
			}
			w := &stubWorker{}
			w.Base = workers.New(cfg, w)
			newTestEnv(t).setup(w)

			forget(tm, t.Context(), "forgotten")

			done := make(chan error, 1)
			go func() { done <- w.Run(t.Context(), params) }()
			eventually(t, "the worker starts", func() bool { return w.StartedAt() != 0 })
			w.Stop(t.Context())
			<-done

			if got := reported(logs, "forgotten"); got != tc.want {
				t.Errorf("dangling task reported: %v, want %v\n%s", got, tc.want, logs.String())
			}
		})
	}
}

// A job handler's task is named after the worker and the job, so a dangling
// task report says whose work was left running; a job with no name is the
// default one.
func TestAJobHandlersTaskNamesTheWorkerAndTheJob(t *testing.T) {
	t.Parallel()
	tm := tasks.NewManager(nil)
	w := &slowWorker{started: make(chan struct{})}
	w.Base = workers.New(workers.Config{Name: "slow", TaskManager: tm}, w)
	env := newTestEnv(t)
	env.setup(w)

	for _, m := range []*bus.JobRequestMessage{
		{JobID: "j1"}, {JobID: "j2", JobName: "lookup"},
	} {
		m.From, m.To = "parent", "slow"
		w.OnBusMessage(env.ctx, m)
	}

	want := []string{"slow::job_default", "slow::job_lookup"}
	eventually(t, "both handlers run as named tasks", func() bool {
		var names []string
		for _, task := range tm.CurrentTasks() {
			names = append(names, task.Name())
		}
		return slices.Contains(names, want[0]) && slices.Contains(names, want[1])
	})
	w.Stop(env.ctx)
}

// A task a worker creates is named after it and runs on its task manager, so it
// is tracked with the rest of the worker's work, and CancelTask ends it.
func TestWorkerCreatesItsTasksOnItsTaskManager(t *testing.T) {
	t.Parallel()
	tm := tasks.NewManager(nil)
	w := &stubWorker{}
	w.Base = workers.New(workers.Config{Name: "worker_a", TaskManager: tm}, w)

	task := w.CreateTask(t.Context(), "background", func(ctx context.Context) { <-ctx.Done() })
	if got := task.Name(); got != "worker_a::background" {
		t.Errorf("task name = %q, want worker_a::background", got)
	}
	if !slices.Contains(tm.CurrentTasks(), task) {
		t.Error("the task is not on the worker's task manager")
	}

	if err := w.CancelTask(t.Context(), task, workers.DefaultCancelTaskTimeout); err != nil {
		t.Fatal(err)
	}
	if slices.Contains(tm.CurrentTasks(), task) {
		t.Error("the task is still running after CancelTask")
	}
}
