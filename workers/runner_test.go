package workers_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/gojargo/jargo/bus"
	"github.com/gojargo/jargo/registry"
	"github.com/gojargo/jargo/workers"
)

// The runner: what adding a worker does, what running does, and how ending and
// canceling reach the workers and no further.

// newTestRunner builds a runner that does not take over the process's signals,
// with a recorder on its bus.
func newTestRunner(t *testing.T) (*workers.Runner, *recorder) {
	t.Helper()
	noSignals := false
	runner := workers.NewRunner(workers.RunnerConfig{HandleInterrupt: &noSignals})
	rec := &recorder{name: "recorder"}
	runner.Bus().Subscribe(rec)
	// Started here rather than only by Run, so the tests that drive the runner
	// without running it still see what it sends. Starting twice is a no-op.
	if err := runner.Bus().Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(runner.Bus().Stop)
	return runner, rec
}

// runInBackground runs the runner and reports a channel closed when it returns.
func runInBackground(t *testing.T, ctx context.Context, runner *workers.Runner) chan struct{} {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := runner.Run(ctx, workers.RunOptions{}); err != nil {
			t.Errorf("run: %v", err)
		}
	}()
	return done
}

// awaitRun waits for the runner to return.
func awaitRun(t *testing.T, done chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the runner never returned")
	}
}

func TestRunnerAddWorkersRegistersByName(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	runner, _ := newTestRunner(t)

	runner.AddWorkers(ctx, newStubWorker("worker_a"))
	// A second worker of the same name is reported and skipped.
	runner.AddWorkers(ctx, newStubWorker("worker_a"))
}

func TestRunnerRunStartsTheBusAndTheWorkers(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	runner, _ := newTestRunner(t)
	runner.AddWorkers(ctx, newStubWorker("worker_a"))

	ready := make(chan struct{})
	var once sync.Once
	runner.Add(workers.EventRunnerReady, func(ctx context.Context, _ any, _ ...any) {
		once.Do(func() { close(ready) })
		// Ended straight away, to unblock the run.
		runner.End(ctx, "")
	})

	awaitRun(t, runInBackground(t, ctx, runner))

	select {
	case <-ready:
	default:
		t.Error("the runner never reported it was ready")
	}
}

func TestRunnerEndIsIdempotent(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	runner, _ := newTestRunner(t)
	runner.AddWorkers(ctx, newStubWorker("worker_a"))

	runner.Add(workers.EventRunnerReady, func(ctx context.Context, _ any, _ ...any) {
		runner.End(ctx, "first")
		runner.End(ctx, "second") // does nothing
	})

	// Returning at all is the assertion: a second end must not hang or repeat.
	awaitRun(t, runInBackground(t, ctx, runner))
}

func TestRunnerCancelIsIdempotent(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	runner, _ := newTestRunner(t)
	runner.AddWorkers(ctx, newStubWorker("worker_a"))

	runner.Add(workers.EventRunnerReady, func(ctx context.Context, _ any, _ ...any) {
		runner.Cancel(ctx, "first")
		runner.Cancel(ctx, "second") // does nothing
	})

	awaitRun(t, runInBackground(t, ctx, runner))
}

func TestRunnerEndReachesRootWorkersOnly(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	runner, rec := newTestRunner(t)

	root := newStubWorker("root")
	child := newStubWorker("child")
	runner.AddWorkers(ctx, root)
	root.AddWorkers(ctx, child)
	runner.AddWorkers(ctx, child)

	runner.End(ctx, "")

	// Only what the runner itself addressed: the parent propagating the end to
	// its own children is the parent's business, and happens here too.
	msgs := await[*bus.EndWorkerMessage](t, rec, 1)
	targets := map[string]bool{}
	for _, m := range msgs {
		if m.Source() == runner.Name() {
			targets[m.Target()] = true
		}
	}
	if !targets["root"] {
		t.Errorf("the end did not reach the root worker, targets were %v", targets)
	}
	// A child is its parent's business, not the runner's.
	if targets["child"] {
		t.Errorf("the end reached a child worker, targets were %v", targets)
	}
}

// TestRunnerCancelReachesRootWorkersOnly drives a running runner, because that
// is where the cancel messages go out from: Cancel records why and signals the
// shutdown, and the runner's one exit path tells each worker still going. Sending
// from both would tell a worker twice on an ordinary shutdown.
func TestRunnerCancelReachesRootWorkersOnly(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	runner, rec := newTestRunner(t)

	root := newStubWorker("root")
	child := newStubWorker("child")
	runner.AddWorkers(ctx, root)
	root.AddWorkers(ctx, child)
	runner.AddWorkers(ctx, child)

	runner.Add(workers.EventRunnerReady, func(ctx context.Context, _ any, _ ...any) {
		runner.Cancel(ctx, "stop now")
	})
	awaitRun(t, runInBackground(t, ctx, runner))

	// Only what the runner itself addressed, as above.
	msgs := await[*bus.CancelWorkerMessage](t, rec, 1)
	targets := map[string]bool{}
	reasons := map[string]bool{}
	for _, m := range msgs {
		if m.Source() == runner.Name() {
			targets[m.Target()] = true
			reasons[m.Reason] = true
		}
	}
	if !targets["root"] {
		t.Errorf("the cancel did not reach the root worker, targets were %v", targets)
	}
	if targets["child"] {
		t.Errorf("the cancel reached a child worker, targets were %v", targets)
	}
	// The caller's reason, never the one the runner falls back on when it has
	// none.
	if len(reasons) != 1 || !reasons["stop now"] {
		t.Errorf("the cancel carried reasons %v, want only %q", reasons, "stop now")
	}
}

func TestRunnerEndsOnAnEndMessage(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	runner, _ := newTestRunner(t)
	runner.AddWorkers(ctx, newStubWorker("worker_a"))

	runner.Add(workers.EventRunnerReady, func(ctx context.Context, _ any, _ ...any) {
		// What a worker asking for the session to end looks like.
		m := &bus.EndMessage{}
		m.From = "worker_a"
		runner.Bus().Send(ctx, m)
	})

	awaitRun(t, runInBackground(t, ctx, runner))
}

func TestRunnerCancelsOnACancelMessage(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	runner, _ := newTestRunner(t)
	runner.AddWorkers(ctx, newStubWorker("worker_a"))

	runner.Add(workers.EventRunnerReady, func(ctx context.Context, _ any, _ ...any) {
		m := &bus.CancelMessage{}
		m.From = "worker_a"
		runner.Bus().Send(ctx, m)
	})

	awaitRun(t, runInBackground(t, ctx, runner))
}

func TestRunnerAddsAWorkerOnAnAddMessage(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	runner, _ := newTestRunner(t)
	runner.AddWorkers(ctx, newStubWorker("worker_a"))

	added := newStubWorker("worker_b")
	addedIsReady := make(chan struct{})
	var once sync.Once
	runner.WorkerRegistry().Watch(ctx, "worker_b", "test", func(context.Context, registry.WorkerReadyData) {
		once.Do(func() { close(addedIsReady) })
	})

	runner.Add(workers.EventRunnerReady, func(ctx context.Context, _ any, _ ...any) {
		m := &bus.AddWorkerMessage{Worker: added}
		m.From = "worker_a"
		runner.Bus().Send(ctx, m)

		select {
		case <-addedIsReady:
		case <-time.After(2 * time.Second):
			t.Error("the worker asked for over the bus never started")
		}
		runner.End(ctx, "")
	})

	awaitRun(t, runInBackground(t, ctx, runner))

	// It is registered now, so adding it again is reported and skipped.
	runner.AddWorkers(ctx, newStubWorker("worker_b"))
}

// A runner is told to stop by the run it is in: an End or Cancel before Run is
// forgotten, and so is the one that ended a previous run.
func TestRunnerRunForgetsAShutdownAskedBeforeIt(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	runner, _ := newTestRunner(t)
	runner.AddWorkers(ctx, newStubWorker("worker_a"))

	runner.Cancel(ctx, "before the run")

	var readies sync.WaitGroup
	readies.Add(1)
	runner.Add(workers.EventRunnerReady, func(context.Context, any, ...any) { readies.Done() })
	keepUp := false
	runUntilEnded := func() {
		t.Helper()
		done := make(chan struct{})
		go func() {
			defer close(done)
			if err := runner.Run(ctx, workers.RunOptions{AutoEnd: &keepUp}); err != nil {
				t.Errorf("run: %v", err)
			}
		}()
		readies.Wait()
		select {
		case <-done:
			t.Fatal("the run returned on a shutdown asked before it")
		case <-time.After(100 * time.Millisecond):
		}
		runner.End(ctx, "")
		awaitRun(t, done)
	}

	runUntilEnded()
	readies.Add(1)
	runUntilEnded()
}

// cancelSeen is a worker that reports the cancel message it is handed.
type cancelSeen struct {
	*stubWorker
	reasons chan string
}

func (w *cancelSeen) HandleWorkerCancel(ctx context.Context, m *bus.CancelWorkerMessage) {
	w.reasons <- m.Reason
	w.stubWorker.HandleWorkerCancel(ctx, m)
}

// Canceling the context Run was given is a way of stopping the runner, not of
// pulling the bus from under it: the workers are still told, and why.
func TestRunnerContextCanceledStillTellsTheWorkers(t *testing.T) {
	t.Parallel()
	noSignals := false
	// Not started before Run, so the bus runs on what Run gives it.
	runner := workers.NewRunner(workers.RunnerConfig{HandleInterrupt: &noSignals})

	w := &cancelSeen{stubWorker: &stubWorker{}, reasons: make(chan string, 1)}
	w.Base = workers.New(workers.Config{Name: "worker_a"}, w)
	runner.AddWorkers(t.Context(), w)

	ctx, cancel := context.WithCancel(t.Context())
	runner.Add(workers.EventRunnerReady, func(context.Context, any, ...any) { cancel() })
	awaitRun(t, runInBackground(t, ctx, runner))

	select {
	case reason := <-w.reasons:
		if reason != "runner exiting" {
			t.Errorf("cancel reason = %q, want %q", reason, "runner exiting")
		}
	default:
		t.Error("the worker never heard it was canceled")
	}
}

// The worker handed to Run is added like any other, and run.
func TestRunnerRunAddsTheWorkerItIsGiven(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	runner, _ := newTestRunner(t)
	worker := newStubWorker("worker_a")

	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := runner.Run(ctx, workers.RunOptions{Worker: worker}); err != nil {
			t.Errorf("run: %v", err)
		}
	}()

	eventually(t, "the worker starts", func() bool { return worker.StartedAt() != 0 })
	if got := runner.Worker("worker_a"); got != worker {
		t.Errorf("worker = %v, want the one given to Run", got)
	}
	// The runner ends with its only root worker, as it would had it been added.
	worker.Stop(ctx)
	awaitRun(t, done)
}

// A long-lived host adds a worker per session, often from a request handler
// whose context ends as soon as the handler returns. The worker belongs to the
// runner, not to that request.
func TestRunnerWorkerAddedWhileRunningOutlivesTheAddingContext(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	runner, _ := newTestRunner(t)

	ready := make(chan struct{})
	runner.Add(workers.EventRunnerReady, func(context.Context, any, ...any) { close(ready) })
	keepUp := false
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := runner.Run(ctx, workers.RunOptions{AutoEnd: &keepUp}); err != nil {
			t.Errorf("run: %v", err)
		}
	}()
	<-ready

	requestCtx, endRequest := context.WithCancel(ctx)
	session := newStubWorker("session")
	runner.AddWorkers(requestCtx, session)
	eventually(t, "the worker starts", func() bool { return session.StartedAt() != 0 })
	endRequest()

	select {
	case <-session.Finished():
		t.Fatal("the worker stopped when the context that added it ended")
	case <-time.After(100 * time.Millisecond):
	}

	runner.End(ctx, "")
	awaitRun(t, done)
	select {
	case <-session.Finished():
	default:
		t.Error("the worker was still running after the runner returned")
	}
}

// slowAttachWorker holds its attach until released, to catch a runner setting up
// while the worker is still being added.
type slowAttachWorker struct {
	*stubWorker
	attaching chan struct{}
	release   chan struct{}
}

func (w *slowAttachWorker) Attach(
	ctx context.Context, reg *registry.WorkerRegistry, b *bus.Bus, runner *workers.Runner,
) {
	close(w.attaching)
	<-w.release
	w.stubWorker.Attach(ctx, reg, b, runner)
}

// A run that sets up while a worker is still being attached leaves it to the
// add, which starts it once it is attached: never before, and never twice.
func TestRunnerWorkerBeingAddedAsTheRunSetsUpStartsOnceAttached(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	runner, _ := newTestRunner(t)

	w := &slowAttachWorker{attaching: make(chan struct{}), release: make(chan struct{})}
	w.stubWorker = &stubWorker{}
	w.Base = workers.New(workers.Config{Name: "late"}, w)
	added := make(chan struct{})
	go func() {
		defer close(added)
		runner.AddWorkers(ctx, w)
	}()
	<-w.attaching

	ready := make(chan struct{})
	runner.Add(workers.EventRunnerReady, func(context.Context, any, ...any) { close(ready) })
	done := runInBackground(t, ctx, runner)
	<-ready

	if got := runner.Worker("late"); got != nil {
		t.Error("the worker was on the runner before it was attached")
	}
	if w.StartedAt() != 0 {
		t.Error("the worker started before it was attached")
	}

	close(w.release)
	<-added
	eventually(t, "the worker starts", func() bool { return w.StartedAt() != 0 })
	if w.Bus() == nil {
		t.Error("the worker started without its bus")
	}

	runner.End(ctx, "")
	awaitRun(t, done)
}

func TestRunnerEndsWhenItsLastRootWorkerFinishes(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	runner, _ := newTestRunner(t)

	worker := newStubWorker("worker_a")
	runner.AddWorkers(ctx, worker)

	done := runInBackground(t, ctx, runner)

	// A bot with one pipeline ends when that pipeline does, without anyone
	// having to end the runner.
	eventually(t, "the worker starts", func() bool { return worker.StartedAt() != 0 })
	worker.Stop(ctx)

	awaitRun(t, done)
}

// Reaching a runner's workers by name.

func TestRunnerWorkerReturnsAnAddedWorker(t *testing.T) {
	t.Parallel()
	runner, _ := newTestRunner(t)
	helper := newStubWorker("helper")
	runner.AddWorkers(t.Context(), helper)

	if got := runner.Worker("helper"); got != helper {
		t.Errorf("worker = %v, want the one added", got)
	}
}

// A worker on another runner has no value here, the same as an unknown name.
func TestRunnerWorkerIsNilForAnUnknownName(t *testing.T) {
	t.Parallel()
	runner, _ := newTestRunner(t)

	if got := runner.Worker("elsewhere"); got != nil {
		t.Errorf("worker = %v, want none", got)
	}
}

func TestAnAddedWorkerReachesItsRunner(t *testing.T) {
	t.Parallel()
	runner, _ := newTestRunner(t)
	helper := newStubWorker("helper")
	runner.AddWorkers(t.Context(), helper)

	if got := helper.Runner(); got != runner {
		t.Errorf("runner = %v, want the one that added it", got)
	}
}

func TestAWorkerHasNoRunnerBeforeItIsAttached(t *testing.T) {
	t.Parallel()
	if got := newStubWorker("helper").Runner(); got != nil {
		t.Errorf("runner = %v, want none", got)
	}
}

// A host attaching a worker itself, rather than through AddWorkers, gives it
// its runner the same way.
func TestAttachGivesAWorkerItsRunner(t *testing.T) {
	t.Parallel()
	runner, _ := newTestRunner(t)
	helper := newStubWorker("helper")
	helper.Attach(t.Context(), registry.New(runnerName), runner.Bus(), runner)

	if got := helper.Runner(); got != runner {
		t.Errorf("runner = %v, want the one it was attached with", got)
	}
}

// startingWorker records that its own Start ran, which is where a worker begins
// the work it does once it is ready.
type startingWorker struct {
	*workers.Base
	started chan struct{}
}

func (w *startingWorker) Start(ctx context.Context) error {
	if err := w.Base.Start(ctx); err != nil {
		return err
	}
	close(w.started)
	return nil
}

func TestRunnerRunsAWorkersOwnStart(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	runner, _ := newTestRunner(t)
	w := &startingWorker{started: make(chan struct{})}
	w.Base = workers.New(workers.Config{Name: "starting"}, w)
	runner.AddWorkers(ctx, w)

	done := runInBackground(t, ctx, runner)
	select {
	case <-w.started:
	case <-time.After(3 * time.Second):
		t.Error("the runner started the worker without its own Start")
	}
	runner.End(ctx, "")
	awaitRun(t, done)
}
