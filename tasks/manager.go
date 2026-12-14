package tasks

import (
	"context"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"
)

// Manager creates, tracks and cancels the tasks of one session. A pipeline
// worker makes one and hands it to every processor at setup, so that everything
// the session runs in the background is started and stopped the same way.
//
// A nil Manager works: it starts its tasks as plain goroutines and tracks
// nothing.
type Manager struct {
	loop *Loop

	mu    sync.Mutex
	tasks map[*Task]struct{}
}

// NewManager returns a manager whose tasks run on loop, one at a time. A nil
// loop leaves them to run in parallel, as plain goroutines.
func NewManager(loop *Loop) *Manager {
	return &Manager{loop: loop, tasks: map[*Task]struct{}{}}
}

// EventLoop is the loop this manager's tasks run on, or nil when they run in
// parallel.
func (m *Manager) EventLoop() *Loop {
	if m == nil {
		return nil
	}
	return m.loop
}

// CreateTask starts fn as a task named name and returns it. fn runs under a
// context derived from ctx that [Manager.CancelTask] ends; it should return
// when that context is done.
//
// A task canceled before it has run at all never runs fn. A panic in fn is
// logged and ends the task, not the process.
func (m *Manager) CreateTask(ctx context.Context, name string, fn func(ctx context.Context)) *Task {
	taskCtx, cancel := context.WithCancel(ctx)
	t := &Task{name: name, cancel: cancel, done: make(chan struct{})}
	m.add(t)
	start(m.EventLoop(), t, func() {
		defer t.finish()
		defer m.remove(t)
		defer cancel()
		defer func() {
			if v := recover(); v != nil {
				slog.Error("unexpected panic in task", "task", name, "panic", v,
					"stack", string(debug.Stack()))
			}
		}()
		if taskCtx.Err() != nil {
			return
		}
		fn(taskCtx)
	})
	return t
}

// CancelTask cancels task and waits for it to finish, letting the other tasks
// run meanwhile. A timeout of zero waits without a bound; otherwise a task that
// has not finished in time is logged and left behind.
//
// Canceling the task the call runs on is logged and ignored, since waiting for
// oneself never ends.
//
// ctx is the caller's own. If it ends while the call waits, the wait is given
// up and its error returned, so a caller that is itself canceled does not
// outlive that by waiting here. A ctx that had already ended when the call was
// made is not a fresh cancellation: the caller is tearing down, and the wait
// runs to its end so the rest of its cleanup can.
func (m *Manager) CancelTask(ctx context.Context, task *Task, timeout time.Duration) error {
	if task == nil {
		return nil
	}
	cur := Current()
	if cur == task {
		slog.Warn("ignoring attempt to cancel the running task", "task", task.name)
		return nil
	}
	// An ended ctx is not a fresh cancellation, see above.
	waitCtx := ctx
	if ctx.Err() != nil {
		waitCtx = context.WithoutCancel(ctx)
	}
	task.Cancel()

	if timeout <= 0 {
		if !task.fin.Wait(waitCtx, cur) {
			return ctx.Err()
		}
		return nil
	}
	finished, err := task.fin.WaitFor(waitCtx, cur, timeout)
	if err != nil {
		return err
	}
	if !finished {
		slog.Warn("timed out waiting for task to cancel", "task", task.name)
	}
	return nil
}

// CancelAll cancels every task still on the manager and waits for them all, as
// asyncio.run does with the tasks left on its loop once its main coroutine has
// returned. The owner of a loop calls it as it shuts the loop down, so a task
// left behind is ended rather than leaked. Called from a task, that task is
// left alone.
func (m *Manager) CancelAll(ctx context.Context) {
	cur := Current()
	var left []*Task
	for _, t := range m.CurrentTasks() {
		if t != cur {
			t.Cancel()
			left = append(left, t)
		}
	}
	if len(left) > 0 {
		Wait(context.WithoutCancel(ctx), 0, left...)
	}
}

// CurrentTasks returns the tasks that have been created and have not finished.
func (m *Manager) CurrentTasks() []*Task {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]*Task, 0, len(m.tasks))
	for t := range m.tasks {
		out = append(out, t)
	}
	return out
}

func (m *Manager) add(t *Task) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.tasks[t] = struct{}{}
	m.mu.Unlock()
}

func (m *Manager) remove(t *Task) {
	if m == nil {
		return
	}
	m.mu.Lock()
	delete(m.tasks, t)
	m.mu.Unlock()
}
