package aggregators

import (
	"context"
	"sync"

	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
)

// taskSet holds the tasks an aggregator has running in the background, so that
// they can be canceled together. A task leaves the set when it ends.
type taskSet struct {
	mu    sync.Mutex
	tasks map[*tasks.Task]struct{}
}

// create starts fn as a task of tm and keeps it until it ends.
func (s *taskSet) create(
	ctx context.Context, tm *tasks.Manager, name string, fn func(ctx context.Context),
) {
	// The task must be in the set before it can end, so it is added under the
	// lock its own removal takes.
	s.mu.Lock()
	defer s.mu.Unlock()
	var task *tasks.Task
	task = tm.CreateTask(ctx, name, func(ctx context.Context) {
		defer func() {
			s.mu.Lock()
			delete(s.tasks, task)
			s.mu.Unlock()
		}()
		fn(ctx)
	})
	if s.tasks == nil {
		s.tasks = make(map[*tasks.Task]struct{})
	}
	s.tasks[task] = struct{}{}
}

// cancel cancels every task in the set and waits for each.
func (s *taskSet) cancel(ctx context.Context, tm *tasks.Manager) {
	s.mu.Lock()
	running := make([]*tasks.Task, 0, len(s.tasks))
	for task := range s.tasks {
		running = append(running, task)
	}
	s.tasks = nil
	s.mu.Unlock()
	for _, task := range running {
		_ = tm.CancelTask(ctx, task, processor.DefaultCancelTaskTimeout)
	}
}
