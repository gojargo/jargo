package turns

import (
	"context"
	"time"

	"github.com/gojargo/jargo/tasks"
)

// callLater starts a task of the session that sleeps for d and then runs fn,
// and returns what calls it off. A timeout is a task like any other piece of
// the session's background work, so what it does when it fires takes turns
// with the frames being handled rather than running alongside them.
//
// tm may be nil, for a controller driven outside a pipeline; the task then
// runs as a plain goroutine. A nil ctx stands for one that never ends.
func callLater(
	ctx context.Context, tm *tasks.Manager, name string, d time.Duration, fn func(),
) (stop func()) {
	if ctx == nil {
		ctx = context.Background()
	}
	task := tm.CreateTask(ctx, name, func(ctx context.Context) {
		if tasks.Sleep(ctx, d) != nil {
			return
		}
		fn()
	})
	return func() { task.Cancel() }
}

// taskManagerOf returns the task manager of v when it has one: a processor
// does, since it is set up with the session's.
func taskManagerOf(v any) *tasks.Manager {
	if p, ok := v.(interface{ TaskManager() *tasks.Manager }); ok {
		return p.TaskManager()
	}
	return nil
}
