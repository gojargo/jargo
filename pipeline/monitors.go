package pipeline

import (
	"context"
	"log/slog"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
)

// maybeStartHeartbeatTasks starts the heartbeat pusher and monitor, if
// heartbeats are enabled and they are not running yet. It runs when the
// StartFrame reaches the sink rather than when the run begins: every processor
// has seen its StartFrame by then, so no heartbeat is dropped for arriving
// before one.
func (t *Worker) maybeStartHeartbeatTasks() {
	if !t.params.EnableHeartbeats || t.heartbeatPushTask != nil {
		return
	}
	ctx := t.runContext()
	t.heartbeatPushTask = t.taskManager.CreateTask(ctx, t.Name()+"::heartbeat_push", t.heartbeatPushLoop)
	t.heartbeatMonitorTask = t.taskManager.CreateTask(ctx, t.Name()+"::heartbeat_monitor", t.heartbeatMonitorLoop)
}

// maybeStartIdleTask starts the idle monitor, if there is an idle timeout.
func (t *Worker) maybeStartIdleTask(ctx context.Context) {
	if t.cfg.IdleTimeout > 0 {
		t.idleMonitorTask = t.taskManager.CreateTask(ctx, t.Name()+"::idle_monitor", t.idleMonitorLoop)
	}
}

// maybeCancelHeartbeatTasks cancels the heartbeat tasks if they are running.
func (t *Worker) maybeCancelHeartbeatTasks(ctx context.Context) {
	if !t.params.EnableHeartbeats {
		return
	}
	if t.heartbeatPushTask != nil {
		_ = t.taskManager.CancelTask(ctx, t.heartbeatPushTask, 0)
		t.heartbeatPushTask = nil
	}
	if t.heartbeatMonitorTask != nil {
		_ = t.taskManager.CancelTask(ctx, t.heartbeatMonitorTask, 0)
		t.heartbeatMonitorTask = nil
	}
}

// maybeCancelIdleTask cancels the idle monitor if it is running.
func (t *Worker) maybeCancelIdleTask(ctx context.Context) {
	if t.idleMonitorTask != nil {
		_ = t.taskManager.CancelTask(ctx, t.idleMonitorTask, 0)
		t.idleMonitorTask = nil
	}
}

// heartbeatPushLoop sends a heartbeat into the pipeline every period.
func (t *Worker) heartbeatPushLoop(ctx context.Context) {
	for {
		// Straight into the pipeline, not through the task's queue. The run loop
		// stops draining that queue the moment a pipeline-ending frame goes into
		// it, since it then waits for that frame to travel through, so a
		// heartbeat queued behind one would never be pushed at all.
		hb := frames.NewHeartbeatFrame(t.clk.Time())
		if err := t.pipeline.QueueFrame(ctx, hb, processor.Downstream); err != nil {
			return
		}
		if err := tasks.Sleep(ctx, t.params.HeartbeatPeriod); err != nil {
			return
		}
	}
}

// idleObserver sets the idle event whenever a frame the caller counts as
// activity is pushed anywhere in the pipeline. It is how the worker tells a
// conversation that has gone quiet from one that is merely between turns.
type idleObserver struct {
	match func(frames.Frame) bool
	idle  *tasks.Event
}

// ObserveEveryPush implements processor.EveryPushObserver: a frame is activity
// once, on its first push.
func (o *idleObserver) ObserveEveryPush() bool { return false }

// OnPushFrame implements processor.Observer.
func (o *idleObserver) OnPushFrame(data processor.FramePushed) {
	// The StartFrame counts, so the first idle interval is measured from the
	// pipeline coming up rather than from the worker being built.
	if _, isStart := data.Frame.(*frames.StartFrame); !isStart && !selects(o.match, data.Frame) {
		return
	}
	o.idle.Set()
}

// idleMonitorLoop watches for the pipeline going quiet for longer than the idle
// timeout. Heartbeats do not count as activity.
func (t *Worker) idleMonitorLoop(ctx context.Context) {
	self := tasks.Current()
	for {
		active, err := t.idleEvent.WaitFor(ctx, self, t.cfg.IdleTimeout)
		if err != nil {
			return
		}
		if active {
			t.idleEvent.Clear()
			continue
		}
		if !t.idleTimeoutReached(ctx) {
			return
		}
	}
}

// idleTimeoutReached reports the pipeline going quiet and returns whether to
// keep watching.
func (t *Worker) idleTimeoutReached(ctx context.Context) bool {
	// Already on the way out, so there is nothing left to notice.
	if t.isCanceling() {
		return false
	}

	slog.Warn("the pipeline has gone quiet", "timeout", t.cfg.IdleTimeout)
	t.Call(ctx, EventIdleTimeout, t)
	if !boolOrTrue(t.cfg.CancelOnIdleTimeout) {
		// The caller wants to hear about it and decide for itself, so keep
		// watching and report the next stretch of quiet too.
		return true
	}

	slog.Warn("canceling the idle pipeline")
	t.cancelWithReason("idle timeout")

	// The runner is told too, so the other root workers of the session go with
	// this one. A worker running beside others that should see itself out
	// without taking them down opts out of it.
	if boolOrTrue(t.cfg.CancelRunnerOnIdleTimeout) {
		slog.Warn("canceling the runner with it")
		t.Base.Cancel(ctx, "idle timeout")
	}
	return false
}

// heartbeatMonitorLoop watches the heartbeats arriving at the end of the
// pipeline and reports the interval passing with none.
//
// It keeps reporting for as long as the silence lasts, one report per interval,
// rather than reporting once and going quiet: a pipeline that is still stuck a
// minute later is still worth hearing about.
func (t *Worker) heartbeatMonitorLoop(ctx context.Context) {
	self := tasks.Current()
	for {
		f, ok, err := t.heartbeats.getFor(ctx, self, t.params.HeartbeatMonitorTimeout)
		if err != nil {
			return
		}
		if ok {
			if hb, isHB := f.(*frames.HeartbeatFrame); isHB {
				slog.Debug("heartbeat crossed the pipeline", "duration", t.clk.Time()-hb.Timestamp)
			}
			continue
		}
		slog.Warn("no heartbeat reached the end of the pipeline",
			"timeout", t.params.HeartbeatMonitorTimeout)
		t.Call(ctx, EventHeartbeatTimeout, t)
	}
}
