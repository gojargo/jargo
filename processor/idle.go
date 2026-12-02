package processor

import (
	"context"
	"sync"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/tasks"
)

// IdleFrameProcessor calls back when nothing it is watching for has come
// through for a while.
//
// It forwards every frame untouched. What it adds is a clock: each frame it
// watches for restarts it, and the callback runs whenever the clock runs out.
// Watching for nothing in particular means any frame restarts it, which measures
// the pipeline going quiet; naming frame types measures the absence of those,
// which is how a bot notices a caller who has stopped speaking to it.
//
// The clock keeps running after the callback, so a pipeline that stays idle
// calls back once per timeout rather than only the first time.
type IdleFrameProcessor struct {
	*Base
	callback func(*IdleFrameProcessor)
	timeout  time.Duration
	types    []func(frames.Frame) bool

	// idleEvent is set by each frame watched for, which starts the wait over.
	idleEvent tasks.Event
	mu        sync.Mutex
	idleTask  *tasks.Task
}

// NewIdleFrameProcessor builds a processor calling back when timeout passes with
// none of types coming through. With no types given, any frame at all restarts
// the clock. Build a matcher with FrameIs.
func NewIdleFrameProcessor(
	name string,
	timeout time.Duration,
	callback func(*IdleFrameProcessor),
	types ...func(frames.Frame) bool,
) *IdleFrameProcessor {
	p := &IdleFrameProcessor{
		callback: callback,
		timeout:  timeout,
		types:    types,
	}
	p.Base = New("IdleFrameProcessor", p, WithName(name))
	return p
}

// ProcessFrame implements Processor.
func (p *IdleFrameProcessor) ProcessFrame(
	ctx context.Context, frame frames.Frame, dir Direction,
) error {
	if err := p.Base.ProcessFrame(ctx, frame, dir); err != nil {
		return err
	}
	if _, ok := frame.(*frames.StartFrame); ok {
		p.createIdleTask()
	}
	if err := p.PushFrame(ctx, frame, dir); err != nil {
		return err
	}

	// The clock is restarted after the frame has gone on, so what is measured is
	// the gap between frames leaving rather than the time this processor spent
	// on one.
	if len(p.types) == 0 {
		p.idleEvent.Set()
		return nil
	}
	for _, match := range p.types {
		if match(frame) {
			p.idleEvent.Set()
			return nil
		}
	}
	return nil
}

// Cleanup implements Processor.
func (p *IdleFrameProcessor) Cleanup(ctx context.Context) error {
	p.cancelIdleTask(ctx)
	return p.Base.Cleanup(ctx)
}

// createIdleTask starts the task that runs the clock, once.
func (p *IdleFrameProcessor) createIdleTask() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.idleTask == nil {
		p.idleTask = p.CreateTask(context.Background(), "idle", p.idleTaskHandler)
	}
}

// cancelIdleTask ends the clock and waits for its task.
func (p *IdleFrameProcessor) cancelIdleTask(ctx context.Context) {
	p.mu.Lock()
	task := p.idleTask
	p.idleTask = nil
	p.mu.Unlock()
	if task != nil {
		_ = p.CancelTask(ctx, task, DefaultCancelTaskTimeout)
	}
}

// idleTaskHandler runs the clock, calling back each time it runs out.
func (p *IdleFrameProcessor) idleTaskHandler(ctx context.Context) {
	t := tasks.Current()
	for {
		set, err := p.idleEvent.WaitFor(ctx, t, p.timeout)
		switch {
		case err != nil:
			return
		case set:
			// A frame came through, so the wait starts again from here.
			p.idleEvent.Clear()
		default:
			p.callback(p)
		}
	}
}
