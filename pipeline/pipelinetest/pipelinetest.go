// Package pipelinetest provides utilities for testing pipeline components.
//
// RunTest runs one processor in a pipeline, sends it frames once the pipeline
// has started, and returns (and optionally checks) the frames that came out of
// either end:
//
//	down, _ := pipelinetest.RunTest(t, filter, pipelinetest.Options{
//		FramesToSend:       []frames.Frame{frames.NewTextFrame("Hello!")},
//		ExpectedDownFrames: []frames.Frame{&frames.TextFrame{}},
//	})
package pipelinetest

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/workers"
)

// DefaultSleep is how long a SleepFrame pauses when not told otherwise.
const DefaultSleep = 200 * time.Millisecond

// DefaultStartTimeout is how long RunTest waits for the pipeline to start when
// not told otherwise: enough for a slow start on a busy machine.
const DefaultStartTimeout = 5 * time.Second

// SleepFrame is a system frame that introduces a delay in the frames RunTest
// sends. It is not sent itself: RunTest sleeps for Sleep before sending the
// frames that follow it, which lets a test separate system frames from the data
// or control frames around them.
type SleepFrame struct {
	frames.BaseSystemFrame

	// Sleep is how long to sleep before sending the next frame.
	Sleep time.Duration
}

// NewSleepFrame builds a SleepFrame that sleeps for sleep, or for DefaultSleep
// when it is not given.
func NewSleepFrame(sleep ...time.Duration) *SleepFrame {
	f := &SleepFrame{BaseSystemFrame: frames.NewBaseSystemFrame("SleepFrame"), Sleep: DefaultSleep}
	if len(sleep) > 0 {
		f.Sleep = sleep[0]
	}
	return f
}

// DefaultWaitUntilTimeout is how long a WaitUntilFrame waits for its condition
// when not told otherwise.
const DefaultWaitUntilTimeout = 5 * time.Second

// waitUntilPoll is how often RunTest checks a WaitUntilFrame's condition.
const waitUntilPoll = 10 * time.Millisecond

// WaitUntilFrame is a system frame that holds back the frames RunTest sends
// after it until a condition holds. Like a SleepFrame it is not sent itself,
// but the next frame goes as soon as the condition is true instead of after a
// fixed delay, so a test waiting for an asynchronous result does not depend on
// how fast the machine is.
type WaitUntilFrame struct {
	frames.BaseSystemFrame

	// Condition is called until it returns true. It runs on the pipeline's
	// loop.
	Condition func() bool
	// Timeout is how long to wait before failing the test.
	Timeout time.Duration
}

// NewWaitUntilFrame builds a WaitUntilFrame waiting for condition, for timeout
// or for DefaultWaitUntilTimeout when it is not given.
func NewWaitUntilFrame(condition func() bool, timeout ...time.Duration) *WaitUntilFrame {
	f := &WaitUntilFrame{
		BaseSystemFrame: frames.NewBaseSystemFrame("WaitUntilFrame"),
		Condition:       condition,
		Timeout:         DefaultWaitUntilTimeout,
	}
	if len(timeout) > 0 {
		f.Timeout = timeout[0]
	}
	return f
}

// HeartbeatsObserver watches for the heartbeat frames a target processor pushes
// and calls a callback with each one, for testing timing and lifecycle events.
type HeartbeatsObserver struct {
	target   processor.Processor
	callback func(target processor.Processor, f *frames.HeartbeatFrame)
}

// NewHeartbeatsObserver returns an observer calling callback with every
// heartbeat frame target pushes.
func NewHeartbeatsObserver(
	target processor.Processor, callback func(target processor.Processor, f *frames.HeartbeatFrame),
) *HeartbeatsObserver {
	return &HeartbeatsObserver{target: target, callback: callback}
}

// OnPushFrame implements processor.Observer.
func (o *HeartbeatsObserver) OnPushFrame(data processor.FramePushed) {
	if data.Source != o.target {
		return
	}
	if f, ok := data.Frame.(*frames.HeartbeatFrame); ok {
		o.callback(o.target, f)
	}
}

// QueuedFrameProcessor puts the frames traveling one way in a queue for a test
// to inspect, and lets every frame continue through the pipeline. It processes
// frames as they are pushed to it, in direct mode.
type QueuedFrameProcessor struct {
	*processor.Base

	queue          *tasks.Queue[frames.Frame]
	queueDirection processor.Direction
	ignoreStart    bool
}

// NewQueuedFrameProcessor returns a processor putting the frames traveling
// queueDirection in queue, StartFrames left out when ignoreStart is set.
func NewQueuedFrameProcessor(
	queue *tasks.Queue[frames.Frame], queueDirection processor.Direction, ignoreStart bool,
) *QueuedFrameProcessor {
	p := &QueuedFrameProcessor{queue: queue, queueDirection: queueDirection, ignoreStart: ignoreStart}
	p.Base = processor.New("QueuedFrameProcessor", p, processor.WithDirectMode())
	return p
}

// ProcessFrame implements processor.Processor.
func (p *QueuedFrameProcessor) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := p.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	if dir == p.queueDirection {
		if _, isStart := f.(*frames.StartFrame); !isStart || !p.ignoreStart {
			p.queue.Put(f)
		}
	}
	return p.PushFrame(ctx, f, dir)
}

// Options are what RunTest runs with. The zero value sends nothing but the
// EndFrame and checks nothing.
type Options struct {
	// EnableRTVI runs the pipeline with RTVI enabled.
	EnableRTVI bool
	// ExpectedDownFrames are the frames expected to come out of the end of the
	// pipeline, compared by type and in order; nil checks nothing, and an empty
	// slice expects none.
	ExpectedDownFrames []frames.Frame
	// ExpectedUpFrames are the frames expected to come out of the start of the
	// pipeline, compared like ExpectedDownFrames.
	ExpectedUpFrames []frames.Frame
	// FramesToSend are sent once the pipeline has started, in order. A
	// SleepFrame or WaitUntilFrame among them is not sent but holds back the
	// frames after it.
	FramesToSend []frames.Frame
	// FramesToSendDirection is the direction FramesToSend travel: downstream
	// frames enter at the start of the pipeline, upstream frames at the end.
	FramesToSendDirection processor.Direction
	// IgnoreStart leaves the StartFrames out of the frames returned and
	// checked; nil defaults to true.
	IgnoreStart *bool
	// Observers watch the pipeline.
	Observers []processor.Observer
	// PipelineParams are the pipeline's parameters; nil uses the defaults with
	// metrics and usage metrics off.
	PipelineParams *pipeline.Params
	// SendEndFrame sends an EndFrame after FramesToSend, which ends the run,
	// and leaves it out of the downstream frames; nil defaults to true.
	SendEndFrame *bool
	// StartTimeout bounds the wait for the pipeline to start; zero uses
	// DefaultStartTimeout.
	StartTimeout time.Duration
}

// errNotStarted reports a pipeline that did not start in time.
var errNotStarted = errors.New("the pipeline did not start")

// errConditionTimeout reports a WaitUntilFrame whose condition did not hold
// in time.
var errConditionTimeout = errors.New("the condition did not hold")

// RunTest runs p in a pipeline between two QueuedFrameProcessors, sends it
// opts.FramesToSend once the pipeline has started, and runs it to the end. It
// returns the frames that came out of the end of the pipeline (down) and of its
// start (up), after failing tb if they are not those opts expects. It also
// fails tb when the pipeline does not start within opts.StartTimeout, or a
// WaitUntilFrame's condition does not hold within its timeout.
//
// The pipeline runs on a loop of its own, and the frames are sent by a task of
// that loop, so the frames sent between two SleepFrames are queued together:
// a processor finds them queued at once, and a system frame among them
// overtakes the data and control frames queued ahead of it, as it does in a
// running pipeline.
func RunTest(tb testing.TB, p processor.Processor, opts Options) (down, up []frames.Frame) {
	tb.Helper()
	ignoreStart := opts.IgnoreStart == nil || *opts.IgnoreStart
	sendEndFrame := opts.SendEndFrame == nil || *opts.SendEndFrame
	// Metrics frames would land among the frames a test checks.
	params := pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)}
	if opts.PipelineParams != nil {
		params = *opts.PipelineParams
	}

	receivedUp := tasks.NewQueue[frames.Frame]()
	receivedDown := tasks.NewQueue[frames.Frame]()
	source := NewQueuedFrameProcessor(receivedUp, processor.Upstream, ignoreStart)
	sink := NewQueuedFrameProcessor(receivedDown, processor.Downstream, ignoreStart)

	loop := tasks.New(tasks.Config{})
	defer loop.Close()
	manager := tasks.NewManager(loop)

	cancelOnIdleTimeout, enableRTVI := false, opts.EnableRTVI
	worker := pipeline.NewWorker(pipeline.New(source, p, sink), pipeline.WorkerConfig{
		CancelOnIdleTimeout: &cancelOnIdleTimeout,
		EnableRTVI:          &enableRTVI,
		Observers:           opts.Observers,
		Params:              params,
		TaskManager:         manager,
	})

	pipelineStarted := &tasks.Event{}
	event.On(&worker.Registry, pipeline.EventPipelineStarted, func(context.Context, *frames.StartFrame) {
		pipelineStarted.Set()
	})

	// The test framework owns the process's signals, so the runner leaves them
	// alone, which is also what lets RunTest run inside a synctest bubble.
	ctx := tb.Context()
	runner := workers.NewRunner(workers.RunnerConfig{HandleInterrupt: new(false)})
	runner.AddWorkers(ctx, worker)

	var pushErr error
	pushing := manager.CreateTask(ctx, "push_frames", func(ctx context.Context) {
		pushErr = pushFrames(ctx, worker, pipelineStarted, opts, sendEndFrame)
		if pushErr != nil {
			runner.Cancel(ctx, pushErr.Error())
		}
	})

	runErr := runner.Run(ctx, workers.RunOptions{})
	_ = pushing.Wait(ctx)
	if pushErr != nil {
		tb.Fatal(pushErr)
	}
	if runErr != nil {
		tb.Fatal(runErr)
	}

	for _, f := range drain(receivedDown) {
		if _, isEnd := f.(*frames.EndFrame); !isEnd || !sendEndFrame {
			down = append(down, f)
		}
	}
	if opts.ExpectedDownFrames != nil {
		checkFrames(tb, "DOWN", down, opts.ExpectedDownFrames)
	}

	up = drain(receivedUp)
	if opts.ExpectedUpFrames != nil {
		checkFrames(tb, "UP", up, opts.ExpectedUpFrames)
	}

	return down, up
}

// pushFrames sends opts.FramesToSend to worker once its pipeline has started,
// sleeping where a SleepFrame says to and waiting where a WaitUntilFrame says
// to, and then an EndFrame when sendEndFrame
// is set. It runs as a task of the pipeline's loop.
func pushFrames(
	ctx context.Context, worker *pipeline.Worker, pipelineStarted *tasks.Event, opts Options, sendEndFrame bool,
) error {
	// Processors drop frames that arrive before the StartFrame, and upstream
	// frames enter at the sink, which the StartFrame reaches last.
	startTimeout := cmp.Or(opts.StartTimeout, DefaultStartTimeout)
	if started, _ := pipelineStarted.WaitFor(ctx, tasks.Current(), startTimeout); !started {
		return fmt.Errorf("%w within %v", errNotStarted, startTimeout)
	}
	for _, f := range opts.FramesToSend {
		if s, ok := f.(*SleepFrame); ok {
			if err := tasks.Sleep(ctx, s.Sleep); err != nil {
				return err
			}
			continue
		}
		if w, ok := f.(*WaitUntilFrame); ok {
			if err := waitUntil(ctx, w); err != nil {
				return err
			}
			continue
		}
		worker.QueueFrame(f, opts.FramesToSendDirection)
	}
	if sendEndFrame {
		worker.QueueFrame(frames.NewEndFrame())
	}
	return nil
}

// waitUntil polls w's condition until it holds, and fails once w's timeout
// has passed.
func waitUntil(ctx context.Context, w *WaitUntilFrame) error {
	deadline := time.Now().Add(w.Timeout)
	for !w.Condition() {
		if !time.Now().Before(deadline) {
			return fmt.Errorf("%w within %v", errConditionTimeout, w.Timeout)
		}
		if err := tasks.Sleep(ctx, waitUntilPoll); err != nil {
			return err
		}
	}
	return nil
}

// drain takes every frame left in q.
func drain(q *tasks.Queue[frames.Frame]) []frames.Frame {
	var fs []frames.Frame
	for f, ok := q.GetNowait(); ok; f, ok = q.GetNowait() {
		fs = append(fs, f)
	}
	return fs
}

// checkFrames fails tb unless received holds frames of exactly the types of
// expected, in order.
func checkFrames(tb testing.TB, direction string, received, expected []frames.Frame) {
	tb.Helper()
	got, want := typeNames(received), typeNames(expected)
	tb.Logf("received %s frames = %v", direction, got)
	tb.Logf("expected %s frames = %v", direction, want)
	if len(received) != len(expected) {
		tb.Fatalf("received %d %s frames, expected %d", len(received), direction, len(expected))
	}
	for i := range received {
		if reflect.TypeOf(received[i]) != reflect.TypeOf(expected[i]) {
			tb.Fatalf("%s frame %d is a %s, expected a %s", direction, i, got[i], want[i])
		}
	}
}

// typeNames names the type of each frame.
func typeNames(fs []frames.Frame) []string {
	names := make([]string, len(fs))
	for i, f := range fs {
		names[i] = reflect.TypeOf(f).Elem().Name()
	}
	return names
}
