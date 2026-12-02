package frames

import "fmt"

// The worker frames ask the pipeline worker (the Task) to change the run's
// lifecycle. A processor deep in the pipeline has no handle on the Task, so it
// pushes one of these instead and the Task converts it into the corresponding
// pipeline-wide frame: EndWorkerFrame becomes an EndFrame, CancelWorkerFrame a
// CancelFrame, and so on. Push them downstream (the usual direction) so frames
// queued ahead of them are processed first; the Task's sink returns them
// upstream. Pushing upstream directly is also supported.
//
// The two graceful requests are WorkerFrames, control frames, so they are
// ordered behind the work already queued, and uninterruptible, so a barge-in
// cannot drop the request. The two immediate requests are WorkerSystemFrames,
// system frames, so they reach the Task even while the pipeline is busy.

// WorkerFrame is implemented by the control frames the pipeline worker handles:
// EndWorkerFrame and StopWorkerFrame. The system ones are WorkerSystemFrames.
// Embed BaseWorkerFrame to define one.
type WorkerFrame interface {
	ControlFrame
	isWorkerFrame()
}

// BaseWorkerFrame is embedded by worker control frames. Construct with
// NewBaseWorkerFrame.
type BaseWorkerFrame struct{ BaseControlFrame }

func (*BaseWorkerFrame) isWorkerFrame() {}

// NewBaseWorkerFrame initializes a BaseWorkerFrame for the named concrete type.
func NewBaseWorkerFrame(typeName string) BaseWorkerFrame {
	return BaseWorkerFrame{NewBaseControlFrame(typeName)}
}

// WorkerSystemFrame is implemented by the system frames the pipeline worker
// handles: CancelWorkerFrame and InterruptionWorkerFrame. Being system frames,
// they are processed at once whichever way they are pushed. Embed
// BaseWorkerSystemFrame to define one.
type WorkerSystemFrame interface {
	SystemFrame
	isWorkerSystemFrame()
}

// BaseWorkerSystemFrame is embedded by worker system frames. Construct with
// NewBaseWorkerSystemFrame.
type BaseWorkerSystemFrame struct{ BaseSystemFrame }

func (*BaseWorkerSystemFrame) isWorkerSystemFrame() {}

// NewBaseWorkerSystemFrame initializes a BaseWorkerSystemFrame for the named
// concrete type.
func NewBaseWorkerSystemFrame(typeName string) BaseWorkerSystemFrame {
	return BaseWorkerSystemFrame{NewBaseSystemFrame(typeName)}
}

// EndWorkerFrame requests a graceful shutdown of the pipeline worker (the Task).
// On reaching the Task it queues an EndFrame downstream, so frames already
// queued are flushed and the bot finishes speaking before the pipeline ends.
type EndWorkerFrame struct {
	BaseWorkerFrame
	UninterruptibleMixin
	// Reason describes why the run is ending; "" when unset.
	Reason string
}

// NewEndWorkerFrame builds an EndWorkerFrame.
func NewEndWorkerFrame() *EndWorkerFrame {
	return &EndWorkerFrame{BaseWorkerFrame: NewBaseWorkerFrame("EndWorkerFrame")}
}

// String implements fmt.Stringer.
func (f *EndWorkerFrame) String() string {
	return fmt.Sprintf("%s(reason: %s)", f.Name(), orNone(f.Reason))
}

// StopWorkerFrame requests that the Task stop once queued frames are flushed,
// while leaving the processors running and ready for another run. On reaching the
// Task it queues a StopFrame. It is the counterpart of EndWorkerFrame for a run
// that should stop without shutting processors down.
type StopWorkerFrame struct {
	BaseWorkerFrame
	UninterruptibleMixin
}

// NewStopWorkerFrame builds a StopWorkerFrame.
func NewStopWorkerFrame() *StopWorkerFrame {
	return &StopWorkerFrame{BaseWorkerFrame: NewBaseWorkerFrame("StopWorkerFrame")}
}

// CancelWorkerFrame requests immediate cancellation of the Task. On reaching it
// the Task queues a CancelFrame downstream, so the pipeline stops at once without
// flushing queued frames. Use it to stop a run that is not failing (the caller
// hung up, a supervisor asked to stop).
type CancelWorkerFrame struct {
	BaseWorkerSystemFrame
	// Reason describes why the run is being canceled; "" when unset.
	Reason string
}

// NewCancelWorkerFrame builds a CancelWorkerFrame.
func NewCancelWorkerFrame() *CancelWorkerFrame {
	return &CancelWorkerFrame{BaseWorkerSystemFrame: NewBaseWorkerSystemFrame("CancelWorkerFrame")}
}

// String implements fmt.Stringer.
func (f *CancelWorkerFrame) String() string {
	return fmt.Sprintf("%s(reason: %s)", f.Name(), orNone(f.Reason))
}

// InterruptionWorkerFrame asks the Task to interrupt the pipeline. On reaching
// the Task it queues an InterruptionFrame downstream. A processor that can
// broadcast an InterruptionFrame itself should do so; this frame is for one that
// only has a path to the Task.
type InterruptionWorkerFrame struct {
	BaseWorkerSystemFrame
}

// NewInterruptionWorkerFrame builds an InterruptionWorkerFrame.
func NewInterruptionWorkerFrame() *InterruptionWorkerFrame {
	return &InterruptionWorkerFrame{BaseWorkerSystemFrame: NewBaseWorkerSystemFrame("InterruptionWorkerFrame")}
}

// The pipeline worker was once called the task, and its frames task frames.
// The old names remain as aliases of the worker frames: a frame built under one
// is a worker frame named after the old type, handled wherever the worker frame
// is.

// TaskFrame is the former name of WorkerFrame.
//
// Deprecated: Use WorkerFrame instead.
type TaskFrame = WorkerFrame

// TaskSystemFrame is the former name of WorkerSystemFrame.
//
// Deprecated: Use WorkerSystemFrame instead.
type TaskSystemFrame = WorkerSystemFrame

// EndTaskFrame is the former name of EndWorkerFrame.
//
// Deprecated: Use EndWorkerFrame instead.
type EndTaskFrame = EndWorkerFrame

// NewEndTaskFrame builds an EndWorkerFrame under its former name.
//
// Deprecated: Use NewEndWorkerFrame instead.
func NewEndTaskFrame() *EndTaskFrame {
	warnDeprecated("frames: `EndTaskFrame` is deprecated and will be removed. Use `EndWorkerFrame` instead.")
	return &EndTaskFrame{BaseWorkerFrame: NewBaseWorkerFrame("EndTaskFrame")}
}

// StopTaskFrame is the former name of StopWorkerFrame.
//
// Deprecated: Use StopWorkerFrame instead.
type StopTaskFrame = StopWorkerFrame

// NewStopTaskFrame builds a StopWorkerFrame under its former name.
//
// Deprecated: Use NewStopWorkerFrame instead.
func NewStopTaskFrame() *StopTaskFrame {
	warnDeprecated("frames: `StopTaskFrame` is deprecated and will be removed. Use `StopWorkerFrame` instead.")
	return &StopTaskFrame{BaseWorkerFrame: NewBaseWorkerFrame("StopTaskFrame")}
}

// CancelTaskFrame is the former name of CancelWorkerFrame.
//
// Deprecated: Use CancelWorkerFrame instead.
type CancelTaskFrame = CancelWorkerFrame

// NewCancelTaskFrame builds a CancelWorkerFrame under its former name.
//
// Deprecated: Use NewCancelWorkerFrame instead.
func NewCancelTaskFrame() *CancelTaskFrame {
	warnDeprecated("frames: `CancelTaskFrame` is deprecated and will be removed. Use `CancelWorkerFrame` instead.")
	return &CancelTaskFrame{BaseWorkerSystemFrame: NewBaseWorkerSystemFrame("CancelTaskFrame")}
}

// InterruptionTaskFrame is the former name of InterruptionWorkerFrame.
//
// Deprecated: Use InterruptionWorkerFrame instead.
type InterruptionTaskFrame = InterruptionWorkerFrame

// NewInterruptionTaskFrame builds an InterruptionWorkerFrame under its former
// name.
//
// Deprecated: Use NewInterruptionWorkerFrame instead.
func NewInterruptionTaskFrame() *InterruptionTaskFrame {
	warnDeprecated("frames: `InterruptionTaskFrame` is deprecated and will be removed. " +
		"Use `InterruptionWorkerFrame` instead.")
	return &InterruptionTaskFrame{BaseWorkerSystemFrame: NewBaseWorkerSystemFrame("InterruptionTaskFrame")}
}

// Compile-time interface checks.
var (
	_ WorkerFrame       = (*BaseWorkerFrame)(nil)
	_ WorkerSystemFrame = (*BaseWorkerSystemFrame)(nil)
	_ WorkerFrame       = (*EndWorkerFrame)(nil)
	_ WorkerFrame       = (*StopWorkerFrame)(nil)
	_ WorkerSystemFrame = (*CancelWorkerFrame)(nil)
	_ WorkerSystemFrame = (*InterruptionWorkerFrame)(nil)
	_ Uninterruptible   = (*EndWorkerFrame)(nil)
	_ Uninterruptible   = (*StopWorkerFrame)(nil)
)
