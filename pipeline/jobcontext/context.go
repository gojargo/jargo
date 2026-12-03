package jobcontext

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// Running a job means asking one or more workers for it, watching what they
// report while it runs, and collecting what they returned. RunJob and RunGroup
// do all three around a block of the caller's own code.
//
// Each takes the caller's block as a function, and the group is waited for, or
// called off, on the way out.

// Request describes a job to ask a worker for.
type Request struct {
	// Name routes the request to the worker's handler for that kind of work,
	// and may be empty for its default one.
	Name string
	// Payload describes the work, and may be nil.
	Payload map[string]any
	// Timeout bounds the wait for the workers to be ready and the job itself.
	// Zero runs without a timeout.
	Timeout time.Duration
	// CancelOnError calls the whole group off when one worker reports it
	// failed; nil defaults to true.
	CancelOnError *bool
	// Cancellable says whether a requester outside the worker, such as a
	// client UI or an operator, may ask for the job to be called off; nil
	// defaults to true. What the worker calls off on its own (shutdown, a
	// timeout, CancelOnError) is called off either way.
	Cancellable *bool
}

// CancelsOnError reports whether one worker failing calls off the rest.
func (r Request) CancelsOnError() bool {
	return r.CancelOnError == nil || *r.CancelOnError
}

// IsCancellable reports whether a requester outside the worker may ask for the
// job to be called off.
func (r Request) IsCancellable() bool {
	return r.Cancellable == nil || *r.Cancellable
}

// Requester is the part of a worker that runs jobs for a caller. It is named
// here rather than imported because the workers are built on this package; a
// worker satisfies it.
type Requester interface {
	// CreateJobGroupAndRequestJob waits for the named workers to be ready, opens a
	// group for them and sends each the request.
	CreateJobGroupAndRequestJob(ctx context.Context, workerNames []string, req Request) (*Group, error)
	// CancelJobGroup calls a running group off, for the given reason.
	CancelJobGroup(ctx context.Context, jobID, reason string)
	// HasGroup reports whether a group of that id is still running.
	HasGroup(jobID string) bool
}

// blockFailedReason is what a group is called off for when the block around it
// did not finish.
const blockFailedReason = "context exited with error"

// RunGroup asks a set of workers for a job together, runs block while they work
// on it, and waits for them all on the way out.
//
// The group is returned whether or not the job succeeded, so a caller can read
// what did arrive from a group that was cut short. block may range over
// Group.Events to see what the workers report while they work; the channel
// closes when the group finishes, or when ctx ends. A block that returns an
// error calls the group off and that error is returned, and so does ctx ending
// while block runs, which returns ctx's error: a caller canceled mid-job, such
// as an interrupted tool call, leaves no job running behind it. Otherwise the
// error is the group's own, ErrGroup when it was cut short.
func RunGroup(
	ctx context.Context, r Requester, workerNames []string, req Request, block func(g *Group) error,
) (*Group, error) {
	group, err := r.CreateJobGroupAndRequestJob(ctx, workerNames, req)
	if err != nil {
		return nil, err
	}

	if err := runBlock(ctx, func() error { return block(group) }, block != nil); err != nil {
		cancelGroup(ctx, r, group)
		return group, err
	}

	return group, group.Wait(ctx)
}

// RunJob asks one worker for a job, runs block while it works on it, and waits
// for it on the way out.
//
// It is RunGroup for a single worker, and reports ErrJob rather than ErrGroup
// when the job was cut short. One worker failing always calls the job off, so
// Request.CancelOnError is not consulted.
func RunJob(ctx context.Context, r Requester, workerName string, req Request, block func(j *Job) error) (*Job, error) {
	cancelOnError := true
	req.CancelOnError = &cancelOnError

	group, err := r.CreateJobGroupAndRequestJob(ctx, []string{workerName}, req)
	if err != nil {
		return nil, err
	}
	job := newJob(workerName, group)

	if err := runBlock(ctx, func() error { return block(job) }, block != nil); err != nil {
		cancelGroup(ctx, r, group)
		return job, err
	}

	if err := group.Wait(ctx); err != nil {
		return job, fmt.Errorf("%w: %s", ErrJob, err.Error())
	}
	return job, nil
}

// runBlock runs the caller's block, when there is one, and reports what makes
// the group be called off: the block's error, or ctx having ended while it ran.
func runBlock(ctx context.Context, block func() error, hasBlock bool) error {
	if !hasBlock {
		return nil
	}
	if err := block(); err != nil {
		return err
	}
	return ctx.Err()
}

// cancelGroup calls a group off after the block around it failed. The
// cancellation is detached from ctx, so it still reaches the workers when what
// ended the block was ctx itself: a job left running is worse than one called
// off late.
func cancelGroup(ctx context.Context, r Requester, group *Group) {
	if !r.HasGroup(group.JobID) {
		return
	}
	r.CancelJobGroup(context.WithoutCancel(ctx), group.JobID, blockFailedReason)
}

// Job is one worker's job: what it reports while it works, and what it
// returned.
type Job struct {
	workerName string
	group      *Group
	events     chan Event
	eventsOnce sync.Once
}

// newJob wraps a single-worker group, translating what that worker reports into
// events with no worker name on them, since there is only the one.
func newJob(workerName string, group *Group) *Job {
	return &Job{workerName: workerName, group: group}
}

// JobID identifies the job.
func (j *Job) JobID() string { return j.group.JobID }

// Response is what the worker returned, and is empty until it has.
func (j *Job) Response() map[string]any {
	r, ok := j.group.Response(j.workerName)
	if !ok {
		return map[string]any{}
	}
	return r
}

// Events carries what the worker reports while the job runs, every event in
// the order it was reported. It is closed once the job has finished and every
// event has been delivered, so ranging over it ends there, or once ctx ends, so
// a caller canceled while it reads stops reading. The channel is made on the
// first call, and that call's ctx is the one that closes it.
func (j *Job) Events(ctx context.Context) <-chan Event {
	j.eventsOnce.Do(func() {
		j.events = make(chan Event)
		go func() {
			defer close(j.events)
			for {
				e, ok := j.NextEvent(ctx)
				if !ok {
					return
				}
				select {
				case j.events <- e:
				case <-ctx.Done():
					return
				}
			}
		}()
	})
	return j.events
}

// NextEvent returns the next event the worker reported, waiting for one. It
// reports false once the job has finished and every event has been taken, or
// when ctx ends first.
func (j *Job) NextEvent(ctx context.Context) (Event, bool) {
	e, ok := j.group.NextEvent(ctx)
	if !ok {
		return Event{}, false
	}
	return Event{Type: e.Type, Data: e.Data}, true
}
