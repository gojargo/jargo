package processor

import (
	"context"

	"github.com/gojargo/jargo/frames"
)

// FunctionFilter forwards frames, dropping those a predicate rejects. It is the
// building block a ServiceSwitcher uses to gate a branch on or off. By default
// the predicate decides the frames traveling downstream only.
//
// Two kinds of frame are never dropped, whatever the predicate says. The
// lifecycle frames (start, end and cancel) always pass, because a branch that is
// gated off still has to be started and shut down with the rest of the pipeline.
// Every other system frame passes too, unless the filter was built to decide
// those as well.
type FunctionFilter struct {
	*Base
	// dir is the direction the predicate decides. A nil direction decides both.
	dir                *Direction
	directMode         bool
	allow              func(frames.Frame) bool
	filterSystemFrames bool
}

// FilterOption configures a FunctionFilter.
type FilterOption func(*FunctionFilter)

// WithFilterSystemFrames has the predicate decide system frames too, rather than
// passing them through. The lifecycle frames still always pass.
func WithFilterSystemFrames() FilterOption {
	return func(f *FunctionFilter) { f.filterSystemFrames = true }
}

// WithFilterDirection has the predicate decide only frames traveling in dir;
// frames traveling the other way pass through untouched. The default is
// Downstream.
func WithFilterDirection(dir Direction) FilterOption {
	return func(f *FunctionFilter) { f.dir = &dir }
}

// WithFilterBothDirections has the predicate decide the frames traveling either
// way.
func WithFilterBothDirections() FilterOption {
	return func(f *FunctionFilter) { f.dir = nil }
}

// WithFilterDirectMode makes the filter decide on the caller's goroutine
// instead of queueing frames, for a predicate quick enough not to need a task
// of its own.
func WithFilterDirectMode() FilterOption {
	return func(f *FunctionFilter) { f.directMode = true }
}

// NewFunctionFilter builds a filter that forwards the frames allow accepts.
func NewFunctionFilter(name string, allow func(frames.Frame) bool, opts ...FilterOption) *FunctionFilter {
	downstream := Downstream
	f := &FunctionFilter{allow: allow, dir: &downstream}
	for _, opt := range opts {
		opt(f)
	}
	var baseOpts []Option
	if f.directMode {
		baseOpts = append(baseOpts, WithDirectMode())
	}
	f.Base = New("FunctionFilter", f, append(baseOpts, WithName(name))...)
	return f
}

// passthrough reports whether frame goes on regardless of what the predicate
// says.
func (f *FunctionFilter) passthrough(frame frames.Frame, dir Direction) bool {
	// A frame traveling the way this filter does not gate is not its business.
	if f.dir != nil && dir != *f.dir {
		return true
	}
	// The lifecycle frames reach every processor, gated or not: one that never
	// starts never runs, and one that never ends never shuts down.
	switch frame.(type) {
	case *frames.StartFrame, *frames.EndFrame, *frames.CancelFrame:
		return true
	}
	return !f.filterSystemFrames && isSystemFrame(frame)
}

// isSystemFrame reports whether frame is in the system category.
func isSystemFrame(frame frames.Frame) bool {
	_, ok := frame.(frames.SystemFrame)
	return ok
}

// ProcessFrame drops a frame the predicate rejects and forwards everything else.
// Frames that pass through unfiltered never reach the predicate.
func (f *FunctionFilter) ProcessFrame(ctx context.Context, frame frames.Frame, dir Direction) error {
	if err := f.Base.ProcessFrame(ctx, frame, dir); err != nil {
		return err
	}
	if !f.passthrough(frame, dir) && !f.allow(frame) {
		return nil
	}
	return f.PushFrame(ctx, frame, dir)
}
