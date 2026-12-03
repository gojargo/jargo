package processor_test

import (
	"context"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
)

func allowAll(frames.Frame) bool { return true }
func blockAll(frames.Frame) bool { return false }
func blockText(f frames.Frame) bool {
	_, ok := f.(*frames.TextFrame)
	return !ok
}

// upstreamPusher sends a TextFrame upstream when the user starts speaking.
type upstreamPusher struct{ *processor.Base }

func newUpstreamPusher() *upstreamPusher {
	p := &upstreamPusher{}
	p.Base = processor.New("UpstreamPusher", p)
	return p
}

func (p *upstreamPusher) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := p.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	if err := p.PushFrame(ctx, f, dir); err != nil {
		return err
	}
	if _, ok := f.(*frames.UserStartedSpeakingFrame); ok {
		return p.PushFrame(ctx, frames.NewTextFrame("upstream"), processor.Upstream)
	}
	return nil
}

func TestFunctionFilterPassthrough(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := processor.NewFunctionFilter("Filter", allowAll)
		down, _ := runTest(t, []processor.Processor{f}, []frames.Frame{frames.NewTextFrame("Hello jargo!")}, runOptions{})
		expectTypes(t, "down", down, &frames.TextFrame{})
	})
}

func TestFunctionFilterNoPassthrough(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := processor.NewFunctionFilter("Filter", blockAll)
		down, _ := runTest(t, []processor.Processor{f}, []frames.Frame{frames.NewTextFrame("Hello jargo!")}, runOptions{})
		expectTypes(t, "down", down)
	})
}

// Frames that pass through unfiltered are never handed to the predicate.
func TestFunctionFilterIsNotCalledForUnfilteredFrames(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		var seen []frames.Frame
		hideComments := func(f frames.Frame) bool {
			mu.Lock()
			seen = append(seen, f)
			mu.Unlock()
			text, ok := f.(*frames.TextFrame)
			return !ok || !strings.HasPrefix(text.Text, "#")
		}
		f := processor.NewFunctionFilter("Filter", hideComments, processor.WithFilterDirection(processor.Downstream))
		down, _ := runTest(t, []processor.Processor{f},
			[]frames.Frame{frames.NewTextFrame("Hello!"), frames.NewTextFrame("# hidden")}, runOptions{})

		expectTypes(t, "down", down, &frames.TextFrame{})
		mu.Lock()
		defer mu.Unlock()
		expectTypes(t, "seen", seen, &frames.TextFrame{}, &frames.TextFrame{})
	})
}

// With both directions, the predicate decides frames traveling either way.
func TestFunctionFilterBothDirectionsFiltersBoth(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := processor.NewFunctionFilter("Filter", blockText, processor.WithFilterBothDirections())
		down, up := runTest(t, []processor.Processor{f, newUpstreamPusher()},
			[]frames.Frame{frames.NewTextFrame("Hello!"), frames.NewUserStartedSpeakingFrame()}, runOptions{})
		expectTypes(t, "down", down, &frames.UserStartedSpeakingFrame{})
		expectTypes(t, "up", up)
	})
}

// By default the predicate decides downstream frames only, so upstream ones
// pass.
func TestFunctionFilterDownstreamDirectionPassesUpstream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := processor.NewFunctionFilter("Filter", blockText)
		down, up := runTest(t, []processor.Processor{f, newUpstreamPusher()},
			[]frames.Frame{frames.NewUserStartedSpeakingFrame()}, runOptions{})
		expectTypes(t, "down", down, &frames.UserStartedSpeakingFrame{})
		expectTypes(t, "up", up, &frames.TextFrame{})
	})
}

func TestFunctionFilterUpstreamDirectionPassesDownstream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := processor.NewFunctionFilter("Filter", blockText, processor.WithFilterDirection(processor.Upstream))
		down, up := runTest(t, []processor.Processor{f, newUpstreamPusher()},
			[]frames.Frame{frames.NewTextFrame("Hello!"), frames.NewUserStartedSpeakingFrame()}, runOptions{})
		// The system frame overtakes the text queued ahead of it.
		expectTypes(t, "down", down, &frames.UserStartedSpeakingFrame{}, &frames.TextFrame{})
		expectTypes(t, "up", up)
	})
}

// The lifecycle frames reach a processor whose branch is gated off. A branch
// that never starts never runs, and one that never ends never shuts down, so
// these are not the predicate's to reject.
func TestFunctionFilterAlwaysPassesLifecycleFrames(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := processor.NewFunctionFilter("Filter", blockAll, processor.WithFilterSystemFrames())
		down, _ := runTest(t, []processor.Processor{f}, []frames.Frame{frames.NewEndFrame()}, runOptions{noEndFrame: true})
		expectTypes(t, "down", down, &frames.EndFrame{})
	})
}

// A system frame goes through unless the filter was built to decide those too.
// A filter gating ordinary traffic is not meant to swallow an interruption.
func TestFunctionFilterPassesSystemFramesByDefault(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := processor.NewFunctionFilter("Filter", blockAll)
		down, _ := runTest(t, []processor.Processor{f}, []frames.Frame{frames.NewUserStartedSpeakingFrame()}, runOptions{})
		expectTypes(t, "down", down, &frames.UserStartedSpeakingFrame{})
	})
}

// A filter built to decide system frames drops the ones its predicate rejects.
// It is what a service switcher needs, so a branch that is gated off stops
// following the conversation rather than hearing all of it in the background.
func TestFunctionFilterCanGateSystemFrames(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := processor.NewFunctionFilter("Filter", blockAll, processor.WithFilterSystemFrames())
		down, _ := runTest(t, []processor.Processor{f}, []frames.Frame{frames.NewUserStartedSpeakingFrame()}, runOptions{})
		expectTypes(t, "down", down)
	})
}
