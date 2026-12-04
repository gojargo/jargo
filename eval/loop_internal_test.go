package eval

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
)

// loopsOf runs s and returns the loop its run was on, as the client's
// transport was built, and the loop the client's pipeline handled its
// StartFrame on.
func loopsOf(t *testing.T, s *ScriptSession, run func() (ScriptResult, error)) (runLoop, pipelineLoop *tasks.Loop) {
	t.Helper()
	var runOn, pipelineOn atomic.Pointer[tasks.Loop]
	s.client.transportBuilt = func(tr *ClientTransport) {
		runOn.Store(tasks.Current().Loop())
		tr.input.Events().Add(processor.EventAfterProcessFrame, func(_ context.Context, _ any, args ...any) {
			if _, ok := args[0].(*frames.StartFrame); ok {
				pipelineOn.Store(tasks.Current().Loop())
			}
		})
	}
	res, err := run()
	if err != nil {
		t.Fatal(err)
	}
	wantPassed(t, res)
	return runOn.Load(), pipelineOn.Load()
}

func greetingSession(t *testing.T) *ScriptSession {
	t.Helper()
	bot := newFakeRTVIServer(t)
	bot.onText("hi", reply("hello")...)
	s, err := ScriptSessionFromScenario(oneTurn("hi",
		Expectation{Event: EventLLMResponse, WithinMS: 2000, TextContains: "hello"},
	), bot.url(), SessionParams{}, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// The run and the client's pipeline take turns on one loop: between two waits
// of the run, the pipeline does not act.
func TestTheRunAndTheClientsPipelineShareOneLoop(t *testing.T) {
	s := greetingSession(t)
	runLoop, pipelineLoop := loopsOf(t, s, func() (ScriptResult, error) { return s.Run(t.Context()) })
	if runLoop == nil {
		t.Fatal("the run was not on a loop")
	}
	if pipelineLoop != runLoop {
		t.Fatalf("the pipeline ran on loop %p, the run on %p; want one loop", pipelineLoop, runLoop)
	}
}

// A run made from a task is part of it, on its loop, as the client's pipeline
// is.
func TestARunMadeFromATaskRunsOnItsLoop(t *testing.T) {
	s := greetingSession(t)
	loop := tasks.New(tasks.Config{})
	t.Cleanup(loop.Close)
	runLoop, pipelineLoop := loopsOf(t, s, func() (ScriptResult, error) {
		var (
			res ScriptResult
			err error
		)
		caller := tasks.NewManager(loop).CreateTask(t.Context(), "caller", func(ctx context.Context) {
			res, err = s.Run(ctx)
		})
		if waitErr := caller.Wait(t.Context()); waitErr != nil {
			return res, waitErr
		}
		return res, err
	})
	if runLoop != loop || pipelineLoop != loop {
		t.Fatalf("run on %p, pipeline on %p; want both on the caller's loop %p", runLoop, pipelineLoop, loop)
	}
}

// onLoop runs fn as a task of a loop of its own and waits for it, so what fn
// starts with manager takes turns with it, as on a session's loop.
func onLoop(t *testing.T, fn func(ctx context.Context, manager *tasks.Manager)) {
	t.Helper()
	loop := tasks.New(tasks.Config{})
	defer loop.Close()
	manager := tasks.NewManager(loop)
	task := manager.CreateTask(t.Context(), "test", func(ctx context.Context) { fn(ctx, manager) })
	if err := task.Wait(t.Context()); err != nil {
		t.Fatal(err)
	}
}
