package llm_test

import (
	"context"
	"encoding/json"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/workers"
)

// A tool handler is given what the application shares across the session, the
// same value the worker was configured with, and the worker itself.
func TestFunctionCallParamsReceivesAppResources(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		type resources struct{ db string }
		shared := &resources{db: "orders"}

		gen := &scriptedGen{turns: [][]frames.ToolCall{{
			{ID: "call-1", Name: "lookup", Args: json.RawMessage(`{}`)},
		}}}
		svc := llm.New("FakeLLM", gen)
		got := make(chan llm.FunctionCallParams, 1)
		if err := svc.RegisterFunction("lookup", func(ctx context.Context, p llm.FunctionCallParams) error {
			got <- p
			return p.Result(ctx, `{"ok": true}`, nil)
		}); err != nil {
			t.Fatal(err)
		}

		task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{AppResources: shared})
		runDone := make(chan error, 1)
		go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()
		defer func() {
			task.Cancel(context.Background(), "")
			<-runDone
		}()
		convo := frames.NewLLMContext("sys")
		convo.AddUserMessage("Where is my order?")
		convo.SetTools([]frames.Tool{{Name: "lookup", Description: "Look the order up."}})
		task.QueueFrame(frames.NewLLMContextFrame(convo))

		select {
		case p := <-got:
			if p.AppResources != shared {
				t.Errorf("AppResources = %v, want the value the worker was configured with", p.AppResources)
			}
			if p.PipelineWorker != task {
				t.Error("PipelineWorker is not the worker running the call")
			}
		case <-time.After(3 * time.Second):
			t.Fatal("the tool was never called")
		}
	})
}

// lookupCaptured receives the params lookup is called with.
//
//nolint:gochecknoglobals // a direct function is named after a declared function
var lookupCaptured = make(chan llm.FunctionCallParams, 1)

func lookup(ctx context.Context, params llm.FunctionCallParams) error {
	lookupCaptured <- params
	return params.Result(ctx, `{"ok": true}`, nil)
}

// A direct function is given the same params a registered handler is.
func TestDirectFunctionParamsReceivesAppResources(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		type resources struct{ user string }
		shared := &resources{user: "John"}

		wrapper, err := llm.NewDirectFunctionWrapper(lookup, "Look the order up.")
		if err != nil {
			t.Fatalf("NewDirectFunctionWrapper: %v", err)
		}
		gen := &scriptedGen{turns: [][]frames.ToolCall{{
			{ID: "call-1", Name: wrapper.Name, Args: json.RawMessage(`{}`)},
		}}}
		svc := llm.New("FakeLLM", gen)
		task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{AppResources: shared})
		runDone := make(chan error, 1)
		go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()
		defer func() {
			task.Cancel(context.Background(), "")
			<-runDone
		}()
		convo := frames.NewLLMContext("sys")
		convo.AddUserMessage("Where is my order?")
		convo.SetTools([]frames.Tool{wrapper.Tool()})
		task.QueueFrame(frames.NewLLMContextFrame(convo))

		select {
		case p := <-lookupCaptured:
			if p.AppResources != shared {
				t.Errorf("AppResources = %v, want the value the worker was configured with", p.AppResources)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("the direct function was never called")
		}
	})
}

// A tool handler is given the runner hosting its worker, through which it can
// reach the other workers by name.
func TestFunctionCallParamsReceivesTheWorkerRunner(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gen := &scriptedGen{turns: [][]frames.ToolCall{{
			{ID: "call-1", Name: "lookup", Args: json.RawMessage(`{}`)},
		}}}
		svc := llm.New("FakeLLM", gen)
		got := make(chan llm.FunctionCallParams, 1)
		if err := svc.RegisterFunction("lookup", func(ctx context.Context, p llm.FunctionCallParams) error {
			got <- p
			return p.Result(ctx, `{"ok": true}`, nil)
		}); err != nil {
			t.Fatal(err)
		}

		noSignals := false
		runner := workers.NewRunner(workers.RunnerConfig{HandleInterrupt: &noSignals})
		task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{Name: "bot", IdleTimeout: -1})
		runner.AddWorkers(t.Context(), task)
		runner.Add(workers.EventRunnerReady, func(context.Context, any, ...any) {
			convo := frames.NewLLMContext("sys")
			convo.AddUserMessage("Where is my order?")
			convo.SetTools([]frames.Tool{{Name: "lookup", Description: "Look the order up."}})
			task.QueueFrame(frames.NewLLMContextFrame(convo))
		})
		runDone := make(chan error, 1)
		go func() { runDone <- runner.Run(t.Context(), workers.RunOptions{}) }()

		select {
		case p := <-got:
			if p.WorkerRunner != runner {
				t.Errorf("WorkerRunner = %v, want the runner hosting the worker", p.WorkerRunner)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("the tool was never called")
		}
		task.StopWhenDone()
		<-runDone
	})
}
