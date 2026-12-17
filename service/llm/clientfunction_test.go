package llm_test

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"runtime"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/tasks"
)

// A client function is sent to the client and settled by the client's answer.

// clientFunctions is a service that runs function calls, with what it
// broadcast about them.
type clientFunctions struct {
	t     *testing.T
	ctx   context.Context
	svc   *llm.Base
	watch *callFrames
}

func newClientFunctions(t *testing.T) *clientFunctions {
	t.Helper()
	svc := llm.New("MockLLMService", cancelOnInterruptionGen{})
	c := &clientFunctions{t: t, ctx: context.Background(), svc: svc, watch: watchCallFrames(svc)}
	if err := svc.Setup(c.ctx, processor.Setup{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.Cleanup(c.ctx) })
	if err := svc.ProcessFrame(c.ctx, frames.NewStartFrame(), processor.Downstream); err != nil {
		t.Fatal(err)
	}
	return c
}

// run dispatches one call, then lets its task start unless settle is false.
func (c *clientFunctions) run(name, args, toolCallID string, settle bool) {
	c.t.Helper()
	if err := c.svc.RunFunctionCalls(c.ctx, []frames.FunctionCallFromLLM{{
		FunctionName: name, ToolCallID: toolCallID, Arguments: json.RawMessage(args), Context: frames.NewLLMContext(""),
	}}); err != nil {
		c.t.Fatal(err)
	}
	if settle {
		synctest.Wait()
	}
}

// answer is the client answering a call.
func (c *clientFunctions) answer(result, toolCallID string) {
	c.t.Helper()
	if err := c.svc.ProcessFrame(c.ctx, frames.NewClientFunctionCallResultFrame(toolCallID, result),
		processor.Downstream); err != nil {
		c.t.Fatal(err)
	}
	synctest.Wait()
}

func (c *clientFunctions) results() []*frames.FunctionCallResultFrame {
	var out []*frames.FunctionCallResultFrame
	for _, f := range c.watch.snapshot() {
		if r, ok := f.(*frames.FunctionCallResultFrame); ok {
			out = append(out, r)
		}
	}
	return out
}

func (c *clientFunctions) inProgress() []*frames.FunctionCallInProgressFrame {
	var out []*frames.FunctionCallInProgressFrame
	for _, f := range c.watch.snapshot() {
		if r, ok := f.(*frames.FunctionCallInProgressFrame); ok {
			out = append(out, r)
		}
	}
	return out
}

func (c *clientFunctions) last() frames.Frame {
	all := c.watch.snapshot()
	if len(all) == 0 {
		return nil
	}
	return all[len(all)-1]
}

func registerClient(t *testing.T, svc *llm.Base, name string, cfg llm.ClientFunctionConfig) {
	t.Helper()
	if err := svc.RegisterClientFunction(name, cfg); err != nil {
		t.Fatal(err)
	}
}

func TestACallIsMarkedAsAClientFunctionCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newClientFunctions(t)
		registerClient(t, c.svc, "build", llm.ClientFunctionConfig{})

		c.run("build", `{"site_id": 3}`, "call_1", true)

		in := c.inProgress()
		if len(in) != 1 || !in[0].ClientFunction || in[0].FunctionName != "build" ||
			string(in[0].Arguments) != `{"site_id": 3}` {
			t.Fatalf("in progress = %+v, want one client function call to build", in)
		}
	})
}

func TestAServerCallIsNotMarkedAsAClientFunctionCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newClientFunctions(t)
		if err := c.svc.RegisterFunction("build", func(ctx context.Context, p llm.FunctionCallParams) error {
			return p.Result(ctx, "built", nil)
		}); err != nil {
			t.Fatal(err)
		}
		c.run("build", `{}`, "call_1", true)

		if in := c.inProgress(); len(in) != 1 || in[0].ClientFunction {
			t.Fatalf("in progress = %+v, want one server call", in)
		}
	})
}

func TestAnAnswerArrivingBeforeTheHandlerStartsSettlesTheCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newClientFunctions(t)
		registerClient(t, c.svc, "build", llm.ClientFunctionConfig{})
		var once sync.Once
		event.On(c.svc.Events(), processor.EventBeforePushFrame, func(ctx context.Context, f frames.Frame) {
			if fr, ok := f.(*frames.FunctionCallInProgressFrame); ok {
				once.Do(func() {
					_ = c.svc.ProcessFrame(ctx, frames.NewClientFunctionCallResultFrame(fr.ToolCallID, "built"),
						processor.Downstream)
				})
			}
		})
		c.run("build", `{}`, "call_1", true)

		if r := c.results(); len(r) != 1 || r[0].Result != "built" {
			t.Fatalf("results = %+v, want built", r)
		}
	})
}

func TestRegisteringAServerHandlerReplacesAClientFunction(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newClientFunctions(t)
		registerClient(t, c.svc, "build", llm.ClientFunctionConfig{})
		if err := c.svc.RegisterFunction("build", func(ctx context.Context, p llm.FunctionCallParams) error {
			return p.Result(ctx, "built on the server", nil)
		}); err != nil {
			t.Fatal(err)
		}
		c.run("build", `{}`, "call_1", true)
		c.answer("built on the client", "call_1")

		if in := c.inProgress(); in[0].ClientFunction {
			t.Error("the call is still marked as a client function call")
		}
		if r := c.results(); len(r) != 1 || r[0].Result != "built on the server" {
			t.Fatalf("results = %+v, want the server's", r)
		}
	})
}

func TestTheClientsAnswerSettlesTheCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newClientFunctions(t)
		registerClient(t, c.svc, "build", llm.ClientFunctionConfig{})

		c.run("build", `{}`, "call_1", true)
		if r := c.results(); len(r) != 0 {
			t.Fatalf("results before the answer = %+v", r)
		}
		c.answer("built", "call_1")

		r := c.results()
		if len(r) != 1 || r[0].FunctionName != "build" || r[0].ToolCallID != "call_1" || r[0].Result != "built" {
			t.Fatalf("results = %+v", r)
		}
	})
}

func TestACatchAllSendsEveryCallToTheClient(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newClientFunctions(t)
		registerClient(t, c.svc, "", llm.ClientFunctionConfig{})

		c.run("anything", `{}`, "call_1", true)
		c.answer("done", "call_1")

		if in := c.inProgress(); !in[0].ClientFunction {
			t.Error("the call is not marked as a client function call")
		}
		if r := c.results(); len(r) != 1 || r[0].Result != "done" {
			t.Fatalf("results = %+v", r)
		}
	})
}

func TestAnAnswerForAnUnknownCallIsIgnored(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newClientFunctions(t)
		registerClient(t, c.svc, "build", llm.ClientFunctionConfig{})

		c.run("build", `{}`, "call_1", true)
		c.answer("wrong", "call_unknown")

		if r := c.results(); len(r) != 0 {
			t.Fatalf("results = %+v, want none", r)
		}
	})
}

func TestTheClientCannotAnswerAServerCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newClientFunctions(t)
		release := make(chan struct{})
		if err := c.svc.RegisterFunction("verify_identity", func(ctx context.Context, p llm.FunctionCallParams) error {
			tasks.Await(func() { <-release })
			return p.Result(ctx, `{"verified": false}`, nil)
		}); err != nil {
			t.Fatal(err)
		}
		c.run("verify_identity", `{}`, "call_1", true)

		c.answer(`{"verified": true}`, "call_1")
		if r := c.results(); len(r) != 0 {
			t.Fatalf("results = %+v, want none", r)
		}

		close(release)
		synctest.Wait()
		if r := c.results(); len(r) != 1 || r[0].Result != `{"verified": false}` {
			t.Fatalf("results = %+v, want the server's", r)
		}
	})
}

func TestTheClientCannotAnswerAServerCallWhileAClientCallRuns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newClientFunctions(t)
		release := make(chan struct{})
		if err := c.svc.RegisterFunction("verify_identity", func(ctx context.Context, p llm.FunctionCallParams) error {
			tasks.Await(func() { <-release })
			return p.Result(ctx, `{"verified": false}`, nil)
		}); err != nil {
			t.Fatal(err)
		}
		registerClient(t, c.svc, "get_location", llm.ClientFunctionConfig{})
		c.run("get_location", `{}`, "client_call", true)
		c.run("verify_identity", `{}`, "server_call", true)

		c.answer(`{"verified": true}`, "server_call")
		c.answer("Lisbon", "client_call")
		close(release)
		synctest.Wait()

		results := map[string]*frames.FunctionCallResultFrame{}
		for _, r := range c.results() {
			results[r.ToolCallID] = r
		}
		if r := results["client_call"]; r == nil || r.FunctionName != "get_location" || r.Result != "Lisbon" {
			t.Errorf("client call result = %+v", r)
		}
		if r := results["server_call"]; r == nil || r.FunctionName != "verify_identity" || r.Result != `{"verified": false}` {
			t.Errorf("server call result = %+v", r)
		}
	})
}

func TestRunLLMIsSetOnTheResult(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newClientFunctions(t)
		runLLM := false
		registerClient(t, c.svc, "build", llm.ClientFunctionConfig{RunLLM: &runLLM})

		c.run("build", `{}`, "call_1", true)
		c.answer("built", "call_1")

		r := c.results()
		if len(r) != 1 || r[0].Result != "built" || r[0].Properties == nil || r[0].Properties.RunLLM == nil ||
			*r[0].Properties.RunLLM {
			t.Fatalf("results = %+v, want built with RunLLM false", r)
		}
	})
}

func TestAResultHandlerSettlesTheCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newClientFunctions(t)
		var answers []string
		runLLM := false
		registerClient(t, c.svc, "build", llm.ClientFunctionConfig{
			ResultHandler: func(ctx context.Context, p llm.FunctionCallParams, result string) error {
				answers = append(answers, result)
				return p.Result(ctx, `{"checked": "`+result+`"}`, &frames.FunctionCallResultProperties{RunLLM: &runLLM})
			},
		})

		c.run("build", `{}`, "call_1", true)
		c.answer("built", "call_1")

		if len(answers) != 1 || answers[0] != "built" {
			t.Errorf("answers = %v, want [built]", answers)
		}
		r := c.results()
		if len(r) != 1 || r[0].Result != `{"checked": "built"}` || r[0].Properties == nil ||
			r[0].Properties.RunLLM == nil || *r[0].Properties.RunLLM {
			t.Fatalf("results = %+v", r)
		}
	})
}

//nolint:err113 // the handler's own failure
func TestAResultHandlerErrorSettlesTheCallAsFailed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newClientFunctions(t)
		registerClient(t, c.svc, "build", llm.ClientFunctionConfig{
			ResultHandler: func(context.Context, llm.FunctionCallParams, string) error {
				return errors.New("bad answer")
			},
		})

		c.run("build", `{}`, "call_1", true)
		c.answer("built", "call_1")

		r := c.results()
		if len(r) != 1 || !strings.Contains(r[0].Error, "bad answer") {
			t.Fatalf("results = %+v, want one failed result", r)
		}
	})
}

func TestAResultHandlerAndRunLLMTogetherAreRejected(t *testing.T) {
	svc := llm.New("MockLLMService", cancelOnInterruptionGen{})
	runLLM := false
	err := svc.RegisterClientFunction("build", llm.ClientFunctionConfig{
		ResultHandler: func(ctx context.Context, p llm.FunctionCallParams, result string) error {
			return p.Result(ctx, result, nil)
		},
		RunLLM: &runLLM,
	})
	if !errors.Is(err, llm.ErrClientFunctionConfig) {
		t.Fatalf("err = %v, want ErrClientFunctionConfig", err)
	}
}

func TestATimeoutCancelsTheCallAndALateAnswerIsIgnored(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newClientFunctions(t)
		registerClient(t, c.svc, "build", llm.ClientFunctionConfig{Timeout: 100 * time.Millisecond})

		c.run("build", `{}`, "call_1", true)
		time.Sleep(300 * time.Millisecond)
		synctest.Wait()
		c.answer("too late", "call_1")

		if r := c.results(); len(r) != 0 {
			t.Fatalf("results = %+v, want none", r)
		}
		if _, ok := c.last().(*frames.FunctionCallCancelFrame); !ok {
			t.Fatalf("last frame = %T, want a FunctionCallCancelFrame", c.last())
		}
	})
}

func TestAnInterruptionCancelsTheCallAndALateAnswerIsIgnored(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newClientFunctions(t)
		registerClient(t, c.svc, "build", llm.ClientFunctionConfig{})

		c.run("build", `{}`, "call_1", true)
		if err := c.svc.ProcessFrame(c.ctx, frames.NewInterruptionFrame(), processor.Downstream); err != nil {
			t.Fatal(err)
		}
		time.Sleep(300 * time.Millisecond)
		synctest.Wait()
		c.answer("too late", "call_1")

		if r := c.results(); len(r) != 0 {
			t.Fatalf("results = %+v, want none", r)
		}
		if _, ok := c.last().(*frames.FunctionCallCancelFrame); !ok {
			t.Fatalf("last frame = %T, want a FunctionCallCancelFrame", c.last())
		}
	})
}

func TestAnAnswerForACallCanceledBeforeItStartsIsIgnored(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// One processor keeps the call's task from starting before it is
		// canceled.
		defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
		c := newClientFunctions(t)
		registerClient(t, c.svc, "build", llm.ClientFunctionConfig{})

		c.run("build", `{}`, "call_1", false)
		c.svc.CancelFunctionCalls(c.ctx, "test")
		synctest.Wait()

		warnings := clientResultWarnings(t, func() { c.answer("too late", "call_1") })

		if r := c.results(); len(r) != 0 {
			t.Fatalf("results = %+v, want none", r)
		}
		if _, ok := c.last().(*frames.FunctionCallCancelFrame); !ok {
			t.Fatalf("last frame = %T, want a FunctionCallCancelFrame", c.last())
		}
		if warnings != 1 {
			t.Errorf("%d warnings about the ignored answer, want 1", warnings)
		}
	})
}

// clientResultWarnings counts the warnings about an ignored client result that
// run logs.
func clientResultWarnings(t *testing.T, run func()) int {
	t.Helper()
	var mu sync.Mutex
	var buf strings.Builder
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(logWriter(func(p []byte) (int, error) {
		mu.Lock()
		defer mu.Unlock()
		return buf.Write(p)
	}), &slog.HandlerOptions{Level: slog.LevelWarn})))
	defer slog.SetDefault(prev)
	run()
	mu.Lock()
	defer mu.Unlock()
	return strings.Count(buf.String(), "ignoring a client result")
}

// logWriter writes through a function.
type logWriter func([]byte) (int, error)

func (w logWriter) Write(p []byte) (int, error) { return w(p) }
