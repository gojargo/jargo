package llm_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline/pipelinetest"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/turns"
	"github.com/gojargo/jargo/service/llm"
)

// fixedCallGen calls one tool, whatever its context advertises.
type fixedCallGen struct {
	call frames.ToolCall
	once sync.Once
}

func (*fixedCallGen) Generate(context.Context, *frames.LLMContext, llm.Emit) error { return nil }

func (g *fixedCallGen) GenerateWithTools(_ context.Context, _ *frames.LLMContext, sink llm.Sink) error {
	var err error
	g.once.Do(func() { err = sink.Tool(g.call) })
	return err
}

func newFixedCallGen(name, id, args string) *fixedCallGen {
	return &fixedCallGen{call: frames.ToolCall{ID: id, Name: name, Args: json.RawMessage(args)}}
}

// lockedLog is a log destination shared by the goroutines of a pipeline.
type lockedLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *lockedLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

// lines returns the logged lines at level that mention every one of words.
func (l *lockedLog) lines(level string, words ...string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []string
	for line := range strings.Lines(l.buf.String()) {
		if !strings.Contains(line, "level="+level) {
			continue
		}
		all := true
		for _, w := range words {
			all = all && strings.Contains(line, w)
		}
		if all {
			out = append(out, line)
		}
	}
	return out
}

func captureServiceLogs(t *testing.T) *lockedLog {
	t.Helper()
	logs := &lockedLog{}
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return logs
}

// runConvo runs svc over convo and waits for the call to be answered.
func runConvo(t *testing.T, svc *llm.Base, convo *frames.LLMContext, want []string) []frames.Frame {
	t.Helper()
	run := startCalls(t, svc)
	defer run.stop(t)
	run.task.QueueFrame(frames.NewLLMContextFrame(convo))
	return waitForKinds(t, run.watch, want)
}

// TestMissingFunctionCallEmitsTerminalResult checks a call to a function with
// no handler is still answered: it is announced, shown in progress and given
// the missing-function result. The tool was never advertised, so the model made
// it up and that is warned about when the call is queued; the warning for a
// handler removed between queueing and running is not logged on top.
func TestMissingFunctionCallEmitsTerminalResult(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := captureServiceLogs(t)
		svc := llm.New("FakeToolLLM", newFixedCallGen("missing_tool", "call_1", `{"query":"weather"}`))

		got := runConvo(t, svc, toolConvo("unrelated"), []string{"started", "in_progress", "result"})

		if p, ok := got[1].(*frames.FunctionCallInProgressFrame); !ok || p.FunctionName != "missing_tool" {
			t.Errorf("in-progress frame = %#v, want one for missing_tool", got[1])
		}
		r, ok := got[2].(*frames.FunctionCallResultFrame)
		if !ok {
			t.Fatalf("last frame = %T, want a FunctionCallResultFrame", got[2])
		}
		if want := missingFunctionResult("missing_tool"); r.Result != want {
			t.Errorf("result = %q, want %q", r.Result, want)
		}
		if got := logs.lines("WARN", "not in the advertised", "missing_tool"); len(got) != 1 {
			t.Errorf("warnings at queue time = %q, want one", got)
		}
		if got := logs.lines("WARN", "unregistered between being queued and running"); len(got) != 0 {
			t.Errorf("the missing function was logged again when it ran: %q", got)
		}
	})
}

// A tool the model was offered but has no handler is the developer's mistake,
// and is logged as an error naming it.
func TestAMissingAdvertisedFunctionIsLoggedAsAnError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := captureServiceLogs(t)
		svc := llm.New("FakeToolLLM", newFixedCallGen("advertised_but_unhandled", "call_1", `{}`))

		runConvo(t, svc, toolConvo("advertised_but_unhandled"), []string{"started", "in_progress", "result"})

		if got := logs.lines("ERROR", "advertised", "advertised_but_unhandled"); len(got) != 1 {
			t.Errorf("errors naming the unhandled tool = %q, want one", got)
		}
		if got := logs.lines("WARN", "not in the advertised"); len(got) != 0 {
			t.Errorf("the developer's mistake was also reported as the model's: %q", got)
		}
	})
}

// A tool the model was never offered is the model making it up, and is logged
// as a warning naming it.
func TestAMissingUnadvertisedFunctionIsLoggedAsAWarning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := captureServiceLogs(t)
		svc := llm.New("FakeToolLLM", newFixedCallGen("never_advertised", "call_1", `{}`))

		runConvo(t, svc, toolConvo("something_else"), []string{"started", "in_progress", "result"})

		if got := logs.lines("WARN", "not in the advertised", "never_advertised"); len(got) != 1 {
			t.Errorf("warnings naming the made-up tool = %q, want one", got)
		}
		if got := logs.lines("ERROR", "has no handler"); len(got) != 0 {
			t.Errorf("the model's mistake was also reported as the developer's: %q", got)
		}
	})
}

// A call made with no conversation, as RunFunctionCalls allows, advertises no
// tool: it is logged as the model's, and answered as missing.
func TestAMissingFunctionCalledWithoutAConversationIsLoggedAsAWarning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := captureServiceLogs(t)
		svc := llm.New("FakeToolLLM", passingGen{})
		ctx := context.Background()
		if err := svc.Setup(ctx, processor.Setup{}); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = svc.Cleanup(ctx) }()

		if err := svc.RunFunctionCalls(ctx, []frames.FunctionCallFromLLM{
			{FunctionName: "never_advertised", ToolCallID: "call_1", Arguments: json.RawMessage(`{}`)},
		}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()

		if got := logs.lines("WARN", "not in the advertised", "never_advertised"); len(got) != 1 {
			t.Errorf("warnings naming the tool = %q, want one", got)
		}
	})
}

// A catch-all handler claims every call, so neither log is written.
func TestACatchAllHandlerSilencesTheMissingFunctionLogs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := captureServiceLogs(t)
		svc := llm.New("FakeToolLLM", newFixedCallGen("anything", "call_1", `{}`))
		if err := svc.RegisterFunction("", func(ctx context.Context, p llm.FunctionCallParams) error {
			return p.Result(ctx, "handled", nil)
		}); err != nil {
			t.Fatal(err)
		}

		runConvo(t, svc, toolConvo("unrelated"), []string{"started", "in_progress", "result"})

		if got := logs.lines("ERROR", "has no handler"); len(got) != 0 {
			t.Errorf("errors = %q, want none", got)
		}
		if got := logs.lines("WARN", "not in the advertised"); len(got) != 0 {
			t.Errorf("warnings = %q, want none", got)
		}
	})
}

// mutedAfter feeds the frames a service sent to a function-call mute strategy
// and reports whether the user is still muted at the end.
func mutedAfter(fs []frames.Frame) bool {
	strategy := turns.NewFunctionCallUserMute()
	muted := false
	for _, f := range fs {
		muted = strategy.ShouldMute(f)
	}
	return muted
}

// A call to a missing function is answered, so a user muted for it is let go.
func TestAMissingFunctionCallLetsTheUserMuteEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := llm.New("FakeToolLLM", newFixedCallGen("missing_tool", "call_1", `{}`))

		got := runConvo(t, svc, toolConvo("unrelated"), []string{"started", "in_progress", "result"})

		if mutedAfter(got) {
			t.Error("the user is still muted after the missing function was answered")
		}
	})
}

// The built-in cancel tool is not announced as a call starting, so the result
// it reports is for a call the mute strategy never tracked, and leaves nobody
// muted.
func TestTheCancelToolLetsTheUserMuteEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cancel := llm.CancelToolName("async_tool")
		svc := llm.New("FakeToolLLM", newFixedCallGen(cancel, "cancel_1", `{"tool_call_id":"call_1"}`))
		if err := svc.RegisterFunction("async_tool", func(ctx context.Context, p llm.FunctionCallParams) error {
			return p.Result(ctx, "done", nil)
		}, llm.WithCancelOnInterruption(false), llm.WithCancellableByLLM(true)); err != nil {
			t.Fatal(err)
		}
		syncTools(svc)

		run := startCalls(t, svc)
		defer run.stop(t)
		run.task.QueueFrame(frames.NewLLMContextFrame(toolConvo(cancel)))
		waitFor(3*time.Second, func() bool {
			return strings.Contains(strings.Join(kinds(run.watch.snapshot()), ","), "result")
		})
		time.Sleep(50 * time.Millisecond)
		got := run.watch.snapshot()

		for _, f := range got {
			if _, ok := f.(*frames.FunctionCallsStartedFrame); ok {
				t.Errorf("the cancel tool was announced as a call starting: %v", kinds(got))
			}
		}
		if mutedAfter(got) {
			t.Error("the user is still muted after the cancel tool reported")
		}
	})
}

// An async tool reporting an update before its result reports twice for one
// call, and the user muted for it is let go at the end.
func TestIntermediateResultsLetTheUserMuteEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := llm.New("FakeToolLLM", newFixedCallGen("async_tool", "call_1", `{}`))
		if err := svc.RegisterFunction("async_tool", func(ctx context.Context, p llm.FunctionCallParams) error {
			notFinal := false
			if err := p.Result(ctx, "working", &frames.FunctionCallResultProperties{IsFinal: &notFinal}); err != nil {
				return err
			}
			return p.Result(ctx, "done", nil)
		}, llm.WithCancelOnInterruption(false), llm.WithCancellableByLLM(true)); err != nil {
			t.Fatal(err)
		}

		got := runConvo(t, svc, toolConvo("async_tool"), []string{
			"started", "in_progress", "work_started", "result", "result", "work_finished",
		})

		if mutedAfter(got) {
			t.Error("the user is still muted after the async tool's final result")
		}
	})
}

// missingFunctionResult is the tool result the model is told when it calls the
// function named, which nothing handles.
func missingFunctionResult(name string) string {
	return strings.ReplaceAll(llm.MissingFunctionCallMessageTemplate, "{function_name}", name)
}

// templatedLLM is a service telling the model its own texts about a function
// it could not call.
type templatedLLM struct {
	*llm.Base
	*fixedCallGen
}

func (*templatedLLM) MissingFunctionCallMessageTemplate() string {
	return "No {function_name} here."
}

func (*templatedLLM) FunctionCallErrorMessageTemplate() string {
	return "{function_name} broke."
}

// TestAServiceTellsTheModelItsOwnFunctionCallMessages checks a service's own
// texts replace the default ones, for a function nothing handles and for a
// handler that failed.
func TestAServiceTellsTheModelItsOwnFunctionCallMessages(t *testing.T) {
	for _, c := range []struct {
		function string
		handler  llm.FunctionCallHandler
		want     string
	}{
		{function: "missing_tool", want: "No missing_tool here."},
		{
			function: "failing_tool",
			handler:  func(context.Context, llm.FunctionCallParams) error { return errKaboom },
			want:     "failing_tool broke.",
		},
	} {
		t.Run(c.function, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				svc := &templatedLLM{fixedCallGen: newFixedCallGen(c.function, "call_1", `{}`)}
				svc.Base = llm.New("TemplatedLLM", svc)
				if c.handler != nil {
					if err := svc.RegisterFunction(c.function, c.handler); err != nil {
						t.Fatal(err)
					}
				}

				down, _ := pipelinetest.RunTest(t, svc, pipelinetest.Options{
					FramesToSend: []frames.Frame{
						frames.NewLLMContextFrame(toolConvo(c.function)),
						pipelinetest.NewSleepFrame(time.Second),
					},
				})

				var results []string
				for _, f := range down {
					if r, ok := f.(*frames.FunctionCallResultFrame); ok {
						results = append(results, r.Result)
					}
				}
				if len(results) != 1 || results[0] != c.want {
					t.Errorf("results = %q, want [%q]", results, c.want)
				}
			})
		})
	}
}
