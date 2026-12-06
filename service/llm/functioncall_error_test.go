package llm_test

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor/aggregators"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/workers"
)

// The failures a tool handler returns in these tests.
var (
	errKaboom = errors.New("kaboom")
	errSecret = errors.New("connection refused: token=sk-secret")
	// errNotFound and errUnauthorized are what an unrelated API a tool called
	// answered.
	errNotFound     = errors.New("not found")
	errUnauthorized = errors.New("unauthorized")
)

// callWatch collects what a tool call produced on its way through the pipeline.
type callWatch struct {
	mu      sync.Mutex
	results []*frames.FunctionCallResultFrame
	cancels []*frames.FunctionCallCancelFrame
	errors  []*frames.ErrorFrame
	settled chan struct{}
}

func newCallWatch() *callWatch {
	return &callWatch{settled: make(chan struct{}, 8)}
}

func (w *callWatch) see(f frames.Frame) {
	w.mu.Lock()
	defer w.mu.Unlock()
	switch fr := f.(type) {
	case *frames.FunctionCallResultFrame:
		w.results = append(w.results, fr)
		select {
		case w.settled <- struct{}{}:
		default:
		}
	case *frames.FunctionCallCancelFrame:
		w.cancels = append(w.cancels, fr)
		select {
		case w.settled <- struct{}{}:
		default:
		}
	}
}

func (w *callWatch) wait(t *testing.T) {
	t.Helper()
	select {
	case <-w.settled:
	case <-time.After(3 * time.Second):
		t.Fatal("the call never settled")
	}
}

// runFailingCall runs one tool call whose handler does what handler says, and
// returns what the pipeline saw.
func runFailingCall(t *testing.T, handler llm.FunctionCallHandler) (*callWatch, *frames.LLMContext) {
	t.Helper()
	gen := &onceToolGen{}
	svc := llm.New("FakeToolLLM", gen)
	if err := svc.RegisterFunction("get_weather", handler); err != nil {
		t.Fatal(err)
	}

	watch := newCallWatch()
	probe := newProbe(watch.see)
	convo := toolConvo("get_weather")
	pair := aggregators.New(convo)
	task := pipeline.NewWorker(pipeline.New(svc, probe, pair.Assistant()), pipeline.WorkerConfig{})
	// An error travels upstream, so it is collected where application code sees
	// it rather than at a probe below the service.
	event.On(&task.Registry, pipeline.EventPipelineError, func(_ context.Context, ef *frames.ErrorFrame) {
		watch.mu.Lock()
		watch.errors = append(watch.errors, ef)
		watch.mu.Unlock()
	})
	runDone := make(chan error, 1)
	go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()

	task.QueueFrame(frames.NewLLMContextFrame(convo))
	watch.wait(t)
	// Let the error frame, which travels upstream, catch up with the result.
	time.Sleep(100 * time.Millisecond)

	task.StopWhenDone()
	<-runDone
	return watch, convo
}

func TestARaisingHandlerSettlesItsCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		watch, _ := runFailingCall(t, func(context.Context, llm.FunctionCallParams) error {
			return errKaboom
		})

		watch.mu.Lock()
		defer watch.mu.Unlock()
		if len(watch.results) != 1 {
			t.Fatalf("the call produced %d results, want 1: a failed handler still settles it", len(watch.results))
		}
		want := strings.ReplaceAll(llm.FunctionCallErrorMessageTemplate, "{function_name}", "get_weather")
		if watch.results[0].Result != want {
			t.Errorf("result = %q, want %q", watch.results[0].Result, want)
		}
	})
}

func TestARaisingHandlerStillReportsTheErrorUpstream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		watch, _ := runFailingCall(t, func(context.Context, llm.FunctionCallParams) error {
			return errKaboom
		})

		watch.mu.Lock()
		defer watch.mu.Unlock()
		if len(watch.errors) != 1 {
			t.Fatalf("reported %d errors, want 1", len(watch.errors))
		}
		ef := watch.errors[0]
		if want := "Error executing function call [get_weather]: kaboom"; ef.Error != want {
			t.Errorf("error message = %q, want %q", ef.Error, want)
		}
		if !errors.Is(ef.Err, errKaboom) {
			t.Errorf("error carries %v, want the handler's own failure", ef.Err)
		}
		if ef.Fatal {
			t.Error("a failing tool handler is not fatal to the pipeline")
		}
	})
}

func TestAToolFailureDoesNotWriteOffTheService(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// The failure came from the application's handler, so it says nothing about
		// whether the service can go on doing its job.
		watch, _ := runFailingCall(t, func(context.Context, llm.FunctionCallParams) error {
			return errKaboom
		})

		watch.mu.Lock()
		defer watch.mu.Unlock()
		ef := watch.errors[0]
		if ef.Category != errclass.Application {
			t.Errorf("category: got %q, want %q", ef.Category, errclass.Application)
		}
		src, ok := ef.Source.(interface{ Usable() bool })
		if !ok {
			t.Fatalf("error names %T, want the service", ef.Source)
		}
		if !src.Usable() {
			t.Error("a failing tool handler cost the service its usability")
		}
	})
}

// toolFailureLeavesServiceUsable runs a tool call failing with err and checks
// the one error reported is the application's and the service stays usable.
func toolFailureLeavesServiceUsable(t *testing.T, err error) {
	t.Helper()
	watch, _ := runFailingCall(t, func(context.Context, llm.FunctionCallParams) error {
		return err
	})

	watch.mu.Lock()
	defer watch.mu.Unlock()
	if len(watch.errors) != 1 {
		t.Fatalf("reported %d errors, want 1", len(watch.errors))
	}
	ef := watch.errors[0]
	if ef.Category != errclass.Application {
		t.Errorf("category: got %q, want %q", ef.Category, errclass.Application)
	}
	src, ok := ef.Source.(interface{ Usable() bool })
	if !ok {
		t.Fatalf("error names %T, want the service", ef.Source)
	}
	if !src.Usable() {
		t.Error("a failing tool handler cost the service its usability")
	}
}

// A tool calls an unrelated API that answers 404. The service's own
// credentials are fine, so it must stay usable.
func TestHTTPErrorFromAToolDoesNotMisconfigureTheService(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		toolFailureLeavesServiceUsable(t, errclass.NewHTTPStatusError(http.StatusNotFound, errNotFound))
	})
}

// The same holds for a 401 from whatever the tool called, which on its own
// classifies as rejected credentials.
func TestRejectedCredentialsFromAToolLeaveTheServiceUsable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		toolFailureLeavesServiceUsable(t, errclass.NewHTTPStatusError(http.StatusUnauthorized, errUnauthorized))
	})
}

func TestTheFailureIsKeptOutOfTheConversation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// A failure reaches the user through the model, so what the model is told
		// names the function and nothing else.
		watch, _ := runFailingCall(t, func(context.Context, llm.FunctionCallParams) error {
			return errSecret
		})

		watch.mu.Lock()
		defer watch.mu.Unlock()
		result := watch.results[0].Result
		if strings.Contains(result, "sk-secret") || strings.Contains(result, "connection refused") {
			t.Errorf("result %q carries the failure the model should not repeat", result)
		}
	})
}

func TestAHandlerThatReportsThenFailsKeepsItsResult(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		watch, _ := runFailingCall(t, func(ctx context.Context, p llm.FunctionCallParams) error {
			if err := p.Result(ctx, "sunny, 20C", nil); err != nil {
				return err
			}
			return errKaboom
		})

		watch.mu.Lock()
		defer watch.mu.Unlock()
		if len(watch.results) != 1 {
			t.Fatalf("the call produced %d results, want 1", len(watch.results))
		}
		if watch.results[0].Result != "sunny, 20C" {
			t.Errorf("result = %q, want the one the handler reported", watch.results[0].Result)
		}
	})
}

func TestARaisingHandlerDoesNotAlsoTimeOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// The deadline is disarmed on the way out, so the call settles once.
		gen := &onceToolGen{}
		svc := llm.New("FakeToolLLM", gen, llm.WithFunctionCallTimeout(100*time.Millisecond))
		if err := svc.RegisterFunction("get_weather", func(context.Context, llm.FunctionCallParams) error {
			return errKaboom
		}); err != nil {
			t.Fatal(err)
		}

		watch := newCallWatch()
		probe := newProbe(watch.see)
		convo := toolConvo("get_weather")
		pair := aggregators.New(convo)
		task := pipeline.NewWorker(pipeline.New(svc, probe, pair.Assistant()), pipeline.WorkerConfig{})
		runDone := make(chan error, 1)
		go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()

		task.QueueFrame(frames.NewLLMContextFrame(convo))
		watch.wait(t)
		// Well past the deadline the failed call would otherwise have hit.
		time.Sleep(300 * time.Millisecond)
		task.StopWhenDone()
		<-runDone

		watch.mu.Lock()
		defer watch.mu.Unlock()
		if len(watch.cancels) != 0 {
			t.Errorf("the call was canceled %d times as well as failing", len(watch.cancels))
		}
	})
}

func TestASecondResultIsRejected(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// A handler can outlive its call and still hold the callback, so a late
		// result is rejected rather than broadcast for the aggregator to drop.
		watch, _ := runFailingCall(t, func(ctx context.Context, p llm.FunctionCallParams) error {
			if err := p.Result(ctx, "first", nil); err != nil {
				return err
			}
			return p.Result(ctx, "second", nil)
		})

		watch.mu.Lock()
		defer watch.mu.Unlock()
		if len(watch.results) != 1 {
			t.Fatalf("the call produced %d results, want 1", len(watch.results))
		}
		if watch.results[0].Result != "first" {
			t.Errorf("result = %q, want the first one reported", watch.results[0].Result)
		}
	})
}

func TestAnAsyncCallCanceledByItsDeadlineIsSettledInTheConversation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// A call the model does not wait on is settled the same channel its results
		// would have arrived on, so the conversation is not left showing it running.
		gen := &onceToolGen{}
		svc := llm.New("FakeToolLLM", gen, llm.WithFunctionCallTimeout(50*time.Millisecond))
		release := make(chan struct{})
		if err := svc.RegisterFunction("get_weather", func(ctx context.Context, p llm.FunctionCallParams) error {
			tasks.Await(func() {
				select {
				case <-release:
				case <-ctx.Done():
				}
			})
			return nil
		}, llm.WithCancelOnInterruption(false)); err != nil {
			t.Fatal(err)
		}

		watch := newCallWatch()
		probe := newProbe(watch.see)
		convo := toolConvo("get_weather")
		pair := aggregators.New(convo)
		task := pipeline.NewWorker(pipeline.New(svc, probe, pair.Assistant()), pipeline.WorkerConfig{})
		runDone := make(chan error, 1)
		go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()

		task.QueueFrame(frames.NewLLMContextFrame(convo))
		watch.wait(t)

		settled := waitForContext(convo, func(msgs []frames.Message) bool {
			for _, m := range msgs {
				parsed, ok := frames.ParseAsyncToolMessage(m)
				if ok && parsed.Kind == frames.AsyncToolFinal &&
					strings.Contains(parsed.Result, "CANCELLED") { //nolint:misspell // the protocol's own spelling
					return true
				}
			}
			return false
		})
		close(release)
		task.StopWhenDone()
		<-runDone

		if !settled {
			t.Errorf("messages = %+v, want the canceled call settled", convo.Messages())
		}
	})
}

// TestARaisingHandlerMarksTheResultAsFailed covers the failure traveling on the
// result frame beside the neutral text the model is given. The model is told
// only that the function failed, and what actually went wrong is there for
// anything watching the conversation.
func TestARaisingHandlerMarksTheResultAsFailed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		watch, _ := runFailingCall(t, func(context.Context, llm.FunctionCallParams) error {
			return errKaboom
		})

		watch.mu.Lock()
		defer watch.mu.Unlock()
		if len(watch.results) != 1 {
			t.Fatalf("the call produced %d results, want 1", len(watch.results))
		}
		if got := watch.results[0].Error; !strings.Contains(got, "kaboom") {
			t.Errorf("error = %q, does not carry what the handler said", got)
		}
	})
}

// TestACallThatReturnedCarriesNoError covers the other side of the same field: a
// call that worked must not read as one that failed.
func TestACallThatReturnedCarriesNoError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		watch, _ := runFailingCall(t, func(ctx context.Context, params llm.FunctionCallParams) error {
			return params.Result(ctx, "sunny", nil)
		})

		watch.mu.Lock()
		defer watch.mu.Unlock()
		if len(watch.results) != 1 {
			t.Fatalf("the call produced %d results, want 1", len(watch.results))
		}
		if got := watch.results[0].Error; got != "" {
			t.Errorf("error = %q, want empty on a call that returned", got)
		}
	})
}

// TestAPanickingHandlerSettlesItsCall checks a handler that panics (an index
// out of range, say) is a failed call like any other: it is settled with the failure
// result and reported upstream as an application error, and the process lives
// on.
func TestAPanickingHandlerSettlesItsCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		watch, _ := runFailingCall(t, func(context.Context, llm.FunctionCallParams) error {
			var calls []string
			_ = calls[len(calls)] //nolint:gocritic,gosec // the handler's bug: an index out of range
			return nil
		})

		watch.mu.Lock()
		defer watch.mu.Unlock()
		want := strings.ReplaceAll(llm.FunctionCallErrorMessageTemplate, "{function_name}", "get_weather")
		if len(watch.results) != 1 || watch.results[0].Result != want {
			t.Fatalf("results = %v, want the call settled with the failure result", watch.results)
		}
		if len(watch.errors) != 1 || watch.errors[0].Category != errclass.Application {
			t.Errorf("errors = %v, want one application error", watch.errors)
		}
	})
}

// runCanceledCall runs one tool call whose handler waits for its context and
// returns its error, as a cancel-aware handler does, and cancels it: by its
// timeout, or by an interruption.
func runCanceledCall(t *testing.T, opts []llm.Option, interrupt bool) *callWatch {
	t.Helper()
	gen := &onceToolGen{}
	svc := llm.New("FakeToolLLM", gen, opts...)
	running := make(chan struct{}, 1)
	if err := svc.RegisterFunction("get_weather", func(ctx context.Context, _ llm.FunctionCallParams) error {
		running <- struct{}{}
		tasks.Await(func() { <-ctx.Done() })
		return ctx.Err()
	}); err != nil {
		t.Fatal(err)
	}
	watch := newCallWatch()
	probe := newProbe(watch.see)
	convo := toolConvo("get_weather")
	pair := aggregators.New(convo)
	task := pipeline.NewWorker(pipeline.New(svc, probe, pair.Assistant()), pipeline.WorkerConfig{})
	event.On(&task.Registry, pipeline.EventPipelineError, func(_ context.Context, ef *frames.ErrorFrame) {
		watch.mu.Lock()
		watch.errors = append(watch.errors, ef)
		watch.mu.Unlock()
	})
	runDone := make(chan error, 1)
	go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()
	task.QueueFrame(frames.NewLLMContextFrame(convo))
	select {
	case <-running:
	case <-time.After(3 * time.Second):
		t.Fatal("the handler never ran")
	}
	if interrupt {
		task.QueueFrame(frames.NewInterruptionFrame())
	}
	watch.wait(t)
	time.Sleep(200 * time.Millisecond)
	task.StopWhenDone()
	<-runDone
	return watch
}

// TestACanceledHandlerIsNotAFailure checks a handler that stops because its
// call was canceled, returning its context's error, is not reported as a failed
// tool: the call ends as canceled, with no error and no result.
func TestACanceledHandlerIsNotAFailure(t *testing.T) {
	cases := map[string]struct {
		opts      []llm.Option
		interrupt bool
	}{
		"timeout":      {opts: []llm.Option{llm.WithFunctionCallTimeout(50 * time.Millisecond)}},
		"interruption": {interrupt: true},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				w := runCanceledCall(t, c.opts, c.interrupt)
				w.mu.Lock()
				defer w.mu.Unlock()
				if len(w.errors) != 0 {
					t.Errorf("errors = %q, want none for a canceled call", w.errors[0].Error)
				}
				if len(w.results) != 0 {
					t.Errorf("results = %d, want none for a canceled call", len(w.results))
				}
			})
		})
	}
}
