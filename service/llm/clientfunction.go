package llm

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/tasks"
)

// ErrClientFunctionConfig reports a ClientFunctionConfig that sets both a
// ResultHandler and RunLLM.
var ErrClientFunctionConfig = errors.New("RegisterClientFunction takes ResultHandler or RunLLM, not both: " +
	"a ResultHandler sets RunLLM in the properties it passes to the result callback")

// errNoClientCallWaiting reports a client function call whose answer was not
// being waited on when its handler started.
var errNoClientCallWaiting = errors.New("no client function call is waiting for this call")

// ClientFunctionResultHandler settles a client function call with the client's
// answer (see Base.RegisterClientFunction). It reports through params.Result
// as any handler does; an error it returns settles the call as failed.
type ClientFunctionResultHandler func(ctx context.Context, params FunctionCallParams, result string) error

// ClientFunctionConfig configures a function the client executes.
type ClientFunctionConfig struct {
	// ResultHandler settles the call with the client's answer, in place of
	// using the answer as the result. Nil uses the answer as it is.
	ResultHandler ClientFunctionResultHandler
	// RunLLM says whether to run the LLM after the client's answer settles the
	// call, as FunctionCallResultProperties.RunLLM. A ResultHandler sets it in
	// the properties it reports with instead. Nil decides as for any function
	// call result.
	RunLLM *bool
	// CancelOnInterruption says whether an interruption cancels the call, as
	// WithCancelOnInterruption does: false makes the call asynchronous. Nil is
	// true.
	CancelOnInterruption *bool
	// Timeout is how long to wait for the client, overriding the service's own
	// bound. Zero uses the service's.
	Timeout time.Duration
}

// clientCall is a client function call waiting for the client's answer.
type clientCall struct {
	done   chan struct{}
	result string
}

// RegisterClientFunction registers a function that the client executes.
//
// Use it when the state a tool acts on lives in the client (a game, a native
// app, a page) rather than somewhere the server can reach. The tool is
// advertised to the LLM the usual way, but instead of running a handler here,
// the service marks the call's FunctionCallInProgressFrame with
// ClientFunction and waits for a ClientFunctionCallResultFrame with the same
// tool call id. With RTVI, the client receives the call as
// llm-function-call-in-progress with its name and arguments, whatever the
// observer's function call report level says, and answers with
// llm-function-call-result.
//
// Only calls to functions registered here can be answered by the client; a
// client result for any other call is ignored.
//
// By default the client's answer becomes the call's result as it is. A
// ResultHandler checks or transforms it first: it receives the call's
// parameters and the client's answer, and settles the call through
// params.Result, as a server-side handler would. An error it returns settles
// the call as failed, like one returned by any handler.
//
//	check := func(ctx context.Context, params llm.FunctionCallParams, result string) error {
//		if !strings.Contains(result, "city") {
//			result = `{"error": "The client didn't return a location."}`
//		}
//		return params.Result(ctx, result, nil)
//	}
//	err := service.RegisterClientFunction("get_location", llm.ClientFunctionConfig{ResultHandler: check})
//
// A client function behaves like any other registered function: a call the
// model waits on holds it until the client answers, interruptions and
// timeouts cancel it, and a result arriving after the call settled is ignored.
// An empty name is a catch-all that sends every call without a handler of its
// own to the client. Registering a handler under the name later replaces the
// client function.
//
// It fails with ErrClientFunctionConfig when cfg sets both ResultHandler and
// RunLLM.
func (b *Base) RegisterClientFunction(name string, cfg ClientFunctionConfig) error {
	if cfg.ResultHandler != nil && cfg.RunLLM != nil {
		return ErrClientFunctionConfig
	}
	handler := func(ctx context.Context, params FunctionCallParams) error {
		// Registered when the call's in-progress frame went out, so an answer
		// arriving before this handler starts isn't lost.
		b.callsMu.Lock()
		waiting := b.clientCalls[params.ToolCallID]
		b.callsMu.Unlock()
		if waiting == nil {
			return errNoClientCallWaiting
		}
		answered := false
		tasks.Await(func() {
			select {
			case <-waiting.done:
				answered = true
			case <-ctx.Done():
			}
		})
		if !answered {
			return ctx.Err()
		}
		switch {
		case cfg.ResultHandler != nil:
			return cfg.ResultHandler(ctx, params, waiting.result)
		case cfg.RunLLM != nil:
			return params.Result(ctx, waiting.result, &frames.FunctionCallResultProperties{RunLLM: cfg.RunLLM})
		default:
			return params.Result(ctx, waiting.result, nil)
		}
	}
	opts := []RegisterOption{func(i *registryItem) { i.clientFunction = true }}
	if cfg.CancelOnInterruption != nil {
		opts = append(opts, WithCancelOnInterruption(*cfg.CancelOnInterruption))
	}
	if cfg.Timeout != 0 {
		opts = append(opts, WithTimeout(cfg.Timeout))
	}
	return b.RegisterFunction(name, handler, opts...)
}

// awaitClientAnswer starts waiting for the client's answer to a client
// function call, as its in-progress frame goes out.
func (b *Base) awaitClientAnswer(toolCallID string) {
	b.callsMu.Lock()
	if b.clientCalls == nil {
		b.clientCalls = make(map[string]*clientCall)
	}
	b.clientCalls[toolCallID] = &clientCall{done: make(chan struct{})}
	b.callsMu.Unlock()
}

// forgetClientCall stops waiting for the client's answer to a call.
func (b *Base) forgetClientCall(toolCallID string) {
	b.callsMu.Lock()
	delete(b.clientCalls, toolCallID)
	b.callsMu.Unlock()
}

// AwaitsClientFunctionResult reports whether a client function call with this id
// is waiting for the client's answer.
func (b *Base) AwaitsClientFunctionResult(toolCallID string) bool {
	b.callsMu.Lock()
	defer b.callsMu.Unlock()
	waiting := b.clientCalls[toolCallID]
	if waiting == nil {
		return false
	}
	select {
	case <-waiting.done:
		return false
	default:
		return true
	}
}

// handleClientFunctionCallResult settles the client function call the result
// answers, if one is waiting for it, and ignores it otherwise.
func (b *Base) handleClientFunctionCallResult(ctx context.Context, f *frames.ClientFunctionCallResultFrame) {
	b.callsMu.Lock()
	waiting := b.clientCalls[f.ToolCallID]
	answered := false
	if waiting != nil {
		select {
		case <-waiting.done:
		default:
			waiting.result = f.Result
			close(waiting.done)
			answered = true
		}
	}
	b.callsMu.Unlock()
	if !answered {
		slog.WarnContext(ctx, "ignoring a client result for a function call no client function call is "+
			"waiting for: it may have timed out or been canceled, or it isn't registered with "+
			"RegisterClientFunction", "service", b.Name(), "tool_call_id", f.ToolCallID)
	}
}
