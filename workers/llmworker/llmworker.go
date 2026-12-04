package llmworker

import (
	"cmp"
	"context"
	"log/slog"
	"sync"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/workers"
)

// inToolCall marks a context as running inside one of a worker's own tool
// handlers. It carries the worker rather than a flag, because a handler may
// reach another worker and only the one running the call will release what it
// held: a worker that held a frame for a call it is not running would never let
// it go.
type inToolCallKey struct{}

// Config configures an LLM worker.
type Config struct {
	// Name is what other workers address this one by.
	Name string
	// LLM is the language model service the worker runs. The tools are
	// registered on it.
	LLM ToolRegistrar
	// Pipeline is the pipeline to run. Nil runs the model on its own, which is
	// what a worker doing nothing but answering needs.
	Pipeline processor.Processor
	// Tools are the worker's own tools. Each one carrying a handler is registered
	// on the service with the call options it carries, wrapped so that what its
	// handler queues is held until the call finishes. They are what BuildTools
	// advertises unless a type embedding the worker builds the toolset itself.
	Tools []frames.Tool
	// Active reports whether the worker starts active. Nil leaves it inactive,
	// because a worker with a model behind it is almost always started by
	// something else deciding it is time.
	Active *bool
	// Bridged names the bridges this worker's pipeline exchanges frames over.
	// Non-nil wraps the pipeline in bus edges.
	Bridged []string
	// DeferToolFrames says whether what a tool handler queues is held until
	// every call in flight has finished. Nil holds it, which is what keeps a
	// tool's own frames behind the result the model is waiting for.
	DeferToolFrames *bool
	// Params are the pipeline's parameters, used as given and in place of
	// WorkerConfig.Params. Nil takes WorkerConfig.Params with metrics and usage
	// metrics on, unless it turns either of them on itself: a worker running a
	// model is where the cost and the latency are, and both are worth having by
	// default. Set it to turn them off.
	Params *pipeline.Params
	// WorkerConfig is the rest of the pipeline worker's configuration. Name,
	// Active, Bridged and Params are taken from the fields above.
	WorkerConfig pipeline.WorkerConfig
}

// ToolRegistrar is what an LLM worker needs of the service it runs: somewhere to
// register the tools. The LLM service base satisfies it.
type ToolRegistrar interface {
	processor.Processor
	RegisterFunction(name string, h llm.FunctionCallHandler, opts ...llm.RegisterOption) error
}

// Worker runs a language model as a worker on the bus, and holds back what its
// tools do until the calls that asked for it have finished.
//
// A tool handler runs while the model is still waiting for its result. Anything
// the handler does to the pipeline in the meantime, appending to the
// conversation, ending the session, handing over to another worker, would land
// ahead of that result and put the turn out of order. What the handler queues is
// therefore held, and released once the last call in flight is done; ending and
// handing over wait for the same moment.
type Worker struct {
	*pipeline.Worker

	llm             ToolRegistrar
	tools           []frames.Tool
	deferToolFrames bool

	mu sync.Mutex
	// inflight counts the tool calls running now, so what was held is released
	// only once the last of them is done.
	inflight int
	// deferred are the frames held for those calls, in the order they were
	// queued.
	deferred []DeferredFrame
	// handover is what a tool asked for that must wait for its own call to
	// finish: ending the session, or activating another worker.
	handover func(ctx context.Context)
	// closing is set once the worker is ending, after which nothing more is
	// held: there is no later moment to release it in.
	closing bool
}

// DeferredFrame is one frame held for the tool call that queued it, and the
// direction it was queued in.
type DeferredFrame struct {
	Frame     frames.Frame
	Direction processor.Direction
}

// New builds an LLM worker.
func New(cfg Config) *Worker {
	w := &Worker{
		llm:             cfg.LLM,
		tools:           cfg.Tools,
		deferToolFrames: cfg.DeferToolFrames == nil || *cfg.DeferToolFrames,
	}

	// The tools are registered before the pipeline is built, so a call arriving
	// on the first turn already has a handler behind it.
	w.registerTools()

	wc := cfg.WorkerConfig
	wc.Name = cfg.Name
	wc.TypeName = cmp.Or(wc.TypeName, "LLMWorker")
	wc.Active = cfg.Active
	if wc.Active == nil {
		inactive := false
		wc.Active = &inactive
	}
	wc.Bridged = cfg.Bridged
	// No idle detection unless the caller asked for it. The frames that tell a
	// pipeline it is busy (speech, transcriptions) never reach a worker that is
	// waiting its turn or running a backend, so one would be canceled, and the
	// runner with it, five minutes into a call that is still going.
	if wc.IdleTimeout == 0 {
		wc.IdleTimeout = -1
	}
	// Metrics are on unless the caller gave the parameters or turned them on
	// itself: a worker running a model is where the cost and the latency are,
	// and both are worth having by default.
	switch {
	case cfg.Params != nil:
		wc.Params = *cfg.Params
	case !wc.Params.EnableMetrics && !wc.Params.EnableUsageMetrics:
		wc.Params.EnableMetrics = true
		wc.Params.EnableUsageMetrics = true
	}

	pipe := cfg.Pipeline
	if pipe == nil {
		pipe = pipeline.New(cfg.LLM)
	}
	w.Worker = pipeline.NewWorker(pipe, wc)
	// The base reaches the hooks through the worker it is bound to, so this one
	// binds itself for its OnActivated to be called.
	w.Bind(w)
	return w
}

// LLM is the service this worker runs.
func (w *Worker) LLM() ToolRegistrar { return w.llm }

// ToolCallActive reports whether any of this worker's tools is running.
func (w *Worker) ToolCallActive() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.inflight > 0
}

// OnActivated advertises the tools and puts the activation's messages into the
// conversation.
func (w *Worker) OnActivated(ctx context.Context, args map[string]any) error {
	if err := w.Worker.OnActivated(ctx, args); err != nil {
		return err
	}

	if tools := w.toolBuilder().BuildTools(); len(tools) > 0 {
		w.QueueFrame(ctx, frames.NewLLMSetToolsFrame(frames.ToolsSchema{Standard: tools}))
	}

	activation := ActivationArgsFrom(args)
	if len(activation.Messages) == 0 {
		return nil
	}
	f := frames.NewLLMMessagesAppendFrame(activation.Messages)
	f.RunLLM = activation.runLLM()
	w.QueueFrame(ctx, f)
	return nil
}

// QueueFrame queues a frame, holding it when one of this worker's own tool
// handlers is what queued it.
//
// A frame queued from inside a handler, or from anything that handler passes its
// context to, is held and delivered once the last call finishes. Everything else
// is queued at once: the worker's own traffic, what arrives over the bus, and
// what a handler on a different worker queues here, which this worker would
// never release.
//
// Reaching past this to the embedded worker's QueueFrame queues without holding,
// which is what a caller wants when it is deliberately acting inside a call.
func (w *Worker) QueueFrame(ctx context.Context, f frames.Frame, dir ...processor.Direction) {
	direction := processor.Downstream
	if len(dir) > 0 {
		direction = dir[0]
	}

	w.mu.Lock()
	hold := w.deferToolFrames && !w.closing && ctx.Value(inToolCallKey{}) == w
	if hold {
		w.deferred = append(w.deferred, DeferredFrame{Frame: f, Direction: direction})
	}
	w.mu.Unlock()

	if !hold {
		w.Worker.QueueFrame(f, direction)
	}
}

// QueueFrames queues several frames in order, each through QueueFrame, so the
// ones a tool handler queues are held like any other.
//
// The embedded worker's StopWhenDone takes no context and cannot be told it is
// running inside a call: a handler that wants the pipeline to stop once its call
// is done queues an EndFrame here instead.
func (w *Worker) QueueFrames(ctx context.Context, fs []frames.Frame, dir ...processor.Direction) {
	for _, f := range fs {
		w.QueueFrame(ctx, f, dir...)
	}
}

// End brings the session to a close once the tool call asking for it is done.
//
// A tool that ends the session is still running when it asks, and ending the
// worker underneath it would leave the rest of that call to nobody. Deliver the
// call's result first, so what the model says about it is spoken before the
// session goes.
//
// finish is deprecated: see FinishCall. Only the first one is read.
func (w *Worker) End(ctx context.Context, reason string, finish ...FinishCall) {
	w.mu.Lock()
	w.closing = true
	w.mu.Unlock()
	if len(finish) > 0 {
		slog.WarnContext(ctx, "llmworker: passing a FinishCall to End is deprecated and will be "+
			"removed in 2.0.0; call params.Result before End instead", "worker", w.Name())
		w.finishFunctionCall(ctx, finish[0])
	}
	w.afterToolCalls(ctx, func(ctx context.Context) { w.Worker.End(ctx, reason) })
}

// ActivateWorker hands over to another worker once the tool call asking for it
// is done, for the reason End waits.
//
// finish is deprecated: see FinishCall. Only the first one is read.
func (w *Worker) ActivateWorker(
	ctx context.Context, name string, opts workers.ActivateOptions, finish ...FinishCall,
) {
	if len(finish) > 0 {
		slog.WarnContext(ctx, "llmworker: passing a FinishCall to ActivateWorker is deprecated and "+
			"will be removed in 2.0.0; call params.Result before ActivateWorker instead", "worker", w.Name())
		w.finishFunctionCall(ctx, finish[0])
	}
	w.afterToolCalls(ctx, func(ctx context.Context) { w.Worker.ActivateWorker(ctx, name, opts) })
}

// FinishCall settles the tool call asking End or ActivateWorker for something,
// before it is done.
//
// Deprecated: deliver the call's result with params.Result before calling End
// or ActivateWorker. FinishCall will be removed in 2.0.0.
type FinishCall struct {
	// Messages are appended to the conversation and answered at once, and the
	// output they produce is delivered before the call is settled.
	Messages []frames.Message
	// Result is the call's params.Result. It is called with no result, and
	// without the model answering it.
	Result llm.FunctionCallResultCallback
}

// finishFunctionCall settles a call the way FinishCall asks. Ending and handing
// over both drain the pipeline afterwards, so a settled call needs no further
// wait here.
func (w *Worker) finishFunctionCall(ctx context.Context, finish FinishCall) {
	if len(finish.Messages) > 0 {
		// Past the hold: this runs inside the call, where QueueFrame would hold
		// the append and the flush below would return before the output was
		// delivered.
		f := frames.NewLLMMessagesAppendFrame(finish.Messages)
		f.RunLLM = true
		w.Worker.QueueFrame(f)
		if err := w.Flush(ctx); err != nil {
			slog.WarnContext(ctx, "llmworker: settling the function call before its output was delivered",
				"worker", w.Name(), "err", err)
		}
	}
	if finish.Result == nil {
		return
	}
	runLLM := false
	if err := finish.Result(ctx, "", &frames.FunctionCallResultProperties{RunLLM: &runLLM}); err != nil {
		slog.WarnContext(ctx, "llmworker: settling the function call failed", "worker", w.Name(), "err", err)
	}
}

// ProcessDeferredToolFrames is called with the frames held during a run of tool
// calls, once the last of them has finished and just before the frames are
// queued, and returns the ones to queue. The default returns them as they are.
//
// A type embedding Worker defines its own to inspect, change, reorder or drop
// them, and binds itself (Bind) for the worker to call it.
func (w *Worker) ProcessDeferredToolFrames(_ context.Context, held []DeferredFrame) []DeferredFrame {
	return held
}

// deferredToolFrameProcessor is a worker that processes the frames held for its
// tool calls.
type deferredToolFrameProcessor interface {
	ProcessDeferredToolFrames(ctx context.Context, held []DeferredFrame) []DeferredFrame
}

// registerTools registers each tool on the service, wrapped so the worker knows
// when its handlers are running.
//
// A tool with no handler is advertised and not registered: something else
// answers it, and wrapping a handler that is not there would report calls this
// worker never ran.
func (w *Worker) registerTools() {
	for _, t := range w.tools {
		handler, ok := t.Handler.(llm.FunctionCallHandler)
		if !ok {
			if t.Handler != nil {
				slog.Warn("llmworker: a tool's handler is not a function-call handler, "+
					"so the tool is advertised without one", "tool", t.Name)
			}
			continue
		}
		// Nothing is reserved yet: an extension's tools are added once the
		// service is set up, after this.
		if err := w.llm.RegisterFunction(t.Name, w.track(handler), llm.ToolCallOptions(t)...); err != nil {
			slog.Error("llmworker: a tool's handler was not registered", "tool", t.Name, "error", err)
		}
	}
}

// toolBuilder is a worker that builds the toolset it advertises.
type toolBuilder interface {
	BuildTools() []frames.Tool
}

// toolBuilder is the worker this one is bound to, so that a type embedding it
// and building its own toolset is the one asked.
func (w *Worker) toolBuilder() toolBuilder {
	if b, ok := w.Self().(toolBuilder); ok {
		return b
	}
	return w
}

// BuildTools returns the tools the model is told about, each time the worker
// activates. The default is the worker's own tools, Config.Tools.
//
// A type embedding Worker defines its own to advertise more tools or different
// ones, and binds itself (Bind) for the worker to call it. A tool it adds
// carrying a handler is registered by the service as it is advertised, with the
// call options it carries, and dropped once it no longer is; the worker does not
// run that handler, so nothing it queues is held.
//
// The worker's own tools go out without their handlers. The worker registered
// them, and a tool advertised carrying a handler is one the service registers
// itself: finding the worker's registration already there, it would report it
// to the user as one to remove.
func (w *Worker) BuildTools() []frames.Tool {
	tools := make([]frames.Tool, len(w.tools))
	for i, t := range w.tools {
		if _, registered := t.Handler.(llm.FunctionCallHandler); registered {
			t.Handler = nil
		}
		tools[i] = t
	}
	return tools
}

// track wraps a handler so the worker knows a call of its own is running, and
// releases what was held for it once the last one finishes.
func (w *Worker) track(handler llm.FunctionCallHandler) llm.FunctionCallHandler {
	return func(ctx context.Context, params llm.FunctionCallParams) error {
		w.mu.Lock()
		w.inflight++
		w.mu.Unlock()

		// Released however the handler ends, a panic included: the LLM service
		// recovers a panicking handler, and a call left counted would hold the
		// worker's frames and handover back for good.
		defer w.finishCall(ctx)

		// The context carries the worker, so anything the handler passes it to
		// is recognized as part of the call. A handler that starts work without
		// it is outside the call as far as this is concerned, which is the same
		// answer as for work started on another worker.
		return handler(context.WithValue(ctx, inToolCallKey{}, w), params)
	}
}

// finishCall records that a call of this worker's ended, and once the last one
// has, releases what was held for them.
//
// The call's context is canceled when the call is (an interruption, its
// timeout), and what follows still has to happen in full: the flush waits for
// the result to be processed before releasing what was held, and an ending or
// a handover the call asked for drains the pipeline and reaches the bus.
func (w *Worker) finishCall(ctx context.Context) {
	ctx = context.WithoutCancel(ctx)
	w.mu.Lock()
	w.inflight--
	last := w.inflight <= 0
	if last {
		w.inflight = 0
	}
	closing := w.closing
	w.mu.Unlock()

	if !last {
		return
	}
	if !closing {
		w.flushDeferred(ctx)
	}
	w.runHandover(ctx)
}

// afterToolCalls runs what a tool asked for, once no call of this worker's is in
// flight. Outside a call there is nothing to wait for, so it runs now.
func (w *Worker) afterToolCalls(ctx context.Context, run func(context.Context)) {
	w.mu.Lock()
	waiting := w.inflight > 0
	if waiting {
		w.handover = run
	}
	w.mu.Unlock()

	if !waiting {
		run(ctx)
	}
}

// runHandover runs what a tool asked to happen after its call, if anything did.
func (w *Worker) runHandover(ctx context.Context) {
	w.mu.Lock()
	run := w.handover
	w.handover = nil
	w.mu.Unlock()
	if run != nil {
		run(ctx)
	}
}

// flushDeferred queues what was held, in the order it was queued.
//
// The pipeline is drained first, so the held frames go in behind the result the
// model was waiting for rather than ahead of it. With nothing held there is
// nothing to order and the round trip would buy nothing.
func (w *Worker) flushDeferred(ctx context.Context) {
	w.mu.Lock()
	held := w.deferred
	w.deferred = nil
	w.mu.Unlock()

	if len(held) == 0 {
		return
	}
	if err := w.Flush(ctx); err != nil {
		slog.WarnContext(ctx, "llmworker: the pipeline did not settle before releasing "+
			"what a tool queued, so it may land ahead of the call's result",
			"worker", w.Name(), "err", err)
	}
	hook, ok := w.Self().(deferredToolFrameProcessor)
	if !ok {
		hook = w
	}
	for _, d := range hook.ProcessDeferredToolFrames(ctx, held) {
		w.Worker.QueueFrame(d.Frame, d.Direction)
	}
}
