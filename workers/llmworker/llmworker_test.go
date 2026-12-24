package llmworker_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gojargo/jargo/bus"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/registry"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/workers"
	"github.com/gojargo/jargo/workers/llmworker"
	"go.opentelemetry.io/otel/attribute"
)

// What it guards is the holding: a tool handler runs while the model is still
// waiting for its result, so anything the handler queues has to land behind
// that result rather than ahead of it. Get it wrong and the turn is delivered
// out of order.
//
// The handlers are run through the ones the worker registered on the model,
// which is the same path a real call takes, and each handler queues with the
// context it was given, as a real one would.

//nolint:gochecknoglobals // sentinel error for the tests below
var errBoom = errors.New("boom")

// recordingLLM stands in for a model service, holding the tools registered on
// it so a test can run one the way a call would.
type recordingLLM struct {
	*processor.Base

	mu       sync.Mutex
	handlers map[string]llm.FunctionCallHandler
}

func newRecordingLLM() *recordingLLM {
	l := &recordingLLM{handlers: map[string]llm.FunctionCallHandler{}}
	l.Base = processor.New("RecordingLLM", l)
	return l
}

// ProcessFrame forwards everything. A real service consumes what it answers and
// pushes the rest; this one only has to let frames past so a test can see them
// at the far end.
func (l *recordingLLM) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := l.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	return l.PushFrame(ctx, f, dir)
}

func (l *recordingLLM) RegisterFunction(
	name string, h llm.FunctionCallHandler, _ ...llm.RegisterOption,
) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.handlers[name] = h
	return nil
}

func (l *recordingLLM) handler(t *testing.T, name string) llm.FunctionCallHandler {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	h, ok := l.handlers[name]
	if !ok {
		t.Fatalf("no tool registered as %q", name)
	}
	return h
}

func (l *recordingLLM) registered(name string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	_, ok := l.handlers[name]
	return ok
}

// sink records the conversation appends that reach the end of the pipeline,
// which is what shows whether a held frame was released and when.
type sink struct {
	*processor.Base
	mu sync.Mutex
	// got is the text of each conversation append that arrived.
	got []string
	// tools records that the model was told which tools it may call.
	tools bool
	// schema is the last toolset the model was told about.
	schema frames.ToolsSchema
	// ran is whether the last append asked the model to answer.
	ran *bool
	// last are the messages of the last append.
	last []frames.Message
}

func newSink() *sink {
	s := &sink{}
	s.Base = processor.New("Sink", s)
	return s
}

func (s *sink) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := s.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	switch fr := f.(type) {
	case *frames.LLMMessagesAppendFrame:
		if len(fr.Messages) > 0 {
			ran := fr.RunLLM
			s.mu.Lock()
			s.got = append(s.got, fr.Messages[0].Text)
			s.last = fr.Messages
			s.ran = &ran
			s.mu.Unlock()
		}
	case *frames.LLMSetToolsFrame:
		s.mu.Lock()
		s.tools = true
		s.schema = fr.Tools
		s.mu.Unlock()
	}
	return s.PushFrame(ctx, f, dir)
}

// sawTools reports whether the model was told which tools it may call.
func (s *sink) sawTools() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.tools
}

// toolset is the last toolset the model was told about.
func (s *sink) toolset() frames.ToolsSchema {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.schema
}

// lastAppended are the messages of the last append.
func (s *sink) lastAppended() []frames.Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.last
}

// lastAppendRan is whether the last append asked the model to answer.
func (s *sink) lastAppendRan() *bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ran
}

func (s *sink) appended() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.got...)
}

// harness is a running worker with a recording model behind it.
type harness struct {
	ctx    context.Context
	worker *llmworker.Worker
	llm    *recordingLLM
	sink   *sink
	bus    *busRecorder
}

// busRecorder collects what the worker put on the bus, which is where ending
// and handing over show up.
type busRecorder struct {
	mu  sync.Mutex
	got []bus.Message
}

func (r *busRecorder) Name() string { return "recorder" }

func (r *busRecorder) OnBusMessage(_ context.Context, m bus.Message) {
	r.mu.Lock()
	r.got = append(r.got, m)
	r.mu.Unlock()
}

// seen reports whether a message of the same type as sample reached the bus.
func (r *busRecorder) seen(sample bus.Message) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	want := reflect.TypeOf(sample)
	for _, m := range r.got {
		if reflect.TypeOf(m) == want {
			return true
		}
	}
	return false
}

// toolFunc is what a tool handler does before it waits to be let go. It is
// given the call's own context, which is what marks anything it queues as the
// call's.
type toolFunc func(ctx context.Context, h *harness)

// gatedTool builds a tool that runs fn and then blocks until gate is closed,
// which is how a test holds a call open while it looks at the worker.
func gatedTool(h **harness, name string, gate <-chan struct{}, fn toolFunc) frames.Tool {
	return frames.Tool{
		Name:       name,
		Parameters: json.RawMessage(`{"type":"object"}`),
		Handler: llm.FunctionCallHandler(func(ctx context.Context, _ llm.FunctionCallParams) error {
			if fn != nil {
				fn(ctx, *h)
			}
			tasks.Await(func() { <-gate })
			return nil
		}),
	}
}

// newHarness stands up a running worker. The tools are built against the
// harness pointer, so a handler can reach the worker that runs it.
func newHarness(t *testing.T, holder **harness, deferFrames *bool, build func(**harness) []frames.Tool) *harness {
	t.Helper()
	return newBoundHarness(t, holder, deferFrames, build, nil)
}

// newBoundHarness is newHarness calling bind with the worker before it runs,
// for a type built on the worker to bind itself.
func newBoundHarness(
	t *testing.T, holder **harness, deferFrames *bool, build func(**harness) []frames.Tool,
	bind func(*llmworker.Worker),
) *harness {
	t.Helper()
	ctx := t.Context()
	model := newRecordingLLM()
	sk := newSink()
	off, on := false, true

	var tools []frames.Tool
	if build != nil {
		tools = build(holder)
	}

	w := llmworker.New(llmworker.Config{
		Name:            "llm-worker",
		LLM:             model,
		Pipeline:        pipeline.New(model, sk),
		Tools:           tools,
		DeferToolFrames: deferFrames,
		Active:          &on,
		WorkerConfig: pipeline.WorkerConfig{
			EnableRTVI:         &off,
			EnableTurnTracking: &off,
			// Nothing here speaks, so the pipeline must not be cut off for
			// being quiet.
			IdleTimeout: -1,
		},
	})

	msgBus := bus.NewAsyncQueueBus()
	rec := &busRecorder{}
	msgBus.Subscribe(rec)
	if err := msgBus.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(msgBus.Stop)
	w.Attach(ctx, registry.New("test-runner"), msgBus.Bus, nil)
	if bind != nil {
		bind(w)
	}

	runDone := make(chan error, 1)
	go func() { runDone <- w.Run(ctx, workers.Params{}) }()
	t.Cleanup(func() {
		// There is no runner here to turn an end request into a stop, so the
		// worker is stopped directly.
		w.StopWhenDone()
		select {
		case <-runDone:
		case <-time.After(5 * time.Second):
			t.Error("the worker did not finish")
		}
	})

	h := &harness{ctx: ctx, worker: w, llm: model, sink: sk, bus: rec}
	if holder != nil {
		*holder = h
	}

	// The worker starts inactive and its pipeline only carries anything once it
	// is going. A probe through the pipeline is what shows it is.
	if err := w.OnActivated(ctx, nil); err != nil {
		t.Fatal(err)
	}
	h.waitForPipeline(t)
	return h
}

// waitForPipeline waits until a queued frame reaches the far end, then forgets
// it, so a test starts from an empty sink and a running pipeline.
func (h *harness) waitForPipeline(t *testing.T) {
	t.Helper()
	h.worker.QueueFrame(h.ctx, appendFrame("__ready__"))
	if !waitFor(3*time.Second, func() bool { return len(h.sink.appended()) > 0 }) {
		t.Fatal("the pipeline never carried anything")
	}
	h.sink.mu.Lock()
	h.sink.got = nil
	h.sink.mu.Unlock()
}

// run calls one of the worker's registered tools, the way the model would.
func (h *harness) run(t *testing.T, name string) error {
	t.Helper()
	return h.llm.handler(t, name)(h.ctx, llm.FunctionCallParams{
		FunctionName: name,
		ToolCallID:   "call-1",
		Arguments:    json.RawMessage(`{}`),
		Result: func(context.Context, string, *frames.FunctionCallResultProperties) error {
			return nil
		},
	})
}

// waitFor polls until cond holds.
func waitFor(timeout time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return cond()
}

// appendFrame is a conversation append carrying text.
func appendFrame(text string) *frames.LLMMessagesAppendFrame {
	return frames.NewLLMMessagesAppendFrame([]frames.Message{{Role: frames.RoleUser, Text: text}})
}

// TestToolCallActiveTracksTheCall checks ToolCallActive is false at first and
// true while a tool runs.
func TestToolCallActiveTracksTheCall(t *testing.T) {
	gate := make(chan struct{})
	var h *harness
	h = newHarness(t, &h, nil, func(hp **harness) []frames.Tool {
		return []frames.Tool{gatedTool(hp, "gated", gate, nil)}
	})

	if h.worker.ToolCallActive() {
		t.Error("a tool was reported running before any call")
	}

	done := make(chan struct{})
	go func() { defer close(done); _ = h.run(t, "gated") }()

	if !waitFor(3*time.Second, h.worker.ToolCallActive) {
		t.Fatal("the call was not reported as running")
	}
	close(gate)
	<-done
	if !waitFor(3*time.Second, func() bool { return !h.worker.ToolCallActive() }) {
		t.Error("the call was still reported as running after it finished")
	}
}

// TestFramesGoStraightThroughWhenNoToolIsRunning checks an idle worker
// delivers a queued frame at once.
func TestFramesGoStraightThroughWhenNoToolIsRunning(t *testing.T) {
	var h *harness
	h = newHarness(t, &h, nil, nil)

	h.worker.QueueFrame(h.ctx, appendFrame("hello"))

	if !waitFor(3*time.Second, func() bool { return len(h.sink.appended()) == 1 }) {
		t.Errorf("the pipeline saw %v, want the frame delivered at once", h.sink.appended())
	}
}

// TestAToolsOwnFrameIsHeld checks a frame the running tool queued is held.
func TestAToolsOwnFrameIsHeld(t *testing.T) {
	gate := make(chan struct{})
	var h *harness
	h = newHarness(t, &h, nil, func(hp **harness) []frames.Tool {
		return []frames.Tool{gatedTool(hp, "queueing", gate, func(ctx context.Context, h *harness) {
			h.worker.QueueFrame(ctx, appendFrame("held"))
		})}
	})

	done := make(chan struct{})
	go func() { defer close(done); _ = h.run(t, "queueing") }()
	waitFor(3*time.Second, h.worker.ToolCallActive)

	time.Sleep(300 * time.Millisecond)
	if got := h.sink.appended(); len(got) != 0 {
		t.Errorf("the pipeline saw %v while the call ran, want nothing", got)
	}

	close(gate)
	<-done
	if !waitFor(3*time.Second, func() bool { return len(h.sink.appended()) == 1 }) {
		t.Errorf("the pipeline saw %v after the call, want the held frame released",
			h.sink.appended())
	}
}

// TestTrafficFromElsewhereIsNotHeld checks frames from elsewhere are not held.
func TestTrafficFromElsewhereIsNotHeld(t *testing.T) {
	gate := make(chan struct{})
	var h *harness
	h = newHarness(t, &h, nil, func(hp **harness) []frames.Tool {
		return []frames.Tool{gatedTool(hp, "blocking", gate, nil)}
	})

	done := make(chan struct{})
	go func() { defer close(done); _ = h.run(t, "blocking") }()
	waitFor(3*time.Second, h.worker.ToolCallActive)

	// Queued with a context that was never inside the call.
	h.worker.QueueFrame(h.ctx, appendFrame("from elsewhere"))

	if !waitFor(3*time.Second, func() bool { return len(h.sink.appended()) == 1 }) {
		t.Errorf("the pipeline saw %v, want the outside frame delivered at once",
			h.sink.appended())
	}
	close(gate)
	<-done
}

// TestConcurrentToolsReleaseOnlyWhenTheLastFinishes checks held frames wait
// for every running tool.
func TestConcurrentToolsReleaseOnlyWhenTheLastFinishes(t *testing.T) {
	gateA, gateB := make(chan struct{}), make(chan struct{})
	var h *harness
	h = newHarness(t, &h, nil, func(hp **harness) []frames.Tool {
		return []frames.Tool{
			gatedTool(hp, "tool_a", gateA, func(ctx context.Context, h *harness) {
				h.worker.QueueFrame(ctx, appendFrame("held"))
			}),
			gatedTool(hp, "tool_b", gateB, nil),
		}
	})

	doneA, doneB := make(chan struct{}), make(chan struct{})
	go func() { defer close(doneA); _ = h.run(t, "tool_a") }()
	go func() { defer close(doneB); _ = h.run(t, "tool_b") }()
	waitFor(3*time.Second, func() bool { return h.worker.ToolCallActive() })
	time.Sleep(200 * time.Millisecond) // let both calls get under way

	close(gateA)
	<-doneA
	time.Sleep(300 * time.Millisecond)
	if got := h.sink.appended(); len(got) != 0 {
		t.Errorf("the pipeline saw %v with a call still running, want nothing", got)
	}

	close(gateB)
	<-doneB
	if !waitFor(3*time.Second, func() bool { return len(h.sink.appended()) == 1 }) {
		t.Errorf("the pipeline saw %v once every call finished, want the held frame",
			h.sink.appended())
	}
}

// TestHeldFramesAreReleasedInOrder checks held frames go out in order.
func TestHeldFramesAreReleasedInOrder(t *testing.T) {
	gate := make(chan struct{})
	var h *harness
	h = newHarness(t, &h, nil, func(hp **harness) []frames.Tool {
		return []frames.Tool{gatedTool(hp, "blocking", gate, func(ctx context.Context, h *harness) {
			h.worker.QueueFrame(ctx, appendFrame("first"))
			h.worker.QueueFrame(ctx, appendFrame("second"))
		})}
	})

	done := make(chan struct{})
	go func() { defer close(done); _ = h.run(t, "blocking") }()
	waitFor(3*time.Second, h.worker.ToolCallActive)

	close(gate)
	<-done

	if !waitFor(3*time.Second, func() bool { return len(h.sink.appended()) == 2 }) {
		t.Fatalf("the pipeline saw %v, want both held frames", h.sink.appended())
	}
	if got := h.sink.appended(); got[0] != "first" || got[1] != "second" {
		t.Errorf("released as %v, want them in the order they were queued", got)
	}
}

// TestAFailingToolStillReleasesWhatItHeld checks a tool that fails still
// releases the frames it held.
func TestAFailingToolStillReleasesWhatItHeld(t *testing.T) {
	var h *harness
	h = newHarness(t, &h, nil, func(hp **harness) []frames.Tool {
		return []frames.Tool{{
			Name:       "failing",
			Parameters: json.RawMessage(`{"type":"object"}`),
			Handler: llm.FunctionCallHandler(func(ctx context.Context, _ llm.FunctionCallParams) error {
				(*hp).worker.QueueFrame(ctx, appendFrame("recover"))
				return errBoom
			}),
		}}
	})

	if err := h.run(t, "failing"); !errors.Is(err, errBoom) {
		t.Fatalf("the failing tool returned %v, want its own error", err)
	}
	if !waitFor(3*time.Second, func() bool { return len(h.sink.appended()) == 1 }) {
		t.Errorf("the pipeline saw %v, want what it held released anyway", h.sink.appended())
	}
	if h.worker.ToolCallActive() {
		t.Error("a call was still reported running after the handler failed")
	}
}

// TestAToolWithoutAHandlerIsAdvertisedOnly checks a tool nothing here answers is
// advertised without being registered, rather than registered against a handler
// that is not there.
func TestAToolWithoutAHandlerIsAdvertisedOnly(t *testing.T) {
	var h *harness
	h = newHarness(t, &h, nil, func(**harness) []frames.Tool {
		return []frames.Tool{{Name: "elsewhere", Parameters: json.RawMessage(`{}`)}}
	})

	if h.llm.registered("elsewhere") {
		t.Error("a tool with no handler was registered on the model")
	}
	if tools := h.worker.BuildTools(); len(tools) != 1 || tools[0].Name != "elsewhere" {
		t.Errorf("tools = %+v, want the tool still advertised", tools)
	}
}

// TestHoldingCanBeTurnedOff checks the worker can be told not to hold, for a
// caller that wants a tool's frames delivered as they are queued.
func TestHoldingCanBeTurnedOff(t *testing.T) {
	gate := make(chan struct{})
	off := false
	var h *harness
	h = newHarness(t, &h, &off, func(hp **harness) []frames.Tool {
		return []frames.Tool{gatedTool(hp, "blocking", gate, func(ctx context.Context, h *harness) {
			h.worker.QueueFrame(ctx, appendFrame("straight through"))
		})}
	})

	done := make(chan struct{})
	go func() { defer close(done); _ = h.run(t, "blocking") }()

	if !waitFor(3*time.Second, func() bool { return len(h.sink.appended()) == 1 }) {
		t.Errorf("the pipeline saw %v, want the frame delivered without holding",
			h.sink.appended())
	}
	close(gate)
	<-done
}

// TestEndWaitsForTheCallThatAskedForIt checks the rule a tool that closes the
// session depends on: the worker is still running that call when it asks, and
// ending underneath it would leave the rest of the call to nobody.
func TestEndWaitsForTheCallThatAskedForIt(t *testing.T) {
	gate := make(chan struct{})
	var h *harness
	h = newHarness(t, &h, nil, func(hp **harness) []frames.Tool {
		return []frames.Tool{gatedTool(hp, "closing", gate, func(ctx context.Context, h *harness) {
			h.worker.End(ctx, "the tool asked")
		})}
	})

	done := make(chan struct{})
	go func() { defer close(done); _ = h.run(t, "closing") }()
	waitFor(3*time.Second, h.worker.ToolCallActive)

	time.Sleep(300 * time.Millisecond)
	if h.bus.seen(&bus.EndMessage{}) {
		t.Error("the session ended while the call that asked for it was still running")
	}

	close(gate)
	<-done
	if !waitFor(3*time.Second, func() bool { return h.bus.seen(&bus.EndMessage{}) }) {
		t.Error("the session never ended once the call finished")
	}
}

// TestActivateWorkerWaitsForTheCallThatAskedForIt checks handing over waits for
// the same moment, for the same reason.
func TestActivateWorkerWaitsForTheCallThatAskedForIt(t *testing.T) {
	gate := make(chan struct{})
	var h *harness
	h = newHarness(t, &h, nil, func(hp **harness) []frames.Tool {
		return []frames.Tool{gatedTool(hp, "handing", gate, func(ctx context.Context, h *harness) {
			h.worker.ActivateWorker(ctx, "next", workers.ActivateOptions{})
		})}
	})

	done := make(chan struct{})
	go func() { defer close(done); _ = h.run(t, "handing") }()
	waitFor(3*time.Second, h.worker.ToolCallActive)

	time.Sleep(300 * time.Millisecond)
	if h.bus.seen(&bus.ActivateWorkerMessage{}) {
		t.Error("the handover happened while the call that asked for it was still running")
	}

	close(gate)
	<-done
	if !waitFor(3*time.Second, func() bool { return h.bus.seen(&bus.ActivateWorkerMessage{}) }) {
		t.Error("the handover never happened once the call finished")
	}
}

// TestEndOutsideACallHappensAtOnce checks there is nothing to wait for when no
// tool is running.
func TestEndOutsideACallHappensAtOnce(t *testing.T) {
	var h *harness
	h = newHarness(t, &h, nil, nil)

	h.worker.End(h.ctx, "nothing running")

	if !waitFor(3*time.Second, func() bool { return h.bus.seen(&bus.EndMessage{}) }) {
		t.Error("ending outside a call was held up")
	}
}

// TestActivationAdvertisesTheToolsAndTheMessages checks what a worker does when
// it is activated: it tells the model what it may call, and puts the messages
// the activation carried into the conversation.
func TestActivationAdvertisesTheToolsAndTheMessages(t *testing.T) {
	var h *harness
	h = newHarness(t, &h, nil, func(**harness) []frames.Tool {
		return []frames.Tool{{Name: "advertised", Parameters: json.RawMessage(`{}`)}}
	})

	if err := h.worker.OnActivated(h.ctx, llmworker.ActivationArgs{
		Messages: []frames.Message{{Role: frames.RoleUser, Text: "bonjour"}},
	}.ToMap()); err != nil {
		t.Fatal(err)
	}

	if !waitFor(3*time.Second, func() bool {
		return slices.Contains(h.sink.appended(), "bonjour")
	}) {
		t.Errorf("the pipeline saw %v, want the activation's message appended", h.sink.appended())
	}
	if !h.sink.sawTools() {
		t.Error("the model was never told which tools it may call")
	}
}

// TestActivationCanAppendWithoutAnswering checks a caller can put messages into
// the conversation without the model answering them.
func TestActivationCanAppendWithoutAnswering(t *testing.T) {
	var h *harness
	h = newHarness(t, &h, nil, nil)

	no := false
	if err := h.worker.OnActivated(h.ctx, llmworker.ActivationArgs{
		Messages: []frames.Message{{Role: frames.RoleUser, Text: "quietly"}},
		RunLLM:   &no,
	}.ToMap()); err != nil {
		t.Fatal(err)
	}

	if !waitFor(3*time.Second, func() bool { return h.sink.lastAppendRan() != nil }) {
		t.Fatal("the activation's message never arrived")
	}
	if ran := h.sink.lastAppendRan(); ran == nil || *ran {
		t.Error("the model was asked to answer, want the append left unanswered")
	}
}

// TestActivationArgsRoundTrip checks the arguments survive the shape they travel
// in on the bus, which is how one worker activates another.
func TestActivationArgsRoundTrip(t *testing.T) {
	no := false
	args := llmworker.ActivationArgs{
		Messages: []frames.Message{{Role: frames.RoleUser, Text: "hello"}},
		RunLLM:   &no,
	}

	got := llmworker.ActivationArgsFrom(args.ToMap())
	if len(got.Messages) != 1 || got.Messages[0].Text != "hello" {
		t.Errorf("messages = %+v, want the one that was set", got.Messages)
	}
	if got.RunLLM == nil || *got.RunLLM {
		t.Errorf("run_llm = %v, want false", got.RunLLM)
	}
}

// TestActivationOverTheBusReachesTheWorker checks a worker activated by another
// one, over the bus and under a runner, does what it does on activation. The
// base calls the hook through the worker it is bound to, so an LLM worker that
// did not bind itself would be activated without its tools or messages.
func TestActivationOverTheBusReachesTheWorker(t *testing.T) {
	ctx := t.Context()
	model := newRecordingLLM()
	sk := newSink()
	off := false
	w := llmworker.New(llmworker.Config{
		Name:     "llm-worker",
		LLM:      model,
		Pipeline: pipeline.New(model, sk),
		Tools:    []frames.Tool{{Name: "advertised", Parameters: json.RawMessage(`{}`)}},
		WorkerConfig: pipeline.WorkerConfig{
			EnableRTVI: &off, EnableTurnTracking: &off, IdleTimeout: -1,
		},
	})
	caller := workers.New(workers.Config{Name: "caller"}, nil)

	runner := workers.NewRunner(workers.RunnerConfig{HandleInterrupt: &off})
	runner.AddWorkers(ctx, w, caller)
	runDone := make(chan error, 1)
	go func() { runDone <- runner.Run(ctx, workers.RunOptions{}) }()
	t.Cleanup(func() {
		runner.Cancel(context.Background(), "")
		select {
		case <-runDone:
		case <-time.After(5 * time.Second):
			t.Error("the runner did not finish")
		}
	})

	// An activation that arrives before the worker has started is held until it
	// has, so there is no need to wait for it first.
	caller.ActivateWorker(ctx, "llm-worker", workers.ActivateOptions{Args: llmworker.ActivationArgs{
		Messages: []frames.Message{{Role: frames.RoleUser, Text: "bonjour"}},
	}})

	if !waitFor(3*time.Second, func() bool { return slices.Contains(sk.appended(), "bonjour") }) {
		t.Errorf("the pipeline saw %v, want the activation's message appended", sk.appended())
	}
	if !sk.sawTools() {
		t.Error("the model was never told which tools it may call")
	}
}

// idleTimeoutOf reads the idle timeout a worker's pipeline runs with.
func idleTimeoutOf(w *llmworker.Worker) time.Duration {
	cfg := reflect.ValueOf(w.Worker).Elem().FieldByName("cfg")
	return time.Duration(cfg.FieldByName("IdleTimeout").Int())
}

// TestAnLLMWorkerHasNoIdleTimeout checks an LLM worker built with no idle
// timeout of its own runs none: the frames that tell a pipeline it is busy never
// reach a worker waiting its turn or running a backend, so the pipeline default
// would cancel it, and the runner with it, partway through a call. One the
// caller asked for is kept.
func TestAnLLMWorkerHasNoIdleTimeout(t *testing.T) {
	w := llmworker.New(llmworker.Config{Name: "agent", LLM: newRecordingLLM()})
	if d := idleTimeoutOf(w); d > 0 {
		t.Errorf("idle timeout = %s, want none", d)
	}

	asked := llmworker.New(llmworker.Config{
		Name: "agent", LLM: newRecordingLLM(),
		WorkerConfig: pipeline.WorkerConfig{IdleTimeout: time.Minute},
	})
	if d := idleTimeoutOf(asked); d != time.Minute {
		t.Errorf("idle timeout = %s, want the minute asked for", d)
	}
}

// configOf reads the configuration a worker's pipeline runs with.
func configOf(w *llmworker.Worker) reflect.Value {
	return reflect.ValueOf(w.Worker).Elem().FieldByName("cfg")
}

// metricsOf reads whether a worker's pipeline reports metrics and usage.
func metricsOf(w *llmworker.Worker) (metrics, usage bool) {
	params := configOf(w).FieldByName("Params")
	return onUnlessOff(params.FieldByName("EnableMetrics")), onUnlessOff(params.FieldByName("EnableUsageMetrics"))
}

// onUnlessOff reads a *bool that defaults to true.
func onUnlessOff(v reflect.Value) bool { return v.IsNil() || v.Elem().Bool() }

// An LLM worker built with nothing said reports metrics and usage: a worker
// running a model is where the cost and the latency are.
func TestAnLLMWorkerReportsMetricsByDefault(t *testing.T) {
	w := llmworker.New(llmworker.Config{Name: "worker", LLM: newRecordingLLM()})
	if metrics, usage := metricsOf(w); !metrics || !usage {
		t.Errorf("metrics = %v, usage = %v, want both on", metrics, usage)
	}
}

// The pipeline worker's own settings reach the worker an LLM worker runs.
func TestAnLLMWorkerForwardsThePipelineWorkerSettings(t *testing.T) {
	attrs := []attribute.KeyValue{attribute.String("tenant", "acme")}
	w := llmworker.New(llmworker.Config{
		Name: "worker", LLM: newRecordingLLM(),
		WorkerConfig: pipeline.WorkerConfig{ConversationID: "conversation-1", AdditionalSpanAttributes: attrs},
	})
	cfg := configOf(w)
	if got := cfg.FieldByName("ConversationID").String(); got != "conversation-1" {
		t.Errorf("conversation id = %q, want conversation-1", got)
	}
	if got := cfg.FieldByName("AdditionalSpanAttributes").Len(); got != len(attrs) {
		t.Errorf("%d span attributes, want %d", got, len(attrs))
	}
}

// Settings the caller gives replace the defaults rather than joining them.
func TestTheCallersSettingsReplaceTheLLMWorkersDefaults(t *testing.T) {
	w := llmworker.New(llmworker.Config{
		Name: "worker", LLM: newRecordingLLM(),
		Params:       &pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
		WorkerConfig: pipeline.WorkerConfig{IdleTimeout: 30 * time.Second},
	})
	if metrics, usage := metricsOf(w); metrics || usage {
		t.Errorf("metrics = %v, usage = %v, want the caller's settings with both off", metrics, usage)
	}
	if d := idleTimeoutOf(w); d != 30*time.Second {
		t.Errorf("idle timeout = %s, want the 30s asked for", d)
	}
}

// A context worker passes the pipeline worker's settings on as well, and keeps
// the metrics on.
func TestAContextWorkerForwardsThePipelineWorkerSettings(t *testing.T) {
	c := llmworker.NewContext(llmworker.ContextConfig{
		Name: "worker", LLM: newRecordingLLM(),
		WorkerConfig: pipeline.WorkerConfig{ConversationID: "conversation-1", IdleTimeout: 30 * time.Second},
	})
	if got := configOf(c.Worker).FieldByName("ConversationID").String(); got != "conversation-1" {
		t.Errorf("conversation id = %q, want conversation-1", got)
	}
	if d := idleTimeoutOf(c.Worker); d != 30*time.Second {
		t.Errorf("idle timeout = %s, want the 30s asked for", d)
	}
	if metrics, _ := metricsOf(c.Worker); !metrics {
		t.Error("metrics are off, want them on")
	}
}

// A context worker hands the caller's parameters on as given.
func TestAContextWorkerTakesTheCallersParams(t *testing.T) {
	c := llmworker.NewContext(llmworker.ContextConfig{
		Name: "worker", LLM: newRecordingLLM(),
		Params: &pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
	})
	if metrics, usage := metricsOf(c.Worker); metrics || usage {
		t.Errorf("metrics = %v, usage = %v, want the caller's settings with both off", metrics, usage)
	}
}

// Only the worker running the tool holds what its handler queues. A handler can
// reach another worker, and that worker would never release a frame it held,
// having no call of its own to finish.
func TestAToolDoesNotHoldWhatItQueuesOnAnotherWorker(t *testing.T) {
	var other *harness
	other = newHarness(t, &other, nil, nil)

	gate := make(chan struct{})
	var h *harness
	h = newHarness(t, &h, nil, func(hp **harness) []frames.Tool {
		return []frames.Tool{gatedTool(hp, "reaching", gate, func(ctx context.Context, _ *harness) {
			other.worker.QueueFrame(ctx, appendFrame("for the other worker"))
		})}
	})

	done := make(chan struct{})
	go func() { defer close(done); _ = h.run(t, "reaching") }()
	waitFor(3*time.Second, h.worker.ToolCallActive)

	if !waitFor(3*time.Second, func() bool { return len(other.sink.appended()) == 1 }) {
		t.Errorf("the other worker's pipeline saw %v while the call ran, want the frame at once",
			other.sink.appended())
	}
	close(gate)
	<-done
}

// What a frame says survives the worker, a conversation append that asks for
// no answer among it.
func TestAFrameKeepsItsFlagsThroughTheWorker(t *testing.T) {
	gate := make(chan struct{})
	var h *harness
	h = newHarness(t, &h, nil, func(hp **harness) []frames.Tool {
		return []frames.Tool{gatedTool(hp, "blocking", gate, nil)}
	})

	done := make(chan struct{})
	go func() { defer close(done); _ = h.run(t, "blocking") }()
	waitFor(3*time.Second, h.worker.ToolCallActive)

	f := appendFrame("no inference")
	f.RunLLM = false
	h.worker.QueueFrame(h.ctx, f)

	close(gate)
	<-done
	if !waitFor(3*time.Second, func() bool { return len(h.sink.appended()) == 1 }) {
		t.Fatalf("the pipeline saw %v, want the frame", h.sink.appended())
	}
	if ran := h.sink.lastAppendRan(); ran == nil || *ran {
		t.Error("the frame asked the model to answer, want it not to")
	}
}

// filteringWorker is a worker that drops the held frames saying "drop" and
// releases the rest in reverse.
type filteringWorker struct {
	*llmworker.Worker
}

func (w *filteringWorker) ProcessDeferredToolFrames(
	_ context.Context, held []llmworker.DeferredFrame,
) []llmworker.DeferredFrame {
	var kept []llmworker.DeferredFrame
	for _, d := range slices.Backward(held) {
		if f, ok := d.Frame.(*frames.LLMMessagesAppendFrame); ok && f.Messages[0].Text == "drop" {
			continue
		}
		kept = append(kept, d)
	}
	return kept
}

// TestATypeBuiltOnTheWorkerProcessesWhatItsToolsHeld checks the held frames go
// through the ProcessDeferredToolFrames of the type the worker is bound to,
// which can drop and reorder them before they are released.
func TestATypeBuiltOnTheWorkerProcessesWhatItsToolsHeld(t *testing.T) {
	gate := make(chan struct{})
	outer := &filteringWorker{}
	var h *harness
	h = newBoundHarness(t, &h, nil, func(hp **harness) []frames.Tool {
		return []frames.Tool{gatedTool(hp, "blocking", gate, func(ctx context.Context, h *harness) {
			h.worker.QueueFrame(ctx, appendFrame("first"))
			h.worker.QueueFrame(ctx, appendFrame("drop"))
			h.worker.QueueFrame(ctx, appendFrame("second"))
		})}
	}, func(w *llmworker.Worker) {
		outer.Worker = w
		w.Bind(outer)
	})

	done := make(chan struct{})
	go func() { defer close(done); _ = h.run(t, "blocking") }()
	waitFor(3*time.Second, h.worker.ToolCallActive)
	close(gate)
	<-done

	if !waitFor(3*time.Second, func() bool { return len(h.sink.appended()) == 2 }) {
		t.Fatalf("the pipeline saw %v, want the two frames kept", h.sink.appended())
	}
	time.Sleep(100 * time.Millisecond)
	if got := h.sink.appended(); !slices.Equal(got, []string{"second", "first"}) {
		t.Errorf("released %v, want [second first] as the override returned them", got)
	}
}

// TestFramesAToolQueuesTogetherAreHeld checks frames a tool queues several at a
// time are held like the ones it queues one by one.
func TestFramesAToolQueuesTogetherAreHeld(t *testing.T) {
	gate := make(chan struct{})
	var h *harness
	h = newHarness(t, &h, nil, func(hp **harness) []frames.Tool {
		return []frames.Tool{gatedTool(hp, "queueing", gate, func(ctx context.Context, h *harness) {
			h.worker.QueueFrames(ctx, []frames.Frame{appendFrame("first"), appendFrame("second")})
		})}
	})

	done := make(chan struct{})
	go func() { defer close(done); _ = h.run(t, "queueing") }()
	waitFor(3*time.Second, h.worker.ToolCallActive)

	time.Sleep(300 * time.Millisecond)
	if got := h.sink.appended(); len(got) != 0 {
		t.Errorf("the pipeline saw %v while the call ran, want nothing", got)
	}

	close(gate)
	<-done
	if !waitFor(3*time.Second, func() bool { return len(h.sink.appended()) == 2 }) {
		t.Errorf("the pipeline saw %v after the call, want both held frames released",
			h.sink.appended())
	}
}

// runCanceled runs one of the worker's tools the way the model would, with the
// call canceled while the handler is still running, as an interruption or the
// call's timeout does.
func (h *harness) runCanceled(t *testing.T, name string, gate chan struct{}) {
	t.Helper()
	ctx, cancel := context.WithCancel(h.ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = h.llm.handler(t, name)(ctx, llm.FunctionCallParams{
			FunctionName: name,
			ToolCallID:   "call-1",
			Arguments:    json.RawMessage(`{}`),
			Result: func(context.Context, string, *frames.FunctionCallResultProperties) error {
				return nil
			},
		})
	}()
	waitFor(3*time.Second, h.worker.ToolCallActive)
	cancel()
	close(gate)
	<-done
}

// TestACanceledCallStillReleasesWhatItHeldInOrder checks a call canceled while
// it runs still waits for the pipeline to settle before releasing what it held,
// rather than giving up on the flush because the call's context is done.
func TestACanceledCallStillReleasesWhatItHeldInOrder(t *testing.T) {
	logs := captureWarnings(t)
	gate := make(chan struct{})
	var h *harness
	h = newHarness(t, &h, nil, func(hp **harness) []frames.Tool {
		return []frames.Tool{gatedTool(hp, "queueing", gate, func(ctx context.Context, h *harness) {
			h.worker.QueueFrame(ctx, appendFrame("held"))
		})}
	})

	h.runCanceled(t, "queueing", gate)

	if !waitFor(3*time.Second, func() bool { return len(h.sink.appended()) == 1 }) {
		t.Errorf("the pipeline saw %v, want the held frame released", h.sink.appended())
	}
	if strings.Contains(logs.String(), "did not settle") {
		t.Errorf("the flush gave up on the canceled call's context:\n%s", logs)
	}
}

// TestACanceledCallStillEndsTheSessionItAskedToEnd checks an ending a call asked
// for still drains the pipeline and reaches the bus when the call is canceled.
func TestACanceledCallStillEndsTheSessionItAskedToEnd(t *testing.T) {
	logs := captureWarnings(t)
	gate := make(chan struct{})
	var h *harness
	h = newHarness(t, &h, nil, func(hp **harness) []frames.Tool {
		return []frames.Tool{gatedTool(hp, "closing", gate, func(ctx context.Context, h *harness) {
			h.worker.End(ctx, "the tool asked")
		})}
	})

	h.runCanceled(t, "closing", gate)

	if !waitFor(3*time.Second, func() bool { return h.bus.seen(&bus.EndMessage{}) }) {
		t.Error("the session never ended once the canceled call finished")
	}
	if strings.Contains(logs.String(), "without draining") {
		t.Errorf("the ending gave up draining on the canceled call's context:\n%s", logs)
	}
}

// TestEndCanStillSettleTheCallAskingForIt checks the deprecated way of ending
// from a tool: the messages given are appended and answered while the call
// still runs, past the hold, and the call is settled with no result and
// without the model answering it.
func TestEndCanStillSettleTheCallAskingForIt(t *testing.T) {
	logs := captureWarnings(t)
	gate := make(chan struct{})
	var settled atomic.Pointer[frames.FunctionCallResultProperties]
	var h *harness
	h = newHarness(t, &h, nil, func(hp **harness) []frames.Tool {
		return []frames.Tool{gatedTool(hp, "closing", gate, func(ctx context.Context, h *harness) {
			h.worker.End(ctx, "the tool asked", llmworker.FinishCall{
				Messages: []frames.Message{{Role: frames.RoleDeveloper, Text: "say goodbye"}},
				Result: func(_ context.Context, result string, props *frames.FunctionCallResultProperties) error {
					if result == "" {
						settled.Store(props)
					}
					return nil
				},
			})
		})}
	})

	done := make(chan struct{})
	go func() { defer close(done); _ = h.run(t, "closing") }()
	waitFor(3*time.Second, h.worker.ToolCallActive)

	if !waitFor(3*time.Second, func() bool { return slices.Contains(h.sink.appended(), "say goodbye") }) {
		t.Errorf("the pipeline saw %v while the call ran, want the messages appended at once",
			h.sink.appended())
	}
	if ran := h.sink.lastAppendRan(); ran == nil || !*ran {
		t.Error("the messages were appended without the model answering them")
	}
	if !waitFor(3*time.Second, func() bool { return settled.Load() != nil }) {
		t.Fatal("the call was never settled")
	}
	if props := settled.Load(); props.RunLLM == nil || *props.RunLLM {
		t.Error("the call was settled with the model answering it")
	}
	if h.bus.seen(&bus.EndMessage{}) {
		t.Error("the session ended while the call that asked for it was still running")
	}
	if !strings.Contains(logs.String(), "deprecated") {
		t.Error("the deprecated call was not warned about")
	}

	close(gate)
	<-done
	if !waitFor(3*time.Second, func() bool { return h.bus.seen(&bus.EndMessage{}) }) {
		t.Error("the session never ended once the call finished")
	}
}

// TestActivateWorkerCanStillSettleTheCallAskingForIt checks the same deprecated
// settling on a handover.
func TestActivateWorkerCanStillSettleTheCallAskingForIt(t *testing.T) {
	gate := make(chan struct{})
	var settled atomic.Bool
	var h *harness
	h = newHarness(t, &h, nil, func(hp **harness) []frames.Tool {
		return []frames.Tool{gatedTool(hp, "handing", gate, func(ctx context.Context, h *harness) {
			h.worker.ActivateWorker(ctx, "next", workers.ActivateOptions{}, llmworker.FinishCall{
				Result: func(context.Context, string, *frames.FunctionCallResultProperties) error {
					settled.Store(true)
					return nil
				},
			})
		})}
	})

	done := make(chan struct{})
	go func() { defer close(done); _ = h.run(t, "handing") }()
	if !waitFor(3*time.Second, settled.Load) {
		t.Error("the call was never settled")
	}
	close(gate)
	<-done
	if !waitFor(3*time.Second, func() bool { return h.bus.seen(&bus.ActivateWorkerMessage{}) }) {
		t.Error("the handover never happened once the call finished")
	}
}
