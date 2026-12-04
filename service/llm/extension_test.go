package llm_test

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/workers"
)

// How an LLM service runs its LLM extensions, with the service running in a
// pipeline. The tests of attaching and composing are in
// extension_internal_test.go.

// processedFrame is a frame an extension was handed, with its direction.
type processedFrame struct {
	frame frames.Frame
	dir   processor.Direction
}

// frameRecorder is an extension that records what it sees and does what it is
// told.
type frameRecorder struct {
	llm.BaseExtension
	order  int
	filter func(frames.Frame) []frames.Frame

	mu        sync.Mutex
	processed []processedFrame
	filtered  []frames.Frame
}

func (r *frameRecorder) Order() int { return r.order }

func (r *frameRecorder) ProcessFrame(_ context.Context, f frames.Frame, dir processor.Direction) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.processed = append(r.processed, processedFrame{f, dir})
	return nil
}

func (r *frameRecorder) FilterPushFrame(
	_ context.Context, f frames.Frame, _ processor.Direction,
) ([]frames.Frame, error) {
	r.mu.Lock()
	r.filtered = append(r.filtered, f)
	r.mu.Unlock()
	if r.filter != nil {
		return r.filter(f), nil
	}
	return []frames.Frame{f}, nil
}

func (r *frameRecorder) filteredFrames() []frames.Frame {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.filtered)
}

// alphaRecorder and betaRecorder are recorders of types of their own, for a
// service that holds several: one of each type.
type (
	alphaRecorder struct{ *frameRecorder }
	betaRecorder  struct{ *frameRecorder }
)

// appendSuffix is a filter that appends suffix to the text of every
// LLMTextFrame.
func appendSuffix(suffix string) func(frames.Frame) []frames.Frame {
	return func(f frames.Frame) []frames.Frame {
		if tf, ok := f.(*frames.LLMTextFrame); ok {
			return []frames.Frame{frames.NewLLMTextFrame(tf.Text + suffix)}
		}
		return []frames.Frame{f}
	}
}

// dropText is a filter that holds back every LLMTextFrame.
func dropText(f frames.Frame) []frames.Frame {
	if _, ok := f.(*frames.LLMTextFrame); ok {
		return nil
	}
	return []frames.Frame{f}
}

// llmTexts are the texts of the LLMTextFrames among fs, in order.
func llmTexts(fs []frames.Frame) []string {
	var out []string
	for _, f := range fs {
		if tf, ok := f.(*frames.LLMTextFrame); ok {
			out = append(out, tf.Text)
		}
	}
	return out
}

// passingGen stands in for a model that is never asked to generate.
type passingGen struct{}

func (passingGen) Generate(context.Context, *frames.LLMContext, llm.Emit) error { return nil }

// extendedService builds a service with the extensions attached.
func extendedService(t *testing.T, extensions ...llm.Extension) *llm.Base {
	t.Helper()
	svc := llm.New("FakeLLM", passingGen{})
	for _, extension := range extensions {
		if err := svc.AddExtension(extension); err != nil {
			t.Fatalf("AddExtension: %v", err)
		}
	}
	return svc
}

// runExtended runs p alone in a pipeline, sends it each frame in order (a
// time.Duration sleeps that long instead), lets it finish, and returns the
// frames that came out of it downstream and upstream, without the StartFrame,
// the EndFrame and the service's metadata.
func runExtended(t *testing.T, p processor.Processor, send ...any) (down, up []frames.Frame) {
	t.Helper()
	var mu sync.Mutex
	noRTVI := false
	task := pipeline.NewWorker(pipeline.New(p), pipeline.WorkerConfig{
		EnableRTVI:              &noRTVI,
		ReachedDownstreamFilter: pipeline.AnyFrame,
		ReachedUpstreamFilter:   pipeline.AnyFrame,
	})
	keep := func(f frames.Frame) bool {
		switch f.(type) {
		case *frames.StartFrame, *frames.EndFrame, *frames.LLMServiceMetadataFrame:
			return false
		}
		return true
	}
	event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
		if keep(f) {
			mu.Lock()
			down = append(down, f)
			mu.Unlock()
		}
	})
	event.On(&task.Registry, pipeline.EventFrameReachedUpstream, func(_ context.Context, f frames.Frame) {
		if keep(f) {
			mu.Lock()
			up = append(up, f)
			mu.Unlock()
		}
	})
	done := make(chan error, 1)
	go func() { done <- task.Run(context.Background(), workers.Params{}) }()
	for _, s := range send {
		switch v := s.(type) {
		case time.Duration:
			time.Sleep(v)
		case frames.Frame:
			task.QueueFrame(v)
		default:
			t.Fatalf("cannot send %T", s)
		}
	}
	task.StopWhenDone()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the pipeline did not finish")
	}
	mu.Lock()
	defer mu.Unlock()
	return slices.Clone(down), slices.Clone(up)
}

func TestExtensionsSeeEveryFrameTheServiceProcesses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		extension := &frameRecorder{}
		svc := extendedService(t, extension)

		runExtended(t, svc, frames.NewTextFrame("hi"))

		extension.mu.Lock()
		defer extension.mu.Unlock()
		var seen []string
		for _, p := range extension.processed {
			if p.dir != processor.Downstream {
				t.Errorf("%s was processed going %v, want downstream", p.frame.Name(), p.dir)
			}
			switch p.frame.(type) {
			case *frames.StartFrame:
				seen = append(seen, "start")
			case *frames.TextFrame:
				seen = append(seen, "text")
			case *frames.EndFrame:
				seen = append(seen, "end")
			}
		}
		if !slices.Equal(seen, []string{"start", "text", "end"}) {
			t.Errorf("processed %v, want [start text end]", seen)
		}
	})
}

func TestExtensionsFilterWhatTheServicePushesInOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		later := &betaRecorder{&frameRecorder{order: 1, filter: appendSuffix("-later")}}
		earlier := &alphaRecorder{&frameRecorder{order: 0, filter: appendSuffix("-earlier")}}
		// Attached in the other order: the order decides.
		svc := extendedService(t, later, earlier)

		down, _ := runExtended(t, svc, frames.NewLLMTextFrame("x"))

		if got := llmTexts(down); !slices.Equal(got, []string{"x-earlier-later"}) {
			t.Errorf("pushed %v, want [x-earlier-later]", got)
		}
	})
}

func TestFramesAnExtensionAddsContinueThroughTheOnesAfterIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		addOne := func(f frames.Frame) []frames.Frame {
			if _, ok := f.(*frames.LLMTextFrame); ok {
				return []frames.Frame{f, frames.NewLLMTextFrame("added")}
			}
			return []frames.Frame{f}
		}
		adder := &alphaRecorder{&frameRecorder{order: 0, filter: addOne}}
		after := &betaRecorder{&frameRecorder{order: 1}}
		svc := extendedService(t, adder, after)

		down, _ := runExtended(t, svc, frames.NewLLMTextFrame("x"))

		if got := llmTexts(after.filteredFrames()); !slices.Equal(got, []string{"x", "added"}) {
			t.Errorf("the extension after it filtered %v, want [x added]", got)
		}
		if got := llmTexts(down); !slices.Equal(got, []string{"x", "added"}) {
			t.Errorf("pushed %v, want [x added]", got)
		}
	})
}

// announcer pushes a frame of its own as it filters the text "first".
type announcer struct{ llm.BaseExtension }

func (a *announcer) FilterPushFrame(
	ctx context.Context, f frames.Frame, _ processor.Direction,
) ([]frames.Frame, error) {
	if tf, ok := f.(*frames.LLMTextFrame); ok && tf.Text == "first" {
		if err := a.PushFrame(ctx, frames.NewLLMTextFrame("announced"), processor.Downstream); err != nil {
			return nil, err
		}
	}
	return []frames.Frame{f}, nil
}

// A frame one extension adds goes through the rest and out before the next one.
func TestFramesGoOutInTheOrderTheExtensionsProduceThem(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		split := func(f frames.Frame) []frames.Frame {
			if _, ok := f.(*frames.LLMTextFrame); ok {
				return []frames.Frame{frames.NewLLMTextFrame("first"), frames.NewLLMTextFrame("second")}
			}
			return []frames.Frame{f}
		}
		svc := extendedService(t, &frameRecorder{filter: split}, &announcer{})

		down, _ := runExtended(t, svc, frames.NewLLMTextFrame("x"))

		if got := llmTexts(down); !slices.Equal(got, []string{"announced", "first", "second"}) {
			t.Errorf("pushed %v, want [announced first second]", got)
		}
	})
}

func TestAnExtensionCanHoldAFrameBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := extendedService(t, &frameRecorder{filter: dropText})

		down, _ := runExtended(t, svc, frames.NewLLMTextFrame("x"))

		if got := llmTexts(down); len(got) != 0 {
			t.Errorf("pushed %v, want nothing", got)
		}
	})
}

// speaker pushes and broadcasts frames of its own when it processes a
// TextFrame.
type speaker struct{ llm.BaseExtension }

func (s *speaker) Order() int { return 1 }

func (s *speaker) ProcessFrame(ctx context.Context, f frames.Frame, _ processor.Direction) error {
	if _, ok := f.(*frames.TextFrame); !ok {
		return nil
	}
	if err := s.PushFrame(ctx, frames.NewLLMTextFrame("spoken"), processor.Downstream); err != nil {
		return err
	}
	if err := s.PushFrame(ctx, frames.NewLLMTextFrame("up"), processor.Upstream); err != nil {
		return err
	}
	return s.BroadcastFrame(ctx, func() frames.Frame { return frames.NewUserTurnInferenceCompletedFrame() })
}

func countOfType[T frames.Frame](fs []frames.Frame) int {
	n := 0
	for _, f := range fs {
		if _, ok := f.(T); ok {
			n++
		}
	}
	return n
}

func TestWhatAnExtensionPushesPassesTheExtensionsOutsideIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// A filter that would drop the text, were it handed it.
		inside := &alphaRecorder{&frameRecorder{order: 0, filter: dropText}}
		outside := &betaRecorder{&frameRecorder{order: 2, filter: appendSuffix("-outside")}}
		svc := extendedService(t, inside, &speaker{}, outside)

		down, up := runExtended(t, svc, frames.NewTextFrame("hi"))

		if got := llmTexts(down); !slices.Equal(got, []string{"spoken-outside"}) {
			t.Errorf("pushed downstream %v, want [spoken-outside]", got)
		}
		if got := llmTexts(up); !slices.Equal(got, []string{"up-outside"}) {
			t.Errorf("pushed upstream %v, want [up-outside]", got)
		}
		if n := countOfType[*frames.UserTurnInferenceCompletedFrame](down); n != 1 {
			t.Errorf("broadcast downstream %d times, want once", n)
		}
		if n := countOfType[*frames.UserTurnInferenceCompletedFrame](up); n != 1 {
			t.Errorf("broadcast upstream %d times, want once", n)
		}
		if got := llmTexts(inside.filteredFrames()); len(got) != 0 {
			t.Errorf("the extension inside filtered %v, want none of the speaker's frames", got)
		}
		if got := llmTexts(outside.filteredFrames()); !slices.Equal(got, []string{"spoken", "up"}) {
			t.Errorf("the extension outside filtered %v, want [spoken up]", got)
		}
		if n := countOfType[*frames.UserTurnInferenceCompletedFrame](outside.filteredFrames()); n != 2 {
			t.Errorf("the extension outside filtered %d broadcast frames, want 2", n)
		}
		if n := countOfType[*frames.UserTurnInferenceCompletedFrame](inside.filteredFrames()); n != 0 {
			t.Errorf("the extension inside filtered %d broadcast frames, want none", n)
		}
	})
}

// responder answers a TextFrame with a frame of its own, and logs what it is
// handed.
type responder struct {
	llm.BaseExtension
	name  string
	order int
	log   *eventLog
}

// eventLog is a log shared by several extensions.
type eventLog struct {
	mu      sync.Mutex
	entries []string
}

func (l *eventLog) add(entry string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.entries = append(l.entries, entry)
}

func (r *responder) Order() int { return r.order }

func (r *responder) ProcessFrame(ctx context.Context, f frames.Frame, _ processor.Direction) error {
	if _, ok := f.(*frames.TextFrame); !ok {
		return nil
	}
	r.log.add(r.name + " processes")
	return r.PushFrame(ctx, frames.NewLLMTextFrame("from "+r.name), processor.Downstream)
}

func (r *responder) FilterPushFrame(_ context.Context, f frames.Frame, _ processor.Direction) ([]frames.Frame, error) {
	if tf, ok := f.(*frames.LLMTextFrame); ok {
		r.log.add(r.name + " filters " + tf.Text)
	}
	return []frames.Frame{f}, nil
}

type (
	responderA struct{ *responder }
	responderB struct{ *responder }
	responderC struct{ *responder }
)

// Each extension processes a frame before it filters any frame pushed in
// response.
func TestExtensionsProcessAFrameFromTheOutsideIn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := &eventLog{}
		svc := extendedService(t,
			&responderA{&responder{name: "A", order: 0, log: log}},
			&responderB{&responder{name: "B", order: 1, log: log}},
			&responderC{&responder{name: "C", order: 2, log: log}},
		)

		down, _ := runExtended(t, svc, frames.NewTextFrame("hi"))

		want := []string{
			"C processes",
			"B processes",
			"C filters from B",
			"A processes",
			"B filters from A",
			"C filters from A",
		}
		log.mu.Lock()
		defer log.mu.Unlock()
		if !slices.Equal(log.entries, want) {
			t.Errorf("log = %q, want %q", log.entries, want)
		}
		if got := llmTexts(down); !slices.Equal(got, []string{"from C", "from B", "from A"}) {
			t.Errorf("pushed %v, want [from C, from B, from A]", got)
		}
	})
}

// companion adds a built-in tool for every registered tool whose name starts
// with "go".
type companion struct {
	llm.BaseExtension
	handler llm.FunctionCallHandler
}

func (c *companion) BuiltinTools(registered map[string]llm.FunctionCallRegistryItem) []llm.ExtensionTool {
	async := false
	var tools []llm.ExtensionTool
	for name := range registered {
		if len(name) >= 2 && name[:2] == "go" {
			tools = append(tools, llm.ExtensionTool{
				Schema: frames.Tool{
					Name: "stop_" + name, Parameters: json.RawMessage(`{"type":"object"}`), Handler: c.handler,
				},
				CancelOnInterruption: &async,
			})
		}
	}
	return tools
}

// A tool an extension returns is built in; one it stops returning goes.
func TestAnExtensionsToolsAreAdvertisedAndWithdrawnWithTheRegistry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gen := &advertisingGen{}
		svc := llm.New("FakeLLM", gen)
		if err := svc.AddExtension(&companion{handler: noop}); err != nil {
			t.Fatal(err)
		}
		if err := svc.RegisterFunction("go_fetch", noop); err != nil {
			t.Fatal(err)
		}
		syncTools(svc)

		if got := advertised(gen); !slices.Equal(got, []string{"stop_go_fetch"}) {
			t.Fatalf("advertised %v, want [stop_go_fetch]", got)
		}
		if !svc.FunctionIsAsync("stop_go_fetch") {
			t.Error("the tool should run as an asynchronous one, as the extension asked")
		}
		// The name is reserved while the tool is built in.
		var replaced bool
		err := svc.RegisterFunction("stop_go_fetch", func(context.Context, llm.FunctionCallParams) error {
			replaced = true
			return nil
		})
		if !errors.Is(err, llm.ErrReservedToolName) {
			t.Errorf("registering over the built-in tool returned %v, want ErrReservedToolName", err)
		}
		if !svc.FunctionIsAsync("stop_go_fetch") || replaced {
			t.Error("registering over the built-in tool's name should be refused")
		}

		svc.UnregisterFunction("go_fetch")
		syncTools(svc)

		if got := advertised(gen); len(got) != 0 {
			t.Errorf("advertised %v, want nothing once the tool it follows goes", got)
		}
		if svc.HasFunction("stop_go_fetch") {
			t.Error("the withdrawn tool still has a handler")
		}
	})
}

// helperTool is an extension that adds a built-in tool named "helper".
type helperTool struct{ llm.BaseExtension }

func (*helperTool) BuiltinTools(map[string]llm.FunctionCallRegistryItem) []llm.ExtensionTool {
	return []llm.ExtensionTool{{Schema: frames.Tool{Name: "helper", Handler: llm.FunctionCallHandler(noop)}}}
}

func TestAUsersToolKeepsItsNameOverAnExtensions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gen := &advertisingGen{}
		svc := llm.New("FakeLLM", gen)
		if err := svc.AddExtension(&helperTool{}); err != nil {
			t.Fatal(err)
		}
		if err := svc.RegisterFunction("helper", noop, llm.WithCancelOnInterruption(false)); err != nil {
			t.Fatal(err)
		}
		syncTools(svc)

		if got := advertised(gen); len(got) != 0 {
			t.Errorf("advertised %v, want the application's tool left alone", got)
		}
		if !svc.FunctionIsAsync("helper") {
			t.Error("the application's own registration was replaced")
		}
	})
}

// announcing adds two built-in tools: one quiet, one whose calls are announced.
type announcing struct {
	llm.BaseExtension
	handler llm.FunctionCallHandler
}

func (a *announcing) BuiltinTools(map[string]llm.FunctionCallRegistryItem) []llm.ExtensionTool {
	tool := func(name string) frames.Tool {
		return frames.Tool{Name: name, Parameters: json.RawMessage(`{"type":"object"}`), Handler: a.handler}
	}
	return []llm.ExtensionTool{
		{Schema: tool("quiet")},
		{Schema: tool("announced"), AnnounceCallStart: true},
	}
}

// Either way the call is run, and the tool's name is reserved.
func TestAnExtensionToolsCallStartIsAnnouncedOnlyIfTheToolAsks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ran := make(chan string, 2)
		handler := func(ctx context.Context, p llm.FunctionCallParams) error {
			ran <- p.FunctionName
			return p.Result(ctx, "ok", nil)
		}
		gen := &scriptedGen{turns: [][]frames.ToolCall{{
			{ID: "quiet", Name: "quiet", Args: json.RawMessage(`{}`)},
			{ID: "announced", Name: "announced", Args: json.RawMessage(`{}`)},
		}}}
		svc := llm.New("FakeLLM", gen)
		if err := svc.AddExtension(&announcing{handler: handler}); err != nil {
			t.Fatal(err)
		}
		var mu sync.Mutex
		var notified []string
		svc.OnFunctionCallsStarted(func(_ context.Context, calls []frames.FunctionCallFromLLM) {
			mu.Lock()
			defer mu.Unlock()
			for _, c := range calls {
				notified = append(notified, c.FunctionName)
			}
		})

		down, _ := runExtended(t, svc,
			frames.NewLLMContextFrame(toolConvo("anything")), 300*time.Millisecond)

		var started []string
		for _, f := range down {
			if fr, ok := f.(*frames.FunctionCallsStartedFrame); ok {
				for _, c := range fr.FunctionCalls {
					started = append(started, c.FunctionName)
				}
			}
		}
		if !slices.Equal(started, []string{"announced"}) {
			t.Errorf("FunctionCallsStartedFrame announced %v, want [announced]", started)
		}
		mu.Lock()
		if !slices.Equal(notified, []string{"announced"}) {
			t.Errorf("OnFunctionCallsStarted was told of %v, want [announced]", notified)
		}
		mu.Unlock()
		var run []string
		for range 2 {
			select {
			case name := <-ran:
				run = append(run, name)
			case <-time.After(time.Second):
				t.Fatal("a call never ran")
			}
		}
		slices.Sort(run)
		if !slices.Equal(run, []string{"announced", "quiet"}) {
			t.Errorf("ran %v, want both calls", run)
		}
		for _, name := range []string{"quiet", "announced"} {
			err := svc.RegisterFunction(name, noop, llm.WithCancelOnInterruption(false))
			if !errors.Is(err, llm.ErrReservedToolName) {
				t.Errorf("registering over the built-in %s returned %v, want ErrReservedToolName", name, err)
			}
			if svc.FunctionIsAsync(name) {
				t.Errorf("registering over the built-in %s was not refused", name)
			}
		}
	})
}

// labeled is an extension that contributes an instruction.
type labeled struct {
	llm.BaseExtension
	instruction string
}

func (l *labeled) SystemInstruction() string { return l.instruction }

type (
	firstLabel  struct{ *labeled }
	secondLabel struct{ *labeled }
)

func TestASettingsUpdateBuildsAndAddsExtensionsWhileRunning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first := &firstLabel{&labeled{instruction: "FIRST"}}
		svc := extendedService(t, first)

		var delta settings.LLM
		delta.Extensions = settings.Set(settings.Extensions{
			func() llm.Extension { return &secondLabel{&labeled{instruction: "SECOND"}} },
		})
		runExtended(t, svc, frames.NewLLMUpdateSettingsFrame(&delta))

		if _, ok := llm.GetExtension[*secondLabel](svc); !ok {
			t.Fatal("the update did not attach the extension it built")
		}
		if got, _ := llm.GetExtension[*firstLabel](svc); got != first {
			t.Error("the extension held before the update is gone")
		}
		if got := svc.SystemInstruction(); got != "FIRST\n\nSECOND" {
			t.Errorf("SystemInstruction() = %q, want FIRST then SECOND", got)
		}
	})
}

// startWatcher records, in order, the service syncing its tools with it and it
// processing a StartFrame.
type startWatcher struct {
	llm.BaseExtension
	mu     sync.Mutex
	events []string
}

func (w *startWatcher) BuiltinTools(map[string]llm.FunctionCallRegistryItem) []llm.ExtensionTool {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.events = append(w.events, "tools")
	return nil
}

func (w *startWatcher) ProcessFrame(_ context.Context, f frames.Frame, _ processor.Direction) error {
	if _, ok := f.(*frames.StartFrame); ok {
		w.mu.Lock()
		defer w.mu.Unlock()
		w.events = append(w.events, "start")
	}
	return nil
}

// The service starts before its extensions see the StartFrame: the tools it
// was configured with are synced, which asks every extension for its tools,
// by the time an extension processes the frame.
func TestTheServiceStartsBeforeItsExtensionsSeeTheStartFrame(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		watcher := &startWatcher{}
		runExtended(t, extendedService(t, watcher))

		watcher.mu.Lock()
		defer watcher.mu.Unlock()
		at := slices.Index(watcher.events, "start")
		if at < 1 || watcher.events[at-1] != "tools" || slices.Contains(watcher.events[at:], "tools") {
			t.Errorf("events = %v, want the start's tool sync right before the StartFrame and none after", watcher.events)
		}
	})
}

// The turn-completion settings are gone, so an update naming one as plain data
// leaves the turn-completion extension attached as it was.
func TestAPlainDataTurnCompletionSettingLeavesTheExtensionAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		extension := llm.NewTurnCompletionExtension(llm.UserTurnCompletionConfig{})
		svc := extendedService(t, extension)

		f := frames.NewLLMUpdateSettingsFrame(nil)
		f.Settings = map[string]any{"filter_incomplete_user_turns": true}
		runExtended(t, svc, f)

		if got, ok := llm.GetExtension[*llm.TurnCompletionExtension](svc); !ok || got != extension {
			t.Error("the update detached the turn-completion extension")
		}
	})
}

// An extension attached while running is handed the latest metadata frame of
// each kind, in the order each kind was first seen: a later frame of a kind
// replaces the earlier one and keeps its place.
func TestAnExtensionAttachedLaterGetsTheMetadataInTheOrderItCame(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := extendedService(t)
		late := &frameRecorder{}
		var delta settings.LLM
		delta.Extensions = settings.Set(settings.Extensions{late})
		latestTTS := frames.NewTTSMetadataFrame("tts-again")
		runExtended(t, svc,
			frames.NewTTSMetadataFrame("tts"),
			frames.NewSTTMetadataFrame("stt", time.Second),
			frames.NewServiceMetadataFrame("other"),
			frames.NewExpressionMetadataFrame("expression"),
			latestTTS,
			frames.NewLLMUpdateSettingsFrame(&delta),
		)

		late.mu.Lock()
		defer late.mu.Unlock()
		var got []string
		for _, p := range late.processed {
			md, ok := p.frame.(frames.ServiceMetadata)
			if !ok {
				continue
			}
			if _, own := md.(*frames.LLMServiceMetadataFrame); own {
				continue
			}
			got = append(got, md.Service())
		}
		if want := []string{"tts-again", "stt", "other", "expression"}; !slices.Equal(got, want) {
			t.Errorf("metadata replayed = %v, want %v", got, want)
		}
	})
}

// A tool handler that acts on the calls in flight, such as an extension's
// cancel tool, sees them in RunningFunctionCalls and cancels one by its
// tool_call_id with CancelFunctionCall, whatever it was registered with.
func TestRunningFunctionCallsAndCancelFunctionCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := llm.New("FakeToolLLM", cancelOnInterruptionGen{})
		running := make(chan struct{})
		canceled := make(chan struct{})
		if err := svc.RegisterFunction("get_weather", func(ctx context.Context, _ llm.FunctionCallParams) error {
			close(running)
			tasks.Await(func() { <-ctx.Done() })
			close(canceled)
			return nil
		}, llm.WithCancelOnInterruption(false), llm.WithCancellableByLLM(true)); err != nil {
			t.Fatal(err)
		}

		var mu sync.Mutex
		cancels := 0
		probe := newProbe(func(f frames.Frame) {
			if _, ok := f.(*frames.FunctionCallCancelFrame); ok {
				mu.Lock()
				cancels++
				mu.Unlock()
			}
		})
		task := pipeline.NewWorker(pipeline.New(svc, probe), pipeline.WorkerConfig{})
		runDone := make(chan error, 1)
		go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()
		task.QueueFrame(frames.NewLLMContextFrame(toolConvo("get_weather")))
		select {
		case <-running:
		case <-time.After(3 * time.Second):
			t.Fatal("the handler never ran")
		}

		calls := svc.RunningFunctionCalls()
		if len(calls) != 1 {
			t.Fatalf("running calls = %+v, want the one call", calls)
		}
		if call := calls[0]; call.FunctionName != "get_weather" || call.ToolCallID != "call_1" ||
			call.RegistryItem.CancelOnInterruption || !call.RegistryItem.CancellableByLLM {
			t.Errorf("running call = %+v, want get_weather/call_1, asynchronous and cancellable", call)
		}

		svc.CancelFunctionCall(context.Background(), "call_1", "test")
		select {
		case <-canceled:
		case <-time.After(3 * time.Second):
			t.Fatal("CancelFunctionCall did not cancel the call's context")
		}
		if calls := svc.RunningFunctionCalls(); len(calls) != 0 {
			t.Errorf("running calls = %+v after canceling, want none", calls)
		}
		time.Sleep(50 * time.Millisecond)
		task.StopWhenDone()
		<-runDone

		mu.Lock()
		defer mu.Unlock()
		if cancels == 0 {
			t.Error("the cancellation was never announced")
		}
	})
}

// functionCallsNamed is a call of each named function.
func functionCallsNamed(names ...string) []frames.FunctionCallFromLLM {
	calls := make([]frames.FunctionCallFromLLM, 0, len(names))
	for _, name := range names {
		calls = append(calls, frames.FunctionCallFromLLM{
			FunctionName: name, ToolCallID: name, Arguments: json.RawMessage(`{}`),
			Context: frames.NewLLMContext(""),
		})
	}
	return calls
}

// runRecorder records the names of the functions the service runs.
type runRecorder struct {
	mu  sync.Mutex
	ran []string
}

// register registers each named function with a handler that records its run.
func (r *runRecorder) register(t *testing.T, svc *llm.Base, names ...string) {
	t.Helper()
	for _, name := range names {
		if err := svc.RegisterFunction(name, func(ctx context.Context, p llm.FunctionCallParams) error {
			r.mu.Lock()
			r.ran = append(r.ran, p.FunctionName)
			r.mu.Unlock()
			return p.Result(ctx, "ok", nil)
		}); err != nil {
			t.Fatal(err)
		}
	}
}

// names are the functions run so far, sorted: calls run in parallel.
func (r *runRecorder) names() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Sorted(slices.Values(r.ran))
}

// runFunctionCallsOn sets the service up, has it run a call of each named
// function, waits for the calls to finish, and returns the names of the ones it
// ran, sorted.
func runFunctionCallsOn(t *testing.T, svc *llm.Base, names ...string) []string {
	t.Helper()
	rec := &runRecorder{}
	rec.register(t, svc, names...)
	ctx := context.Background()
	if err := svc.Setup(ctx, processor.Setup{}); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = svc.Cleanup(ctx) }()
	if err := svc.RunFunctionCalls(ctx, functionCallsNamed(names...)); err != nil {
		t.Fatal(err)
	}
	synctest.Wait()
	return rec.names()
}

func TestFunctionCallsRunAsGivenWhenNoExtensionFiltersThem(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := extendedService(t, &frameRecorder{})
		if got := runFunctionCallsOn(t, svc, "first", "second"); !slices.Equal(got, []string{"first", "second"}) {
			t.Errorf("ran %v, want [first second]", got)
		}
	})
}

// dropper drops every call of the function named "dropped".
type dropper struct{ llm.BaseExtension }

func (*dropper) FilterFunctionCalls(
	_ context.Context, calls []frames.FunctionCallFromLLM,
) ([]frames.FunctionCallFromLLM, error) {
	return slices.DeleteFunc(slices.Clone(calls), func(c frames.FunctionCallFromLLM) bool {
		return c.FunctionName == "dropped"
	}), nil
}

func TestAnExtensionCanDropAFunctionCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		got := runFunctionCallsOn(t, extendedService(t, &dropper{}), "kept", "dropped")
		if !slices.Equal(got, []string{"kept"}) {
			t.Errorf("ran %v, want [kept]", got)
		}
		if got := runFunctionCallsOn(t, extendedService(t, &dropper{}), "dropped"); len(got) != 0 {
			t.Errorf("ran %v, want nothing", got)
		}
	})
}

// callFilterLog records which extension saw which calls.
type callFilterLog struct {
	mu   sync.Mutex
	seen []string
}

func (l *callFilterLog) add(who string, calls []frames.FunctionCallFromLLM) {
	names := make([]string, 0, len(calls))
	for _, c := range calls {
		names = append(names, c.FunctionName)
	}
	l.mu.Lock()
	l.seen = append(l.seen, who+":"+strings.Join(names, ","))
	l.mu.Unlock()
}

func (l *callFilterLog) entries() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.seen)
}

// callFilter is an extension that logs the calls it filters and keeps the
// first keep of them; a negative keep keeps them all.
type callFilter struct {
	llm.BaseExtension
	name  string
	order int
	keep  int
	log   *callFilterLog
	// run, when set, has the extension run these calls of its own on a
	// TextFrame.
	run []string
}

func (c *callFilter) Order() int { return c.order }

func (c *callFilter) FilterFunctionCalls(
	_ context.Context, calls []frames.FunctionCallFromLLM,
) ([]frames.FunctionCallFromLLM, error) {
	c.log.add(c.name, calls)
	if c.keep < 0 || c.keep > len(calls) {
		return calls, nil
	}
	return calls[:c.keep], nil
}

func (c *callFilter) ProcessFrame(ctx context.Context, f frames.Frame, _ processor.Direction) error {
	if _, ok := f.(*frames.TextFrame); ok && len(c.run) > 0 {
		return c.RunFunctionCalls(ctx, functionCallsNamed(c.run...))
	}
	return nil
}

type (
	closerFilter  struct{ *callFilter }
	fartherFilter struct{ *callFilter }
)

func TestFunctionCallsGoThroughTheExtensionsClosestFirst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := &callFilterLog{}
		// Attached in the other order: the order decides.
		svc := extendedService(t,
			fartherFilter{&callFilter{name: "farther", order: 1, keep: -1, log: log}},
			closerFilter{&callFilter{name: "closer", order: 0, keep: 1, log: log}},
		)
		if got := runFunctionCallsOn(t, svc, "first", "second"); !slices.Equal(got, []string{"first"}) {
			t.Errorf("ran %v, want [first]", got)
		}
		if got := log.entries(); !slices.Equal(got, []string{"closer:first,second", "farther:first"}) {
			t.Errorf("filters saw %v, want the closer one first", got)
		}
	})
}

func TestAnExtensionCanRunFunctionCalls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		caller := &callFilter{name: "caller", keep: -1, log: &callFilterLog{}, run: []string{"from the extension"}}
		svc := extendedService(t, caller)
		rec := &runRecorder{}
		rec.register(t, svc, "from the extension")

		runExtended(t, svc, frames.NewTextFrame("hi"))

		if got := rec.names(); !slices.Equal(got, []string{"from the extension"}) {
			t.Errorf("ran %v, want [from the extension]", got)
		}
	})
}

type (
	insideFilter  struct{ *callFilter }
	callerFilter  struct{ *callFilter }
	outsideFilter struct{ *callFilter }
)

func TestFunctionCallsAnExtensionRunsPassTheExtensionsOutsideIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := &callFilterLog{}
		svc := extendedService(t,
			// A filter that would drop the calls, were it handed them.
			insideFilter{&callFilter{name: "inside", order: 0, keep: 0, log: log}},
			callerFilter{&callFilter{name: "caller", order: 1, keep: 0, log: log, run: []string{"first", "second"}}},
			outsideFilter{&callFilter{name: "outside", order: 2, keep: 1, log: log}},
		)
		rec := &runRecorder{}
		rec.register(t, svc, "first", "second")

		runExtended(t, svc, frames.NewTextFrame("hi"))

		if got := log.entries(); !slices.Equal(got, []string{"outside:first,second"}) {
			t.Errorf("filters saw %v, want only the outside one", got)
		}
		if got := rec.names(); !slices.Equal(got, []string{"first"}) {
			t.Errorf("ran %v, want [first]", got)
		}
	})
}

// queuer is a recorder that queues a TextFrame "queued" for the service when
// it processes a TextFrame "trigger".
type queuer struct{ *frameRecorder }

func (q queuer) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := q.frameRecorder.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	if tf, ok := f.(*frames.TextFrame); ok && tf.Text == "trigger" {
		return q.QueueFrame(ctx, frames.NewTextFrame("queued"), processor.Downstream)
	}
	return nil
}

// processedTexts are the texts of the plain TextFrames r processed.
func (r *frameRecorder) processedTexts() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for _, p := range r.processed {
		if tf, ok := p.frame.(*frames.TextFrame); ok {
			out = append(out, tf.Text)
		}
	}
	return out
}

// plainTexts are the texts of the plain TextFrames among fs, in order.
func plainTexts(fs []frames.Frame) []string {
	var out []string
	for _, f := range fs {
		if tf, ok := f.(*frames.TextFrame); ok {
			out = append(out, tf.Text)
		}
	}
	return out
}

func TestAFrameAnExtensionQueuesIsProcessedAsOneFromThePipeline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		inside := alphaRecorder{&frameRecorder{order: 0}}
		q := queuer{&frameRecorder{order: 1}}
		outside := betaRecorder{&frameRecorder{order: 2}}
		svc := extendedService(t, inside, q, outside)

		down, _ := runExtended(t, svc, frames.NewTextFrame("trigger"))

		// Every extension processes the queued frame, the one that queued it
		// included, and the service handles it: here, by pushing it on.
		for name, r := range map[string]*frameRecorder{
			"outside": outside.frameRecorder, "queuer": q.frameRecorder, "inside": inside.frameRecorder,
		} {
			if got := r.processedTexts(); !slices.Equal(got, []string{"trigger", "queued"}) {
				t.Errorf("%s processed %v, want [trigger queued]", name, got)
			}
		}
		if got := plainTexts(down); !slices.Equal(got, []string{"trigger", "queued"}) {
			t.Errorf("pushed %v, want [trigger queued]", got)
		}
	})
}

// slowGen is a model whose inference takes 300ms, then answers "answer".
type slowGen struct{}

func (slowGen) Generate(ctx context.Context, _ *frames.LLMContext, emit llm.Emit) error {
	if err := tasks.Sleep(ctx, 300*time.Millisecond); err != nil {
		return err
	}
	return emit("answer")
}

// cancelInferenceFrame asks the canceller to cancel the inference for its
// context frame.
type cancelInferenceFrame struct {
	frames.BaseSystemFrame
	contextFrame *frames.LLMContextFrame
}

func newCancelInferenceFrame(cf *frames.LLMContextFrame) *cancelInferenceFrame {
	return &cancelInferenceFrame{BaseSystemFrame: frames.NewBaseSystemFrame("CancelInferenceFrame"), contextFrame: cf}
}

// canceller cancels the inference a cancelInferenceFrame names.
type canceller struct{ llm.BaseExtension }

func (c *canceller) ProcessFrame(ctx context.Context, f frames.Frame, _ processor.Direction) error {
	if fr, ok := f.(*cancelInferenceFrame); ok {
		c.CancelInferenceInProgress(ctx, fr.contextFrame)
	}
	return nil
}

// countEnds counts the LLMFullResponseEndFrames among fs.
func countEnds(fs []frames.Frame) int {
	n := 0
	for _, f := range fs {
		if _, ok := f.(*frames.LLMFullResponseEndFrame); ok {
			n++
		}
	}
	return n
}

func TestAnExtensionCanCancelTheInferenceInProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := llm.New("FakeLLM", slowGen{})
		if err := svc.AddExtension(&canceller{}); err != nil {
			t.Fatal(err)
		}
		inProgress := frames.NewLLMContextFrame(frames.NewLLMContext(""))

		down, _ := runExtended(t, svc,
			inProgress,
			100*time.Millisecond,
			frames.NewTextFrame("queued behind the inference"),
			newCancelInferenceFrame(inProgress),
			400*time.Millisecond,
		)

		// The response ends without its answer, and the frame queued behind the
		// inference is processed.
		if got := llmTexts(down); len(got) != 0 {
			t.Errorf("answer texts = %v, want none", got)
		}
		if n := countEnds(down); n != 1 {
			t.Errorf("%d LLMFullResponseEndFrames, want 1", n)
		}
		if got := plainTexts(down); !slices.Equal(got, []string{"queued behind the inference"}) {
			t.Errorf("pushed %v, want the frame queued behind the inference", got)
		}
	})
}

func TestCancellingLeavesAnInferenceThatIsNotInProgressAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := llm.New("FakeLLM", slowGen{})
		if err := svc.AddExtension(&canceller{}); err != nil {
			t.Fatal(err)
		}
		queued := frames.NewLLMContextFrame(frames.NewLLMContext(""))

		down, _ := runExtended(t, svc,
			frames.NewLLMContextFrame(frames.NewLLMContext("")),
			100*time.Millisecond,
			queued,
			newCancelInferenceFrame(queued),
			800*time.Millisecond,
		)

		if got := llmTexts(down); !slices.Equal(got, []string{"answer", "answer"}) {
			t.Errorf("answer texts = %v, want [answer answer]", got)
		}
	})
}

// selfCanceller asks to cancel the inference from the inference's own output.
type selfCanceller struct {
	llm.BaseExtension
	mu           sync.Mutex
	contextFrame *frames.LLMContextFrame
}

func (s *selfCanceller) ProcessFrame(_ context.Context, f frames.Frame, _ processor.Direction) error {
	if cf, ok := f.(*frames.LLMContextFrame); ok {
		s.mu.Lock()
		s.contextFrame = cf
		s.mu.Unlock()
	}
	return nil
}

func (s *selfCanceller) FilterPushFrame(
	ctx context.Context, f frames.Frame, _ processor.Direction,
) ([]frames.Frame, error) {
	if _, ok := f.(*frames.LLMFullResponseStartFrame); ok {
		s.mu.Lock()
		cf := s.contextFrame
		s.mu.Unlock()
		s.CancelInferenceInProgress(ctx, cf)
	}
	return []frames.Frame{f}, nil
}

// errorLog captures what is logged at error level.
type errorLog struct {
	mu   sync.Mutex
	msgs []string
}

func (l *errorLog) Enabled(_ context.Context, level slog.Level) bool { return level >= slog.LevelError }

func (l *errorLog) Handle(_ context.Context, r slog.Record) error {
	var b strings.Builder
	b.WriteString(r.Message)
	r.Attrs(func(a slog.Attr) bool {
		b.WriteString(" " + a.String())
		return true
	})
	l.mu.Lock()
	l.msgs = append(l.msgs, b.String())
	l.mu.Unlock()
	return nil
}

func (l *errorLog) WithAttrs([]slog.Attr) slog.Handler { return l }
func (l *errorLog) WithGroup(string) slog.Handler      { return l }

func (l *errorLog) contains(s string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.ContainsFunc(l.msgs, func(m string) bool { return strings.Contains(m, s) })
}

func TestAnInferenceCancellingItselfIsRefused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := llm.New("FakeLLM", slowGen{})
		if err := svc.AddExtension(&selfCanceller{}); err != nil {
			t.Fatal(err)
		}
		errs := &errorLog{}
		prev := slog.Default()
		slog.SetDefault(slog.New(errs))
		defer slog.SetDefault(prev)

		down, _ := runExtended(t, svc,
			frames.NewLLMContextFrame(frames.NewLLMContext("")),
			frames.NewTextFrame("queued behind the inference"),
			500*time.Millisecond,
		)

		// The inference runs on, and what is queued behind it is processed once.
		if got := llmTexts(down); !slices.Equal(got, []string{"answer"}) {
			t.Errorf("answer texts = %v, want [answer]", got)
		}
		if got := plainTexts(down); !slices.Equal(got, []string{"queued behind the inference"}) {
			t.Errorf("pushed %v, want the frame queued behind the inference once", got)
		}
		if !errs.contains("can't be canceled from its own processing") {
			t.Error("no error was logged for the refused cancellation")
		}
	})
}
