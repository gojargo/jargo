package llmwithbackend

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/classifier"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/service/llm/adapter"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/tasks"
)

// streamingFrontend is a text frontend whose inference waits before its first
// output, then streams. Its output is two text chunks streaming apart, or a call
// to call with no text. It records whether an inference was canceled.
type streamingFrontend struct {
	*llm.Base
	adapter          adapter.Base
	firstOutputAfter time.Duration
	streaming        time.Duration
	call             string
	canceled         atomic.Bool
}

func newStreamingFrontend(firstOutputAfter, streaming time.Duration, call, system string) *streamingFrontend {
	f := &streamingFrontend{firstOutputAfter: firstOutputAfter, streaming: streaming, call: call}
	f.Base = llm.New("StreamingFrontend", f)
	if system == "" {
		system = "You are a voice assistant."
	}
	f.SetSystemInstruction(system)
	return f
}

func (f *streamingFrontend) LLMAdapter() llm.BuiltinToolHolder { return &f.adapter }

func (f *streamingFrontend) BackendRoleObjection(llm.BackendRole) string { return "" }

func (f *streamingFrontend) ServiceMetadataFrame() frames.ServiceMetadata {
	return frames.NewLLMServiceMetadataFrame(f.Name())
}

func (f *streamingFrontend) Generate(ctx context.Context, _ *frames.LLMContext, emit llm.Emit) error {
	return f.stream(ctx, emit, nil)
}

func (f *streamingFrontend) GenerateWithTools(ctx context.Context, _ *frames.LLMContext, sink llm.Sink) error {
	return f.stream(ctx, sink.Text, sink.Tool)
}

func (f *streamingFrontend) stream(
	ctx context.Context, text func(string) error, tool func(frames.ToolCall) error,
) error {
	if !f.sleep(ctx, f.firstOutputAfter) {
		return ctx.Err()
	}
	if f.call != "" && tool != nil {
		return tool(frames.ToolCall{ID: "model_call", Name: f.call, Args: json.RawMessage(`{}`)})
	}
	if err := text("Hello"); err != nil {
		return err
	}
	if !f.sleep(ctx, f.streaming) {
		return ctx.Err()
	}
	return text(" there")
}

// sleep waits for d, letting the session's other tasks run the way a provider
// waiting on the network does, and reports false, recording the cancellation,
// when ctx ends first.
func (f *streamingFrontend) sleep(ctx context.Context, d time.Duration) bool {
	if tasks.Sleep(ctx, d) != nil {
		f.canceled.Store(true)
		return false
	}
	return true
}

// scriptedClassifier answers after a while, "yes" for the user messages in yes.
// It records each state it was asked about.
type scriptedClassifier struct {
	*classifier.Base
	after time.Duration
	yes   []string
	fail  bool

	mu     sync.Mutex
	states []classifierState
}

func newScriptedClassifier(after time.Duration, fail bool, yes ...string) *scriptedClassifier {
	c := &scriptedClassifier{after: after, yes: yes, fail: fail}
	c.Base = classifier.NewBase("ScriptedClassifier", "", c)
	return c
}

func (c *scriptedClassifier) Model() string { return "scripted" }

func (c *scriptedClassifier) AskQuestions(
	ctx context.Context, state any, questions []classifier.Named[classifier.Question], _ []classifier.Input,
) (map[string]classifier.Result, *frames.LLMTokenUsage, error) {
	s, _ := state.(classifierState)
	c.mu.Lock()
	c.states = append(c.states, s)
	c.mu.Unlock()
	if err := tasks.Sleep(ctx, c.after); err != nil {
		return nil, nil, err
	}
	if c.fail {
		return nil, nil, fmt.Errorf("%w: unavailable", classifier.ErrClassifier)
	}
	probability := 0.05
	if last := s.Conversation[len(s.Conversation)-1].Text; slices.Contains(c.yes, last) {
		probability = 0.95
	}
	results := map[string]classifier.Result{}
	for _, q := range questions {
		results[q.Name] = classifier.YesNoResult{Probability: probability}
	}
	return results, nil, nil
}

func (c *scriptedClassifier) asked() []classifierState {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.states)
}

// recordingConnector is a connector whose delegate records each call instead of
// reaching a backend.
type recordingConnector struct {
	*BackendConnector
	mu        sync.Mutex
	delegated []string
}

func newRecordingConnector() *recordingConnector {
	r := &recordingConnector{}
	r.BackendConnector = NewBackendConnector(ConnectorConfig{
		BuildTools: func(c *BackendConnector) []frames.Tool {
			tools := c.BuildTools()
			tools[0].Handler = llm.FunctionCallHandler(func(ctx context.Context, p llm.FunctionCallParams) error {
				r.mu.Lock()
				r.delegated = append(r.delegated, p.ToolCallID)
				r.mu.Unlock()
				return p.Result(ctx, `{"status":"delegated"}`, runLLM(false))
			})
			return tools
		},
	})
	return r
}

func (r *recordingConnector) calls() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.delegated)
}

// earlyDelegations are the calls predictive delegation made, leaving out the
// model's own.
func (r *recordingConnector) earlyDelegations() []string {
	return slices.DeleteFunc(r.calls(), func(id string) bool { return id == "model_call" })
}

func userTurn(text string) *frames.LLMContextFrame {
	if text == "" {
		text = "Fix the flaky test."
	}
	return frames.NewLLMContextFrame(conversation(user(text)))
}

func withPredictiveDelegation(
	t *testing.T, frontend Frontend, c classifier.Classifier,
) (*LLMWithBackend, *recordingConnector) {
	t.Helper()
	connector := newRecordingConnector()
	pd, err := NewPredictiveDelegation(PredictiveDelegationConfig{Classifier: c})
	if err != nil {
		t.Fatal(err)
	}
	service, err := New(Config{
		Frontend: frontend, BackendName: "backend", Connector: connector.BackendConnector,
		PredictiveDelegation: pd,
	})
	if err != nil {
		t.Fatal(err)
	}
	return service, connector
}

func llmTexts(fs []frames.Frame) []string {
	var got []string
	for _, f := range fs {
		if tf, ok := f.(*frames.LLMTextFrame); ok {
			got = append(got, tf.Text)
		}
	}
	return got
}

const ms = time.Millisecond

func TestAYesBeforeTheFrontendsFirstOutputDelegatesTheTurnEarly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		frontend := newStreamingFrontend(400*ms, 0, "", "")
		service, connector := withPredictiveDelegation(t, frontend,
			newScriptedClassifier(50*ms, false, "Fix the flaky test."))

		down := runSteps(t, service,
			userTurn(""), frames.NewTextFrame("queued behind the inference"), 600*ms)

		if got := connector.earlyDelegations(); len(got) != 1 {
			t.Errorf("early delegations = %v, want one", got)
		}
		if !frontend.canceled.Load() {
			t.Error("the frontend's inference was not canceled")
		}
		if got := llmTexts(down); len(got) != 0 {
			t.Errorf("texts = %v, want none", got)
		}
		// What was queued behind the canceled inference is still processed.
		var queued []string
		for _, f := range down {
			if tf, ok := f.(*frames.TextFrame); ok {
				queued = append(queued, tf.Text)
			}
		}
		if !slices.Equal(queued, []string{"queued behind the inference"}) {
			t.Errorf("text frames = %v", queued)
		}
		// Downstream, the call belongs to the canceled inference's response, as a
		// model's own call would: announced inside it, and run from then on, so its
		// in-progress report may come after the end of the response.
		var shape []string
		for _, f := range down {
			switch f.(type) {
			case *frames.LLMFullResponseStartFrame:
				shape = append(shape, "start")
			case *frames.FunctionCallsStartedFrame:
				shape = append(shape, "started")
			case *frames.FunctionCallInProgressFrame:
				shape = append(shape, "in progress")
			case *frames.LLMFullResponseEndFrame:
				shape = append(shape, "end")
			}
		}
		if len(shape) != 4 || shape[0] != "start" || shape[1] != "started" ||
			!slices.Contains(shape[2:], "in progress") || !slices.Contains(shape[2:], "end") {
			t.Errorf("shape = %v, want start, started, then the end and the call in progress", shape)
		}
	})
}

func TestAYesAfterTheFrontendsFirstTextLeavesTheTurnToTheFrontend(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		frontend := newStreamingFrontend(50*ms, 300*ms, "", "")
		service, connector := withPredictiveDelegation(t, frontend,
			newScriptedClassifier(150*ms, false, "Fix the flaky test."))

		down := runSteps(t, service, userTurn(""), 500*ms)

		if got := connector.calls(); len(got) != 0 {
			t.Errorf("delegated %v, want nothing", got)
		}
		if got := llmTexts(down); !slices.Equal(got, []string{"Hello", " there"}) {
			t.Errorf("texts = %v", got)
		}
	})
}

func TestAYesAfterTheFrontendsOwnDelegateCallAddsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		frontend := newStreamingFrontend(50*ms, 0, DelegateToolName, "")
		service, connector := withPredictiveDelegation(t, frontend,
			newScriptedClassifier(150*ms, false, "Fix the flaky test."))

		runSteps(t, service, userTurn(""), 300*ms)

		if got := connector.calls(); !slices.Equal(got, []string{"model_call"}) {
			t.Errorf("delegated %v, want the model's own call only", got)
		}
	})
}

func TestANoLeavesTheTurnToTheFrontend(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		frontend := newStreamingFrontend(200*ms, 0, "", "")
		service, connector := withPredictiveDelegation(t, frontend, newScriptedClassifier(50*ms, false))

		down := runSteps(t, service, userTurn(""), 300*ms)

		if got := connector.calls(); len(got) != 0 {
			t.Errorf("delegated %v, want nothing", got)
		}
		if got := llmTexts(down); !slices.Equal(got, []string{"Hello", " there"}) {
			t.Errorf("texts = %v", got)
		}
	})
}

func TestAFailingClassifierLeavesTheTurnToTheFrontend(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		frontend := newStreamingFrontend(200*ms, 0, "", "")
		service, connector := withPredictiveDelegation(t, frontend, newScriptedClassifier(50*ms, true))

		down := runSteps(t, service, userTurn(""), 300*ms)

		if got := connector.calls(); len(got) != 0 {
			t.Errorf("delegated %v, want nothing", got)
		}
		if got := llmTexts(down); !slices.Equal(got, []string{"Hello", " there"}) {
			t.Errorf("texts = %v", got)
		}
	})
}

func TestAYesForATurnStillQueuedIsCarriedOutOnceItStarts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		frontend := newStreamingFrontend(300*ms, 0, "", "")
		service, connector := withPredictiveDelegation(t, frontend,
			newScriptedClassifier(50*ms, false, "Fix the flaky test."))

		down := runSteps(t, service, userTurn("Tell me a joke."), userTurn("Fix the flaky test."), 800*ms)

		// The earlier response ran to the end; the queued turn was delegated early
		// once its inference started.
		if got := llmTexts(down); !slices.Equal(got, []string{"Hello", " there"}) {
			t.Errorf("texts = %v", got)
		}
		if got := connector.earlyDelegations(); len(got) != 1 {
			t.Errorf("early delegations = %v, want one", got)
		}
		if !frontend.canceled.Load() {
			t.Error("the frontend's inference was not canceled")
		}
	})
}

func TestAnInterruptionLeavesTheTurnToTheFrontend(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		frontend := newStreamingFrontend(300*ms, 0, "", "")
		service, connector := withPredictiveDelegation(t, frontend,
			newScriptedClassifier(200*ms, false, "Fix the flaky test."))

		runSteps(t, service, userTurn(""), 100*ms, frames.NewInterruptionFrame(), 400*ms)

		if got := connector.calls(); len(got) != 0 {
			t.Errorf("delegated %v, want nothing", got)
		}
	})
}

func TestOnlyANewUserMessageIsRaced(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		frontend := newStreamingFrontend(0, 0, "", "")
		c := newScriptedClassifier(0, false)
		service, _ := withPredictiveDelegation(t, frontend, c)
		turn := userTurn("")
		developer := frames.NewLLMContextFrame(conversation(frames.Message{
			Role: frames.RoleDeveloper, Text: "Greet the user.",
		}))
		speculative := frames.NewLLMContextFrame(conversation(user("Fix the")))
		speculative.Speculation = true

		runSteps(t, service, developer, speculative, turn, 100*ms, turn, 100*ms)

		// The developer message and the speculative turn are not raced, and a turn
		// raced once is not raced again.
		if got := c.asked(); len(got) != 1 {
			t.Errorf("the classifier was asked %d times, want once", len(got))
		}
	})
}

func TestNoTurnIsRacedWhileTheFrontendFiltersIncompleteTurns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		frontend := newStreamingFrontend(0, 0, "", "")
		c := newScriptedClassifier(0, false)
		service, _ := withPredictiveDelegation(t, frontend, c)

		runSteps(t, service,
			frames.NewLLMUpdateSettingsFrame(&settings.LLM{Extensions: settings.Set(settings.Extensions{
				func() llm.Extension { return llm.NewTurnCompletionExtension(llm.UserTurnCompletionConfig{}) },
			})}),
			100*ms, userTurn(""), 100*ms)

		if got := c.asked(); len(got) != 0 {
			t.Errorf("the classifier was asked about %v, want nothing", got)
		}
	})
}

func TestTheClassifierSeesTheFrontendsInstructionAndTheLatestConversation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		frontend := newStreamingFrontend(0, 0, "", "You are Pip.")
		c := newScriptedClassifier(0, false)
		service, _ := withPredictiveDelegation(t, frontend, c)
		convo := conversation(user("Fix the flaky test."))
		convo.AddAssistantToolCall(frames.ToolCall{ID: "c1", Name: DelegateToolName, Args: json.RawMessage(`{}`)})
		convo.AddToolResult(frames.ToolResult{ID: "c1", Name: DelegateToolName, Content: `{"status": "delegated"}`})
		convo.AddMessage(frames.Message{
			Role: frames.RoleDeveloper, Text: "Backend: Fixed it.\n\n" + BackendMessageRelayInstruction,
		})
		convo.AddMessage(user("Thanks!"))

		runSteps(t, service, frames.NewLLMContextFrame(convo), 100*ms)

		states := c.asked()
		if len(states) != 1 {
			t.Fatalf("the classifier was asked %d times, want once", len(states))
		}
		// What the frontend's model reads: the app's instruction, then the pairing
		// instruction appended to it.
		if !strings.HasPrefix(states[0].Assistant, "You are Pip.\n\nTHE BACKEND:") {
			t.Errorf("assistant = %q", states[0].Assistant[:min(60, len(states[0].Assistant))])
		}
		got, err := json.Marshal(states[0].Conversation)
		if err != nil {
			t.Fatal(err)
		}
		want := `[{"speaker":"user","text":"Fix the flaky test."},` +
			`{"speaker":"assistant","action":"handed the request to the backend"},` +
			`{"speaker":"backend","text":"Backend: Fixed it."},` +
			`{"speaker":"user","text":"Thanks!"}]`
		if string(got) != want {
			t.Errorf("conversation = %s\nwant %s", got, want)
		}
	})
}

func TestTheClassifiersMetricsReachThePipeline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		frontend := newStreamingFrontend(0, 0, "", "")
		service, _ := withPredictiveDelegation(t, frontend, newScriptedClassifier(0, false))

		down := runSteps(t, service, userTurn(""), 100*ms)

		if !slices.ContainsFunc(down, func(f frames.Frame) bool {
			_, ok := f.(*frames.MetricsFrame)
			return ok
		}) {
			t.Error("no metrics frame reached the end of the pipeline")
		}
	})
}

func TestAnEarlyDelegationIsSettledLikeTheModelsOwn(t *testing.T) {
	for _, respond := range []bool{true, false} {
		t.Run(fmt.Sprint("respond_on_delegate=", respond), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				backend := weatherBackend(t, scriptedRun{text: ">> On it."})
				pd, err := NewPredictiveDelegation(PredictiveDelegationConfig{
					Classifier: newScriptedClassifier(50*ms, false, "Fix the flaky test."),
				})
				if err != nil {
					t.Fatal(err)
				}
				service, err := New(Config{
					Frontend:             newStreamingFrontend(time.Second, 0, "", ""),
					Backend:              backend,
					Connector:            NewBackendConnector(ConnectorConfig{RespondOnDelegate: &respond}),
					PredictiveDelegation: pd,
				})
				if err != nil {
					t.Fatal(err)
				}

				down := runSteps(t, service, userTurn(""), 1500*ms)

				var results []*frames.FunctionCallResultFrame
				for _, f := range down {
					if r, ok := f.(*frames.FunctionCallResultFrame); ok {
						results = append(results, r)
					}
				}
				if len(results) != 1 {
					t.Fatalf("results = %+v, want one", results)
				}
				var result struct {
					Status string `json:"status"`
				}
				if err := json.Unmarshal([]byte(results[0].Result), &result); err != nil || result.Status != "delegated" {
					t.Errorf("result = %s", results[0].Result)
				}
				props := results[0].Properties
				if props == nil || props.RunLLM == nil || *props.RunLLM != respond {
					t.Errorf("properties = %+v, want RunLLM %v", props, respond)
				}
			})
		})
	}
}

func TestPredictiveDelegationNeedsATextFrontend(t *testing.T) {
	for _, kind := range []frames.LLMServiceKind{frames.LLMServiceKindRealtime, frames.LLMServiceKindAudioInput} {
		t.Run(kind.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				frontend := newTextFrontend()
				frontend.kind = kind
				pd, err := NewPredictiveDelegation(PredictiveDelegationConfig{Classifier: newScriptedClassifier(0, false)})
				if err != nil {
					t.Fatal(err)
				}
				_, err = New(Config{
					Frontend: frontend, BackendName: "backend",
					Connector: NewBackendConnector(ConnectorConfig{
						RequestStrategy: NewExplicitBackendRequestStrategy(StrategyTexts{}),
					}),
					PredictiveDelegation: pd,
				})
				if !errors.Is(err, ErrPredictiveDelegationNeedsTextFrontend) ||
					!strings.Contains(err.Error(), "takes the user's turn as text") {
					t.Errorf("err = %v", err)
				}
			})
		})
	}
}

func TestPredictiveDelegationNeedsADelegateCallWithNoArguments(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pd, err := NewPredictiveDelegation(PredictiveDelegationConfig{Classifier: newScriptedClassifier(0, false)})
		if err != nil {
			t.Fatal(err)
		}
		_, err = New(Config{
			Frontend: newTextFrontend(), BackendName: "backend",
			Connector: NewBackendConnector(ConnectorConfig{
				RequestStrategy: NewExplicitBackendRequestStrategy(StrategyTexts{}),
			}),
			PredictiveDelegation: pd,
		})
		if !errors.Is(err, ErrPredictiveDelegationNeedsNoArguments) ||
			!strings.Contains(err.Error(), "ExplicitBackendRequestStrategy") {
			t.Errorf("err = %v", err)
		}
	})
}

// The race is an LLM extension on the frontend, the innermost one. The tests
// below hold it beside the frontend's other extensions.

// startEndSpeaker adds text of its own at the start and the end of the
// frontend's response.
type startEndSpeaker struct{ llm.BaseExtension }

func (s *startEndSpeaker) FilterPushFrame(
	ctx context.Context, f frames.Frame, _ processor.Direction,
) ([]frames.Frame, error) {
	switch f.(type) {
	case *frames.LLMFullResponseStartFrame:
		return []frames.Frame{f, frames.NewLLMTextFrame("at the start")}, nil
	case *frames.LLMFullResponseEndFrame:
		if err := s.PushFrame(ctx, frames.NewLLMTextFrame("at the end"), processor.Downstream); err != nil {
			return nil, err
		}
	}
	return []frames.Frame{f}, nil
}

func TestWhatAnotherExtensionAddsIsNoPartOfTheRace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		frontend := newStreamingFrontend(400*ms, 0, "", "")
		if err := frontend.AddExtension(&startEndSpeaker{}); err != nil {
			t.Fatal(err)
		}
		service, connector := withPredictiveDelegation(t, frontend,
			newScriptedClassifier(50*ms, false, "Fix the flaky test."))

		down := runSteps(t, service, userTurn(""), 600*ms)

		// The extension's text at the start is not the frontend's first output:
		// the turn is still delegated early. Its text at the end, after that, is
		// not dropped with the canceled inference's output.
		if got := connector.earlyDelegations(); len(got) != 1 {
			t.Errorf("early delegations = %v, want one", got)
		}
		if !frontend.canceled.Load() {
			t.Error("the frontend's inference was not canceled")
		}
		if got := llmTexts(down); !slices.Equal(got, []string{"at the start", "at the end"}) {
			t.Errorf("texts = %v, want [at the start at the end]", got)
		}
	})
}

// textHolder holds the response's text back until the response ends, as turn
// completion can. It sits at turn completion's order, which was the innermost
// before the race took that place.
type textHolder struct {
	llm.BaseExtension
	mu   sync.Mutex
	held []frames.Frame
}

// Order is turn completion's.
func (*textHolder) Order() int { return -1 }

func (h *textHolder) FilterPushFrame(
	_ context.Context, f frames.Frame, _ processor.Direction,
) ([]frames.Frame, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	switch f.(type) {
	case *frames.LLMTextFrame:
		h.held = append(h.held, f)
		return nil, nil
	case *frames.LLMFullResponseEndFrame:
		held := h.held
		h.held = nil
		return append(held, f), nil
	}
	return []frames.Frame{f}, nil
}

func TestTheRaceReadsTheFrontendsOutputBeforeAnExtensionHoldsItBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		frontend := newStreamingFrontend(50*ms, 300*ms, "", "")
		service, connector := withPredictiveDelegation(t, frontend,
			newScriptedClassifier(150*ms, false, "Fix the flaky test."))

		down := runSteps(t, service,
			// Attached once the frontend runs, as turn completion is, after the
			// race.
			frames.NewLLMUpdateSettingsFrame(&settings.LLM{Extensions: settings.Set(settings.Extensions{
				func() llm.Extension { return &textHolder{} },
			})}),
			100*ms, userTurn(""), 600*ms)

		// The frontend's first text decided the race, though none had left the
		// frontend when the classifier said "yes".
		if got := connector.calls(); len(got) != 0 {
			t.Errorf("delegated %v, want nothing", got)
		}
		if got := llmTexts(down); !slices.Equal(got, []string{"Hello", " there"}) {
			t.Errorf("texts = %v, want [Hello  there]", got)
		}
	})
}

func TestTheRaceStaysInnermostWhenTurnCompletionIsAttachedLater(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		frontend := newStreamingFrontend(0, 0, "", "")
		service, _ := withPredictiveDelegation(t, frontend, newScriptedClassifier(0, false))

		runSteps(t, service,
			frames.NewLLMUpdateSettingsFrame(&settings.LLM{Extensions: settings.Set(settings.Extensions{
				func() llm.Extension { return llm.NewTurnCompletionExtension(llm.UserTurnCompletionConfig{}) },
			})}),
			100*ms)

		extensions := frontend.Extensions()
		if len(extensions) < 2 {
			t.Fatalf("extensions = %T, want the race and turn completion at least", extensions)
		}
		if _, ok := extensions[0].(*PredictiveDelegationRaceLLMExtension); !ok {
			t.Errorf("innermost extension = %T, want the race", extensions[0])
		}
		if _, ok := extensions[1].(*llm.TurnCompletionExtension); !ok {
			t.Errorf("second extension = %T, want turn completion", extensions[1])
		}
	})
}

// scriptedReplyFrontend is a text frontend that answers each context with the
// next scripted reply. A reply is the chunks of text the model streams, between
// apart; a chunk that is a callChunk names a function to call instead.
type scriptedReplyFrontend struct {
	*llm.Base
	adapter adapter.Base
	between time.Duration

	mu      sync.Mutex
	replies [][]any
}

// callChunk is a chunk of a scripted reply that calls the function it names.
type callChunk string

func newScriptedReplyFrontend(between time.Duration, replies ...[]any) *scriptedReplyFrontend {
	f := &scriptedReplyFrontend{between: between, replies: replies}
	f.Base = llm.New("ScriptedReplyFrontend", f)
	f.SetSystemInstruction("You are a voice assistant.")
	return f
}

func (f *scriptedReplyFrontend) LLMAdapter() llm.BuiltinToolHolder { return &f.adapter }

func (f *scriptedReplyFrontend) BackendRoleObjection(llm.BackendRole) string { return "" }

func (f *scriptedReplyFrontend) ServiceMetadataFrame() frames.ServiceMetadata {
	return frames.NewLLMServiceMetadataFrame(f.Name())
}

func (f *scriptedReplyFrontend) Generate(ctx context.Context, _ *frames.LLMContext, emit llm.Emit) error {
	return f.reply(ctx, emit, nil)
}

func (f *scriptedReplyFrontend) GenerateWithTools(ctx context.Context, _ *frames.LLMContext, sink llm.Sink) error {
	return f.reply(ctx, sink.Text, sink.Tool)
}

func (f *scriptedReplyFrontend) reply(
	ctx context.Context, text func(string) error, tool func(frames.ToolCall) error,
) error {
	f.mu.Lock()
	reply := f.replies[0]
	f.replies = f.replies[1:]
	f.mu.Unlock()
	for _, chunk := range reply {
		if err := tasks.Sleep(ctx, f.between); err != nil {
			return err
		}
		if call, ok := chunk.(callChunk); ok {
			if tool == nil {
				continue
			}
			if err := tool(frames.ToolCall{ID: "model_call", Name: string(call), Args: json.RawMessage(`{}`)}); err != nil {
				return err
			}
			continue
		}
		s, _ := chunk.(string)
		if err := text(s); err != nil {
			return err
		}
	}
	return nil
}

// shape is what came out of a service, as each frame's type and what it says.
func shape(fs []frames.Frame) []string {
	out := make([]string, 0, len(fs))
	for _, f := range fs {
		v := reflect.Indirect(reflect.ValueOf(f))
		field := func(name string) any {
			if v.Kind() != reflect.Struct {
				return nil
			}
			if fv := v.FieldByName(name); fv.IsValid() {
				return fv.Interface()
			}
			return nil
		}
		out = append(out, fmt.Sprintf("%T %v %v %v %v",
			f, field("Text"), field("Marker"), field("Kind"), field("FunctionName")))
	}
	return out
}

// installTurnCompletion turns turn completion on in the frontend.
func installTurnCompletion() frames.Frame {
	return frames.NewLLMUpdateSettingsFrame(&settings.LLM{Extensions: settings.Set(settings.Extensions{
		func() llm.Extension { return llm.NewTurnCompletionExtension(llm.UserTurnCompletionConfig{}) },
	})})
}

// No turn is raced beside turn completion, and the race lets everything
// through.
func TestTurnCompletionIsTheSameWithTheRaceAttached(t *testing.T) {
	cases := []struct {
		name        string
		reply       []any
		interrupted bool
	}{
		{"complete", []any{frames.UserTurnCompleteMarker + " Hello", " there."}, false},
		{"incomplete", []any{frames.UserTurnIncompleteLongMarker}, false},
		{"no marker", []any{"Hello", " there."}, false},
		{"tool call", []any{frames.UserTurnCompleteMarker, callChunk(DelegateToolName)}, false},
		{"interrupted while held", []any{"Hello", " there.", " And more."}, true},
	}
	type outcome struct {
		down, upSystem, upRest, delegated []string
	}
	run := func(t *testing.T, reply []any, interrupted, predictiveDelegation bool) outcome {
		t.Helper()
		between := time.Duration(0)
		if interrupted {
			between = 100 * ms
		}
		connector := newRecordingConnector()
		cfg := Config{
			Frontend: newScriptedReplyFrontend(between, reply), BackendName: "backend",
			Connector: connector.BackendConnector,
		}
		if predictiveDelegation {
			pd, err := NewPredictiveDelegation(PredictiveDelegationConfig{
				Classifier: newScriptedClassifier(0, false, "Fix the flaky test."),
			})
			if err != nil {
				t.Fatal(err)
			}
			cfg.PredictiveDelegation = pd
		}
		service, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		steps := []any{installTurnCompletion(), 100 * ms, userTurn("")}
		if interrupted {
			steps = append(steps, 250*ms, frames.NewInterruptionFrame())
		}
		steps = append(steps, 300*ms)
		down, up := runStepsBothWays(t, service, steps...)
		// Upstream frames leave through predictive delegation's processor,
		// where a system frame overtakes the frames queued ahead of it: the
		// order holds within system frames and within the rest.
		var upSystem, upRest []frames.Frame
		for _, f := range up {
			if _, ok := f.(frames.SystemFrame); ok {
				upSystem = append(upSystem, f)
			} else {
				upRest = append(upRest, f)
			}
		}
		return outcome{shape(down), shape(upSystem), shape(upRest), connector.calls()}
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				withRace := run(t, c.reply, c.interrupted, true)
				alone := run(t, c.reply, c.interrupted, false)
				if !reflect.DeepEqual(withRace, alone) {
					t.Errorf("with the race:\n%+v\nalone:\n%+v", withRace, alone)
				}
				// The comparison is of a reply that came out, not of two empty
				// runs.
				if !slices.ContainsFunc(alone.down, func(s string) bool {
					return strings.HasPrefix(s, "*frames.LLMFullResponseEndFrame ")
				}) {
					t.Errorf("no response ended: %v", alone.down)
				}
			})
		})
	}
}

func TestTurnCompletionTurnedOnAfterAnEarlyDelegationIsLeftAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		frontend := newScriptedReplyFrontend(300*ms,
			[]any{"Hello", " there."},
			[]any{frames.UserTurnCompleteMarker + " You're", " welcome."})
		classifier := newScriptedClassifier(50*ms, false, "Fix the flaky test.", "Thanks.")
		service, connector := withPredictiveDelegation(t, frontend, classifier)

		down := runSteps(t, service,
			userTurn(""), 500*ms, installTurnCompletion(), 100*ms, userTurn("Thanks."), time.Second)

		// The first turn was delegated early, its reply dropped. The second,
		// with turn completion on, isn't raced, and its reply comes out without
		// its marker, as turn completion puts it.
		if got := connector.earlyDelegations(); len(got) != 1 {
			t.Errorf("early delegations = %v, want one", got)
		}
		if got := classifier.asked(); len(got) != 1 {
			t.Errorf("the classifier was asked %d times, want once", len(got))
		}
		if got := strings.TrimSpace(strings.Join(llmTexts(down), "")); got != "You're welcome." {
			t.Errorf("texts = %q, want \"You're welcome.\"", got)
		}
	})
}
