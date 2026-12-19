package realtime

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/provider/meta/realtime/protocol"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/workers/llmworker"
)

func noErrors(t *testing.T, p *peer, c *conversation) {
	t.Helper()
	p.with(func() {
		if len(p.errorsSent) > 0 {
			t.Errorf("peer errors: %v", p.errorsSent)
		}
	})
	if errs := c.errors(); len(errs) > 0 {
		t.Errorf("errors: %v", errs[0].Error)
	}
}

func TestFunctionsRunThroughResponsesDelegation(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var (
			mu    sync.Mutex
			calls []string
		)
		p := newPeer(peerOptions{})
		s := newService(t, p, Config{Settings: llmSettings("You are a weather bot.", "")})
		if err := s.RegisterFunction("get_weather", func(ctx context.Context, params llm.FunctionCallParams) error {
			mu.Lock()
			calls = append(calls, string(params.Arguments))
			mu.Unlock()
			return params.Result(ctx, `{"forecast": "sunny"}`, nil)
		}); err != nil {
			t.Fatal(err)
		}
		c := newConversation(t, s, openingContext(weatherTools()...))
		c.send(frames.NewLLMRunFrame())
		c.wait(func() bool { return c.replies() >= 1 })
		c.speakTurn()
		c.wait(func() bool { return strings.Contains(c.botText(), "The tool returned") && c.replies() >= 3 })
		c.close()

		if len(calls) != 1 || !sameJSON(json.RawMessage(calls[0]), `{"city": "test"}`) {
			t.Errorf("calls = %v", calls)
		}
		delegation := dig(p.handshake(0), "session", "delegation")
		if dig(delegation, "type") != "RESPONSES" || dig(delegation, "responses", "tools", 0, "name") != "get_weather" {
			t.Errorf("delegation = %v", jsonString(delegation))
		}
		outputs := p.events("delegation.item.create")
		if len(outputs) == 0 {
			t.Fatal("no delegation.item.create")
		}
		item := outputs[0]["item"]
		if dig(item, "type") != "function_call_output" {
			t.Errorf("item = %v", jsonString(item))
		}
		value, _ := dig(item, "output", "value").(string)
		if !sameJSON(json.RawMessage(value), `{"forecast": "sunny"}`) {
			t.Errorf("output = %q", value)
		}
		if len(p.events("delegation.response.create")) == 0 {
			t.Error("no delegation.response.create")
		}
		if !strings.Contains(c.botText(), peerBridge) {
			t.Errorf("bot text %q has no bridge", c.botText())
		}
		if !strings.Contains(c.botText(), `The tool returned {"forecast": "sunny"}.`) {
			t.Errorf("bot text = %q", c.botText())
		}
		// The conversation.delegation.created reporting the handoff runs no
		// function.
		var started []string
		for _, f := range framesOf[*frames.FunctionCallsStartedFrame](c.down) {
			for _, call := range f.FunctionCalls {
				started = append(started, call.FunctionName)
			}
		}
		if !slices.Equal(started, []string{"get_weather"}) {
			t.Errorf("started = %v", started)
		}
		noErrors(t, p, c)
	})
}

func TestParallelFunctionCallsAreAllAnsweredBeforeTheNextStep(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var (
			mu    sync.Mutex
			calls []string
		)
		p := newPeer(peerOptions{callsPerStep: 2})
		s := newService(t, p, Config{Settings: llmSettings("You are a weather bot.", "")})
		_ = s.RegisterFunction("get_weather", func(ctx context.Context, params llm.FunctionCallParams) error {
			mu.Lock()
			index := len(calls)
			calls = append(calls, params.ToolCallID)
			mu.Unlock()
			// The second call finishes well after the first.
			if err := tasks.Sleep(ctx, time.Duration(index)*200*time.Millisecond); err != nil {
				return err
			}
			return params.Result(ctx, "forecast "+string(rune('1'+index)), nil)
		})
		c := newConversation(t, s, openingContext(weatherTools()...))
		c.send(frames.NewLLMRunFrame())
		c.wait(func() bool { return c.replies() >= 1 })
		c.speakTurn()
		c.wait(func() bool { return strings.Contains(c.botText(), "The tool returned") && c.replies() >= 3 })
		c.close()

		if len(calls) != 2 {
			t.Errorf("calls = %v", calls)
		}
		if n := len(p.events("delegation.item.create")); n != 2 {
			t.Errorf("delegation.item.create = %d", n)
		}
		if n := len(p.events("delegation.response.create")); n != 1 {
			t.Errorf("delegation.response.create = %d", n)
		}
		p.with(func() {
			if p.placeholderOutputs != 0 {
				t.Errorf("placeholders = %d", p.placeholderOutputs)
			}
		})
		if !strings.Contains(c.botText(), "The tool returned forecast 1; forecast 2.") {
			t.Errorf("bot text = %q", c.botText())
		}
		noErrors(t, p, c)
	})
}

func TestTheNextStepWaitsUntilMuseHasAnnouncedEveryCall(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		// The first call is answered before the second is announced.
		p := newPeer(peerOptions{callsPerStep: 2, callSpacing: 200 * time.Millisecond})
		s := newService(t, p, Config{Settings: llmSettings("You are a weather bot.", "")})
		_ = s.RegisterFunction("get_weather", func(ctx context.Context, params llm.FunctionCallParams) error {
			return params.Result(ctx, "sunny", nil)
		})
		c := newConversation(t, s, openingContext(weatherTools()...))
		c.send(frames.NewLLMRunFrame())
		c.wait(func() bool { return c.replies() >= 1 })
		c.speakTurn()
		c.wait(func() bool { return strings.Contains(c.botText(), "The tool returned") && c.replies() >= 3 })
		c.close()

		if n := len(p.events("delegation.response.create")); n != 1 {
			t.Errorf("delegation.response.create = %d", n)
		}
		p.with(func() {
			if p.placeholderOutputs != 0 {
				t.Errorf("placeholders = %d", p.placeholderOutputs)
			}
		})
		if !strings.Contains(c.botText(), "The tool returned sunny; sunny.") {
			t.Errorf("bot text = %q", c.botText())
		}
		noErrors(t, p, c)
	})
}

func TestClientDelegationHandsTheBackendTheTranscriptAndRelaysItsAnswer(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var (
			mu        sync.Mutex
			delegated []string
		)
		backend := newFakeBackend()
		p := newPeer(peerOptions{})
		s := newService(t, p, Config{Delegation: &ClientDelegation{BackendName: "backend"}})
		event.On(s.Events(), EventDelegationCreated, func(
			_ context.Context, ev *protocol.ConversationDelegationCreatedEvent,
		) {
			mu.Lock()
			delegated = append(delegated, ev.DelegationID)
			mu.Unlock()
		})
		c := newConversation(t, s, openingContext(), backend)
		c.send(frames.NewLLMRunFrame())
		c.wait(func() bool { return c.replies() >= 1 })
		c.speakTurn()
		c.wait(func() bool { return len(backend.requestList()) > 0 })
		backend.send(
			output("Checking the forecast.", false),
			output("42 degrees and sunny.", true),
			llmworker.BackendIdle{},
		)
		c.wait(func() bool { return strings.Contains(c.botText(), "The tool returned 42 degrees and sunny.") })
		c.close()

		session := dig(p.handshake(0), "session")
		if !sameJSON(dig(session, "delegation"), `{"type": "CLIENT"}`) {
			t.Errorf("delegation = %v", jsonString(dig(session, "delegation")))
		}
		// With none set, the server's default delegation instructions apply.
		if has(session, "delegation_instructions") {
			t.Error("delegation_instructions sent")
		}
		if n := len(backend.attachmentList()); n != 1 {
			t.Errorf("attachments = %d", n)
		}
		requests := backend.requestList()
		if len(requests) != 1 {
			t.Fatalf("requests = %v", requests)
		}
		request := requests[0]
		if !strings.HasPrefix(request, "Voice conversation so far:\n") ||
			!strings.Contains(request, "ASSISTANT: "+greeting+"\n") || !strings.Contains(request, "USER: user turn 1 (") {
			t.Errorf("request = %q", request)
		}
		if len(delegated) != 1 {
			t.Fatalf("delegated = %v", delegated)
		}
		if got := p.items("delegation_output"); !slices.Equal(got, []string{"42 degrees and sunny."}) {
			t.Errorf("delegation outputs = %q", got)
		}
		// What the backend doesn't want heard goes as an instruction, with no
		// reply asked for.
		if !slices.Contains(p.items("developer"), "Checking the forecast.") {
			t.Errorf("instructions = %q", p.items("developer"))
		}
		for _, e := range p.events("conversation.item.create") {
			if item := e["item"]; dig(item, "role") == "delegation_output" && dig(item, "delegation_id") != delegated[0] {
				t.Errorf("item for delegation %v", dig(item, "delegation_id"))
			}
		}
		noErrors(t, p, c)
	})
}

func TestABackendWorkerRunsTheDelegationEndToEnd(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		backendContext := frames.NewLLMContext("")
		backendContext.SetTools([]frames.Tool{{
			Name: "get_weather", Description: "Get the weather.", Parameters: json.RawMessage(`{"type":"object"}`),
			Handler: llm.FunctionCallHandler(func(ctx context.Context, p llm.FunctionCallParams) error {
				return p.Result(ctx, `{"temp":62,"conditions":"rain"}`, nil)
			}),
		}})
		backend, err := llmworker.NewBackend(llmworker.BackendConfig{
			Name: "backend",
			LLM: newScriptedLLM(
				scriptedRun{calls: []frames.ToolCall{
					{ID: "call_1", Name: "get_weather", Args: json.RawMessage(`{"location":"Seattle"}`)},
				}},
				scriptedRun{text: ">> It's 62 and raining in Seattle."},
			),
			Context: backendContext,
		})
		if err != nil {
			t.Fatal(err)
		}
		p := newPeer(peerOptions{})
		s := newService(t, p, Config{Delegation: &ClientDelegation{Backend: backend}})
		c := newConversation(t, s, openingContext())
		c.send(frames.NewLLMRunFrame())
		c.wait(func() bool { return c.replies() >= 1 })
		c.speakTurn()
		c.wait(func() bool { return strings.Contains(c.botText(), "The tool returned It's 62 and raining in Seattle.") })
		c.close()

		if got := p.items("delegation_output"); !slices.Equal(got, []string{"It's 62 and raining in Seattle."}) {
			t.Errorf("delegation outputs = %q", got)
		}
		noErrors(t, p, c)
	})
}

// delegateOnce runs a conversation up to its first client delegation; the
// caller answers for the backend.
func delegateOnce(t *testing.T, p *peer, backend *fakeBackend, delegation ClientDelegation) *conversation {
	t.Helper()
	delegation.BackendName = "backend"
	s := newService(t, p, Config{Delegation: &delegation})
	c := newConversation(t, s, openingContext(), backend)
	c.send(frames.NewLLMRunFrame())
	c.wait(func() bool { return c.replies() >= 1 })
	c.speakTurn()
	c.wait(func() bool { return len(backend.requestList()) > 0 })
	return c
}

func TestADelegationThatProducedNothingSpokenStillAnswers(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		backend := newFakeBackend()
		p := newPeer(peerOptions{})
		c := delegateOnce(t, p, backend, ClientDelegation{})
		backend.send(output("Thinking.", false), llmworker.BackendIdle{})
		c.wait(func() bool { return strings.Contains(c.botText(), "finished without an answer") })
		c.close()

		want := []string{"The delegated work finished without an answer."}
		if got := p.items("delegation_output"); !slices.Equal(got, want) {
			t.Errorf("delegation outputs = %q", got)
		}
	})
}

func TestABackendErrorEndsTheDelegationWithASpokenNote(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		backend := newFakeBackend()
		p := newPeer(peerOptions{})
		c := delegateOnce(t, p, backend, ClientDelegation{})
		backend.send(llmworker.BackendError{Error: "the provider is down"})
		c.wait(func() bool { return strings.Contains(c.botText(), "could not be completed") })
		c.close()

		if got := p.items("delegation_output"); !slices.Equal(got, []string{"The delegated work could not be completed."}) {
			t.Errorf("delegation outputs = %q", got)
		}
		if !slices.ContainsFunc(c.errors(), func(e *frames.ErrorFrame) bool {
			return strings.Contains(e.Error, "the provider is down")
		}) {
			t.Errorf("errors = %v", c.errors())
		}
	})
}

func TestADelegationTheBackendTakesTooLongOnIsAbandoned(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		backend := newFakeBackend()
		p := newPeer(peerOptions{})
		c := delegateOnce(t, p, backend, ClientDelegation{Timeout: 300 * time.Millisecond})
		c.wait(func() bool { return strings.Contains(c.botText(), "could not be completed") })
		c.close()

		if got := p.items("delegation_output"); !slices.Equal(got, []string{"The delegated work could not be completed."}) {
			t.Errorf("delegation outputs = %q", got)
		}
		// Detaching stops the backend's work on it; the service attaches again
		// for the next one.
		attachments := backend.attachmentList()
		if len(attachments) < 2 || !attachments[0].detached.Load() {
			detached := len(attachments) > 0 && attachments[0].detached.Load()
			t.Errorf("attachments = %d, first detached %v", len(attachments), detached)
		}
	})
}

func TestALongBackendAnswerIsSplitIntoItemsMuseTakes(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		backend := newFakeBackend()
		sentence := "The forecast for the coming week is mild, with rain on and off. "
		answer := strings.Repeat(sentence, 80) // about 1,300 tokens
		p := newPeer(peerOptions{})
		c := delegateOnce(t, p, backend, ClientDelegation{})
		backend.send(output(answer, true), llmworker.BackendIdle{})
		c.wait(func() bool { return strings.Contains(c.botText(), "The tool returned") })
		c.close()

		outputs := p.items("delegation_output")
		if len(outputs) != 2 {
			t.Fatalf("outputs = %d", len(outputs))
		}
		if strings.Join(outputs, " ") != strings.TrimSpace(answer) {
			t.Error("the outputs do not join into the answer")
		}
		p.with(func() {
			if len(p.errorsSent) > 0 {
				t.Errorf("peer errors: %v", p.errorsSent)
			}
		})
	})
}

func TestDelegationsTakeTheBackendOneAtATime(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		backend := newFakeBackend()
		p := newPeer(peerOptions{delegationTurns: map[int]bool{1: true, 2: true}})
		c := delegateOnce(t, p, backend, ClientDelegation{})
		c.wait(func() bool { return c.replies() >= 2 }) // the bridge
		var (
			mu          sync.Mutex
			delegations []string
		)
		event.On(c.llm.Events(), EventDelegationCreated, func(
			_ context.Context, ev *protocol.ConversationDelegationCreatedEvent,
		) {
			mu.Lock()
			delegations = append(delegations, ev.DelegationID)
			mu.Unlock()
		})
		c.speakTurn()
		c.wait(func() bool {
			mu.Lock()
			defer mu.Unlock()
			return len(delegations) > 0
		})
		// The second waits until the backend has nothing left to do.
		if n := len(backend.requestList()); n != 1 {
			t.Fatalf("requests = %d", n)
		}
		backend.send(output("62 and raining.", true), llmworker.BackendIdle{})
		c.wait(func() bool { return len(backend.requestList()) == 2 })
		backend.send(output("Boston is 55.", true), llmworker.BackendIdle{})
		c.wait(func() bool { return strings.Contains(c.botText(), "The tool returned Boston is 55.") })
		c.close()

		second := backend.requestList()[1]
		if !strings.HasPrefix(second, "Voice conversation since the previous delegation:\n") ||
			!strings.Contains(second, "USER: user turn 2 (") || strings.Contains(second, "user turn 1") {
			t.Errorf("second request = %q", second)
		}
		if got := p.items("delegation_output"); !slices.Equal(got, []string{"62 and raining.", "Boston is 55."}) {
			t.Errorf("delegation outputs = %q", got)
		}
	})
}

// firstHandshake is the first handshake a service built with cfg sends for
// convo.
func firstHandshake(t *testing.T, convo *frames.LLMContext, cfg Config) map[string]any {
	t.Helper()
	p := newPeer(peerOptions{})
	if cfg.APIKey == "" {
		cfg.APIKey = "k"
	}
	s := newService(t, p, cfg)
	c := newConversation(t, s, convo, newFakeBackend())
	c.send(frames.NewLLMRunFrame())
	c.wait(func() bool { return p.handshakeCount() > 0 })
	c.close()
	return p.handshake(0)
}

func TestTheSessionDelegationFollowsTheDelegationGiven(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		session := func(tools []frames.Tool, delegation Delegation) any {
			convo := openingContext(tools...)
			s := llmSettings("You are a weather bot.", "")
			s.DelegationInstructions = settings.Set("Delegate weather.")
			return dig(firstHandshake(t, convo, Config{Settings: s, Delegation: delegation}), "session")
		}

		// Not given: Meta's backend for the context's functions, and none
		// without functions.
		s := session(weatherTools(), nil)
		if dig(s, "delegation", "type") != "RESPONSES" || has(dig(s, "delegation", "responses"), "model") ||
			dig(s, "delegation", "responses", "tools", 0, "name") != "get_weather" {
			t.Errorf("delegation = %v", jsonString(dig(s, "delegation")))
		}
		if dig(s, "delegation_instructions") != "Delegate weather." {
			t.Errorf("delegation_instructions = %v", dig(s, "delegation_instructions"))
		}
		if has(session(nil, nil), "delegation") {
			t.Error("a session with no functions delegates")
		}
		// Given, Responses delegation is configured even with no functions,
		// with what's set.
		off, three := false, 3
		s = session(nil, &ResponsesDelegation{
			Model:                 "muse-ember-1.1",
			Instructions:          "Answer weather questions.",
			ReasoningEffort:       "low",
			ParallelToolCalls:     &off,
			MaxToolCallsPerAnswer: &three,
		})
		if !sameJSON(dig(s, "delegation"), `{
			"type": "RESPONSES",
			"responses": {
				"model": "muse-ember-1.1",
				"instructions": "Answer weather questions.",
				"parallel_tool_calls": false,
				"max_tool_calls_per_answer": 3,
				"reasoning": {"effort": "low"}
			}
		}`) {
			t.Errorf("delegation = %v", jsonString(dig(s, "delegation")))
		}
		if dig(s, "delegation_instructions") != "Delegate weather." {
			t.Errorf("delegation_instructions = %v", dig(s, "delegation_instructions"))
		}
		// Client delegation sends the context's functions nowhere: the backend
		// has its own.
		s = session(weatherTools(), &ClientDelegation{BackendName: "backend"})
		if !sameJSON(dig(s, "delegation"), `{"type": "CLIENT"}`) {
			t.Errorf("delegation = %v", jsonString(dig(s, "delegation")))
		}
		if dig(s, "delegation_instructions") != "Delegate weather." {
			t.Errorf("delegation_instructions = %v", dig(s, "delegation_instructions"))
		}
		// The developer's instructions go as given.
		if dig(s, "instructions") != "You are a weather bot." {
			t.Errorf("instructions = %v", dig(s, "instructions"))
		}
	})
}

// The test replaces the default logger, so it does not run in parallel.
func TestWithDelegationOffTheFunctionsAreUnusedWithAWarning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := captureLogs(t)
		p := newPeer(peerOptions{})
		cfgSettings := &Settings{DelegationInstructions: settings.Set("Delegate weather.")}
		s := newService(t, p, Config{Delegation: NoDelegation{}, Settings: cfgSettings})
		c := newConversation(t, s, openingContext(weatherTools()...))
		c.send(frames.NewLLMRunFrame())
		c.wait(func() bool { return c.replies() >= 1 })
		// A new session warns no more.
		c.send(frames.NewLLMUpdateSettingsFrame(llmSettings("", "other")))
		c.wait(func() bool { return p.handshakeCount() == 2 })
		c.close()

		for i := range p.handshakeCount() {
			session := dig(p.handshake(i), "session")
			if has(session, "delegation") || has(session, "delegation_instructions") {
				t.Errorf("session %d = %v", i, jsonString(session))
			}
		}
		if n := len(logs.containing("the context's functions are unused")); n != 1 {
			t.Errorf("functions-unused warnings = %d", n)
		}
		if n := len(logs.containing("delegation_instructions is unused")); n != 1 {
			t.Errorf("delegation-instructions warnings = %d", n)
		}
	})
}

func TestWebSearchAddsTheBuiltInToolToResponsesDelegation(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		tools := func(convo *frames.LLMContext) any {
			h := firstHandshake(t, convo, Config{Delegation: &ResponsesDelegation{WebSearch: true}})
			return dig(h, "session", "delegation", "responses", "tools")
		}
		// With functions, the built-in tool goes after them.
		withFunctions := tools(openingContext(weatherTools()...))
		if dig(withFunctions, 0, "name") != "get_weather" || has(dig(withFunctions, 1), "name") ||
			!sameJSON(dig(withFunctions, 1), `{"type": "web_search"}`) {
			t.Errorf("tools = %v", jsonString(withFunctions))
		}
		// With none, it's the backend's only tool.
		if got := tools(openingContext()); !sameJSON(got, `[{"type": "web_search"}]`) {
			t.Errorf("tools = %v", jsonString(got))
		}
	})
}

func TestFunctionResultsGoToTheirDelegationAndStepItOnceAllAreIn(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		results := map[string]string{
			"c1": `{"t": 1}`, "c2": "done", "c3": "early", "c4": "late", "c5": "moot", "c6": "held", "c7": "next",
		}
		answer := map[string]*tasks.Event{}
		for id := range results {
			answer[id] = &tasks.Event{}
		}
		p := newPeer(peerOptions{})
		outputs := func() [][2]string {
			var out [][2]string
			for _, e := range p.events("delegation.item.create") {
				callID, _ := dig(e, "item", "call_id").(string)
				value, _ := dig(e, "item", "output", "value").(string)
				out = append(out, [2]string{callID, value})
			}
			return out
		}
		settle := func() { time.Sleep(100 * time.Millisecond) }

		s := newService(t, p, Config{})
		notFinal := false
		_ = s.RegisterFunction("f", func(ctx context.Context, params llm.FunctionCallParams) error {
			if params.ToolCallID == "c1" {
				if err := params.Result(ctx, `{"half": true}`,
					&frames.FunctionCallResultProperties{IsFinal: &notFinal}); err != nil {
					return err
				}
			}
			if !answer[params.ToolCallID].Wait(ctx, tasks.Current()) {
				return ctx.Err()
			}
			return params.Result(ctx, results[params.ToolCallID], nil)
		}, llm.WithCancelOnInterruption(false))
		c := newConversation(t, s, openingContext(weatherTools("f")...))
		c.send(frames.NewLLMRunFrame())
		c.wait(func() bool { return c.replies() >= 1 })

		// d1's step called c1 and c2; d2's is still announcing its calls.
		for _, call := range [][2]string{{"c1", "d1"}, {"c2", "d1"}, {"c3", "d2"}, {"c4", "d2"}} {
			p.callFunction(call[1], call[0], "f")
		}
		p.endStep("d1", "completed")
		settle()
		if got := outputs(); len(got) != 0 { // an intermediate result goes nowhere
			t.Fatalf("outputs = %v", got)
		}
		// Results are held until the step runs: live, Muse pairs them with
		// calls in the order they arrive, not by call_id.
		for _, id := range []string{"c1", "c3", "c2"} {
			answer[id].Set()
			settle()
		}
		// The next step also steps d2, which has a result in and is still
		// announcing calls.
		if got := outputs(); len(got) != 0 {
			t.Fatalf("outputs = %v", got)
		}
		p.endStep("d2", "completed")
		settle()
		if got := outputs(); len(got) != 0 {
			t.Fatalf("outputs = %v", got)
		}
		answer["c4"].Set()
		c.wait(func() bool { return len(p.events("delegation.response.create")) > 0 })
		// In the order Muse made the calls, whatever order the results came in.
		if got := outputs(); !slices.Equal(got, [][2]string{
			{"c1", `{"t": 1}`}, {"c2", "done"}, {"c3", "early"}, {"c4", "late"},
		}) {
			t.Fatalf("outputs = %v", got)
		}
		// The step names no delegation: the server matches the results to
		// their calls.
		if steps := p.events("delegation.response.create"); !sameJSON(steps, `[{"type": "delegation.response.create"}]`) {
			t.Errorf("steps = %v", jsonString(steps))
		}

		// A delegation that ends drops its open calls: their results have
		// nowhere to go.
		p.callFunction("d3", "c5", "f")
		p.endStep("d3", "superseded")
		answer["c5"].Set()
		settle()
		// So does a result held for a delegation that then ends.
		p.callFunction("d4", "c6", "f")
		answer["c6"].Set()
		settle()
		p.endStep("d4", "superseded")
		settle()
		if got := outputs(); len(got) != 4 {
			t.Fatalf("outputs = %v", got)
		}
		// The next step sends only its own result.
		p.callFunction("d5", "c7", "f")
		p.endStep("d5", "completed")
		answer["c7"].Set()
		c.wait(func() bool { return len(p.events("delegation.response.create")) == 2 })
		c.close()

		if got := outputs()[4:]; !slices.Equal(got, [][2]string{{"c7", "next"}}) {
			t.Errorf("outputs = %v", got)
		}
	})
}
