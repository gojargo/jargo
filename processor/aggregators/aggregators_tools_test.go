package aggregators_test

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor/aggregators"
	"github.com/gojargo/jargo/workers"
)

// group is the batch identifier the LLM service stamps on every call it starts
// from one response.
const group = "g1"

// inProgress builds the frame that starts an ordinary tool call: one the model
// waits for, and that a barge-in cancels.
func inProgress(id, name string, args json.RawMessage) *frames.FunctionCallInProgressFrame {
	return frames.NewFunctionCallInProgressFrame(id, name, args, true, group)
}

// drainAssistant runs an assistant aggregator over the given frames, then stops.
func drainAssistant(t *testing.T, convo *frames.LLMContext, fs ...frames.Frame) {
	t.Helper()
	runAssistant(t, convo, func(task *pipeline.Worker) {
		for _, f := range fs {
			task.QueueFrame(f)
		}
	})
}

func TestAssistantAggregatorWritesToolTurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("system")
		calls := []frames.FunctionCallFromLLM{
			{ToolCallID: "c1", FunctionName: "get_weather", Arguments: json.RawMessage(`{"location":"Paris"}`)},
		}
		drainAssistant(t, convo,
			frames.NewLLMFullResponseStartFrame(),
			frames.NewFunctionCallsStartedFrame(calls),
			inProgress("c1", "get_weather", json.RawMessage(`{"location":"Paris"}`)),
			frames.NewFunctionCallResultFrame("c1", "get_weather", nil, "sunny"),
			frames.NewLLMTextFrame("It is sunny."),
			frames.NewLLMFullResponseEndFrame(),
		)

		msgs := convo.Messages()
		if len(msgs) != 3 {
			t.Fatalf("messages = %+v, want 3", msgs)
		}
		if msgs[0].Role != frames.RoleAssistant || len(msgs[0].ToolCalls) != 1 || msgs[0].ToolCalls[0].ID != "c1" {
			t.Fatalf("msg[0] = %+v, want assistant tool_use c1", msgs[0])
		}
		if msgs[1].Role != frames.RoleUser || len(msgs[1].ToolResults) != 1 || msgs[1].ToolResults[0].Content != "sunny" {
			t.Fatalf("msg[1] = %+v, want user tool_result sunny", msgs[1])
		}
		if msgs[2].Role != frames.RoleAssistant || msgs[2].Text != "It is sunny." {
			t.Fatalf("msg[2] = %+v, want assistant final text", msgs[2])
		}
	})
}

// A result naming another function than the call in progress under its id
// does not answer that call.
func TestAFunctionCallResultForAnotherFunctionIsIgnored(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("")
		drainAssistant(t, convo,
			inProgress("1", "verify_identity", json.RawMessage(`{}`)),
			frames.NewFunctionCallResultFrame("1", "get_location", json.RawMessage(`{}`), `{"verified": true}`),
			frames.NewFunctionCallResultFrame("1", "verify_identity", json.RawMessage(`{}`), `{"verified": false}`),
		)

		msgs := convo.Messages()
		last := msgs[len(msgs)-1]
		if len(last.ToolResults) != 1 || last.ToolResults[0].Content != `{"verified": false}` {
			t.Fatalf("last message = %+v, want the verify_identity result", last)
		}
	})
}

// TestAssistantAggregatorAnswersCallBeforeItReports checks the window that used
// to hold an invalid conversation: between the model requesting a tool and the
// tool reporting, the call must already have a message answering it, so an
// inference in that window sends the model a valid conversation.
func TestAssistantAggregatorAnswersCallBeforeItReports(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("system")
		calls := []frames.FunctionCallFromLLM{{ToolCallID: "c1", FunctionName: "get_weather"}}
		drainAssistant(t, convo,
			frames.NewLLMFullResponseStartFrame(),
			frames.NewFunctionCallsStartedFrame(calls),
			inProgress("c1", "get_weather", nil),
		)

		msgs := convo.Messages()
		if len(msgs) != 2 {
			t.Fatalf("messages = %+v, want the call and a placeholder answering it", msgs)
		}
		if len(msgs[0].ToolCalls) != 1 || msgs[0].ToolCalls[0].ID != "c1" {
			t.Fatalf("msg[0] = %+v, want assistant tool_use c1", msgs[0])
		}
		if len(msgs[1].ToolResults) != 1 || msgs[1].ToolResults[0].ID != "c1" {
			t.Fatalf("msg[1] = %+v, want a placeholder result for c1", msgs[1])
		}
		if got := msgs[1].ToolResults[0].Content; got != "IN_PROGRESS" {
			t.Fatalf("placeholder content = %q, want IN_PROGRESS", got)
		}
	})
}

// TestAssistantAggregatorResultStaysWithItsCall is the regression test for the
// interleaving that broke a session for good.
//
// The user aggregator sits upstream of the LLM and writes to the same context, so
// a new user turn can land while a tool is still running. A result appended at
// the tail would then sit after that user message, separated from the call it
// answers, and every later inference would carry the mis-ordered pair. Updating
// the placeholder in place is what keeps them together.
func TestAssistantAggregatorResultStaysWithItsCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("system")
		calls := []frames.FunctionCallFromLLM{{ToolCallID: "c1", FunctionName: "get_weather"}}

		runAssistant(t, convo, func(task *pipeline.Worker) {
			task.QueueFrame(frames.NewLLMFullResponseStartFrame())
			task.QueueFrame(frames.NewFunctionCallsStartedFrame(calls))
			task.QueueFrame(inProgress("c1", "get_weather", nil))

			// Wait for the call to be recorded, then let a new user turn land the way
			// the user aggregator would while the tool is still running.
			if !waitFor(3*time.Second, func() bool { return len(convo.Messages()) == 2 }) {
				t.Fatal("the tool call was never written to the context")
			}
			convo.AddUserMessage("actually, what time is it?")

			task.QueueFrame(frames.NewFunctionCallResultFrame("c1", "get_weather", nil, "sunny"))
		})

		msgs := convo.Messages()
		if len(msgs) != 3 {
			t.Fatalf("messages = %+v, want 3", msgs)
		}
		if len(msgs[0].ToolCalls) != 1 || msgs[0].ToolCalls[0].ID != "c1" {
			t.Fatalf("msg[0] = %+v, want the assistant tool_use", msgs[0])
		}
		if len(msgs[1].ToolResults) != 1 || msgs[1].ToolResults[0].Content != "sunny" {
			t.Fatalf("msg[1] = %+v, want the result next to the call that made it", msgs[1])
		}
		if msgs[2].Role != frames.RoleUser || msgs[2].Text != "actually, what time is it?" {
			t.Fatalf("msg[2] = %+v, want the user turn after the settled pair", msgs[2])
		}
	})
}

// TestAssistantAggregatorParallelToolResults checks a batch of calls: each is
// written with its own answer, and each result settles into its own placeholder
// rather than into whichever came first.
func TestAssistantAggregatorParallelToolResults(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("system")
		calls := []frames.FunctionCallFromLLM{{ToolCallID: "c1", FunctionName: "a"}, {ToolCallID: "c2", FunctionName: "b"}}
		drainAssistant(t, convo,
			frames.NewLLMFullResponseStartFrame(),
			frames.NewFunctionCallsStartedFrame(calls),
			inProgress("c1", "a", nil),
			inProgress("c2", "b", nil),
			// The second call reports first, which is what a per-call placeholder has
			// to survive: an appended result would answer the wrong call.
			frames.NewFunctionCallResultFrame("c2", "b", nil, "rb"),
			frames.NewFunctionCallResultFrame("c1", "a", nil, "ra"),
			frames.NewLLMFullResponseEndFrame(),
		)

		msgs := convo.Messages()
		if len(msgs) != 4 {
			t.Fatalf("messages = %+v, want each call followed by its own result", msgs)
		}
		for i, want := range []struct{ id, result string }{{"c1", "ra"}, {"c2", "rb"}} {
			call, res := msgs[i*2], msgs[i*2+1]
			if len(call.ToolCalls) != 1 || call.ToolCalls[0].ID != want.id {
				t.Fatalf("msg[%d] = %+v, want the tool_use for %s", i*2, call, want.id)
			}
			if len(res.ToolResults) != 1 || res.ToolResults[0].ID != want.id {
				t.Fatalf("msg[%d] = %+v, want the result for %s", i*2+1, res, want.id)
			}
			if got := res.ToolResults[0].Content; got != want.result {
				t.Fatalf("result for %s = %q, want %q", want.id, got, want.result)
			}
		}
	})
}

// TestAssistantAggregatorInterruptionLeavesThePairBalanced checks that a
// barge-in needs no tool balancing of its own: the call already has a message
// answering it, and the cancellation marks that message where it sits.
func TestAssistantAggregatorInterruptionLeavesThePairBalanced(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("system")
		calls := []frames.FunctionCallFromLLM{{ToolCallID: "c1", FunctionName: "get_weather"}}

		runAssistant(t, convo, func(task *pipeline.Worker) {
			task.QueueFrame(frames.NewLLMFullResponseStartFrame())
			task.QueueFrame(frames.NewFunctionCallsStartedFrame(calls))
			task.QueueFrame(inProgress("c1", "get_weather", nil))

			// Barge in once the call is running, which is when a barge-in can happen
			// at all. The cancel frame is a system frame and would otherwise overtake
			// the call it is canceling.
			if !waitFor(3*time.Second, func() bool { return len(convo.Messages()) == 2 }) {
				t.Fatal("the tool call was never written to the context")
			}
			task.QueueFrame(frames.NewInterruptionFrame())
			task.QueueFrame(frames.NewFunctionCallCancelFrame("c1", "get_weather"))
		})

		msgs := convo.Messages()
		if len(msgs) != 2 {
			t.Fatalf("messages = %+v, want the pair and nothing appended by the barge-in", msgs)
		}
		if len(msgs[1].ToolResults) != 1 || msgs[1].ToolResults[0].ID != "c1" {
			t.Fatalf("msg[1] = %+v, want the placeholder for c1", msgs[1])
		}
		//nolint:misspell // the literal written to the conversation
		if got := msgs[1].ToolResults[0].Content; got != "CANCELLED" {
			t.Fatalf("placeholder content = %q, want the canceled marker", got)
		}
	})
}

// TestAssistantAggregatorAsyncToolReportsThroughDeveloperMessages checks a tool
// registered to survive an interruption: the model does not wait for it, so it
// gets a started message rather than a placeholder, and each result it reports is
// appended where the conversation has got to rather than replacing anything.
func TestAssistantAggregatorAsyncToolReportsThroughDeveloperMessages(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("system")
		calls := []frames.FunctionCallFromLLM{{ToolCallID: "c1", FunctionName: "watch_flight"}}
		notFinal := false
		update := frames.NewFunctionCallResultFrame("c1", "watch_flight", nil, "boarding")
		update.Properties = &frames.FunctionCallResultProperties{IsFinal: &notFinal}

		drainAssistant(t, convo,
			frames.NewLLMFullResponseStartFrame(),
			frames.NewFunctionCallsStartedFrame(calls),
			// cancelOnInterruption false: the call outlives the turn that made it.
			frames.NewFunctionCallInProgressFrame("c1", "watch_flight", nil, false, group),
			update,
			frames.NewFunctionCallResultFrame("c1", "watch_flight", nil, "departed"),
		)

		msgs := convo.Messages()
		if len(msgs) != 4 {
			t.Fatalf("messages = %+v, want the call, its started message, and both results", msgs)
		}
		started, ok := frames.ParseAsyncToolMessage(msgs[1])
		if !ok || started.Kind != frames.AsyncToolStarted || started.ToolCallID != "c1" {
			t.Fatalf("msg[1] = %+v, want the async-tool started message", msgs[1])
		}
		for i, want := range []struct {
			kind   frames.AsyncToolKind
			result string
		}{{frames.AsyncToolIntermediate, "boarding"}, {frames.AsyncToolFinal, "departed"}} {
			m := msgs[2+i]
			if m.Role != frames.RoleDeveloper {
				t.Fatalf("msg[%d] = %+v, want a developer message", 2+i, m)
			}
			got, ok := frames.ParseAsyncToolMessage(m)
			if !ok || got.Kind != want.kind || got.Result != want.result {
				t.Fatalf("msg[%d] = %+v, want a %s result %q", 2+i, got, want.kind, want.result)
			}
		}
	})
}

// inProgressAsync builds the frame that starts a call the model does not wait
// for: one that outlives the turn that made it, and that a barge-in leaves
// running.
func inProgressAsync(id, name string) *frames.FunctionCallInProgressFrame {
	return frames.NewFunctionCallInProgressFrame(id, name, nil, false, group)
}

// noRun is a result that must not re-run generation, so a test can drive the
// conversation on its own terms.
func noRun(fr *frames.FunctionCallResultFrame) *frames.FunctionCallResultFrame {
	run := false
	fr.RunLLM = &run
	return fr
}

// toolResults collects the tool results the conversation holds, in order.
func toolResults(msgs []frames.Message) []frames.ToolResult {
	var out []frames.ToolResult
	for _, m := range msgs {
		out = append(out, m.ToolResults...)
	}
	return out
}

// asyncKinds collects the stage of every async-tool message the conversation
// holds, in order, so a test can say what the protocol wrote and what it did not.
func asyncKinds(msgs []frames.Message) []frames.AsyncToolKind {
	var out []frames.AsyncToolKind
	for _, m := range msgs {
		if p, ok := frames.ParseAsyncToolMessage(m); ok {
			out = append(out, p.Kind)
		}
	}
	return out
}

// TestAsyncToolResultSettlesInPlaceWhenNothingFollows covers the call the model
// does not wait for whose result beats the conversation to it. Nothing was
// written after its started message, so there is nothing to catch up on: the
// result settles into the placeholder exactly as a waited-on call's does, and no
// deferred message is written at all.
func TestAsyncToolResultSettlesInPlaceWhenNothingFollows(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("system")
		drainAssistant(t, convo,
			frames.NewFunctionCallsStartedFrame([]frames.FunctionCallFromLLM{{ToolCallID: "c1", FunctionName: "book_table"}}),
			inProgressAsync("c1", "book_table"),
			noRun(frames.NewFunctionCallResultFrame("c1", "book_table", nil, "booked")),
		)

		msgs := convo.Messages()
		results := toolResults(msgs)
		if len(results) != 1 || results[0].ID != "c1" || results[0].Content != "booked" {
			t.Fatalf("tool results = %+v, want the result settled into c1's placeholder", results)
		}
		if kinds := asyncKinds(msgs); len(kinds) != 0 {
			t.Errorf("async-tool messages = %v, want none: the result settled in place", kinds)
		}
	})
}

// TestParallelAsyncToolResultsSettleInPlace checks that a sibling's placeholder
// and result are protocol bookkeeping rather than the conversation moving on, so
// a batch of fast calls all settle where they sit.
func TestParallelAsyncToolResultsSettleInPlace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("system")
		drainAssistant(t, convo,
			frames.NewFunctionCallsStartedFrame([]frames.FunctionCallFromLLM{
				{ToolCallID: "c1", FunctionName: "lookup"}, {ToolCallID: "c2", FunctionName: "lookup"},
			}),
			inProgressAsync("c1", "lookup"),
			inProgressAsync("c2", "lookup"),
			noRun(frames.NewFunctionCallResultFrame("c1", "lookup", nil, "one")),
			noRun(frames.NewFunctionCallResultFrame("c2", "lookup", nil, "two")),
		)

		msgs := convo.Messages()
		results := toolResults(msgs)
		if len(results) != 2 || results[0].Content != "one" || results[1].Content != "two" {
			t.Fatalf("tool results = %+v, want both settled in place", results)
		}
		if kinds := asyncKinds(msgs); len(kinds) != 0 {
			t.Errorf("async-tool messages = %v, want none: siblings are bookkeeping", kinds)
		}
	})
}

// TestAsyncToolResultDuringAModelResponseSettlesInPlace covers a result that
// lands while a response is still being generated. A response in flight has
// written nothing to the conversation yet, so there is nothing there to defer
// against.
func TestAsyncToolResultDuringAModelResponseSettlesInPlace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("system")
		drainAssistant(t, convo,
			frames.NewFunctionCallsStartedFrame([]frames.FunctionCallFromLLM{{ToolCallID: "c1", FunctionName: "lookup"}}),
			inProgressAsync("c1", "lookup"),
			frames.NewLLMFullResponseStartFrame(),
			noRun(frames.NewFunctionCallResultFrame("c1", "lookup", nil, "42")),
			frames.NewLLMFullResponseEndFrame(),
		)

		msgs := convo.Messages()
		results := toolResults(msgs)
		if len(results) != 1 || results[0].Content != "42" {
			t.Fatalf("tool results = %+v, want the result settled in place", results)
		}
		if kinds := asyncKinds(msgs); len(kinds) != 0 {
			t.Errorf("async-tool messages = %v, want none", kinds)
		}
	})
}

// TestAsyncToolResultAfterSpokenFillerSettlesInPlace covers the filler a handler
// speaks to cover the wait. It is the bot's own words, not the conversation
// moving on, so the result it was covering for still settles in place.
func TestAsyncToolResultAfterSpokenFillerSettlesInPlace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("system")
		started := frames.NewTTSStartedFrame()
		started.AppendToContext = true
		drainAssistant(t, convo,
			frames.NewFunctionCallsStartedFrame([]frames.FunctionCallFromLLM{{ToolCallID: "c1", FunctionName: "lookup"}}),
			inProgressAsync("c1", "lookup"),
			started,
			frames.NewTTSTextFrame("Let me check on that.", frames.TextTypeSentence),
			frames.NewLLMAssistantPushAggregationFrame(),
			noRun(frames.NewFunctionCallResultFrame("c1", "lookup", nil, "42")),
		)

		msgs := convo.Messages()
		results := toolResults(msgs)
		if len(results) != 1 || results[0].Content != "42" {
			t.Fatalf("tool results = %+v, want the result settled in place", results)
		}
		if kinds := asyncKinds(msgs); len(kinds) != 0 {
			t.Errorf("async-tool messages = %v, want none: filler is the bot's own words", kinds)
		}
		last := msgs[len(msgs)-1]
		if last.Role != frames.RoleAssistant || last.Text != "Let me check on that." {
			t.Errorf("last message = %+v, want the spoken filler", last)
		}
	})
}

// TestAsyncToolResultAfterAModelResponseSettlesInPlace covers text the model
// wrote after reading the started message, as when an ungrouped sibling's result
// re-runs generation. No user turn came between, so the result still settles in
// place.
func TestAsyncToolResultAfterAModelResponseSettlesInPlace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("system")
		drainAssistant(t, convo,
			frames.NewFunctionCallsStartedFrame([]frames.FunctionCallFromLLM{{ToolCallID: "c1", FunctionName: "lookup"}}),
			inProgressAsync("c1", "lookup"),
			frames.NewLLMFullResponseStartFrame(),
			frames.NewLLMTextFrame("Still looking."),
			frames.NewLLMFullResponseEndFrame(),
			noRun(frames.NewFunctionCallResultFrame("c1", "lookup", nil, "42")),
		)

		msgs := convo.Messages()
		results := toolResults(msgs)
		if len(results) != 1 || results[0].Content != "42" {
			t.Fatalf("tool results = %+v, want the result settled in place", results)
		}
		if kinds := asyncKinds(msgs); len(kinds) != 0 {
			t.Errorf("async-tool messages = %v, want none: assistant text does not defer", kinds)
		}
	})
}

// TestAsyncToolResultAfterAUserMessageIsDeferred covers the case the protocol
// exists for: the user said something while the call ran, so the result arrives
// where the conversation has got to rather than back where the call sits.
func TestAsyncToolResultAfterAUserMessageIsDeferred(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("system")
		drainAssistant(t, convo,
			frames.NewFunctionCallsStartedFrame([]frames.FunctionCallFromLLM{{ToolCallID: "c1", FunctionName: "lookup"}}),
			inProgressAsync("c1", "lookup"),
			frames.NewLLMMessagesAppendFrame([]frames.Message{
				{Role: frames.RoleUser, Text: "Any news?"},
			}),
			noRun(frames.NewFunctionCallResultFrame("c1", "lookup", nil, "42")),
		)

		msgs := convo.Messages()
		p, ok := frames.ParseAsyncToolMessage(msgs[len(msgs)-1])
		if !ok || p.Kind != frames.AsyncToolFinal || p.ToolCallID != "c1" || p.Result != "42" {
			t.Fatalf("last message = %+v, want c1's deferred final result", msgs[len(msgs)-1])
		}
	})
}

// TestAsyncToolResultAfterADeveloperMessageIsDeferred covers new task
// instructions landing while the call ran. They are addressed to the model
// rather than written by it, so the conversation has moved on.
func TestAsyncToolResultAfterADeveloperMessageIsDeferred(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("system")
		drainAssistant(t, convo,
			frames.NewFunctionCallsStartedFrame([]frames.FunctionCallFromLLM{{ToolCallID: "c1", FunctionName: "lookup"}}),
			inProgressAsync("c1", "lookup"),
			frames.NewLLMMessagesAppendFrame([]frames.Message{
				{Role: frames.RoleDeveloper, Text: "Now help with billing."},
			}),
			noRun(frames.NewFunctionCallResultFrame("c1", "lookup", nil, "42")),
		)

		msgs := convo.Messages()
		p, ok := frames.ParseAsyncToolMessage(msgs[len(msgs)-1])
		if !ok || p.Kind != frames.AsyncToolFinal || p.ToolCallID != "c1" {
			t.Fatalf("last message = %+v, want c1's deferred final result", msgs[len(msgs)-1])
		}
	})
}

// TestAsyncToolResultAfterAContextRebuildIsDeferred covers a placeholder the
// conversation no longer holds, because it was replaced while the call ran.
// There is nothing left to settle into, so the result is deferred.
func TestAsyncToolResultAfterAContextRebuildIsDeferred(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("system")
		drainAssistant(t, convo,
			frames.NewFunctionCallsStartedFrame([]frames.FunctionCallFromLLM{{ToolCallID: "c1", FunctionName: "lookup"}}),
			inProgressAsync("c1", "lookup"),
			frames.NewLLMMessagesUpdateFrame([]frames.Message{
				{Role: frames.RoleDeveloper, Text: "Fresh start."},
			}),
			noRun(frames.NewFunctionCallResultFrame("c1", "lookup", nil, "42")),
		)

		msgs := convo.Messages()
		p, ok := frames.ParseAsyncToolMessage(msgs[len(msgs)-1])
		if !ok || p.Kind != frames.AsyncToolFinal || p.ToolCallID != "c1" {
			t.Fatalf("last message = %+v, want c1's deferred final result", msgs[len(msgs)-1])
		}
	})
}

// TestAssistantAggregatorCancelBeforeTheCallRunsLeavesItRunning checks a cancel
// that reaches the aggregator before the call is in progress: there is nothing
// in the conversation to settle yet, and the call stays counted as running.
func TestAssistantAggregatorCancelBeforeTheCallRunsLeavesItRunning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("system")
		pair := aggregators.New(convo)
		assistant := pair.Assistant()
		task := pipeline.NewWorker(pipeline.New(assistant), pipeline.WorkerConfig{
			Params: pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
		})
		runDone := make(chan error, 1)
		go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()

		task.QueueFrame(frames.NewFunctionCallsStartedFrame([]frames.FunctionCallFromLLM{
			{ToolCallID: "c1", FunctionName: "get_weather"},
		}))
		if !waitFor(3*time.Second, assistant.HasFunctionCallsInProgress) {
			t.Fatal("the announced call was never counted as running")
		}
		task.QueueFrame(frames.NewFunctionCallCancelFrame("c1", "get_weather"))
		time.Sleep(100 * time.Millisecond)

		if !assistant.HasFunctionCallsInProgress() {
			t.Error("the call stopped counting as running, want it running until it is in progress")
		}
		if msgs := convo.Messages(); len(msgs) != 0 {
			t.Errorf("messages = %+v, want nothing settled", msgs)
		}
		task.Cancel(context.Background(), "test over")
		<-runDone
	})
}

// A call that times out while a sibling from the same response is still running
// settles without running inference. The sibling's result then runs it once,
// with both settled, and leaves no call in progress.
func TestFunctionCallCancelRunLLMWaitsForGroup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAssistantHarness(t, frames.NewLLMContext(""))
		args := json.RawMessage(`{"location":"Los Angeles"}`)

		h.task.QueueFrames([]frames.Frame{
			frames.NewFunctionCallInProgressFrame("1", "get_weather", args, false, "group-1"),
			frames.NewFunctionCallInProgressFrame("2", "get_restaurant", args, true, "group-1"),
		})
		settle()
		cancel := frames.NewFunctionCallCancelFrame("1", "get_weather")
		cancel.RunLLM = true
		h.task.QueueFrame(cancel)
		settle()
		if got := h.generations(); got != 0 {
			t.Fatalf("generation ran %d times while a sibling was running, want 0", got)
		}
		h.task.QueueFrame(frames.NewFunctionCallResultFrame("2", "get_restaurant", args, `{"name":"Pasta Place"}`))
		settle()

		if got := h.generations(); got != 1 {
			t.Errorf("generation ran %d times, want once for the group", got)
		}
		h.mu.Lock()
		down := downstreamTypes(h.down)
		h.mu.Unlock()
		if len(down) != 0 {
			t.Errorf("reached the end %v, want nothing", down)
		}
		if h.assistant.HasFunctionCallsInProgress() {
			t.Error("calls still in progress, want none once the group settled")
		}
	})
}

// A result's OnContextUpdated runs once the result is in the conversation.
func TestFunctionCallOnContextUpdated(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("")
		h := newAssistantHarness(t, convo)
		args := json.RawMessage(`{"location":"Los Angeles"}`)

		var updated atomic.Bool
		h.task.QueueFrame(frames.NewFunctionCallInProgressFrame("1", "get_weather", args, true, ""))
		settle()
		result := frames.NewFunctionCallResultFrame("1", "get_weather", args, `{"conditions":"Sunny"}`)
		result.Properties = &frames.FunctionCallResultProperties{
			OnContextUpdated: func(context.Context) error {
				// The callback runs once the result is in, so the conversation
				// already says so when it does.
				if got := toolResults(convo.Messages()); len(got) == 1 && got[0].Content == `{"conditions":"Sunny"}` {
					updated.Store(true)
				}
				return nil
			},
		}
		h.task.QueueFrame(result)
		settle()

		msgs := convo.Messages()
		if len(msgs) == 0 {
			t.Fatal("the conversation is empty")
		}
		last := msgs[len(msgs)-1]
		var content map[string]string
		if len(last.ToolResults) != 1 || json.Unmarshal([]byte(last.ToolResults[0].Content), &content) != nil ||
			content["conditions"] != "Sunny" {
			t.Errorf("last message = %+v, want the call's result", last)
		}
		if !updated.Load() {
			t.Error("OnContextUpdated did not run after the result was in the conversation")
		}
		h.mu.Lock()
		down := downstreamTypes(h.down)
		h.mu.Unlock()
		if len(down) != 0 {
			t.Errorf("reached the end %v, want nothing", down)
		}
	})
}
