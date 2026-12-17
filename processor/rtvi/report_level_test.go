package rtvi_test

import (
	"context"
	"encoding/json"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/rtvi"
	"github.com/gojargo/jargo/workers"
)

// observerHarness runs frames through an observer built with params and returns
// the RTVI messages it sends.
//
// An observer watches from off the frame path, so a report reaches it on a
// goroutine of its own and the message it sends has to travel the pipeline in
// turn. Ending the run does not wait for any of that: whatever is still queued
// for an observer when the pipeline stops is dropped. So the harness collects
// while the pipeline is still running, and only stops it once the messages have
// stopped arriving. Ending the run first would race the observer and read back
// however much of the conversation happened to have made it through.
func observerHarness(t *testing.T, params rtvi.ObserverParams, queue ...frames.Frame) []rtvi.Message {
	t.Helper()

	var (
		mu   sync.Mutex
		msgs []rtvi.Message
	)
	proc := rtvi.NewProcessor()
	// The pipeline ends in a stand-in for the transport's output end, because
	// the frames carrying the bot's output are reported from there rather than
	// from the service that produced them.
	task := pipeline.NewWorker(pipeline.New(proc, newPlayback()), pipeline.WorkerConfig{
		Params:                  pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
		Observers:               []processor.Observer{rtvi.NewObserverWithParams(proc, params)},
		ReachedDownstreamFilter: pipeline.AnyFrame,
	})
	event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
		if m, ok := f.(*frames.OutputTransportMessageUrgentFrame); ok {
			if msg, ok := m.Message.(rtvi.Message); ok {
				mu.Lock()
				msgs = append(msgs, msg)
				mu.Unlock()
			}
		}
	})

	count := func() int {
		mu.Lock()
		defer mu.Unlock()
		return len(msgs)
	}

	done := make(chan error, 1)
	go func() { done <- task.Run(t.Context(), workers.Params{}) }()
	for _, f := range queue {
		task.QueueFrame(f)
		// Queued one at a time rather than all at once, because the events that
		// bracket playback are system frames and would otherwise overtake the
		// data frames they bracket: the bot would be reported as having stopped
		// speaking before the text it spoke had traveled the pipeline. A real
		// pipeline raises them as the audio starts and finishes, with the spoken
		// text released in between.
		time.Sleep(10 * time.Millisecond)
	}

	// Settle: stop once nothing new has arrived for a while, so a test
	// expecting no messages waits just as long as one expecting several.
	const (
		quiet = 200 * time.Millisecond
		limit = 5 * time.Second
	)
	deadline := time.Now().Add(limit)
	for last, lastAt := count(), time.Now(); time.Since(lastAt) < quiet; {
		if time.Now().After(deadline) {
			t.Fatalf("the observer was still sending after %v (%d messages)", limit, count())
		}
		time.Sleep(5 * time.Millisecond)
		if n := count(); n != last {
			last, lastAt = n, time.Now()
		}
	}

	task.StopWhenDone()
	if err := <-done; err != nil {
		t.Fatal(err)
	}

	mu.Lock()
	defer mu.Unlock()
	return append([]rtvi.Message(nil), msgs...)
}

// levels builds the params for one report level applied to every function.
func levels(l rtvi.FunctionCallReportLevel) rtvi.ObserverParams {
	return rtvi.ObserverParams{
		FunctionCallReportLevel: map[string]rtvi.FunctionCallReportLevel{"*": l},
	}
}

// weatherCall is a tool call with arguments, to check what each level exposes.
func weatherCall() frames.Frame {
	return frames.NewFunctionCallInProgressFrame(
		"call-1", "get_weather", json.RawMessage(`{"city":"Paris"}`), true, "g1")
}

// callData is the function-call payload of the nth message.
func callData(t *testing.T, msgs []rtvi.Message, n int) rtvi.LLMFunctionCallData {
	t.Helper()
	d, ok := msgs[n].Data.(rtvi.LLMFunctionCallData)
	if !ok {
		t.Fatalf("message %d: unexpected payload type %T", n, msgs[n].Data)
	}
	return d
}

// TestObserverFunctionCallReportLevel checks each level exposes exactly what it
// promises: the id alone by default, then the name, then the arguments too.
func TestObserverFunctionCallReportLevel(t *testing.T) {
	cases := []struct {
		name     string
		params   rtvi.ObserverParams
		wantMsg  bool
		wantName string
		wantArgs string
	}{
		{name: "default withholds everything but the id", params: rtvi.DefaultObserverParams(), wantMsg: true},
		{name: "none withholds everything but the id", params: levels(rtvi.ReportNone), wantMsg: true},
		{name: "name adds the function name", params: levels(rtvi.ReportName), wantMsg: true, wantName: "get_weather"},
		{
			name: "arguments adds the arguments", params: levels(rtvi.ReportArguments),
			wantMsg: true, wantName: "get_weather", wantArgs: `{"city":"Paris"}`,
		},
		{
			name: "full adds the arguments", params: levels(rtvi.ReportFull),
			wantMsg: true, wantName: "get_weather", wantArgs: `{"city":"Paris"}`,
		},
		{name: "disabled emits no message at all", params: levels(rtvi.ReportDisabled)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				msgs := observerHarness(t, tc.params, weatherCall())
				if !tc.wantMsg {
					if len(msgs) != 0 {
						t.Fatalf("expected no message, got %+v", msgs)
					}
					return
				}
				if len(msgs) != 1 || msgs[0].Type != rtvi.TypeLLMFunctionCall {
					t.Fatalf("expected one llm-function-call-in-progress, got %+v", msgs)
				}
				d := callData(t, msgs, 0)
				if d.ToolCallID != "call-1" {
					t.Fatalf("the tool call id is always reported, got %q", d.ToolCallID)
				}
				if d.FunctionName != tc.wantName {
					t.Fatalf("function name: got %q, want %q", d.FunctionName, tc.wantName)
				}
				if string(d.Arguments) != tc.wantArgs {
					t.Fatalf("arguments: got %q, want %q", d.Arguments, tc.wantArgs)
				}
			})
		})
	}
}

// TestObserverReportLevelPerFunction checks a function's own entry wins over the
// "*" default, so one tool can be exposed without exposing the rest.
func TestObserverReportLevelPerFunction(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		params := rtvi.ObserverParams{
			FunctionCallReportLevel: map[string]rtvi.FunctionCallReportLevel{
				"*":           rtvi.ReportNone,
				"get_weather": rtvi.ReportFull,
			},
		}
		secret := frames.NewFunctionCallInProgressFrame("call-2", "charge_card", nil, true, "g1")
		msgs := observerHarness(t, params, weatherCall(), secret)

		if len(msgs) != 2 {
			t.Fatalf("expected two messages, got %+v", msgs)
		}
		if d := callData(t, msgs, 0); d.FunctionName != "get_weather" {
			t.Fatalf("the listed function should be reported in full, got %+v", d)
		}
		if d := callData(t, msgs, 1); d.FunctionName != "" {
			t.Fatalf("an unlisted function should fall back to the default, got %+v", d)
		}
	})
}

// TestObserverConfigureRaisesLevelAtRuntime checks a ConfigureObserverFrame
// elevates a running observer: bots default to the secure level, and only a
// trusted, server-side source raises it.
func TestObserverConfigureRaisesLevelAtRuntime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		configure := rtvi.NewConfigureObserverFrame(
			map[string]rtvi.FunctionCallReportLevel{"*": rtvi.ReportFull}, nil, nil)
		msgs := observerHarness(t, rtvi.DefaultObserverParams(), weatherCall(), configure, weatherCall())

		if len(msgs) != 2 {
			t.Fatalf("expected two messages, got %+v", msgs)
		}
		if d := callData(t, msgs, 0); d.FunctionName != "" {
			t.Fatalf("the call before the config frame should be withheld, got %+v", d)
		}
		d := callData(t, msgs, 1)
		if d.FunctionName != "get_weather" || string(d.Arguments) != `{"city":"Paris"}` {
			t.Fatalf("the call after the config frame should be reported in full, got %+v", d)
		}
	})
}

// TestObserverConfigureNilLeavesLevelUnchanged checks an unset field leaves the
// observer's current configuration alone.
func TestObserverConfigureNilLeavesLevelUnchanged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		msgs := observerHarness(t, levels(rtvi.ReportName), rtvi.NewConfigureObserverFrame(nil, nil, nil), weatherCall())

		if len(msgs) != 1 {
			t.Fatalf("expected one message, got %+v", msgs)
		}
		if d := callData(t, msgs, 0); d.FunctionName != "get_weather" {
			t.Fatalf("the level should be unchanged, got %+v", d)
		}
	})
}

// TestObserverVADUserSpeaking checks the raw VAD speaking signal is withheld by
// default and reported once asked for, at runtime.
func TestObserverVADUserSpeaking(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		speaking := []frames.Frame{
			frames.NewVADUserStartedSpeakingFrame(0, time.Now()),
			frames.NewVADUserStoppedSpeakingFrame(0, time.Time{}),
		}

		if msgs := observerHarness(t, rtvi.DefaultObserverParams(), speaking...); len(msgs) != 0 {
			t.Fatalf("the raw VAD signal is off by default, got %+v", msgs)
		}

		on := true
		queue := append([]frames.Frame{rtvi.NewConfigureObserverFrame(nil, &on, nil)}, speaking...)
		msgs := observerHarness(t, rtvi.DefaultObserverParams(), queue...)
		if len(msgs) != 2 ||
			msgs[0].Type != rtvi.TypeVADUserStarted || msgs[1].Type != rtvi.TypeVADUserStopped {
			t.Fatalf("expected both raw VAD messages, got %+v", msgs)
		}
	})
}

// TestObserverReportsTheWholeCallLifecycle checks each stage of a tool call is
// reported: the model asking for it, it beginning, and it finishing, whether it
// finished with a result or was canceled.
func TestObserverReportsTheWholeCallLifecycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started := frames.NewFunctionCallsStartedFrame([]frames.FunctionCallFromLLM{
			{ToolCallID: "call-1", FunctionName: "get_weather"},
			{ToolCallID: "call-2", FunctionName: "get_restaurants"},
		})
		result := frames.NewFunctionCallResultFrame("call-1", "get_weather", nil, "sunny")
		cancel := frames.NewFunctionCallCancelFrame("call-2", "get_restaurants")

		msgs := observerHarness(t, levels(rtvi.ReportFull), started, weatherCall(), result, cancel)

		var types []string
		for _, m := range msgs {
			types = append(types, m.Type)
		}
		want := []string{
			// One started message per call in the batch.
			rtvi.TypeLLMFunctionCallStart, rtvi.TypeLLMFunctionCallStart,
			rtvi.TypeLLMFunctionCall,
			rtvi.TypeLLMFunctionCallStop, rtvi.TypeLLMFunctionCallStop,
		}
		if !slices.Equal(types, want) {
			t.Fatalf("got %v, want %v", types, want)
		}

		if d, ok := msgs[0].Data.(rtvi.LLMFunctionCallStartData); !ok || d.FunctionName != "get_weather" {
			t.Fatalf("unexpected started data: %+v", msgs[0].Data)
		}
		done, ok := msgs[3].Data.(rtvi.LLMFunctionCallStoppedData)
		if !ok || done.Canceled || done.Result != "sunny" {
			t.Fatalf("a completed call should report its result: %+v", msgs[3].Data)
		}
		canceled, ok := msgs[4].Data.(rtvi.LLMFunctionCallStoppedData)
		if !ok || !canceled.Canceled || canceled.Result != nil {
			t.Fatalf("a canceled call should report no result: %+v", msgs[4].Data)
		}
	})
}

// TestObserverDisabledFunctionIsSilentThroughout checks a disabled function
// reports nothing at any stage, not even that something happened.
func TestObserverDisabledFunctionIsSilentThroughout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started := frames.NewFunctionCallsStartedFrame([]frames.FunctionCallFromLLM{
			{ToolCallID: "call-1", FunctionName: "get_weather"},
		})
		result := frames.NewFunctionCallResultFrame("call-1", "get_weather", nil, "sunny")
		cancel := frames.NewFunctionCallCancelFrame("call-1", "get_weather")

		msgs := observerHarness(t, levels(rtvi.ReportDisabled), started, weatherCall(), result, cancel)
		if len(msgs) != 0 {
			t.Fatalf("expected no messages, got %+v", msgs)
		}
	})
}

// TestObserverArgumentsLevelReportsArgumentsAndNoResult checks the arguments
// level reports the function name and its arguments at every stage of a call,
// and never the result.
//
//nolint:misspell // the protocol spells "cancelled" this way
func TestObserverArgumentsLevelReportsArgumentsAndNoResult(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		args := json.RawMessage(`{"query":"pricing"}`)
		started := frames.NewFunctionCallsStartedFrame([]frames.FunctionCallFromLLM{
			{ToolCallID: "call_1", FunctionName: "search", Arguments: args},
		})
		progress := frames.NewFunctionCallInProgressFrame("call_1", "search", args, true, "g1")
		result := frames.NewFunctionCallResultFrame("call_1", "search", args, `{"passages":["Pro costs $20 a month."]}`)
		cancel := frames.NewFunctionCallCancelFrame("call_2", "search")

		msgs := observerHarness(t, levels(rtvi.ReportArguments), started, progress, result, cancel)

		got := make([]string, 0, len(msgs))
		for _, m := range msgs {
			data, err := json.Marshal(m.Data)
			if err != nil {
				t.Fatal(err)
			}
			got = append(got, m.Type+" "+string(data))
		}
		want := []string{
			rtvi.TypeLLMFunctionCallStart + ` {"function_name":"search"}`,
			rtvi.TypeLLMFunctionCall + ` {"tool_call_id":"call_1","function_name":"search","arguments":{"query":"pricing"}}`,
			rtvi.TypeLLMFunctionCallStop + ` {"tool_call_id":"call_1","cancelled":false,"function_name":"search"}`,
			rtvi.TypeLLMFunctionCallStop + ` {"tool_call_id":"call_2","cancelled":true,"function_name":"search"}`,
		}
		// System frames can overtake the others, so the order of the messages is
		// not fixed.
		slices.Sort(got)
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Fatalf("got %v\nwant %v", got, want)
		}
	})
}

// TestObserverIntermediateResultLeavesTheCallRunning checks only a final result
// stops a call. A handler reporting progress on a long-running call sends
// intermediate results first, and a client told the call had stopped at the
// first of them would stop showing it as running.
//
//nolint:misspell // the protocol spells "cancelled" this way
func TestObserverIntermediateResultLeavesTheCallRunning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		notFinal := false
		intermediate := frames.NewFunctionCallResultFrame("call_1", "get_weather", json.RawMessage(`{}`), "62")
		intermediate.Properties = &frames.FunctionCallResultProperties{IsFinal: &notFinal}
		final := frames.NewFunctionCallResultFrame("call_1", "get_weather", json.RawMessage(`{}`), "64")
		cancel := frames.NewFunctionCallCancelFrame("call_2", "get_weather")

		msgs := observerHarness(t, levels(rtvi.ReportFull), intermediate, final, cancel)

		got := make([]string, 0, len(msgs))
		for _, m := range msgs {
			data, err := json.Marshal(m.Data)
			if err != nil {
				t.Fatal(err)
			}
			got = append(got, m.Type+" "+string(data))
		}
		want := []string{
			rtvi.TypeLLMFunctionCallStop +
				` {"tool_call_id":"call_1","cancelled":false,"function_name":"get_weather","result":64}`,
			rtvi.TypeLLMFunctionCallStop + ` {"tool_call_id":"call_2","cancelled":true,"function_name":"get_weather"}`,
		}
		// System frames can overtake the others, so the order of the messages is
		// not fixed.
		slices.Sort(got)
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Fatalf("got %v\nwant %v", got, want)
		}
	})
}

// clientCall is the in-progress frame of a call the client runs.
func clientCall(args string) *frames.FunctionCallInProgressFrame {
	f := frames.NewFunctionCallInProgressFrame("client_call", "get_location", json.RawMessage(args), true, "g1")
	f.ClientFunction = true
	return f
}

// inProgressData is the payload of every llm-function-call-in-progress message
// sent, by tool call id.
func inProgressData(t *testing.T, msgs []rtvi.Message) map[string]rtvi.LLMFunctionCallData {
	t.Helper()
	out := map[string]rtvi.LLMFunctionCallData{}
	for i, m := range msgs {
		if m.Type == rtvi.TypeLLMFunctionCall {
			d := callData(t, msgs, i)
			out[d.ToolCallID] = d
		}
	}
	return out
}

// A call the client runs is how the client receives it, so it carries its name
// and arguments whatever the report level, where a server call keeps to it.
func TestAClientFunctionCallIsSentInFullAtTheDefaultLevel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		msgs := observerHarness(t, levels(rtvi.ReportNone),
			clientCall(`{"precise":true}`),
			frames.NewFunctionCallInProgressFrame(
				"server_call", "verify_identity", json.RawMessage(`{"pin":"1234"}`), true, "g1"),
		)
		got := inProgressData(t, msgs)
		if len(got) != 2 {
			t.Fatalf("in-progress messages = %+v, want two", msgs)
		}
		if d := got["client_call"]; d.FunctionName != "get_location" || string(d.Arguments) != `{"precise":true}` {
			t.Errorf("client call = %+v, want its name and arguments", d)
		}
		if d := got["server_call"]; d.FunctionName != "" || d.Arguments != nil {
			t.Errorf("server call = %+v, want only its id", d)
		}
	})
}

func TestAClientFunctionCallIsSentEvenWhenReportingIsDisabled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		msgs := observerHarness(t, levels(rtvi.ReportDisabled), clientCall(`{}`))
		got := inProgressData(t, msgs)
		if d, ok := got["client_call"]; len(msgs) != 1 || !ok || d.FunctionName != "get_location" ||
			string(d.Arguments) != `{}` {
			t.Fatalf("messages = %+v, want the client call with its name and arguments", msgs)
		}
	})
}

func TestAClientFunctionCallAtFullLevelReportsItsResult(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		params := rtvi.ObserverParams{
			FunctionCallReportLevel: map[string]rtvi.FunctionCallReportLevel{"get_location": rtvi.ReportFull},
		}
		msgs := observerHarness(t, params,
			clientCall(`{"precise":true}`),
			frames.NewFunctionCallResultFrame("client_call", "get_location", json.RawMessage(`{"precise":true}`),
				`{"city":"Lisbon"}`),
		)
		if len(msgs) != 2 {
			t.Fatalf("messages = %+v, want in-progress and stopped", msgs)
		}
		if d := inProgressData(t, msgs)["client_call"]; d.FunctionName != "get_location" ||
			string(d.Arguments) != `{"precise":true}` {
			t.Errorf("in progress = %+v", d)
		}
		var stopped *rtvi.LLMFunctionCallStoppedData
		for _, m := range msgs {
			if d, ok := m.Data.(rtvi.LLMFunctionCallStoppedData); ok {
				stopped = &d
			}
		}
		if stopped == nil || stopped.ToolCallID != "client_call" || stopped.Canceled ||
			stopped.FunctionName != "get_location" {
			t.Fatalf("stopped = %+v", stopped)
		}
		if raw, _ := json.Marshal(stopped.Result); string(raw) != `{"city":"Lisbon"}` {
			t.Errorf("stopped result = %s, want the city", raw)
		}
	})
}
