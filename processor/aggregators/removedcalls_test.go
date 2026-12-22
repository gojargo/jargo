package aggregators_test

import (
	"context"
	"reflect"
	"slices"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline/pipelinetest"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/aggregators"
	"github.com/gojargo/jargo/tasks"
)

// Tests for the function calls a context edit removes, and for the run an edit
// asks for.

func freshStart() []frames.Message { return developer("Fresh start.") }

func callInProgress(id, name string, sync bool, groupID string) *frames.FunctionCallInProgressFrame {
	return frames.NewFunctionCallInProgressFrame(id, name, nil, sync, groupID)
}

func updateFrame(run bool, msgs ...frames.Message) *frames.LLMMessagesUpdateFrame {
	f := frames.NewLLMMessagesUpdateFrame(msgs)
	f.RunLLM = run
	return f
}

func transformFrame(run bool, fn func([]frames.Message) []frames.Message) *frames.LLMMessagesTransformFrame {
	f := frames.NewLLMMessagesTransformFrame(fn)
	f.RunLLM = run
	return f
}

func same(msgs []frames.Message) []frames.Message { return msgs }

func wantMessages(t *testing.T, convo *frames.LLMContext, want []frames.Message) {
	t.Helper()
	if got := convo.Messages(); !reflect.DeepEqual(got, want) {
		t.Fatalf("conversation = %+v, want %+v", got, want)
	}
}

func canceledIDs(t *testing.T, f frames.Frame) []string {
	t.Helper()
	c, ok := f.(*frames.LLMCancelFunctionCallsFrame)
	if !ok {
		t.Fatalf("frame = %T, want *frames.LLMCancelFunctionCallsFrame", f)
	}
	return c.ToolCallIDs
}

func TestUserMessagesUpdateCancelsTheCallsItRemoves(t *testing.T) {
	convo := frames.NewLLMContext("")
	convo.AddToolResult(frames.ToolResult{ID: "1", Content: frames.ToolResultInProgress})
	convo.AddMessage(frames.NewAsyncToolStartedMessage("2"))
	convo.AddToolResult(frames.ToolResult{ID: "3", Content: "done"})
	down, _ := pipelinetest.RunTest(t, aggregators.New(convo).User(), pipelinetest.Options{
		FramesToSend: []frames.Frame{updateFrame(false)},
		ExpectedDownFrames: []frames.Frame{
			&frames.SpeechControlParamsFrame{}, &frames.SpeechControlParamsFrame{},
			&frames.LLMCancelFunctionCallsFrame{},
		},
	})
	if got := canceledIDs(t, down[len(down)-1]); !slices.Equal(got, []string{"1", "2"}) {
		t.Fatalf("canceled = %v, want [1 2]", got)
	}
}

// A replaced context leaves a call's result nowhere to go, sync or async.
func TestAssistantMessagesUpdateCancelsTheCallsItRemoves(t *testing.T) {
	convo := frames.NewLLMContext("")
	assistant := aggregators.New(convo).Assistant()
	_, up := pipelinetest.RunTest(t, assistant, pipelinetest.Options{
		FramesToSend: []frames.Frame{
			callInProgress("1", "get_weather", true, ""),
			callInProgress("2", "lookup", false, ""),
			pipelinetest.NewSleepFrame(),
			updateFrame(false, freshStart()...),
			pipelinetest.NewSleepFrame(),
			// Results already on their way when the calls were canceled.
			frames.NewFunctionCallResultFrame("1", "get_weather", nil, `{"sky":"clear"}`),
			frames.NewFunctionCallResultFrame("2", "lookup", nil, `{"answer":42}`),
		},
		ExpectedDownFrames: []frames.Frame{},
		ExpectedUpFrames:   []frames.Frame{&frames.LLMCancelFunctionCallsFrame{}},
	})
	if got := canceledIDs(t, up[0]); !slices.Equal(got, []string{"1", "2"}) {
		t.Fatalf("canceled = %v, want [1 2]", got)
	}
	wantMessages(t, convo, freshStart())
	if assistant.HasFunctionCallsInProgress() {
		t.Fatal("a removed call is still in progress")
	}
}

func TestCancelOfARemovedCallLeavesTheContextAlone(t *testing.T) {
	convo := frames.NewLLMContext("")
	assistant := aggregators.New(convo).Assistant()
	pipelinetest.RunTest(t, assistant, pipelinetest.Options{
		FramesToSend: []frames.Frame{
			callInProgress("1", "lookup", false, ""),
			pipelinetest.NewSleepFrame(),
			updateFrame(false, freshStart()...),
			pipelinetest.NewSleepFrame(),
			frames.NewFunctionCallCancelFrame("1", "lookup"),
		},
		ExpectedDownFrames: []frames.Frame{},
	})
	wantMessages(t, convo, freshStart())
	if assistant.HasFunctionCallsInProgress() {
		t.Fatal("a removed call is still in progress")
	}
}

// Call 2 settles after an edit removed call 1 of its group, whatever arrives
// late for call 1.
func TestARemovedCallDoesNotHoldItsGroup(t *testing.T) {
	removeFirstCall := func(msgs []frames.Message) []frames.Message {
		return slices.DeleteFunc(msgs, func(m frames.Message) bool {
			return slices.ContainsFunc(m.ToolResults, func(r frames.ToolResult) bool { return r.ID == "1" }) ||
				slices.ContainsFunc(m.ToolCalls, func(c frames.ToolCall) bool { return c.ID == "1" })
		})
	}
	for name, late := range map[string]frames.Frame{
		"until its cancel": frames.NewFunctionCallCancelFrame("1", "lookup"),
		"until its result": frames.NewFunctionCallResultFrame("1", "lookup", nil, `{"answer":1}`),
	} {
		t.Run(name, func(t *testing.T) {
			convo := frames.NewLLMContext("")
			pipelinetest.RunTest(t, aggregators.New(convo).Assistant(), pipelinetest.Options{
				FramesToSend: []frames.Frame{
					callInProgress("1", "lookup", true, "group-1"),
					callInProgress("2", "lookup", true, "group-1"),
					pipelinetest.NewSleepFrame(),
					transformFrame(false, removeFirstCall),
					pipelinetest.NewSleepFrame(),
					frames.NewFunctionCallResultFrame("2", "lookup", nil, `{"answer":42}`),
					pipelinetest.NewSleepFrame(),
					late,
				},
				ExpectedDownFrames: []frames.Frame{},
				ExpectedUpFrames:   []frames.Frame{&frames.LLMCancelFunctionCallsFrame{}, &frames.LLMContextFrame{}},
			})
			msgs := convo.Messages()
			if len(msgs) != 2 || len(msgs[0].ToolCalls) != 1 || len(msgs[1].ToolResults) != 1 {
				t.Fatalf("conversation = %+v, want call 2 and its result", msgs)
			}
		})
	}
}

// The edit's run waits for the queued result, which is then dropped.
func TestResultOfARemovedCallReleasesTheRunTheEditAskedFor(t *testing.T) {
	convo := frames.NewLLMContext("")
	fresh := []frames.Message{{Role: frames.RoleUser, Text: "Fresh start."}}
	pipelinetest.RunTest(t, aggregators.New(convo).Assistant(), pipelinetest.Options{
		FramesToSend: []frames.Frame{
			callInProgress("1", "lookup", false, ""),
			pipelinetest.NewSleepFrame(),
			updateFrame(true, fresh...),
			frames.NewFunctionCallResultFrame("1", "lookup", nil, `{"answer":42}`),
		},
		ExpectedDownFrames: []frames.Frame{},
		ExpectedUpFrames:   []frames.Frame{&frames.LLMCancelFunctionCallsFrame{}, &frames.LLMContextFrame{}},
	})
	wantMessages(t, convo, fresh)
}

// A call whose messages survive the edit is not canceled and settles in place.
func TestContextEditKeepingACallLeavesItRunning(t *testing.T) {
	convo := frames.NewLLMContext("")
	result := frames.NewFunctionCallResultFrame("1", "get_weather", nil, `{"sky":"clear"}`)
	result.RunLLM = new(false)
	pipelinetest.RunTest(t, aggregators.New(convo).Assistant(), pipelinetest.Options{
		FramesToSend: []frames.Frame{
			callInProgress("1", "get_weather", true, ""),
			pipelinetest.NewSleepFrame(),
			transformFrame(false, func(msgs []frames.Message) []frames.Message {
				return append(freshStart(), msgs...)
			}),
			pipelinetest.NewSleepFrame(),
			result,
		},
		ExpectedDownFrames: []frames.Frame{},
		ExpectedUpFrames:   []frames.Frame{},
	})
	msgs := convo.Messages()
	last := msgs[len(msgs)-1]
	if len(last.ToolResults) != 1 || last.ToolResults[0].ID != "1" || last.ToolResults[0].Content != `{"sky":"clear"}` {
		t.Fatalf("last message = %+v, want call 1's result", last)
	}
}

func TestAnUpdateAskingToRunWaitsForTheBotToStopSpeaking(t *testing.T) {
	for name, edit := range map[string]func() frames.Frame{
		"update":    func() frames.Frame { return updateFrame(true) },
		"transform": func() frames.Frame { return transformFrame(true, same) },
	} {
		t.Run(name, func(t *testing.T) {
			pipelinetest.RunTest(t, aggregators.New(frames.NewLLMContext("")).Assistant(), pipelinetest.Options{
				FramesToSend: []frames.Frame{
					frames.NewBotStartedSpeakingFrame(), edit(), pipelinetest.NewSleepFrame(),
				},
				ExpectedDownFrames: []frames.Frame{&frames.BotStartedSpeakingFrame{}},
				ExpectedUpFrames:   []frames.Frame{},
			})
			pipelinetest.RunTest(t, aggregators.New(frames.NewLLMContext("")).Assistant(), pipelinetest.Options{
				FramesToSend: []frames.Frame{
					frames.NewBotStartedSpeakingFrame(), edit(), pipelinetest.NewSleepFrame(),
					frames.NewBotStoppedSpeakingFrame(),
				},
				ExpectedDownFrames: []frames.Frame{&frames.BotStartedSpeakingFrame{}, &frames.BotStoppedSpeakingFrame{}},
				ExpectedUpFrames:   []frames.Frame{&frames.LLMContextFrame{}},
			})
		})
	}
}

// A burst of edits is one run, whatever the last one asks.
func TestUpdatesQueuedTogetherRunInferenceOnce(t *testing.T) {
	pipelinetest.RunTest(t, aggregators.New(frames.NewLLMContext("")).Assistant(), pipelinetest.Options{
		FramesToSend: []frames.Frame{
			pipelinetest.NewSleepFrame(),
			updateFrame(true),
			transformFrame(true, same),
			transformFrame(false, same),
		},
		ExpectedDownFrames: []frames.Frame{},
		ExpectedUpFrames:   []frames.Frame{&frames.LLMContextFrame{}},
	})
}

// The append waits for the transform queued behind it, which then fails.
func TestATransformThatPanicsReleasesTheRunAnEarlierAppendAskedFor(t *testing.T) {
	convo := frames.NewLLMContext("")
	_, up := pipelinetest.RunTest(t, aggregators.New(convo).Assistant(), pipelinetest.Options{
		FramesToSend: []frames.Frame{
			appendFrame("Note.", true),
			transformFrame(false, func(msgs []frames.Message) []frames.Message { return msgs[:-len(msgs)] }),
			pipelinetest.NewSleepFrame(),
		},
	})
	wantMessages(t, convo, developer("Note."))
	if got := upstreamContextFrames(up); got != 1 {
		t.Errorf("context frames upstream = %d, want 1", got)
	}
	failures := 0
	for _, f := range up {
		if _, ok := f.(*frames.ErrorFrame); ok {
			failures++
		}
	}
	if failures != 1 {
		t.Errorf("errors upstream = %d, want 1", failures)
	}
}

// parkFrame parks an aggregator when it is processed.
type parkFrame struct{ frames.BaseDataFrame }

func newParkFrame() *parkFrame {
	return &parkFrame{BaseDataFrame: frames.NewBaseDataFrame("parkFrame")}
}

// The cancellation's run goes out with an edit that asks for none itself. The
// cancellation is a system frame, so it is handled while the edit still waits in
// the aggregator's queue.
func TestFunctionCallCancelRunLLMWithAQuietEditQueuedBehindIt(t *testing.T) {
	for name, queued := range map[string]frames.Frame{
		"update":    updateFrame(false, developer("Note.")...),
		"transform": transformFrame(false, same),
		"append":    appendFrame("Note.", false),
	} {
		t.Run(name, func(t *testing.T) {
			assistant := aggregators.New(frames.NewLLMContext("")).Assistant()
			var parked, resumed, canceled tasks.Event
			assistant.Events().Add(processor.EventBeforeProcessFrame, func(ctx context.Context, _ any, args ...any) {
				if _, ok := args[0].(*parkFrame); !ok {
					return
				}
				parked.Set()
				_ = resumed.Wait(ctx, tasks.Current())
			})
			assistant.Events().Add(processor.EventAfterProcessFrame, func(_ context.Context, _ any, args ...any) {
				if _, ok := args[0].(*frames.FunctionCallCancelFrame); ok {
					canceled.Set()
				}
			})
			cancel := frames.NewFunctionCallCancelFrame("1", "get_weather")
			cancel.RunLLM = true
			_, up := pipelinetest.RunTest(t, assistant, pipelinetest.Options{
				FramesToSend: []frames.Frame{
					callInProgress("1", "get_weather", false, ""),
					pipelinetest.NewSleepFrame(),
					newParkFrame(),
					pipelinetest.NewWaitUntilFrame(parked.IsSet),
					queued,
					pipelinetest.NewWaitUntilFrame(func() bool {
						return assistant.HasQueuedFrame(func(f frames.Frame) bool { return f == queued })
					}),
					cancel,
					pipelinetest.NewWaitUntilFrame(canceled.IsSet),
					pipelinetest.NewWaitUntilFrame(func() bool { resumed.Set(); return true }),
					pipelinetest.NewSleepFrame(),
				},
			})
			if got := upstreamContextFrames(up); got != 1 {
				t.Fatalf("context frames upstream = %d, want 1", got)
			}
		})
	}
}
