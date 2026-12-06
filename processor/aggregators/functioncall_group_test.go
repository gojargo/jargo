package aggregators_test

import (
	"testing"
	"testing/synctest"

	"github.com/gojargo/jargo/frames"
)

// announced is the FunctionCallsStartedFrame of one model response asking for
// get_weather (call 1) and get_restaurant (call 2), in groupID.
func announced(groupID string) *frames.FunctionCallsStartedFrame {
	f := frames.NewFunctionCallsStartedFrame([]frames.FunctionCallFromLLM{
		{FunctionName: "get_weather", ToolCallID: "1"},
		{FunctionName: "get_restaurant", ToolCallID: "2"},
	})
	f.GroupID = groupID
	return f
}

// resultsByCall maps each tool result the conversation holds to its call.
func resultsByCall(convo *frames.LLMContext) map[string]string {
	out := map[string]string{}
	for _, r := range toolResults(convo.Messages()) {
		out[r.ID] = r.Content
	}
	return out
}

// TestFunctionCallResultWaitsForAnnouncedSibling checks a sibling announced but
// not yet in progress holds inference. A handler that answers without yielding
// delivers its result before its sibling's in-progress frame; the sibling is
// known from the FunctionCallsStartedFrame, so inference runs once, after both
// results.
func TestFunctionCallResultWaitsForAnnouncedSibling(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("")
		h := newAssistantHarness(t, convo)

		h.task.QueueFrame(announced("group-1"))
		settle()
		h.task.QueueFrames([]frames.Frame{
			frames.NewFunctionCallInProgressFrame("1", "get_weather", nil, true, "group-1"),
			frames.NewFunctionCallResultFrame("1", "get_weather", nil, `{"conditions":"Sunny"}`),
		})
		settle()
		if got := h.generations(); got != 0 {
			t.Fatalf("generation ran %d times while a sibling was announced, want 0", got)
		}
		h.task.QueueFrames([]frames.Frame{
			frames.NewFunctionCallInProgressFrame("2", "get_restaurant", nil, true, "group-1"),
			frames.NewFunctionCallResultFrame("2", "get_restaurant", nil, `{"name":"Pasta Place"}`),
		})
		settle()

		if got := h.generations(); got != 1 {
			t.Errorf("generation ran %d times, want once for the group", got)
		}
		for id, content := range resultsByCall(convo) {
			if content == frames.ToolResultInProgress {
				t.Errorf("call %s is still in progress in the conversation", id)
			}
		}
		if h.assistant.HasFunctionCallsInProgress() {
			t.Error("calls still in progress, want none once the group settled")
		}
	})
}

// TestFunctionCallCancelWaitsForAnnouncedSibling checks a canceled call does
// not run inference while a sibling is only announced.
func TestFunctionCallCancelWaitsForAnnouncedSibling(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAssistantHarness(t, frames.NewLLMContext(""))

		h.task.QueueFrame(announced("group-1"))
		settle()
		h.task.QueueFrame(frames.NewFunctionCallInProgressFrame("1", "get_weather", nil, true, "group-1"))
		// The cancel is a system frame: the in-progress frame lands first.
		settle()
		cancel := frames.NewFunctionCallCancelFrame("1", "get_weather")
		cancel.RunLLM = true
		h.task.QueueFrame(cancel)
		settle()
		if got := h.generations(); got != 0 {
			t.Fatalf("generation ran %d times while a sibling was announced, want 0", got)
		}
		h.task.QueueFrames([]frames.Frame{
			frames.NewFunctionCallInProgressFrame("2", "get_restaurant", nil, true, "group-1"),
			frames.NewFunctionCallResultFrame("2", "get_restaurant", nil, `{"name":"Pasta Place"}`),
		})
		settle()

		if got := h.generations(); got != 1 {
			t.Errorf("generation ran %d times, want once for the group", got)
		}
		if h.assistant.HasFunctionCallsInProgress() {
			t.Error("calls still in progress, want none once the group settled")
		}
	})
}

// TestUngroupedFunctionCallResultsRunInferenceEach checks that without a group
// each result runs inference, even while other calls are announced.
func TestUngroupedFunctionCallResultsRunInferenceEach(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAssistantHarness(t, frames.NewLLMContext(""))

		h.task.QueueFrame(announced(""))
		settle()
		h.task.QueueFrames([]frames.Frame{
			frames.NewFunctionCallInProgressFrame("1", "get_weather", nil, true, ""),
			frames.NewFunctionCallResultFrame("1", "get_weather", nil, `{"conditions":"Sunny"}`),
		})
		settle()
		h.task.QueueFrames([]frames.Frame{
			frames.NewFunctionCallInProgressFrame("2", "get_restaurant", nil, true, ""),
			frames.NewFunctionCallResultFrame("2", "get_restaurant", nil, `{"name":"Pasta Place"}`),
		})
		settle()

		if got := h.generations(); got != 2 {
			t.Errorf("generation ran %d times, want once per result", got)
		}
	})
}

// TestFunctionCallCancelOvertakingInProgressSettlesWhenItLands checks a cancel
// that overtakes its call's in-progress frame settles the call once that frame
// lands.
func TestFunctionCallCancelOvertakingInProgressSettlesWhenItLands(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("")
		h := newAssistantHarness(t, convo)

		h.task.QueueFrame(announced("group-1"))
		settle()
		// Call 1 is interrupted, and its cancel overtakes its in-progress frame.
		h.task.QueueFrame(frames.NewFunctionCallCancelFrame("1", "get_weather"))
		settle()
		h.task.QueueFrames([]frames.Frame{
			frames.NewFunctionCallInProgressFrame("1", "get_weather", nil, true, "group-1"),
			frames.NewFunctionCallInProgressFrame("2", "get_restaurant", nil, true, "group-1"),
			frames.NewFunctionCallResultFrame("2", "get_restaurant", nil, `{"name":"Pasta Place"}`),
		})
		settle()

		if got := h.generations(); got != 1 {
			t.Errorf("generation ran %d times, want once for the group", got)
		}
		if h.assistant.HasFunctionCallsInProgress() {
			t.Error("calls still in progress, want none once the group settled")
		}
		want := map[string]string{"1": frames.ToolResultCanceled, "2": `{"name":"Pasta Place"}`}
		if got := resultsByCall(convo); len(got) != 2 || got["1"] != want["1"] || got["2"] != want["2"] {
			t.Errorf("tool results = %v, want %v", got, want)
		}
	})
}

// TestCancelOvertakingInProgressHoldsTheGroupUntilItLands checks a canceled
// call whose in-progress frame has not landed still holds its group.
func TestCancelOvertakingInProgressHoldsTheGroupUntilItLands(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAssistantHarness(t, frames.NewLLMContext(""))

		h.task.QueueFrame(announced("group-1"))
		settle()
		h.task.QueueFrames([]frames.Frame{
			frames.NewFunctionCallInProgressFrame("1", "get_weather", nil, true, "group-1"),
			frames.NewFunctionCallResultFrame("1", "get_weather", nil, `{"conditions":"sunny"}`),
		})
		// The cancel is a system frame: the result lands first.
		settle()
		// Call 2 times out, and its in-progress frame is still on its way.
		cancel := frames.NewFunctionCallCancelFrame("2", "get_restaurant")
		cancel.RunLLM = true
		h.task.QueueFrame(cancel)
		settle()

		if got := h.generations(); got != 0 {
			t.Errorf("generation ran %d times, want none until the call lands", got)
		}
		if !h.assistant.HasFunctionCallsInProgress() {
			t.Error("no call in progress, want the canceled call held until it lands")
		}
	})
}

// TestLastSiblingCanceledBeforeInProgressRunsInference checks a timeout cancel
// that overtakes its in-progress frame settles the call once that frame lands,
// and, being the group's last word, runs inference.
func TestLastSiblingCanceledBeforeInProgressRunsInference(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("")
		h := newAssistantHarness(t, convo)

		h.task.QueueFrame(announced("group-1"))
		settle()
		h.task.QueueFrames([]frames.Frame{
			frames.NewFunctionCallInProgressFrame("1", "get_weather", nil, true, "group-1"),
			frames.NewFunctionCallResultFrame("1", "get_weather", nil, `{"conditions":"sunny"}`),
		})
		// The cancel is a system frame: the result lands first.
		settle()
		// Call 2 times out, and its cancel overtakes its in-progress frame.
		cancel := frames.NewFunctionCallCancelFrame("2", "get_restaurant")
		cancel.RunLLM = true
		h.task.QueueFrame(cancel)
		settle()
		h.task.QueueFrame(frames.NewFunctionCallInProgressFrame("2", "get_restaurant", nil, true, "group-1"))
		settle()

		if got := h.generations(); got != 1 {
			t.Errorf("generation ran %d times, want once for the group", got)
		}
		if h.assistant.HasFunctionCallsInProgress() {
			t.Error("calls still in progress, want none once the group settled")
		}
		want := map[string]string{"1": `{"conditions":"sunny"}`, "2": frames.ToolResultCanceled}
		if got := resultsByCall(convo); len(got) != 2 || got["1"] != want["1"] || got["2"] != want["2"] {
			t.Errorf("tool results = %v, want %v", got, want)
		}
	})
}
