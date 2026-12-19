package omnio_test

import (
	"encoding/json"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/provider/soniox/omnio"
	"github.com/gojargo/jargo/service/llm/adapter"
)

//nolint:gochecknoglobals // a fixed tool
var weather = frames.Tool{
	Name:        "get_current_weather",
	Description: "Get the current weather.",
	Parameters:  json.RawMessage(`{"type":"object","properties":{"location":{"type":"string"}},"required":["location"]}`),
}

func toolCallMessage(callIDs ...string) frames.Message {
	m := frames.Message{Role: frames.RoleAssistant}
	for _, id := range callIDs {
		m.ToolCalls = append(m.ToolCalls, frames.ToolCall{
			ID: id, Name: "get_current_weather", Args: json.RawMessage(`{"location":"Pune"}`),
		})
	}
	return m
}

func toolResultMessage(callID, content string) frames.Message {
	return frames.Message{Role: frames.RoleUser, ToolResults: []frames.ToolResult{{ID: callID, Content: content}}}
}

func contextOf(messages ...frames.Message) *frames.LLMContext {
	convo := frames.NewLLMContext("")
	convo.AddMessages(messages)
	return convo
}

func invocationParams(t *testing.T, a *omnio.Adapter, convo *frames.LLMContext, instruction string) omnio.Params {
	t.Helper()
	params, err := a.LLMInvocationParams(t.Context(), convo, adapter.Options{SystemInstruction: instruction})
	if err != nil {
		t.Fatal(err)
	}
	return params
}

func asJSON(t *testing.T, v any) string {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func wantJSON(t *testing.T, got any, want string) {
	t.Helper()
	var g, w any
	if err := json.Unmarshal([]byte(asJSON(t, got)), &g); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(want), &w); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(g, w) {
		t.Fatalf("got %s\nwant %s", asJSON(t, got), want)
	}
}

func TestProviderID(t *testing.T) {
	t.Parallel()
	if id := (&omnio.Adapter{}).IDForLLMSpecificMessages(); id != "soniox-omnio" {
		t.Fatalf("id = %q", id)
	}
}

func TestToolsConvertToOmnioFunctionTools(t *testing.T) {
	t.Parallel()
	tools := (&omnio.Adapter{}).ToProviderToolsFormat(frames.ToolsSchema{
		Standard: []frames.Tool{weather},
		Custom:   map[frames.AdapterType][]any{frames.AdapterTypeOpenAI: {map[string]any{"type": "web_search"}}},
	})

	wantJSON(t, tools, `[{
		"type": "function",
		"name": "get_current_weather",
		"description": "Get the current weather.",
		"parameters": {"type": "object", "properties": {"location": {"type": "string"}}, "required": ["location"]}
	}]`)
}

func TestContextToolsReachTheInvocationParams(t *testing.T) {
	t.Parallel()
	convo := contextOf(frames.Message{Role: frames.RoleUser, Text: "Weather?"})
	convo.SetTools([]frames.Tool{weather})

	params := invocationParams(t, &omnio.Adapter{}, convo, "")

	if len(params.Tools) != 1 || params.Tools[0]["name"] != "get_current_weather" {
		t.Fatalf("tools = %v", params.Tools)
	}
}

func TestALeadingSystemMessageBecomesTheInstructions(t *testing.T) {
	t.Parallel()
	convo := contextOf(
		frames.Message{Role: frames.RoleSystem, Text: "Be brief."},
		frames.Message{Role: frames.RoleUser, Text: "Hi."},
	)

	params := invocationParams(t, &omnio.Adapter{}, convo, "")

	if params.Instructions != "Be brief." {
		t.Fatalf("instructions = %q", params.Instructions)
	}
	wantJSON(t, params.History, `[{"type": "user_input", "text": "Hi."}]`)
}

func TestASettingsSystemInstructionWinsOverTheContext(t *testing.T) {
	t.Parallel()
	convo := contextOf(frames.Message{Role: frames.RoleSystem, Text: "From context."})

	params := invocationParams(t, &omnio.Adapter{}, convo, "From settings.")

	if params.Instructions != "From settings." {
		t.Fatalf("instructions = %q", params.Instructions)
	}
	wantJSON(t, params.History, `[]`)
}

func TestAnEmptyContextHasNoInstructions(t *testing.T) {
	t.Parallel()
	params := invocationParams(t, &omnio.Adapter{}, frames.NewLLMContext(""), "")

	if params.Instructions != "" {
		t.Fatalf("instructions = %q", params.Instructions)
	}
	wantJSON(t, params.History, `[]`)
	wantJSON(t, params.Tools, `[]`)
}

func TestAConversationBecomesHistoryItems(t *testing.T) {
	t.Parallel()
	checking := toolCallMessage("call_1")
	checking.Text = "Let me check."
	convo := contextOf(
		frames.Message{Role: frames.RoleSystem, Text: "Be brief."},
		frames.Message{
			Role:    frames.RoleUser,
			Content: []frames.ContentPart{{Type: frames.ContentPartText, Text: "Weather in Pune?"}},
		},
		checking,
		toolResultMessage("call_1", `{"temp": 30}`),
		toolCallMessage("call_2"),
		toolResultMessage("call_2", frames.ToolResultCanceled),
		toolCallMessage("call_3"),
		toolResultMessage("call_3", frames.ToolResultInProgress),
		frames.Message{Role: frames.RoleDeveloper, Text: "The user is on the checkout page."},
		frames.Message{Role: frames.RoleSystem, Text: "The order shipped."},
		frames.Message{Role: frames.RoleAssistant, Text: "It's 30 degrees."},
	)

	params := invocationParams(t, &omnio.Adapter{}, convo, "")

	call := `"type": "tool_call", "name": "get_current_weather", "arguments": "{\"location\":\"Pune\"}"`
	//nolint:misspell // the wire value
	wantJSON(t, params.History, `[
		{"type": "user_input", "text": "Weather in Pune?"},
		{"type": "agent_output", "text": "Let me check."},
		{`+call+`, "call_id": "call_1"},
		{"type": "tool_result", "call_id": "call_1", "output": "{\"temp\": 30}", "status": "ok"},
		{`+call+`, "call_id": "call_2"},
		{"type": "tool_result", "call_id": "call_2", "output": "", "status": "cancelled"},
		{`+call+`, "call_id": "call_3"},
		{"type": "event", "source": "system", "content": "The user is on the checkout page."},
		{"type": "event", "source": "system", "content": "The order shipped."},
		{"type": "agent_output", "text": "It's 30 degrees."}
	]`)
}

func TestMessagesWithoutAHistoryFormAreSkipped(t *testing.T) {
	t.Parallel()
	image := frames.ContentPart{Type: frames.ContentPartImageURL, ImageURL: "data:image/png;base64,AAAA"}
	convo := contextOf(
		frames.Message{Role: frames.RoleUser, Content: []frames.ContentPart{image}},
		frames.NewAsyncToolStartedMessage("call_1"),
		frames.Message{Role: frames.RoleUser, Text: "Hi."},
	)

	params := invocationParams(t, &omnio.Adapter{}, convo, "")

	wantJSON(t, params.History, `[{"type": "user_input", "text": "Hi."}]`)
}

func TestAnOmnioSpecificMessageIsAHistoryItemAsIs(t *testing.T) {
	t.Parallel()
	a := &omnio.Adapter{}
	convo := contextOf(
		frames.Message{Role: frames.RoleUser, Text: "Hi."},
		adapter.CreateLLMSpecificMessage(a, map[string]any{"type": "interruption"}),
		frames.NewLLMSpecificMessage("other", map[string]any{"role": "user", "content": "Ignored."}),
	)

	params := invocationParams(t, a, convo, "")

	wantJSON(t, params.History, `[{"type": "user_input", "text": "Hi."}, {"type": "interruption"}]`)
}

func TestHistoryKeepsTheMostRecentItemsWithinTheCharacterLimit(t *testing.T) {
	t.Parallel()
	half := strings.Repeat("x", omnio.MaxHistoryChars/2)
	convo := contextOf(
		frames.Message{Role: frames.RoleUser, Text: "oldest"},
		frames.Message{Role: frames.RoleAssistant, Text: half},
		frames.Message{Role: frames.RoleUser, Text: half},
	)

	params := invocationParams(t, &omnio.Adapter{}, convo, "")

	wantJSON(t, params.History,
		`[{"type": "agent_output", "text": "`+half+`"}, {"type": "user_input", "text": "`+half+`"}]`)
}

func TestHistoryKeepsTheMostRecentItemsWithinTheItemLimit(t *testing.T) {
	t.Parallel()
	convo := frames.NewLLMContext("")
	for i := range omnio.MaxHistoryItems + 2 {
		convo.AddMessage(frames.Message{Role: frames.RoleUser, Text: strconv.Itoa(i)})
	}

	params := invocationParams(t, &omnio.Adapter{}, convo, "")

	if len(params.History) != omnio.MaxHistoryItems {
		t.Fatalf("history has %d items", len(params.History))
	}
	wantJSON(t, params.History[0], `{"type": "user_input", "text": "2"}`)
}

func TestTruncatedHistoryDropsResultsWhoseCallWasDropped(t *testing.T) {
	t.Parallel()
	convo := contextOf(
		toolCallMessage("call_1", "call_2"),
		toolResultMessage("call_1", "one"),
		toolResultMessage("call_2", "two"),
	)
	for i := range omnio.MaxHistoryItems - 3 {
		convo.AddMessage(frames.Message{Role: frames.RoleUser, Text: strconv.Itoa(i)})
	}

	params := invocationParams(t, &omnio.Adapter{}, convo, "")

	history := params.History
	if history[0]["type"] != "tool_call" || history[0]["call_id"] != "call_2" {
		t.Fatalf("first item = %v", history[0])
	}
	wantJSON(t, history[1], `{"type": "tool_result", "call_id": "call_2", "output": "two", "status": "ok"}`)
	if len(history) != omnio.MaxHistoryItems-1 {
		t.Fatalf("history has %d items", len(history))
	}
}

func TestMessagesForLoggingReplaceBinaryData(t *testing.T) {
	t.Parallel()
	image := frames.ContentPart{
		Type:     frames.ContentPartImageURL,
		ImageURL: "data:image/png;base64," + strings.Repeat("A", 5000),
	}
	convo := contextOf(frames.Message{Role: frames.RoleUser, Content: []frames.ContentPart{image}})

	logged := (&omnio.Adapter{}).MessagesForLogging(convo)

	if text := asJSON(t, logged); len(text) >= 200 {
		t.Fatalf("logged = %s", text)
	}
}
