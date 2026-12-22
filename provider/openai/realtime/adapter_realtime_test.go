package realtime

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/service/llm/adapter"
)

func TestIDForLLMSpecificMessages(t *testing.T) {
	if got := (&Adapter{}).IDForLLMSpecificMessages(); got != "openai-realtime" {
		t.Errorf("id = %q, want openai-realtime", got)
	}
}

// weatherTool is the tool the adapter tests describe.
func weatherTool() frames.Tool {
	return frames.Tool{
		Name:        "get_weather",
		Description: "Get the weather in a given location",
		Parameters: json.RawMessage(`{"type":"object","properties":{
			"location":{"type":"string","description":"The city, e.g. San Francisco"},
			"format":{"type":"string","enum":["celsius","fahrenheit"],"description":"The temperature unit to use."}
		},"required":["location","format"]}`),
	}
}

// asJSON normalizes a value through its JSON encoding, for comparison.
func asJSON(t *testing.T, v any) any {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var out any
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	return out
}

// weatherExpected is the tool in the Realtime API's form.
const weatherExpected = `{
	"type": "function",
	"name": "get_weather",
	"description": "Get the weather in a given location",
	"parameters": {
		"type": "object",
		"properties": {
			"location": {"type": "string", "description": "The city, e.g. San Francisco"},
			"format": {"type": "string", "enum": ["celsius", "fahrenheit"], "description": "The temperature unit to use."}
		},
		"required": ["location", "format"]
	}
}`

func TestOpenAIRealtimeAdapter(t *testing.T) {
	got := (&Adapter{}).ToProviderToolsFormat(frames.ToolsSchema{Standard: []frames.Tool{weatherTool()}})
	var want any
	_ = json.Unmarshal([]byte("["+weatherExpected+"]"), &want)
	if g := asJSON(t, got); !reflect.DeepEqual(g, want) {
		t.Errorf("tools = %v, want %v", g, want)
	}
}

func TestOpenAIRealtimeAdapterWithCustomTools(t *testing.T) {
	search := map[string]any{"type": "tool_search"}
	got := (&Adapter{}).ToProviderToolsFormat(frames.ToolsSchema{
		Standard: []frames.Tool{weatherTool()},
		Custom:   map[frames.AdapterType][]any{frames.AdapterTypeOpenAI: {search}},
	})
	var want any
	_ = json.Unmarshal([]byte("["+weatherExpected+`, {"type": "tool_search"}]`), &want)
	if g := asJSON(t, got); !reflect.DeepEqual(g, want) {
		t.Errorf("tools = %v, want %v", g, want)
	}
}

// A conversation keeps its system prompt beside its messages, so an initial
// system message is the conversation's prompt here.

func params(t *testing.T, convo *frames.LLMContext, instruction string) Params {
	t.Helper()
	p, err := (&Adapter{}).LLMInvocationParams(t.Context(), convo, adapter.Options{SystemInstruction: instruction})
	if err != nil {
		t.Fatalf("params: %v", err)
	}
	return p
}

func TestSystemMessageExtractedAsInstruction(t *testing.T) {
	convo := frames.NewLLMContext("You are helpful.")
	convo.AddUserMessage("Hello")
	p := params(t, convo, "")
	if p.SystemInstruction != "You are helpful." || len(p.Messages) != 1 {
		t.Errorf("params = %+v, want the prompt as the instruction and one item", p)
	}
}

// A developer message opening the conversation is an item, not the instruction.
func TestDeveloperMessageBecomesASystemItem(t *testing.T) {
	convo := frames.NewLLMContext("")
	convo.AddMessage(frames.Message{Role: frames.RoleDeveloper, Text: "Extra context."})
	convo.AddUserMessage("Hello")
	p := params(t, convo, "")
	if p.SystemInstruction != "" || len(p.Messages) != 2 ||
		p.Messages[0].Role != "system" || p.Messages[1].Role != "user" {
		t.Errorf("params = %+v, want no instruction, a system item and a user item", p)
	}
}

func TestSubsequentDeveloperMessageBecomesASystemItem(t *testing.T) {
	convo := frames.NewLLMContext("You are helpful.")
	convo.AddMessage(frames.Message{Role: frames.RoleDeveloper, Text: "Extra context."})
	p := params(t, convo, "")
	if p.SystemInstruction != "You are helpful." || len(p.Messages) != 1 || p.Messages[0].Role != "system" {
		t.Errorf("params = %+v, want the instruction and one system item", p)
	}
}

func TestEmptyMessages(t *testing.T) {
	p := params(t, frames.NewLLMContext(""), "")
	if len(p.Messages) != 0 || p.SystemInstruction != "" {
		t.Errorf("params = %+v, want nothing", p)
	}
}

// adapterCaptureWarnings routes the default logger to a buffer until the returned
// function is called.
func adapterCaptureWarnings(t *testing.T) (*bytes.Buffer, func()) {
	t.Helper()
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn})))
	return &buf, func() { slog.SetDefault(prev) }
}

func TestBothSystemInstructionAndSystemMessageWarns(t *testing.T) {
	buf, restore := adapterCaptureWarnings(t)
	defer restore()
	convo := frames.NewLLMContext("You are helpful.")
	convo.AddUserMessage("Hello")
	p := params(t, convo, "Be concise.")
	if p.SystemInstruction != "Be concise." {
		t.Errorf("instruction = %q, want the one given", p.SystemInstruction)
	}
	if n := strings.Count(buf.String(), "level=WARN"); n != 1 {
		t.Errorf("warnings = %d, want one: %q", n, buf.String())
	}
}

func TestBothSystemInstructionAndDeveloperMessageNoWarning(t *testing.T) {
	buf, restore := adapterCaptureWarnings(t)
	defer restore()
	convo := frames.NewLLMContext("")
	convo.AddMessage(frames.Message{Role: frames.RoleDeveloper, Text: "Extra context."})
	convo.AddUserMessage("Hello")
	p := params(t, convo, "Be concise.")
	if p.SystemInstruction != "Be concise." {
		t.Errorf("instruction = %q, want the one given", p.SystemInstruction)
	}
	if buf.Len() != 0 {
		t.Errorf("warned %q, want nothing", buf.String())
	}
}

func TestSystemInstructionOnly(t *testing.T) {
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("Hello")
	if p := params(t, convo, "Be concise."); p.SystemInstruction != "Be concise." {
		t.Errorf("instruction = %q, want the one given", p.SystemInstruction)
	}
}

// An adapter sets a conversation up with an item for each message.

func TestEachMessageGetsAnItemInTheRoleTheAdapterGivesIt(t *testing.T) {
	convo := frames.NewLLMContext("")
	convo.AddMessages([]frames.Message{
		{Role: frames.RoleUser, Text: "Hello"},
		{Role: frames.RoleAssistant, Text: "Hi there."},
		{Role: frames.RoleSystem, Text: "The caller is a Platinum member."},
		{Role: frames.RoleDeveloper, Text: "Keep it short."},
	})
	p := params(t, convo, "")
	want := [][4]string{
		{"message", "user", "input_text", "Hello"},
		{"message", "assistant", "output_text", "Hi there."},
		{"message", "system", "input_text", "The caller is a Platinum member."},
		{"message", "system", "input_text", "Keep it short."},
	}
	var got [][4]string
	for _, item := range p.Messages {
		got = append(got, [4]string{item.Type, item.Role, item.Content[0].Type, item.Content[0].Text})
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("items = %v, want %v", got, want)
	}
	wantItemMessages(t, p, convo.MessagePointers()...)
}

// wantItemMessages checks the items were made from messages, behind the pointers
// the conversation holds them by.
func wantItemMessages(t *testing.T, p Params, messages ...*frames.Message) {
	t.Helper()
	if !slices.Equal(p.ItemMessages, messages) {
		t.Errorf("item messages = %v, want the conversation's own %v", p.ItemMessages, messages)
	}
}

func TestAFunctionCallAndItsResultGetAnItemEach(t *testing.T) {
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("Weather?")
	convo.AddAssistantToolCall(frames.ToolCall{
		ID: "call_1", Name: "get_weather", Args: json.RawMessage(`{"city": "Lisbon"}`),
	})
	convo.AddToolResult(frames.ToolResult{ID: "call_1", Name: "get_weather", Content: "sunny"})
	p := params(t, convo, "")
	if len(p.Messages) != 3 {
		t.Fatalf("items = %+v, want three", p.Messages)
	}
	call, output := p.Messages[1], p.Messages[2]
	if call.Type != "function_call" || call.CallID != "call_1" || call.Name != "get_weather" ||
		call.Arguments != `{"city": "Lisbon"}` {
		t.Errorf("call = %+v", call)
	}
	if output.Type != "function_call_output" || output.CallID != "call_1" || output.Output == nil ||
		*output.Output != "sunny" {
		t.Errorf("output = %+v", output)
	}
	wantItemMessages(t, p, convo.MessagePointers()...)
}

func TestAFunctionCallWithNoResultYetGetsNoOutputItem(t *testing.T) {
	convo := frames.NewLLMContext("")
	convo.AddAssistantToolCall(frames.ToolCall{ID: "call_1", Name: "get_weather", Args: json.RawMessage(`{}`)})
	convo.AddToolResult(frames.ToolResult{ID: "call_1", Name: "get_weather", Content: frames.ToolResultInProgress})
	p := params(t, convo, "")
	if len(p.Messages) != 1 || p.Messages[0].Type != "function_call" {
		t.Errorf("items = %+v, want the call alone", p.Messages)
	}
}

func TestAMessageWithNoTextGetsNoItem(t *testing.T) {
	convo := frames.NewLLMContext("")
	convo.AddMessage(frames.Message{Role: frames.RoleAssistant})
	own := (&Adapter{}).IDForLLMSpecificMessages()
	convo.AddMessage(frames.NewLLMSpecificMessage(own, map[string]any{"anything": "opaque"}))
	convo.AddUserMessage("Hello")
	p := params(t, convo, "")
	if len(p.Messages) != 1 || p.Messages[0].Role != "user" {
		t.Errorf("items = %+v, want the user message alone", p.Messages)
	}
}

// A system message the conversation opens with is the session's instruction, when
// the conversation has no prompt beside its messages.
func TestALeadingSystemMessageIsTheInstruction(t *testing.T) {
	convo := frames.NewLLMContext("")
	convo.AddMessage(frames.Message{Role: frames.RoleSystem, Text: "You are helpful."})
	convo.AddUserMessage("Hello")
	p := params(t, convo, "")
	if p.SystemInstruction != "You are helpful." || len(p.Messages) != 1 || p.Messages[0].Role != "user" {
		t.Errorf("params = %+v, want the instruction and the user's item", p)
	}
}

// A single user message goes in as it stands, as an input_text item.
func TestASingleUserMessageGoesInAsItStands(t *testing.T) {
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("Hello")
	p := params(t, convo, "")
	item := p.Messages[0]
	if item.Type != "message" || item.Role != "user" || item.ID == "" ||
		len(item.Content) != 1 || item.Content[0].Type != "input_text" || item.Content[0].Text != "Hello" {
		t.Errorf("item = %+v, want the user's text", item)
	}
}

// The session's tools are the conversation's own when it has any, else the
// configured ones, with the built-in tools riding along.
func TestTheSessionToolsAreSettledLikeARealtimeSessions(t *testing.T) {
	a := &Adapter{}
	a.SetBuiltin(adapter.Builtin{Tool: frames.Tool{Name: "delegate"}})
	names := func(convo *frames.LLMContext, service frames.ToolsSchema) []string {
		p, err := a.LLMInvocationParams(t.Context(), convo, adapter.Options{ServiceTools: service})
		if err != nil {
			t.Fatalf("params: %v", err)
		}
		var out []string
		for _, tool := range p.Tools {
			name, _ := tool["name"].(string)
			out = append(out, name)
		}
		return out
	}
	service := frames.ToolsSchema{Standard: []frames.Tool{{Name: "sample"}}}
	withTools := frames.NewLLMContext("")
	withTools.SetTools([]frames.Tool{{Name: "from_context"}})
	if got := names(withTools, service); !reflect.DeepEqual(got, []string{"from_context", "delegate"}) {
		t.Errorf("tools = %v, want the conversation's and the built-in", got)
	}
	if got := names(frames.NewLLMContext(""), service); !reflect.DeepEqual(got, []string{"sample", "delegate"}) {
		t.Errorf("tools = %v, want the configured ones and the built-in", got)
	}
	if got := names(frames.NewLLMContext(""), frames.ToolsSchema{}); !reflect.DeepEqual(got, []string{"delegate"}) {
		t.Errorf("tools = %v, want the built-in alone when the service has none", got)
	}
	bare, err := (&Adapter{}).LLMInvocationParams(t.Context(), frames.NewLLMContext(""), adapter.Options{})
	if err != nil {
		t.Fatalf("params: %v", err)
	}
	if len(bare.Tools) != 0 {
		t.Errorf("tools = %v, want none from an adapter with nothing configured", bare.Tools)
	}
}

// TestMessagesForLoggingElidesAudioData checks the logged conversation carries
// its system prompt and messages, with an audio part's data elided.
func TestMessagesForLoggingElidesAudioData(t *testing.T) {
	c := frames.NewLLMContext("be brief")
	c.SetMessages([]frames.Message{{Role: frames.RoleUser, Content: []frames.ContentPart{
		{Type: frames.ContentPartInputAudio, InputAudio: frames.ContentInputAudio{Data: "UklGRg==", Format: "wav"}},
	}}})
	logged := (&Adapter{}).MessagesForLogging(c)
	want := []map[string]any{
		{"role": "system", "content": "be brief"},
		{"role": "user", "content": []any{map[string]any{
			"type": "input_audio", "input_audio": map[string]any{"data": "...", "format": "wav"},
		}}},
	}
	if !reflect.DeepEqual(logged, want) {
		t.Errorf("logged %v, want %v", logged, want)
	}
}
