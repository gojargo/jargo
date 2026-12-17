package chat

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"reflect"
	"strings"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/service/llm/adapter"
)

// capturedWarnings swaps the default logger for one writing into a buffer and
// returns a reader for what was logged, restoring the logger when the test ends.
// The conflict between an instruction and a conversation's own prompt is
// reported rather than returned, so reading the log is how a test sees it.
func capturedWarnings(t *testing.T) func() string {
	t.Helper()
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return buf.String
}

// roles returns the role of each message, which is what most of these tests
// compare.
func roles(msgs []Message) []string {
	out := make([]string, 0, len(msgs))
	for _, m := range msgs {
		out = append(out, m.Role)
	}
	return out
}

// wantRoles fails unless the messages carry exactly the given roles in order.
func wantRoles(t *testing.T, msgs []Message, want ...string) {
	t.Helper()
	got := roles(msgs)
	if len(got) != len(want) {
		t.Fatalf("roles = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("message %d role = %q, want %q", i, got[i], want[i])
		}
	}
}

// paramsOf converts a conversation and fails the test if the conversion did.
func paramsOf(t *testing.T, convo *frames.LLMContext, opts adapter.Options) Params {
	t.Helper()
	p, err := (&Adapter{}).LLMInvocationParams(t.Context(), convo, opts)
	if err != nil {
		t.Fatalf("LLMInvocationParams: %v", err)
	}
	return p
}

func TestIDForLLMSpecificMessages(t *testing.T) {
	t.Parallel()
	if got := (&Adapter{}).IDForLLMSpecificMessages(); got != "openai" {
		t.Errorf("id = %q, want %q", got, "openai")
	}
}

// TestStandardMessagesConverted checks the conversation reaches the request in
// the order it was said, with each role as it was.
func TestStandardMessagesConverted(t *testing.T) {
	t.Parallel()
	convo := frames.NewLLMContext("You are a helpful assistant.")
	convo.AddUserMessage("Hello, how are you?")
	convo.AddAssistantMessage("I'm doing well, thank you for asking!")

	p := paramsOf(t, convo, adapter.Options{})
	wantRoles(t, p.Messages, RoleSystem, RoleUser, RoleAssistant)

	want := []string{
		"You are a helpful assistant.",
		"Hello, how are you?",
		"I'm doing well, thank you for asking!",
	}
	for i, content := range want {
		if p.Messages[i].Content != content {
			t.Errorf("message %d content = %q, want %q", i, p.Messages[i].Content, content)
		}
	}
}

// TestSystemMessagesPreservedThroughout checks a system message said partway
// through the conversation stays where it was said. OpenAI takes the system
// prompt as a message like any other, so there is nothing to hoist out.
func TestSystemMessagesPreservedThroughout(t *testing.T) {
	t.Parallel()
	convo := frames.NewLLMContext("You are a helpful assistant.")
	convo.AddUserMessage("Hello!")
	convo.AddAssistantMessage("Hi there!")
	convo.AddMessage(frames.Message{Role: frames.RoleSystem, Text: "Remember to be concise."})
	convo.AddUserMessage("Tell me about Go.")
	convo.AddMessage(frames.Message{Role: frames.RoleSystem, Text: "Use simple language."})
	convo.AddAssistantMessage("Go is a programming language.")

	p := paramsOf(t, convo, adapter.Options{})
	wantRoles(t, p.Messages,
		RoleSystem, RoleUser, RoleAssistant, RoleSystem, RoleUser, RoleSystem, RoleAssistant)

	if p.Messages[3].Content != "Remember to be concise." {
		t.Errorf("message 3 = %q, want the system message said midway", p.Messages[3].Content)
	}
	if p.Messages[5].Content != "Use simple language." {
		t.Errorf("message 5 = %q, want the later system message", p.Messages[5].Content)
	}
}

// TestSystemInstructionOnly checks an instruction given for one call, with no
// prompt on the conversation, leads the messages.
func TestSystemInstructionOnly(t *testing.T) {
	t.Parallel()
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("Hello")

	p := paramsOf(t, convo, adapter.Options{SystemInstruction: "Be helpful."})
	wantRoles(t, p.Messages, RoleSystem, RoleUser)
	if p.Messages[0].Content != "Be helpful." {
		t.Errorf("leading message = %q, want the instruction", p.Messages[0].Content)
	}
}

// TestContextSystemOnly checks the conversation's own prompt leads the messages
// when no instruction was given for the call.
func TestContextSystemOnly(t *testing.T) {
	t.Parallel()
	convo := frames.NewLLMContext("You are helpful.")
	convo.AddUserMessage("Hello")

	p := paramsOf(t, convo, adapter.Options{})
	wantRoles(t, p.Messages, RoleSystem, RoleUser)
	if p.Messages[0].Content != "You are helpful." {
		t.Errorf("leading message = %q, want the conversation's prompt", p.Messages[0].Content)
	}
}

// TestBothSystemInstructionAndContextSystemWarns checks that an instruction
// given for a call alongside a prompt on the conversation is reported and that
// both are sent: OpenAI takes the prompt as a message, so an instruction can
// supplement it rather than having to replace it.
func TestBothSystemInstructionAndContextSystemWarns(t *testing.T) {
	convo := frames.NewLLMContext("You are helpful.")
	convo.AddUserMessage("Hello")
	warnings := capturedWarnings(t)

	p := paramsOf(t, convo, adapter.Options{SystemInstruction: "Be concise."})

	if got := warnings(); !strings.Contains(got, "may be unintended") {
		t.Errorf("warnings = %q, want the conflict reported as possibly unintended", got)
	}
	wantRoles(t, p.Messages, RoleSystem, RoleSystem, RoleUser)
	if p.Messages[0].Content != "Be concise." {
		t.Errorf("message 0 = %q, want the call's instruction first", p.Messages[0].Content)
	}
	if p.Messages[1].Content != "You are helpful." {
		t.Errorf("message 1 = %q, want the conversation's prompt kept", p.Messages[1].Content)
	}
}

// TestLeadingSystemMessageWithInstructionWarns checks a conversation that opens
// with a system message, rather than carrying its prompt in the system field,
// is reported in conflict with an instruction the same way, and both are sent.
func TestLeadingSystemMessageWithInstructionWarns(t *testing.T) {
	convo := frames.NewLLMContext("")
	convo.AddMessage(frames.Message{Role: frames.RoleSystem, Text: "You are helpful."})
	convo.AddUserMessage("Hello")
	warnings := capturedWarnings(t)

	p := paramsOf(t, convo, adapter.Options{SystemInstruction: "Be concise."})

	if got := warnings(); !strings.Contains(got, "Keeping both") {
		t.Errorf("warnings = %q, want the conflict reported", got)
	}
	wantRoles(t, p.Messages, RoleSystem, RoleSystem, RoleUser)
}

// TestDeveloperMessageWithInstructionDoesNotWarn checks the conflict is about
// the system prompt alone: a developer message is not one, and carries no
// instruction to clash with.
func TestDeveloperMessageWithInstructionDoesNotWarn(t *testing.T) {
	convo := frames.NewLLMContext("")
	convo.AddMessage(frames.Message{Role: frames.RoleDeveloper, Text: "Extra context."})
	convo.AddUserMessage("Hello")
	warnings := capturedWarnings(t)

	p := paramsOf(t, convo, adapter.Options{SystemInstruction: "Be concise."})

	if got := warnings(); got != "" {
		t.Errorf("warnings = %q, want none", got)
	}
	wantRoles(t, p.Messages, RoleSystem, RoleDeveloper, RoleUser)
}

// TestConflictWarningFiresOnlyOnce checks the report is made once for the
// adapter rather than on every generation of a session.
func TestConflictWarningFiresOnlyOnce(t *testing.T) {
	convo := frames.NewLLMContext("You are helpful.")
	convo.AddUserMessage("Hello")
	warnings := capturedWarnings(t)

	a := &Adapter{}
	for range 2 {
		if _, err := a.LLMInvocationParams(t.Context(),
			convo, adapter.Options{SystemInstruction: "Be concise."},
		); err != nil {
			t.Fatalf("LLMInvocationParams: %v", err)
		}
	}

	if got := strings.Count(warnings(), "may be unintended"); got != 1 {
		t.Errorf("reported %d times, want once", got)
	}
}

// TestDeveloperMessagesConvertedToUser checks the role an asynchronous tool's
// late results travel under: kept as it is for an endpoint that has the
// developer role, and sent as a user message for one that does not, which is
// what stops such an endpoint rejecting the turn. The conversation itself is
// left as it was either way: the conversion is how this endpoint is addressed,
// not a change to what was said.
func TestDeveloperMessagesConvertedToUser(t *testing.T) {
	t.Parallel()
	convo := frames.NewLLMContext("")
	convo.AddMessage(frames.Message{Role: frames.RoleDeveloper, Text: "Extra context."})
	convo.AddUserMessage("Hello")

	kept := paramsOf(t, convo, adapter.Options{})
	if kept.Messages[0].Role != RoleDeveloper {
		t.Errorf("role = %q, want it left as the developer role", kept.Messages[0].Role)
	}

	converted := paramsOf(t, convo, adapter.Options{ConvertDeveloperToUser: true})
	if converted.Messages[0].Role != RoleUser {
		t.Errorf("role = %q, want the developer message sent as a user message",
			converted.Messages[0].Role)
	}
	if converted.Messages[0].Content != "Extra context." {
		t.Errorf("content = %q, want what the developer message carried",
			converted.Messages[0].Content)
	}
	if got := convo.Messages()[0].Role; got != frames.RoleDeveloper {
		t.Errorf("the conversation now reads %q, want the developer message untouched", got)
	}
}

// TestDeveloperConversionDoesNotAffectOtherRoles checks the conversion reaches
// the developer role and nothing else.
func TestDeveloperConversionDoesNotAffectOtherRoles(t *testing.T) {
	t.Parallel()
	convo := frames.NewLLMContext("System prompt.")
	convo.AddMessage(frames.Message{Role: frames.RoleDeveloper, Text: "Dev guidance."})
	convo.AddUserMessage("Hello")
	convo.AddAssistantMessage("Hi")

	p := paramsOf(t, convo, adapter.Options{ConvertDeveloperToUser: true})
	wantRoles(t, p.Messages, RoleSystem, RoleUser, RoleUser, RoleAssistant)
	if p.Messages[1].Content != "Dev guidance." {
		t.Errorf("content = %q, want what the developer message carried", p.Messages[1].Content)
	}
}

// TestToolTurn checks a tool turn reaches the request as an assistant message
// carrying the call and a "tool" message carrying its result.
func TestToolTurn(t *testing.T) {
	t.Parallel()
	convo := frames.NewLLMContext("be helpful")
	convo.AddUserMessage("weather in Paris?")
	convo.AddAssistantToolCall(frames.ToolCall{
		ID: "call_a", Name: "get_weather", Args: json.RawMessage(`{"location":"Paris"}`),
	})
	convo.AddToolResult(frames.ToolResult{ID: "call_a", Name: "get_weather", Content: "sunny, 20C"})

	p := paramsOf(t, convo, adapter.Options{})
	wantRoles(t, p.Messages, RoleSystem, RoleUser, RoleAssistant, RoleTool)

	asst := p.Messages[2]
	if len(asst.ToolCalls) != 1 {
		t.Fatalf("assistant tool message malformed: %+v", asst)
	}
	tc := asst.ToolCalls[0]
	if tc.ID != "call_a" || tc.Type != toolTypeFunction || tc.Function.Name != "get_weather" {
		t.Errorf("tool_call fields wrong: %+v", tc)
	}
	if tc.Function.Arguments != `{"location":"Paris"}` {
		t.Errorf("tool_call arguments = %q", tc.Function.Arguments)
	}

	res := p.Messages[3]
	if res.ToolCallID != "call_a" || res.Content != "sunny, 20C" {
		t.Errorf("tool result message wrong: %+v", res)
	}
}

// TestToolCallEmptyArgsDefaults checks a call the model made with no arguments
// goes out as an empty object rather than an empty string, which is not JSON.
func TestToolCallEmptyArgsDefaults(t *testing.T) {
	t.Parallel()
	convo := frames.NewLLMContext("")
	convo.AddAssistantToolCall(frames.ToolCall{ID: "c1", Name: "now"})

	p := paramsOf(t, convo, adapter.Options{})
	if got := p.Messages[0].ToolCalls[0].Function.Arguments; got != "{}" {
		t.Errorf("empty args should default to {}, got %q", got)
	}
}

// weatherTool is the tool the tool format tests advertise.
func weatherTool() frames.Tool {
	return frames.Tool{
		Name:        "get_weather",
		Description: "Get the weather in a given location",
		Parameters: json.RawMessage(`{"type":"object","properties":{` +
			`"location":{"type":"string","description":"The city, e.g. San Francisco"},` +
			`"format":{"type":"string","enum":["celsius","fahrenheit"],"description":"The temperature unit to use."}},` +
			`"required":["location","format"]}`),
	}
}

// TestToProviderToolsFormat checks an advertised tool reaches the request as an
// OpenAI function tool, its parameters the object schema of its properties and
// required parameters.
func TestToProviderToolsFormat(t *testing.T) {
	t.Parallel()
	out := (&Adapter{}).ToProviderToolsFormat(frames.ToolsSchema{Standard: []frames.Tool{weatherTool()}})
	raw, err := json.Marshal(out)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	want := `[{"type":"function","function":{"name":"get_weather","description":"Get the weather in a given location",` +
		`"parameters":{"type":"object","properties":{` +
		`"location":{"type":"string","description":"The city, e.g. San Francisco"},` +
		`"format":{"type":"string","enum":["celsius","fahrenheit"],"description":"The temperature unit to use."}},` +
		`"required":["location","format"]}}}]`
	if string(raw) != want {
		t.Errorf("tools = %s, want %s", raw, want)
	}
}

// TestToolWithoutParametersStillDescribesAnObject checks a tool written with no
// parameters, or with only some of the schema, is advertised with the whole
// default shape, and that what else its schema carries is not sent.
func TestToolWithoutParametersStillDescribesAnObject(t *testing.T) {
	t.Parallel()
	out := (&Adapter{}).ToProviderToolsFormat(frames.ToolsSchema{Standard: []frames.Tool{
		{Name: "now"},
		{Name: "add", Parameters: json.RawMessage(`{"type":"object","additionalProperties":false}`)},
	}})
	for _, tool := range out {
		if got := string(tool.Function.Parameters); got != `{"type":"object","properties":{},"required":[]}` {
			t.Errorf("%s parameters = %s, want the empty object schema", tool.Function.Name, got)
		}
	}
	raw, _ := json.Marshal(out[0])
	if !strings.Contains(string(raw), `"description":""`) {
		t.Errorf("tool = %s, want its description sent even when empty", raw)
	}
}

// TestToolsAdvertisedOnParams checks the toolset and the choice reach the
// params as the conversation holds them: chat completions takes every shape of
// choice, so it passes through unchanged, with or without tools.
func TestToolsAdvertisedOnParams(t *testing.T) {
	t.Parallel()
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("hello")

	if p := paramsOf(t, convo, adapter.Options{}); p.Tools != nil || !p.ToolChoice.IsZero() {
		t.Errorf("tools = %+v, choice = %v, want neither sent", p.Tools, p.ToolChoice)
	}

	convo.SetToolChoice(frames.ToolChoiceNone)
	if p := paramsOf(t, convo, adapter.Options{}); p.ToolChoice != frames.ToolChoiceNone {
		t.Errorf("choice = %v, want none passed through without tools", p.ToolChoice)
	}

	convo.SetTools([]frames.Tool{{Name: "now"}})
	convo.SetToolChoice(frames.ToolChoiceFunction("now"))
	p := paramsOf(t, convo, adapter.Options{})
	if len(p.Tools) != 1 || p.Tools[0].Function.Name != "now" {
		t.Errorf("tools = %+v, want the advertised one", p.Tools)
	}
	if p.ToolChoice != frames.ToolChoiceFunction("now") {
		t.Errorf("choice = %v, want the named function", p.ToolChoice)
	}
}

// TestMessagesForLogging checks a trace is given the conversation in the shape
// that goes on the wire.
func TestMessagesForLogging(t *testing.T) {
	t.Parallel()
	convo := frames.NewLLMContext("be helpful")
	convo.AddUserMessage("hello")

	got := (&Adapter{}).MessagesForLogging(convo)
	if len(got) != 2 {
		t.Fatalf("logged %d messages, want 2", len(got))
	}
	if got[0]["role"] != RoleSystem || got[0]["content"] != "be helpful" {
		t.Errorf("logged message 0 = %v, want the system prompt", got[0])
	}
	if got[1]["role"] != RoleUser || got[1]["content"] != "hello" {
		t.Errorf("logged message 1 = %v, want the user message", got[1])
	}
}

// TestNativeMessageGivenAsPlainDataIsSentAsGiven checks a message written in
// this format and held as plain data, as one that crossed a bus arrives, is sent
// whole: list content and fields this adapter does not model included.
func TestNativeMessageGivenAsPlainDataIsSentAsGiven(t *testing.T) {
	t.Parallel()
	native := map[string]any{
		"role":    "user",
		"content": []any{map[string]any{"type": "text", "text": "hi"}},
		"name":    "ada",
	}
	convo := frames.NewLLMContext("")
	convo.AddMessage(frames.NewLLMSpecificMessage("openai", native))
	convo.AddMessage(frames.NewLLMSpecificMessage("openai", map[string]any{"role": "developer", "content": "note"}))

	p := paramsOf(t, convo, adapter.Options{ConvertDeveloperToUser: true})
	raw, err := json.Marshal(p.Messages)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	want := `[{"content":[{"text":"hi","type":"text"}],"name":"ada","role":"user"},{"content":"note","role":"user"}]`
	if string(raw) != want {
		t.Errorf("messages = %s, want %s", raw, want)
	}
}

// TestEmptyTextPartKeepsItsText checks a text part with no text still carries
// the text field the API requires.
func TestEmptyTextPartKeepsItsText(t *testing.T) {
	t.Parallel()
	raw, err := json.Marshal(Message{Role: RoleUser, ContentParts: []ContentPart{TextPart(""), ImageURLPart("u")}})
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	want := `{"content":[{"type":"text","text":""},{"type":"image_url","image_url":{"url":"u"}}],"role":"user"}`
	if string(raw) != want {
		t.Errorf("encoded %s, want %s", raw, want)
	}
}

// TestToolCallMessageHasNoContent checks an assistant turn that only calls
// tools is sent without a content key, as the conversation writes it, and that
// one with text keeps it.
func TestToolCallMessageHasNoContent(t *testing.T) {
	t.Parallel()
	call := frames.ToolCall{ID: "c1", Name: "now", Args: json.RawMessage(`{}`)}
	msgs, err := ToMessages([]frames.Message{
		{Role: frames.RoleAssistant, ToolCalls: []frames.ToolCall{call}},
		{Role: frames.RoleAssistant, Text: "checking", ToolCalls: []frames.ToolCall{call}},
	}, false)
	if err != nil {
		t.Fatalf("ToMessages: %v", err)
	}
	var got []map[string]any
	raw, _ := json.Marshal(msgs)
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if _, ok := got[0]["content"]; ok {
		t.Errorf("tool-call turn = %v, want no content key", got[0])
	}
	if got[1]["content"] != "checking" {
		t.Errorf("tool-call turn with text = %v, want its content", got[1])
	}
}

// TestMessagesForLoggingKeepsTheUniversalForm checks the log shows the
// conversation as it is stored: a file part as a file part (its data elided),
// and an assistant tool-call turn without a content key.
func TestMessagesForLoggingKeepsTheUniversalForm(t *testing.T) {
	t.Parallel()
	convo := frames.NewLLMContext("")
	convo.AddMessage(frames.Message{Role: frames.RoleUser, Content: []frames.ContentPart{{
		Type: frames.ContentPartFileBase64,
		File: frames.ContentFile{
			FileData: "data:application/pdf;base64,QUJD", Filename: "a.pdf", MIMEType: "application/pdf",
		},
	}}})
	convo.AddMessage(frames.Message{Role: frames.RoleAssistant, ToolCalls: []frames.ToolCall{
		{ID: "c1", Name: "now", Args: json.RawMessage(`{"tz":"UTC"}`)},
	}})

	got := (&Adapter{}).MessagesForLogging(convo)
	want := []map[string]any{
		{"role": "user", "content": []any{map[string]any{
			"type": "file_base64",
			"file": map[string]any{
				"file_data": "...", "filename": "a.pdf", "mime_type": "application/pdf",
			},
		}}},
		{"role": "assistant", "tool_calls": []any{map[string]any{
			"id": "c1", "type": "function",
			"function": map[string]any{"name": "now", "arguments": `{"tz": "UTC"}`},
		}}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("logged %v, want %v", got, want)
	}
}

// TestMessagesForLoggingTruncatesLongNativeStrings checks a message written in
// this format has its long strings cut in the log, and is left whole in the
// conversation.
func TestMessagesForLoggingTruncatesLongNativeStrings(t *testing.T) {
	t.Parallel()
	long := strings.Repeat("a", 500)
	convo := frames.NewLLMContext("")
	convo.AddMessage(adapter.CreateLLMSpecificMessage(&Adapter{}, Message{Role: RoleAssistant, Content: long}))

	got := (&Adapter{}).MessagesForLogging(convo)
	want := map[string]any{"role": RoleAssistant, "content": strings.Repeat("a", 100) + "...(500 chars)"}
	if len(got) != 1 || !reflect.DeepEqual(got[0], want) {
		t.Errorf("logged %v, want [%v]", got, want)
	}
	if native, _ := convo.Messages()[0].Native.(Message); native.Content != long {
		t.Error("logging changed the conversation")
	}
}

// TestMessageExtraMergedOverModeledFields checks a field an endpoint reads that
// OpenAI's schema has no place for is carried, and that it wins over a modeled
// field of the same name.
func TestMessageExtraMergedOverModeledFields(t *testing.T) {
	t.Parallel()
	raw, err := json.Marshal(Message{
		Role:    RoleAssistant,
		Content: "partial",
		Extra:   map[string]any{"prefix": true, "content": "overridden"},
	})
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	var got map[string]any
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if got["prefix"] != true {
		t.Errorf("prefix = %v, want the extra field carried", got["prefix"])
	}
	if got["content"] != "overridden" {
		t.Errorf("content = %v, want the extra field to win", got["content"])
	}
	if got["role"] != RoleAssistant {
		t.Errorf("role = %v, want the modeled field kept", got["role"])
	}
}

// TestLLMSpecificMessagePassedThrough checks a message already written in this
// format is sent as it stands, which is what an application uses to say
// something the universal conversation has no representation for.
func TestLLMSpecificMessagePassedThrough(t *testing.T) {
	t.Parallel()
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("hello")
	convo.AddMessage(adapter.CreateLLMSpecificMessage(
		&Adapter{}, Message{Role: RoleAssistant, Content: "written for openai"},
	))

	p := paramsOf(t, convo, adapter.Options{})
	wantRoles(t, p.Messages, RoleUser, RoleAssistant)
	if p.Messages[1].Content != "written for openai" {
		t.Errorf("message 1 = %+v, want the provider's own message", p.Messages[1])
	}
}

// TestAnotherProvidersMessageIsLeftOut checks a message written for a different
// provider never reaches this one, so a conversation carrying one can still be
// sent here.
func TestAnotherProvidersMessageIsLeftOut(t *testing.T) {
	t.Parallel()
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("hello")
	convo.AddMessage(frames.NewLLMSpecificMessage("anthropic", "not for openai"))

	p := paramsOf(t, convo, adapter.Options{})
	wantRoles(t, p.Messages, RoleUser)
}

// TestLLMSpecificMessageOfTheWrongTypeFails checks a message written for this
// provider but holding something it cannot read is reported rather than sent.
func TestLLMSpecificMessageOfTheWrongTypeFails(t *testing.T) {
	t.Parallel()
	convo := frames.NewLLMContext("")
	convo.AddMessage(frames.NewLLMSpecificMessage("openai", "a bare string"))

	_, err := (&Adapter{}).LLMInvocationParams(t.Context(), convo, adapter.Options{})
	if err == nil {
		t.Fatal("LLMInvocationParams succeeded, want a conversion error")
	}
	if _, ok := errors.AsType[*adapter.ConversionError](err); !ok {
		t.Fatalf("err = %v, want an adapter.ConversionError", err)
	}
}
