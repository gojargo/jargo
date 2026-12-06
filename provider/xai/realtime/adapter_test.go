package realtime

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

func TestIDForLLMSpecificMessages(t *testing.T) {
	if got := (&Adapter{}).IDForLLMSpecificMessages(); got != "grok-realtime" {
		t.Errorf("id = %q, want grok-realtime", got)
	}
}

// A conversation keeps its system prompt beside its messages, so an initial
// system message is the conversation's prompt here.

func invocationParams(t *testing.T, convo *frames.LLMContext, instruction string) Params {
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
	p := invocationParams(t, convo, "")
	if p.SystemInstruction != "You are helpful." || len(p.Messages) != 1 {
		t.Errorf("params = %+v, want the prompt as the instruction and one item", p)
	}
}

func TestDeveloperMessageBecomesUser(t *testing.T) {
	convo := frames.NewLLMContext("")
	convo.AddMessage(frames.Message{Role: frames.RoleDeveloper, Text: "Extra context."})
	convo.AddUserMessage("Hello")
	p := invocationParams(t, convo, "")
	// Developer converted to user, then packed with the other user message.
	if p.SystemInstruction != "" || len(p.Messages) != 1 {
		t.Errorf("params = %+v, want no instruction and one packed item", p)
	}
}

func TestSubsequentDeveloperMessageBecomesUser(t *testing.T) {
	convo := frames.NewLLMContext("You are helpful.")
	convo.AddMessage(frames.Message{Role: frames.RoleDeveloper, Text: "Extra context."})
	p := invocationParams(t, convo, "")
	if p.SystemInstruction != "You are helpful." || len(p.Messages) != 1 {
		t.Fatalf("params = %+v, want the instruction and one item", p)
	}
	if p.Messages[0].Role != roleUser {
		t.Errorf("role = %q, want the developer message as the user's", p.Messages[0].Role)
	}
}

func TestEmptyMessages(t *testing.T) {
	p := invocationParams(t, frames.NewLLMContext(""), "")
	if len(p.Messages) != 0 || p.SystemInstruction != "" {
		t.Errorf("params = %+v, want nothing", p)
	}
}

// captureWarnings routes the default logger to a buffer until the returned
// function is called.
func captureWarnings(t *testing.T) (*bytes.Buffer, func()) {
	t.Helper()
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn})))
	return &buf, func() { slog.SetDefault(prev) }
}

func TestBothSystemInstructionAndSystemMessageWarns(t *testing.T) {
	buf, restore := captureWarnings(t)
	defer restore()
	convo := frames.NewLLMContext("You are helpful.")
	convo.AddUserMessage("Hello")
	p := invocationParams(t, convo, "Be concise.")
	if p.SystemInstruction != "Be concise." {
		t.Errorf("instruction = %q, want the one given", p.SystemInstruction)
	}
	if n := strings.Count(buf.String(), "level=WARN"); n != 1 {
		t.Errorf("warnings = %d, want one: %q", n, buf.String())
	}
}

func TestBothSystemInstructionAndDeveloperMessageNoWarning(t *testing.T) {
	buf, restore := captureWarnings(t)
	defer restore()
	convo := frames.NewLLMContext("")
	convo.AddMessage(frames.Message{Role: frames.RoleDeveloper, Text: "Extra context."})
	convo.AddUserMessage("Hello")
	p := invocationParams(t, convo, "Be concise.")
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
	if p := invocationParams(t, convo, "Be concise."); p.SystemInstruction != "Be concise." {
		t.Errorf("instruction = %q, want the one given", p.SystemInstruction)
	}
}

// A history packed into one text item keeps non-ASCII text readable.
func TestPackedHistoryIsNotEscaped(t *testing.T) {
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("मेरा ऑर्डर कहाँ है?")
	convo.AddAssistantMessage("आपका ऑर्डर कल पहुँचेगा।")
	p := invocationParams(t, convo, "")
	text := p.Messages[0].Content[0].Text
	if !strings.Contains(text, "मेरा ऑर्डर कहाँ है?") || !strings.Contains(text, "आपका ऑर्डर कल पहुँचेगा।") {
		t.Errorf("packed text = %q, want the history readable", text)
	}
}

// A history of more than one message is packed into one user message: the
// intro, the messages as indented JSON, and the trailer telling the model what
// to do next.
func TestHistoryIsPackedIntoOneUserMessage(t *testing.T) {
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("I'd like a coffee.")
	convo.AddAssistantMessage("Sure, what size?")
	p := invocationParams(t, convo, "")
	if len(p.Messages) != 1 {
		t.Fatalf("items = %+v, want one", p.Messages)
	}
	item := p.Messages[0]
	if item.Type != ItemMessage || item.Role != roleUser || item.ID == "" ||
		len(item.Content) != 1 || item.Content[0].Type != contentInputText {
		t.Fatalf("item = %+v, want one user input_text message", item)
	}
	parts := strings.Split(item.Content[0].Text, "\n\n")
	if len(parts) != 3 || parts[0] != packedIntro || parts[2] != packedTrailer {
		t.Fatalf("packed text = %q, want the intro, the history and the trailer", item.Content[0].Text)
	}
	if !strings.Contains(packedTrailer, "simply say that you") {
		t.Errorf("trailer = %q, want xAI's wording", packedTrailer)
	}
	var history []map[string]any
	if err := json.Unmarshal([]byte(parts[1]), &history); err != nil {
		t.Fatalf("history = %q is not JSON: %v", parts[1], err)
	}
	if len(history) != 2 || history[0]["role"] != "user" || history[1]["role"] != "assistant" {
		t.Errorf("history = %v, want the user and the assistant message", history)
	}
	if !strings.Contains(parts[1], "\n  {") {
		t.Errorf("history = %q, want it indented", parts[1])
	}
}

// A single user message goes in as it stands, as an input_text item.
func TestASingleUserMessageGoesInAsItStands(t *testing.T) {
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("Hello")
	p := invocationParams(t, convo, "")
	item := p.Messages[0]
	if item.Type != ItemMessage || item.Role != roleUser || item.ID == "" ||
		len(item.Content) != 1 || item.Content[0].Type != contentInputText || item.Content[0].Text != "Hello" {
		t.Errorf("item = %+v, want the user's text", item)
	}
}

// A user message made of parts goes in with its text parts joined.
func TestAUserMessageOfPartsJoinsItsText(t *testing.T) {
	item, err := fromMessage(frames.Message{Role: frames.RoleUser, Content: []frames.ContentPart{
		{Type: frames.ContentPartText, Text: "Book a table"},
		{Type: frames.ContentPartText, Text: "for two."},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if got := item.Content[0].Text; got != "Book a table for two." {
		t.Errorf("text = %q, want the parts joined", got)
	}
}

// An assistant message calling functions goes in as its first call.
func TestAnAssistantToolCallGoesInAsAFunctionCall(t *testing.T) {
	item, err := fromMessage(frames.Message{Role: frames.RoleAssistant, ToolCalls: []frames.ToolCall{
		{ID: "call_1", Name: "get_weather", Args: json.RawMessage(`{"location":"Paris"}`)},
		{ID: "call_2", Name: "get_time", Args: json.RawMessage(`{}`)},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if item.Type != ItemFunctionCall || item.CallID != "call_1" || item.Name != "get_weather" ||
		item.Arguments != `{"location":"Paris"}` {
		t.Errorf("item = %+v, want the first call", item)
	}
}

// Any other message has no item.
func TestAnAssistantTextMessageHasNoItem(t *testing.T) {
	_, err := fromMessage(frames.Message{Role: frames.RoleAssistant, Text: "Hi"})
	var conv *adapter.ConversionError
	if err == nil || !errors.As(err, &conv) {
		t.Errorf("err = %v, want a conversion error", err)
	}
}

// Messages written for a provider are left out.
func TestLLMSpecificMessagesAreLeftOut(t *testing.T) {
	convo := frames.NewLLMContext("")
	convo.AddMessage(frames.NewLLMSpecificMessage("grok-realtime", map[string]any{"type": "message"}))
	convo.AddUserMessage("Hello")
	p := invocationParams(t, convo, "")
	if len(p.Messages) != 1 || p.Messages[0].Content[0].Text != "Hello" {
		t.Errorf("items = %+v, want the user message alone", p.Messages)
	}
}

// A function tool is flattened, with its description and the object schema of
// its parameters always present.
func TestToProviderToolsFormat(t *testing.T) {
	got := (&Adapter{}).ToProviderToolsFormat(frames.ToolsSchema{
		Standard: []frames.Tool{
			{
				Name:        "get_weather",
				Description: "Get the weather in a given location",
				Parameters: json.RawMessage(`{"type":"object","properties":{
					"location":{"type":"string"}},"required":["location"]}`),
			},
			{Name: "ping"},
		},
		Custom: map[frames.AdapterType][]any{frames.AdapterTypeOpenAI: {map[string]any{"type": "tool_search"}}},
	})
	raw, _ := json.Marshal(got)
	var g, want any
	_ = json.Unmarshal(raw, &g)
	_ = json.Unmarshal([]byte(`[
		{"type":"function","name":"get_weather","description":"Get the weather in a given location",
		 "parameters":{"type":"object","properties":{"location":{"type":"string"}},"required":["location"]}},
		{"type":"function","name":"ping","description":"",
		 "parameters":{"type":"object","properties":{},"required":[]}}
	]`), &want)
	if !reflect.DeepEqual(g, want) {
		t.Errorf("tools = %v, want %v", g, want)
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
			spec, _ := tool.(map[string]any)
			name, _ := spec["name"].(string)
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
}
