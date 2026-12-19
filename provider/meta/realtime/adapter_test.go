package realtime

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/provider/meta/realtime/protocol"
	"github.com/gojargo/jargo/service/llm/adapter"
)

func invocation(t *testing.T, a *Adapter, convo *frames.LLMContext, instruction string) Params {
	t.Helper()
	p, err := a.LLMInvocationParams(t.Context(), convo, adapter.Options{SystemInstruction: instruction})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func history(p Params) [][2]string {
	out := [][2]string{}
	for _, e := range p.PreseededHistory {
		out = append(out, [2]string{e.Role, e.Text})
	}
	return out
}

func TestSettingsInstructionWinsOverAContextSystemMessage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("From the context.")
		convo.AddUserMessage("Hi")
		p := invocation(t, &Adapter{}, convo, "From the settings.")
		if p.SystemInstruction != "From the settings." {
			t.Errorf("instruction = %q", p.SystemInstruction)
		}
		if got := history(p); !reflect.DeepEqual(got, [][2]string{{"user", "Hi"}}) {
			t.Errorf("history = %v", got)
		}
	})
}

func TestAContextSystemMessageBecomesTheInstructions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, convo := range []*frames.LLMContext{
			frames.NewLLMContext("Be brief."),
			func() *frames.LLMContext {
				c := frames.NewLLMContext("")
				c.AddMessage(frames.Message{Role: frames.RoleSystem, Text: "Be brief."})
				return c
			}(),
		} {
			p := invocation(t, &Adapter{}, convo, "")
			if p.SystemInstruction != "Be brief." || len(p.PreseededHistory) != 0 {
				t.Errorf("params = %+v, want the prompt as the instructions and no history", p)
			}
		}
	})
}

func TestHistoryRoles(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("")
		convo.AddMessages([]frames.Message{
			{Role: frames.RoleUser, Text: "Hi"},
			{Role: frames.RoleAssistant, Text: "Hello!"},
			{Role: frames.RoleDeveloper, Text: "Speak English."},
			{Role: frames.RoleSystem, Text: "Be warm."},
			{Role: frames.RoleUser, Content: []frames.ContentPart{
				{Type: frames.ContentPartText, Text: "Two"}, {Type: frames.ContentPartText, Text: "parts"},
			}},
		})
		p := invocation(t, &Adapter{}, convo, "")
		if p.SystemInstruction != "" {
			t.Errorf("instruction = %q, want none", p.SystemInstruction)
		}
		want := [][2]string{
			{"user", "Hi"},
			{"assistant", "Hello!"},
			{"developer", "Speak English."},
			{"developer", "Be warm."},
			{"user", "Two parts"},
		}
		if got := history(p); !reflect.DeepEqual(got, want) {
			t.Errorf("history = %v, want %v", got, want)
		}
	})
}

func TestHistoryLeavesOutFunctionCallsAndAsyncToolMessages(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("")
		convo.AddMessages([]frames.Message{
			{Role: frames.RoleUser, Text: "Weather?"},
			{Role: frames.RoleAssistant, Text: "Checking.", ToolCalls: []frames.ToolCall{
				{ID: "c1", Name: "f", Args: json.RawMessage("{}")},
			}},
			{Role: "tool", ToolResults: []frames.ToolResult{{ID: "c1", Name: "f", Content: `{"sunny": true}`}}},
			frames.NewAsyncToolStartedMessage("c2"),
			frames.NewAsyncToolIntermediateMessage("c2", `"half"`),
			frames.NewAsyncToolFinalMessage("c2", `"done"`),
			{Role: frames.RoleAssistant, Text: "It's sunny."},
		})
		want := [][2]string{{"user", "Weather?"}, {"assistant", "It's sunny."}}
		if got := history(invocation(t, &Adapter{}, convo, "")); !reflect.DeepEqual(got, want) {
			t.Errorf("history = %v, want %v", got, want)
		}
	})
}

func TestHistoryLeavesOutProviderSpecificAndEmptyMessages(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := &Adapter{}
		convo := frames.NewLLMContext("")
		convo.AddMessages([]frames.Message{
			{Role: frames.RoleUser, Text: "Hi"},
			frames.NewLLMSpecificMessage(a.IDForLLMSpecificMessages(), map[string]any{"x": 1}),
			{Role: frames.RoleAssistant, Text: ""},
			{Role: frames.RoleUser, Content: []frames.ContentPart{{Type: frames.ContentPartImageURL, ImageURL: "data:,"}}},
		})
		if got := history(invocation(t, a, convo, "")); !reflect.DeepEqual(got, [][2]string{{"user", "Hi"}}) {
			t.Errorf("history = %v", got)
		}
	})
}

func TestHistoryKeepsTheNewestTurnsThatFit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("")
		convo.AddMessages([]frames.Message{
			{Role: frames.RoleUser, Text: strings.Repeat("x", 20_000)},
			{Role: frames.RoleAssistant, Text: strings.Repeat("y", 20_000)},
			{Role: frames.RoleUser, Text: strings.Repeat("z", 10)},
		})
		p := invocation(t, &Adapter{}, convo, "")
		want := [][2]string{{"assistant", strings.Repeat("y", 20_000)}, {"user", strings.Repeat("z", 10)}}
		if got := history(p); !reflect.DeepEqual(got, want) {
			t.Errorf("history has %d turns, want the last two", len(got))
		}
		total := 0
		for _, e := range p.PreseededHistory {
			total += len(e.Text)
		}
		if total > protocol.MaxHistoryChars {
			t.Errorf("history holds %d characters, past %d", total, protocol.MaxHistoryChars)
		}
	})
}

func TestToolsAreInMuseFormatWithTheirSchemasAsGiven(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		properties := `{"city":{"title":"City","type":"string","description":"Where."},` +
			`"unit":{"anyOf":[{"type":"string","enum":["c","f"]},{"type":"null"}]},` +
			`"days":{"type":"integer","enum":[1,3,7]},` +
			`"scores":{"type":"object","additionalProperties":{"type":"number"}}}`
		convo := frames.NewLLMContext("")
		convo.SetToolsSchema(frames.ToolsSchema{Standard: []frames.Tool{
			{
				Name:        "get_weather",
				Description: "Get the weather.",
				Parameters:  json.RawMessage(`{"type":"object","properties":` + properties + `,"required":["city"]}`),
			},
			{Name: "ping", Parameters: json.RawMessage(`{"type":"object","properties":{},"required":[]}`)},
		}})
		got, err := json.Marshal(invocation(t, &Adapter{}, convo, "").Tools)
		if err != nil {
			t.Fatal(err)
		}
		want := `[{"description":"Get the weather.","name":"get_weather",` +
			`"parameters":{"properties":` + properties + `,"required":["city"],"type":"object"},"type":"function"},` +
			`{"name":"ping","type":"function"}]`
		if string(got) != want {
			t.Errorf("tools = %s\nwant  %s", got, want)
		}
	})
}

func TestBuiltInToolsRideAlong(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := &Adapter{}
		names := func(convo *frames.LLMContext) []string {
			out := []string{}
			for _, tool := range invocation(t, a, convo, "").Tools {
				m, _ := tool.(map[string]any)
				name, _ := m["name"].(string)
				out = append(out, name)
			}
			return out
		}
		if got := names(frames.NewLLMContext("")); len(got) != 0 {
			t.Errorf("tools = %v, want none", got)
		}
		a.SetBuiltin(adapter.Builtin{Tool: frames.Tool{Name: "cancel_task", Description: "Cancel a task."}})
		if got := names(frames.NewLLMContext("")); !reflect.DeepEqual(got, []string{"cancel_task"}) {
			t.Errorf("tools = %v, want the built-in one", got)
		}
		convo := frames.NewLLMContext("")
		convo.SetTools([]frames.Tool{{Name: "f"}})
		if got := names(convo); !reflect.DeepEqual(got, []string{"f", "cancel_task"}) {
			t.Errorf("tools = %v, want the context's and the built-in one", got)
		}
	})
}
