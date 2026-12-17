package gemini

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/service/llm/adapter"
)

// conversionErr converts a conversation that must fail and returns the
// conversion error it failed with.
func conversionErr(t *testing.T, convo *frames.LLMContext) *adapter.ConversionError {
	t.Helper()
	_, err := (&Adapter{}).LLMInvocationParams(t.Context(), convo, adapter.Options{})
	ce, ok := errors.AsType[*adapter.ConversionError](err)
	if !ok {
		t.Fatalf("err = %v, want an adapter.ConversionError", err)
	}
	if !strings.Contains(ce.Error(), "error mapping context messages to provider format") {
		t.Errorf("err = %q, want the conversion failure named", ce)
	}
	return ce
}

// userParts is a conversation of one user message made of parts.
func userParts(parts ...frames.ContentPart) *frames.LLMContext {
	convo := frames.NewLLMContext("")
	convo.AddMessage(frames.Message{Role: frames.RoleUser, Content: parts})
	return convo
}

// TestMalformedMessageRaisesConversionError checks a data URL with no comma,
// which carries no base64 payload, fails the conversion with its cause kept.
func TestMalformedMessageRaisesConversionError(t *testing.T) {
	t.Parallel()
	ce := conversionErr(t, userParts(
		frames.ContentPart{Type: frames.ContentPartText, Text: "What's in this image?"},
		frames.ContentPart{Type: frames.ContentPartImageURL, ImageURL: "data:image/jpeg;base64"},
	))
	if !errors.Is(ce, errNoDataURLPayload) {
		t.Errorf("err = %v, want the missing payload as its cause", ce)
	}
}

// TestInvalidBase64RaisesConversionError checks image and audio data that is not
// base64 fails the conversion rather than going out for Gemini to refuse.
func TestInvalidBase64RaisesConversionError(t *testing.T) {
	t.Parallel()
	for name, part := range map[string]frames.ContentPart{
		"image_url": {Type: frames.ContentPartImageURL, ImageURL: "data:image/png;base64,QUJDR"},
		"input_audio": {
			Type: frames.ContentPartInputAudio, InputAudio: frames.ContentInputAudio{Data: "QUI", Format: "wav"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			conversionErr(t, userParts(part))
		})
	}
}

// TestInlineDataIsDecodedAndReencoded checks image and audio data is sent as
// the bytes it decodes to, so base64 broken over lines arrives whole.
func TestInlineDataIsDecodedAndReencoded(t *testing.T) {
	t.Parallel()
	p := paramsOf(t, userParts(
		frames.ContentPart{Type: frames.ContentPartImageURL, ImageURL: "data:image/png;base64,aGVs\nbG8="},
		frames.ContentPart{
			Type: frames.ContentPartInputAudio, InputAudio: frames.ContentInputAudio{Data: "aGVs bG8=", Format: "wav"},
		},
	), adapter.Options{})
	for i, want := range []string{"image/png", "audio/wav"} {
		blob, _ := partsOf(t, p.Contents[0])[i][keyInlineData].(map[string]any)
		if blob[keyMIMEType] != want || blob[keyData] != "aGVsbG8=" {
			t.Errorf("part %d = %v, want %s carrying the decoded bytes", i, blob, want)
		}
	}
}

// TestImageURLCarriesItsGuessedMIMEType checks an image given by URL is sent
// with the MIME type its extension names, which Gemini requires beside the URL.
func TestImageURLCarriesItsGuessedMIMEType(t *testing.T) {
	t.Parallel()
	for url, want := range map[string]string{
		"gs://bucket/a.jpg":                 "image/jpeg",
		"https://example.com/b.PNG?size=2x": "image/png",
	} {
		p := paramsOf(t, userParts(frames.ContentPart{Type: frames.ContentPartImageURL, ImageURL: url}), adapter.Options{})
		file, _ := partsOf(t, p.Contents[0])[0][keyFileData].(map[string]any)
		if file[keyFileURI] != url || file[keyMIMEType] != want {
			t.Errorf("file data = %v, want %s with %s", file, url, want)
		}
	}
}

// TestImageURLWithoutAKnownTypeRaisesConversionError checks an image URL whose
// type cannot be told fails the conversion.
func TestImageURLWithoutAKnownTypeRaisesConversionError(t *testing.T) {
	t.Parallel()
	ce := conversionErr(t, userParts(
		frames.ContentPart{Type: frames.ContentPartImageURL, ImageURL: "https://example.com/picture"},
	))
	if !errors.Is(ce, errUnknownMIMEType) {
		t.Errorf("err = %v, want the unknown MIME type as its cause", ce)
	}
}

// TestToolCallTurnDropsItsText checks an assistant turn holding text beside its
// tool calls is sent as the function calls alone.
func TestToolCallTurnDropsItsText(t *testing.T) {
	t.Parallel()
	contents := mustContents(t, []frames.Message{{
		Role: frames.RoleAssistant, Text: "Let me check.",
		ToolCalls: []frames.ToolCall{{ID: "c1", Name: "get_weather", Args: json.RawMessage(`{"city":"Paris"}`)}},
	}})
	parts := partsOf(t, contents[0])
	if len(parts) != 1 || parts[0][keyFunctionCall] == nil {
		t.Errorf("parts = %v, want the function call only", parts)
	}
}

// TestInvalidToolCallArgumentsRaiseConversionError checks arguments that are not
// a JSON object fail the conversion.
func TestInvalidToolCallArgumentsRaiseConversionError(t *testing.T) {
	t.Parallel()
	for name, args := range map[string]string{"not json": `{"city":`, "not an object": `["Paris"]`} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			convo := frames.NewLLMContext("")
			convo.AddAssistantToolCall(frames.ToolCall{ID: "c1", Name: "get_weather", Args: json.RawMessage(args)})
			conversionErr(t, convo)
		})
	}
}

// TestToolResultBeforeItsCallGetsThePlaceholder checks a result is named only
// after a call made before it: a result read ahead of its call, or carrying a
// name of its own, is still the placeholder.
func TestToolResultBeforeItsCallGetsThePlaceholder(t *testing.T) {
	t.Parallel()
	contents := mustContents(t, []frames.Message{
		{Role: frames.RoleUser, ToolResults: []frames.ToolResult{{ID: "c1", Name: "get_weather", Content: "sunny"}}},
		{Role: frames.RoleAssistant, ToolCalls: []frames.ToolCall{{ID: "c1", Name: "get_weather"}}},
	})
	response, _ := partsOf(t, contents[0])[0][keyFunctionResponse].(map[string]any)
	if response[adapterKeyName] != unnamedToolResult {
		t.Errorf("name = %v, want %q", response[adapterKeyName], unnamedToolResult)
	}
}

// TestSystemRepeatedIsTheContextsOwnPrompt checks that when only tool turns
// remain, the prompt said again as a user message is the conversation's own,
// even with an instruction given for the call.
func TestSystemRepeatedIsTheContextsOwnPrompt(t *testing.T) {
	t.Parallel()
	convo := frames.NewLLMContext("You are helpful.")
	convo.AddAssistantToolCall(frames.ToolCall{ID: "c1", Name: "get_weather"})
	convo.AddToolResult(frames.ToolResult{ID: "c1", Name: "get_weather", Content: "sunny"})

	p := paramsOf(t, convo, adapter.Options{SystemInstruction: "Be concise."})
	if p.SystemInstruction != "Be concise." {
		t.Errorf("instruction = %q, want the call's", p.SystemInstruction)
	}
	if got := textAt(t, p.Contents[len(p.Contents)-1]); got != "You are helpful." {
		t.Errorf("repeated = %q, want the conversation's own prompt", got)
	}
}

// TestNativeContentDecodedFromJSONIsKept checks a content written for Gemini
// whose parts are a list of any, as JSON decoding gives, is sent rather than
// dropped as empty.
func TestNativeContentDecodedFromJSONIsKept(t *testing.T) {
	t.Parallel()
	var native map[string]any
	raw := `{"role":"model","parts":[{"text":"Gemini specific response"}]}`
	if err := json.Unmarshal([]byte(raw), &native); err != nil {
		t.Fatal(err)
	}
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("hello")
	convo.AddMessage(frames.NewLLMSpecificMessage("google", native))

	p := paramsOf(t, convo, adapter.Options{})
	wantRoles(t, p.Contents, roleUser, roleModel)
	if got := textAt(t, p.Contents[1]); got != "Gemini specific response" {
		t.Errorf("text = %q, want the native content's", got)
	}
}

// TestLLMSpecificMessageFiltering checks messages written for Gemini are kept
// and those written for other providers are left out.
func TestLLMSpecificMessageFiltering(t *testing.T) {
	t.Parallel()
	convo := frames.NewLLMContext("You are a helpful assistant.")
	convo.AddMessage(frames.NewLLMSpecificMessage("openai",
		map[string]any{"role": "user", "content": "OpenAI specific message"}))
	convo.AddMessage(frames.NewLLMSpecificMessage("anthropic",
		map[string]any{"role": "user", "content": "Anthropic specific message"}))
	convo.AddUserMessage("Standard user message")
	convo.AddMessage(adapter.CreateLLMSpecificMessage(&Adapter{}, map[string]any{
		"role": "model", "parts": []map[string]any{{"text": "Gemini specific response"}},
	}))

	p := paramsOf(t, convo, adapter.Options{})
	if p.SystemInstruction != "You are a helpful assistant." {
		t.Errorf("instruction = %q", p.SystemInstruction)
	}
	wantRoles(t, p.Contents, roleUser, roleModel)
	if textAt(t, p.Contents[0]) != "Standard user message" || textAt(t, p.Contents[1]) != "Gemini specific response" {
		t.Errorf("contents = %v", p.Contents)
	}
}

// TestBothSystemInstructionAndDeveloperMessageNoWarning checks an initial
// developer message beside an instruction raises no conflict warning.
func TestBothSystemInstructionAndDeveloperMessageNoWarning(t *testing.T) {
	warnings := adapterCapturedWarnings(t)
	convo := frames.NewLLMContext("")
	convo.AddMessage(frames.Message{Role: frames.RoleDeveloper, Text: "Extra context."})
	convo.AddUserMessage("Hello")

	p := paramsOf(t, convo, adapter.Options{SystemInstruction: "Be concise."})
	if w := warnings(); w != "" {
		t.Errorf("warnings = %q, want none", w)
	}
	if p.SystemInstruction != "Be concise." {
		t.Errorf("instruction = %q, want the call's", p.SystemInstruction)
	}
}

// TestGeminiToolsFormat checks the whole declaration Gemini is sent, and that a
// tool with neither description nor parameters still carries both, the
// parameters as an empty object schema with no keys beyond it.
func TestGeminiToolsFormat(t *testing.T) {
	t.Parallel()
	out := (&Adapter{}).ToProviderToolsFormat(frames.ToolsSchema{Standard: []frames.Tool{
		{Name: "get_weather", Description: "Get the weather in a given location", Parameters: json.RawMessage(
			`{"type":"object","title":"Weather",` +
				`"properties":{"location":{"type":"string","description":"The city, e.g. San Francisco"},` +
				`"format":{"type":"string","enum":["celsius","fahrenheit"],"description":"The temperature unit to use."}},` +
				`"required":["location","format"]}`)},
		{Name: "now"},
	}})
	raw, err := json.Marshal(out)
	if err != nil {
		t.Fatal(err)
	}
	want := `[{"functionDeclarations":[{"description":"Get the weather in a given location","name":"get_weather",` +
		`"parameters":{"properties":{` +
		`"format":{"description":"The temperature unit to use.","enum":["celsius","fahrenheit"],"type":"string"},` +
		`"location":{"description":"The city, e.g. San Francisco","type":"string"}},` +
		`"required":["location","format"],"type":"object"}},` +
		`{"description":"","name":"now","parameters":{"properties":{},"required":[],"type":"object"}}]}]`
	if string(raw) != want {
		t.Errorf("tools =\n%s\nwant\n%s", raw, want)
	}
}
