package anthropic

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	sdk "github.com/anthropics/anthropic-sdk-go"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/service/llm/adapter"
)

// TestMalformedMessageRaisesConversionError checks a data URL with no comma,
// which carries no base64 payload, fails the conversion with the underlying
// cause kept, rather than being sent as an image with no data.
func TestMalformedMessageRaisesConversionError(t *testing.T) {
	t.Parallel()
	for name, part := range map[string]frames.ContentPart{
		"image_url": {Type: frames.ContentPartImageURL, ImageURL: "data:image/jpeg;base64"},
		"file_base64": {Type: frames.ContentPartFileBase64, File: frames.ContentFile{
			FileData: "data:application/pdf;base64", MIMEType: "application/pdf",
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			convo := frames.NewLLMContext("")
			convo.AddMessage(frames.Message{Role: frames.RoleUser, Content: []frames.ContentPart{
				{Type: frames.ContentPartText, Text: "What's in this image?"}, part,
			}})
			_, err := (&Adapter{}).LLMInvocationParams(t.Context(), convo, adapter.Options{})
			if _, ok := errors.AsType[*adapter.ConversionError](err); !ok {
				t.Fatalf("err = %v, want an adapter.ConversionError", err)
			}
			if !errors.Is(err, errNoDataURLPayload) {
				t.Errorf("err = %v, want the missing payload as its cause", err)
			}
			if !strings.Contains(err.Error(), "error mapping context messages to provider format") {
				t.Errorf("err = %q, want the conversion failure named", err)
			}
		})
	}
}

// TestCacheControlMarksADocumentLastBlock checks the marker goes on the most
// recent user message whatever its last block is, a document included, rather
// than skipping it for an older message.
func TestCacheControlMarksADocumentLastBlock(t *testing.T) {
	t.Parallel()
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("one")
	convo.AddAssistantMessage("a")
	convo.AddMessage(frames.Message{Role: frames.RoleUser, Content: []frames.ContentPart{
		{Type: frames.ContentPartFileBase64, File: frames.ContentFile{
			FileData: "data:application/pdf;base64,QUJD", MIMEType: "application/pdf",
		}},
	}})

	p := adapterParamsOf(t, convo, adapter.Options{EnablePromptCaching: true})
	last := p.Messages[2].Content
	if doc := last[len(last)-1].OfDocument; doc == nil || doc.CacheControl.Type == "" {
		t.Errorf("last block = %+v, want the document marked", last[len(last)-1])
	}
	if p.Messages[0].Content[0].OfText.CacheControl.Type == "" {
		t.Error("the earlier user message is unmarked, want the two most recent user messages marked")
	}
}

// TestNativeMessageWithStringContentKeepsItsText checks a message written in
// Anthropic's own format and held as plain data with string content, as one
// that crossed a bus arrives, is sent with its text.
func TestNativeMessageWithStringContentKeepsItsText(t *testing.T) {
	t.Parallel()
	convo := frames.NewLLMContext("")
	convo.AddMessage(frames.NewLLMSpecificMessage("anthropic", map[string]any{"role": "user", "content": "hi"}))
	convo.AddMessage(frames.NewLLMSpecificMessage("anthropic", map[string]any{"role": "assistant", "content": ""}))

	p := adapterParamsOf(t, convo, adapter.Options{})
	wantRoles(t, p.Messages, sdk.MessageParamRoleUser, sdk.MessageParamRoleAssistant)
	if got := textOf(p.Messages[0]); got != "hi" {
		t.Errorf("text = %q, want the message's own", got)
	}
	if got := textOf(p.Messages[1]); got != "(empty)" {
		t.Errorf("text = %q, want the placeholder for empty content", got)
	}
}

// TestToProviderToolsFormatShape checks the whole tool Anthropic is sent: its
// description and an input schema of its properties and required parameters,
// each sent even when empty.
func TestToProviderToolsFormatShape(t *testing.T) {
	t.Parallel()
	out := (&Adapter{}).ToProviderToolsFormat(frames.ToolsSchema{Standard: []frames.Tool{
		{Name: "get_weather", Description: "Get the weather", Parameters: json.RawMessage(
			`{"type":"object","properties":{"location":{"type":"string"}},"required":["location"]}`)},
		{Name: "now"},
	}})
	raw, err := json.Marshal(out)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	want := `[{"input_schema":{"properties":{"location":{"type":"string"}},"required":["location"],"type":"object"},` +
		`"name":"get_weather","description":"Get the weather"},` +
		`{"input_schema":{"properties":{},"required":[],"type":"object"},"name":"now","description":""}]`
	if string(raw) != want {
		t.Errorf("tools = %s, want %s", raw, want)
	}
}

// TestPromptCachingLeavesSystemOmittedWhenNotConfigured checks caching adds no
// system block when there is no system prompt.
func TestPromptCachingLeavesSystemOmittedWhenNotConfigured(t *testing.T) {
	t.Parallel()
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("Hello")

	if p := adapterParamsOf(t, convo, adapter.Options{EnablePromptCaching: true}); p.System != nil {
		t.Errorf("system = %+v, want none", p.System)
	}
}

// TestPromptCachingSystemInstructionTTLIgnoredWhenDisabled checks a TTL does
// not mark the system prompt when prompt caching is off.
func TestPromptCachingSystemInstructionTTLIgnoredWhenDisabled(t *testing.T) {
	t.Parallel()
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("Hello")

	p := adapterParamsOf(t, convo, adapter.Options{SystemInstruction: "Be helpful.", SystemPromptCacheTTL: "1h"})
	if len(p.System) != 1 || p.System[0].Text != "Be helpful." || p.System[0].CacheControl.Type != "" {
		t.Errorf("system = %+v, want the instruction unmarked", p.System)
	}
}

// TestSingleSystemMessageWithSystemInstructionWarns checks a conversation
// holding nothing but a system prompt, given an instruction too, reports the
// conflict once although the prompt is sent as a user message rather than
// discarded.
func TestSingleSystemMessageWithSystemInstructionWarns(t *testing.T) {
	convo := frames.NewLLMContext("Be helpful.")
	warnings := capturedWarnings(t)

	p := adapterParamsOf(t, convo, adapter.Options{SystemInstruction: "Be concise."})

	if got := strings.Count(warnings(), "converted to a user message"); got != 1 {
		t.Errorf("warnings = %q, want the conflict reported once", warnings())
	}
	if len(p.System) != 1 || p.System[0].Text != "Be concise." {
		t.Errorf("system = %+v, want the instruction", p.System)
	}
	wantRoles(t, p.Messages, sdk.MessageParamRoleUser)
	if got := textOf(p.Messages[0]); got != "Be helpful." {
		t.Errorf("message = %q, want the prompt as a user message", got)
	}
}

// TestNonSystemMessageIgnored checks a conversation that opens with a user
// message gives no system prompt.
func TestNonSystemMessageIgnored(t *testing.T) {
	t.Parallel()
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("Hello")

	p := adapterParamsOf(t, convo, adapter.Options{})
	if p.System != nil {
		t.Errorf("system = %+v, want none", p.System)
	}
	wantRoles(t, p.Messages, sdk.MessageParamRoleUser)
}

// TestEmptyMessages checks an empty conversation gives no system prompt and no
// messages.
func TestEmptyMessages(t *testing.T) {
	t.Parallel()
	p := adapterParamsOf(t, frames.NewLLMContext(""), adapter.Options{})
	if p.System != nil || len(p.Messages) != 0 {
		t.Errorf("params = %+v, want no system prompt and no messages", p)
	}
}
