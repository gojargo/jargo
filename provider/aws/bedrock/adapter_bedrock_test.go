package bedrock

import (
	"bytes"
	"encoding/base64"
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
func capturedWarnings(t *testing.T) func() string {
	t.Helper()
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return buf.String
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

// conversionError converts a conversation that must fail, and returns the
// conversion error it failed with.
func conversionError(t *testing.T, convo *frames.LLMContext) *adapter.ConversionError {
	t.Helper()
	_, err := (&Adapter{}).LLMInvocationParams(t.Context(), convo, adapter.Options{})
	ce, ok := errors.AsType[*adapter.ConversionError](err)
	if !ok {
		t.Fatalf("err = %v, want a conversion error", err)
	}
	return ce
}

// block is the i-th content block of msg.
func block(t *testing.T, msg map[string]any, i int) map[string]any {
	t.Helper()
	content := contentList(msg["content"])
	if i >= len(content) {
		t.Fatalf("content = %v, want a block at %d", msg["content"], i)
	}
	b, _ := content[i].(map[string]any)
	return b
}

// userParts is a single user message whose content is parts.
func userParts(parts ...frames.ContentPart) *frames.LLMContext {
	convo := frames.NewLLMContext("")
	convo.AddMessage(frames.Message{Role: frames.RoleUser, Content: parts})
	return convo
}

// imageDataURL is a one-pixel PNG, declared as a JPEG.
const imageDataURL = "data:image/jpeg;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42" +
	"mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg=="

func TestIDForLLMSpecificMessages(t *testing.T) {
	if got := (&Adapter{}).IDForLLMSpecificMessages(); got != "aws" {
		t.Errorf("id = %q, want %q", got, "aws")
	}
}

// TestMalformedMessageRaisesConversionError checks a data URL with no data is a
// conversion error carrying what went wrong.
func TestMalformedMessageRaisesConversionError(t *testing.T) {
	convo := userParts(frames.ContentPart{Type: frames.ContentPartText, Text: "What's in this image?"},
		frames.ContentPart{Type: frames.ContentPartImageURL, ImageURL: "data:image/jpeg;base64"})

	ce := conversionError(t, convo)
	if ce.Cause == nil || !strings.Contains(ce.Error(), "error mapping context messages to provider format") {
		t.Errorf("err = %v, want the mapping failure with its cause", ce)
	}
}

// TestUnsupportedFileMIMETypeRaisesConversionError checks a file Bedrock has no
// block for fails the conversion rather than being dropped, which would leave
// the text that goes with it pointing at a file never sent.
func TestUnsupportedFileMIMETypeRaisesConversionError(t *testing.T) {
	convo := userParts(frames.ContentPart{Type: frames.ContentPartText, Text: "please summarize"},
		frames.ContentPart{Type: frames.ContentPartFileBase64, File: frames.ContentFile{
			FileData: "data:application/zip;base64,aGVsbG8=", Filename: "notes.zip", MIMEType: "application/zip",
		}})

	if ce := conversionError(t, convo); !strings.Contains(ce.Error(), "unsupported 'file' MIME type for Bedrock") {
		t.Errorf("err = %v, want the unsupported MIME type named", ce)
	}
}

// TestUnsupportedS3URLRaisesConversionError checks a file URL Bedrock cannot
// read itself fails the conversion: Bedrock reads only s3:// URIs.
func TestUnsupportedS3URLRaisesConversionError(t *testing.T) {
	convo := userParts(frames.ContentPart{Type: frames.ContentPartFileURL, File: frames.ContentFile{
		URL: "https://example.com/doc.pdf", MIMEType: "application/pdf",
	}})

	if ce := conversionError(t, convo); !strings.Contains(ce.Error(), "unresolved file URL") {
		t.Errorf("err = %v, want the unresolved URL named", ce)
	}
}

// TestFileBase64DocumentNameIsSanitized checks an ordinary filename is
// rewritten into a document name Bedrock accepts.
func TestFileBase64DocumentNameIsSanitized(t *testing.T) {
	convo := userParts(frames.ContentPart{Type: frames.ContentPartFileBase64, File: frames.ContentFile{
		FileData: "data:application/pdf;base64,aGVsbG8=", Filename: "notes.pdf", MIMEType: "application/pdf",
	}})

	p := paramsOf(t, convo, adapter.Options{})
	if got := field(block(t, p.Messages[0], 0), "document", "name"); got != "notes pdf" {
		t.Errorf("document name = %v, want %q", got, "notes pdf")
	}
}

// TestFileURLDocumentNameIsSanitized checks the S3 path sanitizes the name too.
func TestFileURLDocumentNameIsSanitized(t *testing.T) {
	convo := userParts(frames.ContentPart{Type: frames.ContentPartFileURL, File: frames.ContentFile{
		URL: "s3://bucket/notes.pdf", Filename: "notes.pdf", MIMEType: "application/pdf",
	}})

	p := paramsOf(t, convo, adapter.Options{})
	doc := block(t, p.Messages[0], 0)
	if got := field(doc, "document", "name"); got != "notes pdf" {
		t.Errorf("document name = %v, want %q", got, "notes pdf")
	}
	if got := field(doc, "document", "source", "s3Location", "uri"); got != "s3://bucket/notes.pdf" {
		t.Errorf("source = %v, want the S3 URI passed through", field(doc, "document", "source"))
	}
}

// TestFileBase64ImageBecomesImageBlock checks an image sent as a file becomes an
// image block, not a document Bedrock would refuse.
func TestFileBase64ImageBecomesImageBlock(t *testing.T) {
	convo := userParts(frames.ContentPart{Type: frames.ContentPartFileBase64, File: frames.ContentFile{
		FileData: "data:image/png;base64,aGVsbG8=", Filename: "photo.png", MIMEType: "image/png",
	}})

	p := paramsOf(t, convo, adapter.Options{})
	img := block(t, p.Messages[0], 0)
	want, _ := base64.StdEncoding.DecodeString("aGVsbG8=")
	got, _ := field(img, "image", "source", "bytes").([]byte)
	if field(img, "image", "format") != "png" || !bytes.Equal(got, want) {
		t.Errorf("block = %v, want a png image block with the decoded bytes", img)
	}
}

// TestBase64WithLineBreaksIsDecoded checks base64 broken over lines, as MIME
// wraps it, is decoded with the line breaks skipped, for an image data URL and
// for a file alike, rather than failing the conversion.
func TestBase64WithLineBreaksIsDecoded(t *testing.T) {
	for name, part := range map[string]frames.ContentPart{
		"image_url": {Type: frames.ContentPartImageURL, ImageURL: "data:image/png;base64,aGVs\r\nbG8="},
		"file_base64": {Type: frames.ContentPartFileBase64, File: frames.ContentFile{
			FileData: "data:image/png;base64,aGVs\nbG8=", Filename: "photo.png", MIMEType: "image/png",
		}},
	} {
		t.Run(name, func(t *testing.T) {
			p := paramsOf(t, userParts(part), adapter.Options{})
			got, _ := field(block(t, p.Messages[0], 0), "image", "source", "bytes").([]byte)
			if string(got) != "hello" {
				t.Errorf("bytes = %q, want %q", got, "hello")
			}
		})
	}
}

func TestSupportsFileURLOnlyS3(t *testing.T) {
	a := &Adapter{}
	if !a.SupportsFileURL("s3://bucket/a.pdf", "application/pdf") {
		t.Error("an s3:// URI is not passed through")
	}
	if a.SupportsFileURL("https://x.com/a.pdf", "application/pdf") {
		t.Error("an https URL is passed through")
	}
}

// TestStandardMessagesConverted checks the conversation reaches the request in
// Converse's shape, with the system prompt beside it.
func TestStandardMessagesConverted(t *testing.T) {
	convo := frames.NewLLMContext("You are a helpful assistant.")
	convo.AddUserMessage("Hello, how are you?")
	convo.AddAssistantMessage("I'm doing well, thank you!")

	p := paramsOf(t, convo, adapter.Options{})
	if !reflect.DeepEqual(p.System, []map[string]any{{"text": "You are a helpful assistant."}}) {
		t.Errorf("system = %v, want the prompt as one text block", p.System)
	}
	if len(p.Messages) != 2 {
		t.Fatalf("messages = %v, want two", p.Messages)
	}
	for i, want := range []struct{ role, text string }{
		{"user", "Hello, how are you?"}, {"assistant", "I'm doing well, thank you!"},
	} {
		msg := p.Messages[i]
		if msg["role"] != want.role || len(contentList(msg["content"])) != 1 || block(t, msg, 0)["text"] != want.text {
			t.Errorf("message %d = %v, want %s saying %q", i, msg, want.role, want.text)
		}
	}
}

// TestLLMSpecificMessageFiltering checks a message written for Bedrock is sent
// as it stands and one written for another provider is not sent at all.
func TestLLMSpecificMessageFiltering(t *testing.T) {
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("Standard message")
	convo.AddMessage(frames.NewLLMSpecificMessage("openai", map[string]any{"role": "user", "content": "OpenAI specific"}))
	convo.AddMessage(frames.NewLLMSpecificMessage("google", map[string]any{"role": "user", "content": "Google specific"}))
	convo.AddMessage(adapter.CreateLLMSpecificMessage(&Adapter{}, map[string]any{
		"role": "user",
		"content": []any{
			map[string]any{"text": "Hello"},
			map[string]any{"image": map[string]any{
				"format": "jpeg", "source": map[string]any{"bytes": []byte("fake_image_data")},
			}},
		},
	}))
	convo.AddAssistantMessage("Response")

	p := paramsOf(t, convo, adapter.Options{})
	if len(p.Messages) != 2 {
		t.Fatalf("messages = %v, want the user messages merged and the response", p.Messages)
	}
	user := p.Messages[0]
	if n := len(contentList(user["content"])); n != 3 {
		t.Fatalf("user content = %v, want three blocks", user["content"])
	}
	if block(t, user, 0)["text"] != "Standard message" || block(t, user, 1)["text"] != "Hello" {
		t.Errorf("user content = %v, want the standard text then the native text", user["content"])
	}
	if _, ok := block(t, user, 2)["image"]; !ok {
		t.Errorf("user block 2 = %v, want the native image", block(t, user, 2))
	}
	if block(t, p.Messages[1], 0)["text"] != "Response" {
		t.Errorf("message 1 = %v, want the response", p.Messages[1])
	}
}

// TestConsecutiveSameRoleMessagesMerged checks runs of one role become one
// message, since Converse requires the roles to alternate.
func TestConsecutiveSameRoleMessagesMerged(t *testing.T) {
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("First user message")
	convo.AddUserMessage("Second user message")
	convo.AddUserMessage("Third user message")
	convo.AddAssistantMessage("First assistant message")
	convo.AddAssistantMessage("Second assistant message")

	p := paramsOf(t, convo, adapter.Options{})
	if len(p.Messages) != 2 {
		t.Fatalf("messages = %v, want one per role", p.Messages)
	}
	for i, want := range [][]string{
		{"First user message", "Second user message", "Third user message"},
		{"First assistant message", "Second assistant message"},
	} {
		var got []string
		for j := range contentList(p.Messages[i]["content"]) {
			text, _ := block(t, p.Messages[i], j)["text"].(string)
			got = append(got, text)
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("message %d texts = %v, want %v", i, got, want)
		}
	}
}

// TestEmptyTextConvertedToPlaceholder checks empty text, plain or as a part, is
// sent as a placeholder, since Converse refuses empty text.
func TestEmptyTextConvertedToPlaceholder(t *testing.T) {
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("")
	convo.AddMessage(frames.Message{Role: frames.RoleAssistant, Content: []frames.ContentPart{
		{Type: frames.ContentPartText, Text: ""},
		{Type: frames.ContentPartText, Text: "Valid text"},
	}})

	p := paramsOf(t, convo, adapter.Options{})
	if block(t, p.Messages[0], 0)["text"] != emptyText {
		t.Errorf("user = %v, want the placeholder", p.Messages[0])
	}
	if block(t, p.Messages[1], 0)["text"] != emptyText || block(t, p.Messages[1], 1)["text"] != "Valid text" {
		t.Errorf("assistant = %v, want the placeholder then the text", p.Messages[1])
	}
}

// TestComplexMessageContentPreserved checks text and an image are both sent,
// the lone image moved ahead of the text.
func TestComplexMessageContentPreserved(t *testing.T) {
	convo := userParts(
		frames.ContentPart{Type: frames.ContentPartText, Text: "What do you see in this image?"},
		frames.ContentPart{Type: frames.ContentPartImageURL, ImageURL: imageDataURL},
		frames.ContentPart{Type: frames.ContentPartText, Text: "Please describe it in detail."},
	)
	convo.AddAssistantMessage("I can see the image clearly.")

	p := paramsOf(t, convo, adapter.Options{})
	if len(p.Messages) != 2 || len(contentList(p.Messages[0]["content"])) != 3 {
		t.Fatalf("messages = %v, want the user's three blocks and the reply", p.Messages)
	}
	user := p.Messages[0]
	img := block(t, user, 0)
	if field(img, "image", "format") != "jpeg" || field(img, "image", "source", "bytes") == nil {
		t.Errorf("block 0 = %v, want the jpeg image with its bytes", img)
	}
	if block(t, user, 1)["text"] != "What do you see in this image?" ||
		block(t, user, 2)["text"] != "Please describe it in detail." {
		t.Errorf("content = %v, want both texts after the image", user["content"])
	}
}

// TestMultipleSystemInstructionsHandling checks the conversation's prompt goes
// beside it and a later system message enters as the user.
func TestMultipleSystemInstructionsHandling(t *testing.T) {
	convo := frames.NewLLMContext("You are a helpful assistant.")
	convo.AddUserMessage("Hello")
	convo.AddAssistantMessage("Hi there!")
	convo.AddMessage(frames.Message{Role: frames.RoleSystem, Text: "Remember to be concise."})

	p := paramsOf(t, convo, adapter.Options{})
	if !reflect.DeepEqual(p.System, []map[string]any{{"text": "You are a helpful assistant."}}) {
		t.Errorf("system = %v, want the conversation's prompt", p.System)
	}
	if len(p.Messages) != 3 {
		t.Fatalf("messages = %v, want three", p.Messages)
	}
	for i, want := range []struct{ role, text string }{
		{"user", "Hello"}, {"assistant", "Hi there!"}, {"user", "Remember to be concise."},
	} {
		if p.Messages[i]["role"] != want.role || block(t, p.Messages[i], 0)["text"] != want.text {
			t.Errorf("message %d = %v, want %s saying %q", i, p.Messages[i], want.role, want.text)
		}
	}
}

// TestSingleSystemMessageHandling checks a conversation holding only a system
// prompt sends it as the user, with no system prompt beside it.
func TestSingleSystemMessageHandling(t *testing.T) {
	p := paramsOf(t, frames.NewLLMContext("You are a helpful assistant."), adapter.Options{})
	if p.System != nil {
		t.Errorf("system = %v, want none", p.System)
	}
	if len(p.Messages) != 1 || p.Messages[0]["role"] != "user" ||
		block(t, p.Messages[0], 0)["text"] != "You are a helpful assistant." {
		t.Errorf("messages = %v, want the prompt as the user", p.Messages)
	}
}

// TestSystemInstructionOnly checks the call's instruction alone becomes the
// system prompt.
func TestSystemInstructionOnly(t *testing.T) {
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("Hello")

	p := paramsOf(t, convo, adapter.Options{SystemInstruction: "Be helpful."})
	if !reflect.DeepEqual(p.System, []map[string]any{{"text": "Be helpful."}}) {
		t.Errorf("system = %v, want the instruction", p.System)
	}
}

// TestInitialDeveloperMessageBecomesUser checks a leading developer message is
// not taken for the system prompt.
func TestInitialDeveloperMessageBecomesUser(t *testing.T) {
	convo := frames.NewLLMContext("")
	convo.AddMessage(frames.Message{Role: frames.RoleDeveloper, Text: "Extra context."})
	convo.AddAssistantMessage("OK")
	convo.AddUserMessage("Hello")

	p := paramsOf(t, convo, adapter.Options{})
	if p.System != nil {
		t.Errorf("system = %v, want none", p.System)
	}
	if len(p.Messages) != 3 || p.Messages[0]["role"] != "user" || block(t, p.Messages[0], 0)["text"] != "Extra context." {
		t.Errorf("messages = %v, want the developer message first, as the user", p.Messages)
	}
}

// TestBothSystemInstructionAndSystemMessageWarns checks an instruction for the
// call replaces the conversation's prompt, with a warning.
func TestBothSystemInstructionAndSystemMessageWarns(t *testing.T) {
	logged := capturedWarnings(t)
	convo := frames.NewLLMContext("You are helpful.")
	convo.AddUserMessage("Hello")

	p := paramsOf(t, convo, adapter.Options{SystemInstruction: "Be concise."})
	if strings.Count(logged(), "level=WARN") != 1 {
		t.Errorf("logged = %q, want one warning", logged())
	}
	if !reflect.DeepEqual(p.System, []map[string]any{{"text": "Be concise."}}) {
		t.Errorf("system = %v, want the instruction", p.System)
	}
}

// TestBothSystemInstructionAndDeveloperMessageNoWarning checks a developer
// message beside an instruction is not mistaken for a second system prompt.
func TestBothSystemInstructionAndDeveloperMessageNoWarning(t *testing.T) {
	logged := capturedWarnings(t)
	convo := frames.NewLLMContext("")
	convo.AddMessage(frames.Message{Role: frames.RoleDeveloper, Text: "Extra context."})
	convo.AddUserMessage("Hello")

	p := paramsOf(t, convo, adapter.Options{SystemInstruction: "Be concise."})
	if logged() != "" {
		t.Errorf("logged = %q, want no warning", logged())
	}
	if !reflect.DeepEqual(p.System, []map[string]any{{"text": "Be concise."}}) || p.Messages[0]["role"] != "user" {
		t.Errorf("params = %+v, want the instruction and the developer message as the user", p)
	}
}

func TestSubsequentDeveloperMessagesConvertedToUser(t *testing.T) {
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("Hello")
	convo.AddAssistantMessage("Hi")
	convo.AddMessage(frames.Message{Role: frames.RoleDeveloper, Text: "More instructions"})

	p := paramsOf(t, convo, adapter.Options{})
	if p.Messages[2]["role"] != "user" {
		t.Errorf("message 2 = %v, want the user role", p.Messages[2])
	}
}

// helloHi is a conversation ending on the assistant.
func helloHi() *frames.LLMContext {
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("Hello")
	convo.AddAssistantMessage("Hi there!")
	return convo
}

func TestEnsureLastMessageIsUserAppendsWhenTrailingAssistant(t *testing.T) {
	p := paramsOf(t, helloHi(), adapter.Options{EnsureLastMessageIsUser: true})
	if len(p.Messages) != 3 {
		t.Fatalf("messages = %v, want a user message appended", p.Messages)
	}
	last := p.Messages[2]
	if last["role"] != "user" || !reflect.DeepEqual(last["content"], []any{map[string]any{"text": "."}}) {
		t.Errorf("last = %v, want a user message saying %q", last, ".")
	}
}

func TestEnsureLastMessageIsUserOffKeepsTrailingAssistant(t *testing.T) {
	p := paramsOf(t, helloHi(), adapter.Options{})
	if len(p.Messages) != 2 || p.Messages[1]["role"] != "assistant" {
		t.Errorf("messages = %v, want the trailing assistant kept", p.Messages)
	}
}

func TestEnsureLastMessageIsUserNoopWhenTrailingUser(t *testing.T) {
	convo := helloHi()
	convo.AddUserMessage("How are you?")

	p := paramsOf(t, convo, adapter.Options{EnsureLastMessageIsUser: true})
	if len(p.Messages) != 3 || p.Messages[2]["role"] != "user" {
		t.Errorf("messages = %v, want them left as they are", p.Messages)
	}
}

func TestEnsureLastMessageIsUserHandlesEmptyList(t *testing.T) {
	p := paramsOf(t, frames.NewLLMContext(""), adapter.Options{EnsureLastMessageIsUser: true})
	if len(p.Messages) != 0 {
		t.Errorf("messages = %v, want none", p.Messages)
	}
}

// TestEnsureLastMessageIsUserNoopWhenToolResultTrailing checks a tool result,
// which Converse takes in a user message, counts as the user having the last
// word.
func TestEnsureLastMessageIsUserNoopWhenToolResultTrailing(t *testing.T) {
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("What's the weather?")
	convo.AddMessage(frames.Message{Role: frames.RoleAssistant, ToolCalls: []frames.ToolCall{
		{ID: "t1", Name: "get_weather", Args: []byte("{}")},
	}})
	convo.AddMessage(frames.Message{Role: frames.RoleUser, ToolResults: []frames.ToolResult{
		{ID: "t1", Name: "get_weather", Content: "Sunny, 22°C"},
	}})

	p := paramsOf(t, convo, adapter.Options{EnsureLastMessageIsUser: true})
	last := p.Messages[len(p.Messages)-1]
	if _, ok := block(t, last, 0)["toolResult"]; last["role"] != "user" || !ok {
		t.Errorf("last = %v, want the tool result", last)
	}
}

// TestImageBeforeTextLeftInPlace checks an image already ahead of the text
// stays there.
func TestImageBeforeTextLeftInPlace(t *testing.T) {
	convo := userParts(
		frames.ContentPart{Type: frames.ContentPartImageURL, ImageURL: imageDataURL},
		frames.ContentPart{Type: frames.ContentPartText, Text: "What do you see?"},
	)

	p := paramsOf(t, convo, adapter.Options{})
	if _, ok := block(t, p.Messages[0], 0)["image"]; !ok || block(t, p.Messages[0], 1)["text"] != "What do you see?" {
		t.Errorf("content = %v, want the image then the text", p.Messages[0]["content"])
	}
}

func TestImageAfterTextReorderedToFirst(t *testing.T) {
	convo := userParts(
		frames.ContentPart{Type: frames.ContentPartText, Text: "What do you see?"},
		frames.ContentPart{Type: frames.ContentPartImageURL, ImageURL: imageDataURL},
	)

	p := paramsOf(t, convo, adapter.Options{})
	if _, ok := block(t, p.Messages[0], 0)["image"]; !ok || block(t, p.Messages[0], 1)["text"] != "What do you see?" {
		t.Errorf("content = %v, want the image moved ahead of the text", p.Messages[0]["content"])
	}
}

// TestAudioPartIsLeftOut checks an audio part is not sent: ConverseStream
// refuses an audio block for every model.
func TestAudioPartIsLeftOut(t *testing.T) {
	convo := userParts(
		frames.ContentPart{Type: frames.ContentPartText, Text: "Listen."},
		frames.ContentPart{
			Type: frames.ContentPartInputAudio, InputAudio: frames.ContentInputAudio{Data: "UklGRg==", Format: "wav"},
		},
	)

	p := paramsOf(t, convo, adapter.Options{})
	if !reflect.DeepEqual(p.Messages[0]["content"], []any{map[string]any{"text": "Listen."}}) {
		t.Errorf("content = %v, want the text alone", p.Messages[0]["content"])
	}
}

// thought is a thought the assistant aggregator wrote for Bedrock.
func thought(text string, signature any) frames.Message {
	return frames.NewLLMSpecificMessage("aws", map[string]any{"type": "thought", "text": text, "signature": signature})
}

// TestThoughtConvertedToReasoningContent checks a signed thought becomes a
// reasoning block, merged ahead of the tool call it preceded.
func TestThoughtConvertedToReasoningContent(t *testing.T) {
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("What's the weather?")
	convo.AddMessage(thought("Let me check.", "sig"))
	convo.AddMessage(frames.Message{Role: frames.RoleAssistant, ToolCalls: []frames.ToolCall{
		{ID: "t1", Name: "get_weather", Args: []byte("{}")},
	}})
	convo.AddMessage(frames.Message{Role: frames.RoleUser, ToolResults: []frames.ToolResult{
		{ID: "t1", Name: "get_weather", Content: "Sunny"},
	}})

	p := paramsOf(t, convo, adapter.Options{})
	if len(p.Messages) != 3 {
		t.Fatalf("messages = %v, want the thought merged into the call", p.Messages)
	}
	want := map[string]any{"reasoningContent": map[string]any{
		"reasoningText": map[string]any{"text": "Let me check.", "signature": "sig"},
	}}
	if got := block(t, p.Messages[1], 0); !reflect.DeepEqual(got, want) {
		t.Errorf("block 0 = %v, want %v", got, want)
	}
	if got := field(block(t, p.Messages[1], 1), "toolUse", "toolUseId"); got != "t1" {
		t.Errorf("block 1 = %v, want the tool call", block(t, p.Messages[1], 1))
	}
}

// TestThoughtWithoutSignatureDropped checks a thought with no signature, which
// cannot be passed back, is left out.
func TestThoughtWithoutSignatureDropped(t *testing.T) {
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("What's the weather?")
	convo.AddMessage(thought("[REDACTED]", nil))
	convo.AddAssistantMessage("It's sunny.")

	p := paramsOf(t, convo, adapter.Options{})
	if len(p.Messages) != 2 || !reflect.DeepEqual(p.Messages[1]["content"], []any{map[string]any{"text": "It's sunny."}}) {
		t.Errorf("messages = %v, want the thought left out", p.Messages)
	}
}

func TestThoughtSignatureElidedFromLogs(t *testing.T) {
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("What's the weather?")
	convo.AddMessage(thought("Let me check.", "sig"))

	logged := (&Adapter{}).MessagesForLogging(convo)
	got := field(block(t, logged[1], 0), "reasoningContent", "reasoningText")
	if !reflect.DeepEqual(got, map[string]any{"text": "Let me check.", "signature": "..."}) {
		t.Errorf("reasoning = %v, want the signature elided", got)
	}
	native, _ := convo.Messages()[1].Native.(map[string]any)
	if sig := native["signature"]; sig != "sig" {
		t.Errorf("conversation signature = %v, want it untouched", sig)
	}
}

func TestSanitizeDocumentName(t *testing.T) {
	for in, want := range map[string]string{
		"my_notes.pdf":                "my notes pdf",
		"Report (v2) [final] - draft": "Report (v2) [final] - draft",
		"weird   spacing":             "weird spacing",
		"  notes.txt  ":               "notes txt",
		"":                            "document",
		"...":                         "document",
	} {
		if got := sanitizeDocumentName(in); got != want {
			t.Errorf("sanitizeDocumentName(%q) = %q, want %q", in, got, want)
		}
	}
}

// TestToolsFormat checks a function schema becomes a Converse tool spec.
func TestToolsFormat(t *testing.T) {
	schema := frames.ToolsSchema{Standard: []frames.Tool{{
		Name:        "get_weather",
		Description: "Get the weather in a given location",
		Parameters: []byte(`{"type":"object","properties":{` +
			`"location":{"type":"string","description":"The city, e.g. San Francisco"},` +
			`"format":{"type":"string","enum":["celsius","fahrenheit"],"description":"The temperature unit to use."}},` +
			`"required":["location","format"]}`),
	}}}
	want := []map[string]any{{
		"toolSpec": map[string]any{
			"name":        "get_weather",
			"description": "Get the weather in a given location",
			"inputSchema": map[string]any{"json": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"format": map[string]any{
						"type": "string", "enum": []any{"celsius", "fahrenheit"},
						"description": "The temperature unit to use.",
					},
					"location": map[string]any{"type": "string", "description": "The city, e.g. San Francisco"},
				},
				"required": []string{"location", "format"},
			}},
		},
	}}
	if got := (&Adapter{}).ToProviderToolsFormat(schema); !reflect.DeepEqual(got, want) {
		t.Errorf("tools = %v, want %v", got, want)
	}
}
