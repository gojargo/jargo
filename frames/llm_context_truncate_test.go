package frames_test

import (
	"reflect"
	"strings"
	"testing"

	"github.com/gojargo/jargo/frames"
)

// truncate asks for the messages with their large values shortened.
func truncate() frames.MessagesOptions { return frames.MessagesOptions{TruncateLargeValues: true} }

// contextOf builds a context holding msgs and nothing else.
func contextOf(msgs ...frames.Message) *frames.LLMContext {
	c := frames.NewLLMContext("")
	c.SetMessages(msgs)
	return c
}

func userParts(parts ...frames.ContentPart) frames.Message {
	return frames.Message{Role: frames.RoleUser, Content: parts}
}

func textPart(text string) frames.ContentPart {
	return frames.ContentPart{Type: frames.ContentPartText, Text: text}
}

func imagePart(url string) frames.ContentPart {
	return frames.ContentPart{Type: frames.ContentPartImageURL, ImageURL: url}
}

func audioPart(data string) frames.ContentPart {
	return frames.ContentPart{
		Type:       frames.ContentPartInputAudio,
		InputAudio: frames.ContentInputAudio{Data: data, Format: "wav"},
	}
}

// nativeOf returns the native message a provider's own message carries, as the
// map the tests write it as.
func nativeOf(t *testing.T, m frames.Message) map[string]any {
	t.Helper()
	native, ok := m.Native.(map[string]any)
	if !ok {
		t.Fatalf("native = %T, want map[string]any", m.Native)
	}
	return native
}

func TestMessagesKeepLargeValuesByDefault(t *testing.T) {
	const url = "data:image/jpeg;base64,/9j/4AAQSkZJRg=="
	c := contextOf(userParts(textPart("Describe this image"), imagePart(url)))

	if got := c.Messages()[0].Content[1].ImageURL; got != url {
		t.Errorf("url = %q, want %q", got, url)
	}
}

func TestTruncateLargeValuesElidesBase64ImageURL(t *testing.T) {
	c := contextOf(userParts(
		textPart("Describe this image"), imagePart("data:image/jpeg;base64,/9j/4AAQSkZJRg==")))

	got := c.Messages(truncate())[0].Content
	if got[0].Text != "Describe this image" {
		t.Errorf("text = %q, want it kept", got[0].Text)
	}
	if got[1].ImageURL != "data:image/..." {
		t.Errorf("url = %q, want the placeholder", got[1].ImageURL)
	}
}

func TestTruncateLargeValuesKeepsHTTPImageURL(t *testing.T) {
	const url = "https://example.com/image.jpg"
	c := contextOf(userParts(imagePart(url)))

	if got := c.Messages(truncate())[0].Content[0].ImageURL; got != url {
		t.Errorf("url = %q, want %q", got, url)
	}
}

func TestTruncateLargeValuesElidesInputAudioData(t *testing.T) {
	c := contextOf(userParts(textPart("Audio follows"), audioPart(strings.Repeat("UklGRiQA", 1000))))

	got := c.Messages(truncate())[0].Content[1].InputAudio
	if got.Data != "..." {
		t.Errorf("data = %.20q, want the placeholder", got.Data)
	}
	if got.Format != "wav" {
		t.Errorf("format = %q, want it kept", got.Format)
	}
}

func TestTruncateLargeValuesElidesInlineFileData(t *testing.T) {
	file := frames.ContentFile{
		FileData: "data:application/pdf;base64," + strings.Repeat("JVBERi0x", 1000),
		Filename: "report.pdf",
		MIMEType: "application/pdf",
	}
	c := contextOf(userParts(frames.ContentPart{Type: frames.ContentPartFileBase64, File: file}))

	got := c.Messages(truncate())[0].Content[0].File
	want := file
	want.FileData = "..."
	if got != want {
		t.Errorf("file = %+v, want %+v", got, want)
	}
}

func TestTruncateLargeValuesElidesOnlyBinaryInMixedContent(t *testing.T) {
	c := contextOf(userParts(
		textPart("Here is an image and audio"),
		imagePart("data:image/png;base64,iVBORw=="),
		audioPart("UklGRiQA"),
	))

	got := c.Messages(truncate())[0].Content
	if got[0].Text != "Here is an image and audio" {
		t.Errorf("text = %q, want it kept", got[0].Text)
	}
	if got[1].ImageURL != "data:image/..." {
		t.Errorf("url = %q, want the placeholder", got[1].ImageURL)
	}
	if got[2].InputAudio.Data != "..." {
		t.Errorf("audio data = %q, want the placeholder", got[2].InputAudio.Data)
	}
}

func TestTruncateLargeValuesLeavesTextOnlyMessagesUnchanged(t *testing.T) {
	msgs := []frames.Message{
		{Role: frames.RoleSystem, Text: "You are a helpful assistant."},
		{Role: frames.RoleUser, Text: "Hello!"},
		{Role: frames.RoleAssistant, Text: "Hi there!"},
	}
	c := contextOf(msgs...)

	if got := c.Messages(truncate()); !reflect.DeepEqual(got, msgs) {
		t.Errorf("messages = %+v, want %+v", got, msgs)
	}
}

func TestTruncateLargeValuesDoesNotMutateOriginal(t *testing.T) {
	const url = "data:image/jpeg;base64,/9j/4AAQSkZJRg=="
	c := contextOf(userParts(imagePart(url)))

	_ = c.Messages(truncate())

	if got := c.Messages()[0].Content[0].ImageURL; got != url {
		t.Errorf("url = %q after truncating, want %q", got, url)
	}
}

func TestTruncateLargeValuesElidesEveryImage(t *testing.T) {
	c := contextOf(userParts(
		imagePart("data:image/jpeg;base64,AAAA"),
		imagePart("data:image/png;base64,BBBB"),
		imagePart("https://example.com/photo.jpg"),
	))

	got := c.Messages(truncate())[0].Content
	for i, want := range []string{"data:image/...", "data:image/...", "https://example.com/photo.jpg"} {
		if got[i].ImageURL != want {
			t.Errorf("url %d = %q, want %q", i, got[i].ImageURL, want)
		}
	}
}

func TestTruncateLargeValuesWithLLMSpecificFilter(t *testing.T) {
	c := contextOf(
		userParts(imagePart("data:image/jpeg;base64,/9j/4AAQ")),
		frames.NewLLMSpecificMessage("openai", map[string]any{"role": "assistant", "content": "response"}),
	)

	got := c.MessagesFor("openai", truncate())
	if len(got) != 2 {
		t.Fatalf("messages = %d, want 2", len(got))
	}
	if got[0].Content[0].ImageURL != "data:image/..." {
		t.Errorf("url = %q, want the placeholder", got[0].Content[0].ImageURL)
	}
}

func TestTruncateLargeValuesStringContent(t *testing.T) {
	c := contextOf(frames.Message{Role: frames.RoleUser, Text: "Just a string"})

	if got := c.Messages(truncate())[0].Text; got != "Just a string" {
		t.Errorf("text = %q, want it kept", got)
	}
}

func TestTruncateLargeValuesKeepsShortLLMSpecificValues(t *testing.T) {
	c := contextOf(frames.NewLLMSpecificMessage("anthropic",
		map[string]any{"type": "thought", "text": "brief thought"}))

	got := c.Messages(truncate())[0]
	if !got.IsLLMSpecific() {
		t.Fatalf("message = %+v, want a provider's own", got)
	}
	native := nativeOf(t, got)
	if native["type"] != "thought" || native["text"] != "brief thought" {
		t.Errorf("native = %v, want it kept", native)
	}
}

func TestTruncateLargeValuesTruncatesLongLLMSpecificString(t *testing.T) {
	c := contextOf(frames.NewLLMSpecificMessage("anthropic", map[string]any{
		"type": "thought", "text": "short", "signature": strings.Repeat("a", 500),
	}))

	native := nativeOf(t, c.Messages(truncate())[0])
	if native["type"] != "thought" || native["text"] != "short" {
		t.Errorf("native = %v, want the short values kept", native)
	}
	if want := strings.Repeat("a", 100) + "...(500 chars)"; native["signature"] != want {
		t.Errorf("signature = %q, want %q", native["signature"], want)
	}
}

func TestTruncateLargeValuesTruncatesNestedLLMSpecificString(t *testing.T) {
	c := contextOf(frames.NewLLMSpecificMessage("google", map[string]any{
		"type":      "thought_signature",
		"signature": strings.Repeat("x", 200),
		"bookmark":  map[string]any{"text": strings.Repeat("y", 200)},
	}))

	native := nativeOf(t, c.Messages(truncate())[0])
	if native["type"] != "thought_signature" {
		t.Errorf("type = %v, want it kept", native["type"])
	}
	if s, _ := native["signature"].(string); !strings.HasSuffix(s, "...(200 chars)") {
		t.Errorf("signature = %q, want it truncated", s)
	}
	bookmark, _ := native["bookmark"].(map[string]any)
	if s, _ := bookmark["text"].(string); !strings.HasSuffix(s, "...(200 chars)") {
		t.Errorf("bookmark text = %q, want it truncated", s)
	}
}

func TestTruncateLargeValuesTruncatesLLMSpecificListValues(t *testing.T) {
	c := contextOf(frames.NewLLMSpecificMessage("test",
		map[string]any{"items": []any{"short", strings.Repeat("a", 200)}}))

	items, _ := nativeOf(t, c.MessagesFor("test", truncate())[0])["items"].([]any)
	if len(items) != 2 || items[0] != "short" {
		t.Fatalf("items = %v, want the short value kept", items)
	}
	if s, _ := items[1].(string); !strings.HasSuffix(s, "...(200 chars)") {
		t.Errorf("item = %q, want it truncated", s)
	}
}

func TestTruncateLargeValuesKeepsLLMSpecificNonStringValues(t *testing.T) {
	c := contextOf(frames.NewLLMSpecificMessage("test",
		map[string]any{"type": "test", "count": 42, "active": true, "extra": nil}))

	native := nativeOf(t, c.MessagesFor("test", truncate())[0])
	if native["count"] != 42 || native["active"] != true || native["extra"] != nil {
		t.Errorf("native = %v, want the non-string values kept", native)
	}
}

func TestTruncateLargeValuesDoesNotMutateLLMSpecificOriginal(t *testing.T) {
	long := strings.Repeat("a", 500)
	inner := map[string]any{"signature": long}
	c := contextOf(frames.NewLLMSpecificMessage("anthropic", inner))

	_ = c.Messages(truncate())

	if inner["signature"] != long {
		t.Errorf("signature = %.20q after truncating, want it untouched", inner["signature"])
	}
}

// nativeItem is a provider's own message written as a struct, the way an
// adapter defines its native type.
type nativeItem struct {
	Type    string
	Text    *string
	Parts   []nativePart
	Payload []byte
}

type nativePart struct{ Text string }

// A provider's own message keeps its type once truncated, so the adapter that
// owns it can still read it.
func TestTruncateLargeValuesKeepsTheNativeType(t *testing.T) {
	long := strings.Repeat("b", 150)
	text := long
	item := nativeItem{Type: "reasoning", Text: &text, Parts: []nativePart{{Text: long}}, Payload: []byte(long)}
	c := contextOf(frames.NewLLMSpecificMessage("test", item))

	got, ok := c.MessagesFor("test", truncate())[0].Native.(nativeItem)
	if !ok {
		t.Fatalf("native = %T, want nativeItem", c.MessagesFor("test", truncate())[0].Native)
	}
	want := strings.Repeat("b", 100) + "...(150 chars)"
	if got.Type != "reasoning" || *got.Text != want || got.Parts[0].Text != want {
		t.Errorf("native = %+v, want its long strings truncated", got)
	}
	if string(got.Payload) != long {
		t.Error("bytes were truncated, want them kept")
	}
	if *item.Text != long || item.Parts[0].Text != long {
		t.Error("truncating changed the conversation's native message")
	}
}
