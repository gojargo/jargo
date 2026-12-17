package realtime

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"github.com/gojargo/jargo/frames"
)

// TestASingleUserMessageOfPartsFlattensItsText checks a lone user message made
// of parts goes in with each text part after a space, and that a part of any
// other kind is reported as an error rather than sent.
func TestASingleUserMessageOfPartsFlattensItsText(t *testing.T) {
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelError})))
	t.Cleanup(func() { slog.SetDefault(prev) })

	convo := frames.NewLLMContext("")
	convo.AddMessage(frames.Message{Role: frames.RoleUser, Content: []frames.ContentPart{
		{Type: frames.ContentPartText, Text: "What is"},
		{Type: frames.ContentPartImageURL, ImageURL: "https://example.com/cat.jpg"},
		{Type: frames.ContentPartText, Text: "this?"},
	}})
	p := params(t, convo, "")
	if got := p.Messages[0].Content[0].Text; got != " What is this?" {
		t.Errorf("text = %q, want %q", got, " What is this?")
	}
	if got := strings.Count(buf.String(), "unhandled content type in context message"); got != 1 {
		t.Errorf("log = %q, want the image part reported once", buf.String())
	}
}

// TestPackedHistoryIsTheUniversalForm checks a packed history is written as the
// conversation stores its messages: a tool-call turn with no content key and
// its fields in the format's order, a tool result as a tool message, and a file
// part with its file, two spaces to an indent.
func TestPackedHistoryIsTheUniversalForm(t *testing.T) {
	convo := frames.NewLLMContext("")
	convo.AddUserMessage("What's the weather?")
	convo.AddAssistantToolCall(frames.ToolCall{ID: "c1", Name: "get_weather", Args: json.RawMessage(`{"city":"Paris"}`)})
	convo.AddToolResult(frames.ToolResult{ID: "c1", Name: "get_weather", Content: "sunny"})
	convo.AddMessage(frames.Message{Role: frames.RoleUser, Content: []frames.ContentPart{
		{Type: frames.ContentPartText, Text: "read this"},
		{Type: frames.ContentPartFileURL, File: frames.ContentFile{
			URL: "https://example.com/a.pdf", Filename: "a.pdf", MIMEType: "application/pdf",
		}},
	}})
	want := "[" +
		"\n" + "  {" +
		"\n" + "    \"role\": \"user\"," +
		"\n" + "    \"content\": \"What's the weather?\"" +
		"\n" + "  }," +
		"\n" + "  {" +
		"\n" + "    \"role\": \"assistant\"," +
		"\n" + "    \"tool_calls\": [" +
		"\n" + "      {" +
		"\n" + "        \"id\": \"c1\"," +
		"\n" + "        \"function\": {" +
		"\n" + "          \"name\": \"get_weather\"," +
		"\n" + "          \"arguments\": \"{\\\"city\\\": \\\"Paris\\\"}\"" +
		"\n" + "        }," +
		"\n" + "        \"type\": \"function\"" +
		"\n" + "      }" +
		"\n" + "    ]" +
		"\n" + "  }," +
		"\n" + "  {" +
		"\n" + "    \"role\": \"tool\"," +
		"\n" + "    \"content\": \"sunny\"," +
		"\n" + "    \"tool_call_id\": \"c1\"" +
		"\n" + "  }," +
		"\n" + "  {" +
		"\n" + "    \"role\": \"user\"," +
		"\n" + "    \"content\": [" +
		"\n" + "      {" +
		"\n" + "        \"type\": \"text\"," +
		"\n" + "        \"text\": \"read this\"" +
		"\n" + "      }," +
		"\n" + "      {" +
		"\n" + "        \"type\": \"file_url\"," +
		"\n" + "        \"file\": {" +
		"\n" + "          \"url\": \"https://example.com/a.pdf\"," +
		"\n" + "          \"filename\": \"a.pdf\"," +
		"\n" + "          \"mime_type\": \"application/pdf\"" +
		"\n" + "        }" +
		"\n" + "      }" +
		"\n" + "    ]" +
		"\n" + "  }" +
		"\n" + "]"

	text := params(t, convo, "").Messages[0].Content[0].Text
	if !strings.Contains(text, "\n\n"+want+"\n\n") {
		t.Errorf("packed text =\n%s\nwant it to hold\n%s", text, want)
	}
}
