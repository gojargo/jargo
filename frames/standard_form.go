package frames

import (
	"github.com/gojargo/jargo/internal/ordered"
	"github.com/gojargo/jargo/internal/pytext"
)

// The keys and values of the universal message format.
const (
	standardKeyType     = "type"
	standardKeyFunction = "function"
)

// StandardForm renders m in the conversation's universal message format: the
// role/content object a conversation's messages are written in, with the tool
// calls of an assistant turn and one "tool" message for each tool result. It is
// what an adapter that sends or logs the conversation as it stands writes out.
//
// Each element is a JSON object whose keys keep the format's own order, which
// encoding/json writes as they are. A message written in one provider's own
// format is returned as its Native value.
//
// The content key is left off an assistant turn that carries tool calls and no
// text, as the format writes one. A tool call's arguments are the JSON string
// a Python json.dumps writes for them.
func (m Message) StandardForm() []any {
	if m.IsLLMSpecific() {
		return []any{m.Native}
	}
	if len(m.ToolResults) > 0 {
		out := make([]any, 0, len(m.ToolResults))
		for _, r := range m.ToolResults {
			out = append(out, ordered.Object{
				{Key: "role", Value: "tool"},
				{Key: "content", Value: r.Content},
				{Key: "tool_call_id", Value: r.ID},
			})
		}
		return out
	}
	msg := ordered.Object{{Key: "role", Value: string(m.Role)}}
	switch {
	case m.Content != nil:
		parts := make([]any, 0, len(m.Content))
		for _, p := range m.Content {
			parts = append(parts, p.standardForm())
		}
		msg.Set("content", parts)
	case m.Text != "" || len(m.ToolCalls) == 0:
		msg.Set("content", m.Text)
	}
	if len(m.ToolCalls) > 0 {
		calls := make([]any, 0, len(m.ToolCalls))
		for _, c := range m.ToolCalls {
			args, err := pytext.Dumps(c.Args)
			if err != nil {
				args = string(c.Args)
			}
			calls = append(calls, ordered.Object{
				{Key: "id", Value: c.ID},
				{Key: standardKeyFunction, Value: ordered.Object{
					{Key: "name", Value: c.Name},
					{Key: "arguments", Value: args},
				}},
				{Key: standardKeyType, Value: standardKeyFunction},
			})
		}
		msg.Set("tool_calls", calls)
	}
	return []any{msg}
}

// StandardForms renders msgs in the universal message format, as
// [Message.StandardForm] renders each.
func StandardForms(msgs []Message) []any {
	out := make([]any, 0, len(msgs))
	for _, m := range msgs {
		out = append(out, m.StandardForm()...)
	}
	return out
}

// standardForm is one part of a message's content as the universal format
// writes it.
func (p ContentPart) standardForm() ordered.Object {
	part := ordered.Object{{Key: standardKeyType, Value: string(p.Type)}}
	switch p.Type {
	case ContentPartText:
		part.Set("text", p.Text)
	case ContentPartImageURL:
		image := ordered.Object{{Key: "url", Value: p.ImageURL}}
		if p.Detail != "" {
			image.Set("detail", p.Detail)
		}
		part.Set("image_url", image)
	case ContentPartFileBase64:
		part.Set("file", ordered.Object{
			{Key: "file_data", Value: p.File.FileData},
			{Key: "filename", Value: p.File.Filename},
			{Key: "mime_type", Value: p.File.MIMEType},
		})
	case ContentPartFileURL:
		part.Set("file", ordered.Object{
			{Key: "url", Value: p.File.URL},
			{Key: "filename", Value: p.File.Filename},
			{Key: "mime_type", Value: p.File.MIMEType},
		})
	case ContentPartInputAudio:
		part.Set("input_audio", ordered.Object{
			{Key: "data", Value: p.InputAudio.Data},
			{Key: "format", Value: p.InputAudio.Format},
		})
	}
	return part
}
