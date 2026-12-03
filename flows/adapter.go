package flows

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/ordered"
	"github.com/gojargo/jargo/internal/pytext"
	"github.com/gojargo/jargo/service/llm"
)

// summaryHeader introduces the summary in the message that carries it into the
// conversation.
const summaryHeader = "Here's a summary of the conversation:"

// Inferencer answers a conversation once, off to the side of the pipeline. It is
// what the reset-with-summary strategy summarizes through; the concrete LLM
// services and *pipeline.LLMSwitcher satisfy it.
type Inferencer interface {
	RunInference(ctx context.Context, convo *frames.LLMContext, opts llm.InferenceOptions) (string, error)
}

// summaryAdapter generates and formats the conversation summary the
// reset-with-summary strategy puts at the head of the new context.
type summaryAdapter struct{}

// formatSummaryMessage renders a summary as the message that carries it into the
// conversation. It is a developer message: an out-of-band note to the model
// about what was said, not something anyone in the conversation said.
func (summaryAdapter) formatSummaryMessage(summary string) frames.Message {
	return frames.Message{
		Role: frames.RoleDeveloper,
		Text: fmt.Sprintf("%s\n%s", summaryHeader, summary),
	}
}

// generateSummary summarizes the conversation with a one-shot inference, off to
// the side of the pipeline so nothing is spoken.
//
// It reports an empty summary rather than an error when the inference fails:
// the caller falls back to appending, which keeps the conversation whole, and a
// failed summary is not worth failing a transition over.
func (summaryAdapter) generateSummary(
	ctx context.Context, inf Inferencer, prompt string, convo *frames.LLMContext,
) string {
	history := &frames.LLMContext{}
	history.SetMessages([]frames.Message{{
		Role: frames.RoleDeveloper,
		Text: fmt.Sprintf("Conversation history: %s", renderMessages(convo.Messages())),
	}})

	summary, err := inf.RunInference(ctx, history, llm.InferenceOptions{SystemInstruction: prompt})
	if err != nil {
		// A summary that ran out of time is reported by the caller, which set the
		// limit.
		if ctx.Err() == nil {
			slog.ErrorContext(ctx, "flows: summary generation failed", "err", err)
		}
		return ""
	}
	return summary
}

// renderMessages writes the conversation out for the summarizer to read: the
// list of messages in the conversation's universal format, written by
// pytext.Repr.
func renderMessages(msgs []frames.Message) string {
	out := make([]any, 0, len(msgs))
	for _, m := range msgs {
		out = append(out, universalMessages(m)...)
	}
	return pytext.Repr(out)
}

// universalMessages is m as the conversation's universal format writes it: a
// dict with the role and the content, the tool calls of an assistant turn, and
// one tool message for each tool result. A message written in one provider's
// own format is that provider's message, wrapped.
func universalMessages(m frames.Message) []any {
	if m.IsLLMSpecific() {
		return []any{llmSpecific{llm: m.LLM, message: m.Native}}
	}
	if len(m.ToolResults) > 0 {
		out := make([]any, 0, len(m.ToolResults))
		for _, r := range m.ToolResults {
			out = append(out, ordered.Object{
				{Key: locRole, Value: "tool"},
				{Key: locContent, Value: r.Content},
				{Key: "tool_call_id", Value: r.ID},
			})
		}
		return out
	}
	msg := ordered.Object{{Key: locRole, Value: string(m.Role)}}
	switch {
	case m.Content != nil:
		parts := make([]any, 0, len(m.Content))
		for _, p := range m.Content {
			parts = append(parts, contentPart(p))
		}
		msg.Set(locContent, parts)
	case m.Text != "" || len(m.ToolCalls) == 0:
		msg.Set(locContent, m.Text)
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
				{Key: "function", Value: ordered.Object{
					{Key: "name", Value: c.Name},
					{Key: "arguments", Value: args},
				}},
				{Key: locType, Value: "function"},
			})
		}
		msg.Set("tool_calls", calls)
	}
	return []any{msg}
}

// contentPart is one part of a message's content as the universal format
// writes it.
func contentPart(p frames.ContentPart) ordered.Object {
	part := ordered.Object{{Key: locType, Value: string(p.Type)}}
	switch p.Type {
	case frames.ContentPartText:
		part.Set("text", p.Text)
	case frames.ContentPartImageURL:
		image := ordered.Object{{Key: "url", Value: p.ImageURL}}
		if p.Detail != "" {
			image.Set("detail", p.Detail)
		}
		part.Set("image_url", image)
	case frames.ContentPartFileBase64:
		part.Set("file", ordered.Object{
			{Key: "file_data", Value: p.File.FileData},
			{Key: "filename", Value: p.File.Filename},
			{Key: "mime_type", Value: p.File.MIMEType},
		})
	case frames.ContentPartFileURL:
		part.Set("file", ordered.Object{
			{Key: "url", Value: p.File.URL},
			{Key: "filename", Value: p.File.Filename},
			{Key: "mime_type", Value: p.File.MIMEType},
		})
	case frames.ContentPartInputAudio:
		part.Set("input_audio", ordered.Object{
			{Key: "data", Value: p.InputAudio.Data},
			{Key: "format", Value: p.InputAudio.Format},
		})
	}
	return part
}

// llmSpecific writes a message in one provider's own format as the object that
// holds one: LLMSpecificMessage(llm='openai', message={...}).
type llmSpecific struct {
	llm     string
	message any
}

// String implements fmt.Stringer.
func (m llmSpecific) String() string {
	return fmt.Sprintf("LLMSpecificMessage(llm=%s, message=%s)", pytext.Repr(m.llm), pytext.Repr(m.message))
}
