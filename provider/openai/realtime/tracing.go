package realtime

import (
	"context"
	"encoding/json"

	"github.com/gojargo/jargo/service/llm/adapter"
	"github.com/gojargo/jargo/telemetry/tracing"
	"go.opentelemetry.io/otel/codes"
)

// The Realtime API is a session rather than a request answered by a reply: the
// model holds the conversation itself and generates continuously. The one span
// raised here covers the session's setup. The model's replies and the function
// calls it makes are traced from the frames the service pushes (see
// llm.WithRealtimeTracing).

// traceSetup runs setup, the configuring of the session once the server reports
// it created, inside a span of its own: the span lasts as long as the setup,
// parents what it does, and records the error it ends with. What it records of
// the session is the conversation's own toolset, when there is a conversation
// advertising one; the session's properties are not recorded.
func (s *LLMService) traceSetup(ctx context.Context, setup func(context.Context) error) {
	ctx, span := s.StartSpan(ctx, "llm_setup")
	defer span.End()
	attrs := tracing.OpenAIRealtimeAttributes{Service: s.TypeName(), Model: s.model(), Operation: "llm_setup"}
	s.mu.Lock()
	convo := s.convo
	s.mu.Unlock()
	if convo != nil {
		if schema := convo.ToolsSchema(); !schema.Empty() {
			tools := adapter.FromStandardTools(&s.adapter, schema)
			attrs.Tools = toolNamesOf(tools)
			if data, err := json.Marshal(tools); err == nil {
				attrs.ToolsSerialized = string(data)
			}
		}
	}
	tracing.SetOpenAIRealtimeAttributes(span, attrs)
	if err := setup(ctx); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
}

// toolNamesOf reads the name out of each tool the session advertises, one entry
// per tool so the count stays right even for a tool that carries no name.
func toolNamesOf(tools []map[string]any) []string {
	names := make([]string, len(tools))
	for i, t := range tools {
		if name, ok := t["name"].(string); ok {
			names[i] = name
		}
	}
	return names
}
