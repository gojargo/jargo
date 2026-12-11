package live

import (
	"context"
	"encoding/json"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/telemetry/tracing"
)

// The Live API is a session rather than a request answered by a reply: the model
// generates continuously and reports what it did as it goes. The one span raised
// here covers the session's setup. The model's replies and the function calls
// it makes are traced from the frames the service pushes (see
// llm.WithRealtimeTracing).

// instructionLimit is how much of the system instruction a span carries. An
// instruction can run to many thousands of characters, and a span is a report on
// the session rather than a copy of what was sent to it.
const instructionLimit = 500

// baseAttrs are the attributes every span of the session carries.
func (s *LLMService) baseAttrs(operation string) tracing.GeminiLiveAttributes {
	return tracing.GeminiLiveAttributes{
		Service:    s.TypeName(),
		Model:      s.model(),
		Operation:  operation,
		Language:   string(s.live.Language.Or("")),
		Modalities: string(s.live.Modalities.Or(ModalityAudio)),
	}
}

// traceSetup runs setup, the handling of the server's acknowledgement of the
// session's setup, inside a span of its own, so a trace shows what the model
// was told before it began answering. The span lasts as long as the setup and
// parents what it does. The instruction recorded is the effective one: the
// composed instruction, else the conversation's own prompt.
func (s *LLMService) traceSetup(ctx context.Context, setup func(context.Context)) {
	ctx, span := s.StartSpan(ctx, "llm_setup")
	defer span.End()
	s.mu.Lock()
	convo := s.convo
	s.mu.Unlock()
	attrs := s.baseAttrs("llm_setup")
	attrs.Settings = s.traceSettings()
	attrs.Tools, attrs.ToolsSerialized = setupTools(s.cfg.Tools.Standard)
	attrs.Extra = instructionAttrs(s.TracedSystemInstruction(convo))
	tracing.SetGeminiLiveAttributes(span, attrs)
	setup(ctx)
}

// traceSettings renders the settings in force for the setup span: every setting
// given a value, and of the server's voice activity detection whether it is
// disabled and its two sensitivities. A setting holding no value (an empty
// text, a nil group) is left out.
//
// The settings are read whole under the settings lock: the system instruction
// is recomposed into them while the session runs.
func (s *LLMService) traceSettings() map[string]any {
	var given map[string]any
	var vad *VADParams
	var err error
	s.ReadSettings(func() {
		given, err = settings.Given(s.live)
		vad, _ = s.live.VAD.Value()
	})
	if err != nil {
		return nil
	}
	for key, value := range given {
		if text, ok := value.(string); ok && text == "" {
			delete(given, key)
		}
	}
	delete(given, "vad")
	if vad != nil {
		group := map[string]any{}
		if vad.Disabled != nil {
			group["disabled"] = *vad.Disabled
		}
		if vad.StartSensitivity != "" {
			group["start_sensitivity"] = string(vad.StartSensitivity)
		}
		if vad.EndSensitivity != "" {
			group["end_sensitivity"] = string(vad.EndSensitivity)
		}
		given["vad"] = group
	}
	return given
}

// setupTools describes the tools the service was configured with for the setup
// span: their names, one entry per tool, and their definitions serialized for
// detailed inspection.
func setupTools(tools []frames.Tool) ([]string, string) {
	if len(tools) == 0 {
		return nil, ""
	}
	names := make([]string, len(tools))
	definitions := make([]map[string]any, len(tools))
	for i, tool := range tools {
		names[i] = tool.Name
		// The parameters are a JSON schema object; a tool without one takes no
		// arguments.
		var schema struct {
			Properties map[string]any `json:"properties"`
			Required   []string       `json:"required"`
		}
		_ = json.Unmarshal(tool.Parameters, &schema)
		if schema.Properties == nil {
			schema.Properties = map[string]any{}
		}
		if schema.Required == nil {
			schema.Required = []string{}
		}
		definitions[i] = map[string]any{
			"name":        tool.Name,
			"description": tool.Description,
			"properties":  schema.Properties,
			"required":    schema.Required,
		}
	}
	serialized, err := json.Marshal(definitions)
	if err != nil {
		return names, ""
	}
	return names, string(serialized)
}

// instructionAttrs carries the system instruction the session was set up with,
// cut to its first instructionLimit characters.
func instructionAttrs(instruction string) map[string]any {
	if instruction == "" {
		return nil
	}
	return map[string]any{"gen_ai.system_instructions": truncate(instruction, instructionLimit)}
}

// truncate shortens s to its first n characters.
func truncate(s string, n int) string {
	for i := range s {
		if n == 0 {
			return s[:i]
		}
		n--
	}
	return s
}
