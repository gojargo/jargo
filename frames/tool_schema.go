package frames

import (
	"bytes"
	"encoding/json"
	"log/slog"
)

// emptyJSONObject and emptyJSONList stand in for a schema's properties and
// required list when it has none.
var (
	emptyJSONObject = json.RawMessage("{}") //nolint:gochecknoglobals // a constant value
	emptyJSONList   = json.RawMessage("[]") //nolint:gochecknoglobals // a constant value
)

// DefaultParameters is the tool's parameters in the default shape a function
// tool is described in: an object schema holding the tool's properties and the
// names of its required parameters,
// {"type": "object", "properties": {...}, "required": [...]}. Only those two
// are read from Parameters, each in the order it was written, and each is empty
// when Parameters has none.
//
// It is what an adapter advertises a standard tool's parameters as, so every
// provider is given the same description of a tool whatever else its
// Parameters schema carries.
func (t Tool) DefaultParameters() json.RawMessage {
	properties, required := t.schemaParts()
	var buf bytes.Buffer
	buf.WriteString(`{"type":"object","properties":`)
	buf.Write(properties)
	buf.WriteString(`,"required":`)
	buf.Write(required)
	buf.WriteByte('}')
	return buf.Bytes()
}

// Properties is the tool's parameter properties: the "properties" object of
// its Parameters schema, or an empty one when it has none.
func (t Tool) Properties() map[string]any {
	properties, _ := t.schemaParts()
	out := map[string]any{}
	_ = json.Unmarshal(properties, &out)
	return out
}

// Required is the names of the tool's required parameters: the "required" list
// of its Parameters schema, or an empty one when it has none.
func (t Tool) Required() []string {
	_, required := t.schemaParts()
	out := []string{}
	_ = json.Unmarshal(required, &out)
	return out
}

// schemaParts reads the properties object and the required list out of the
// tool's Parameters schema, as written, each empty when it is absent, null or
// not of its kind.
func (t Tool) schemaParts() (properties, required json.RawMessage) {
	properties, required = emptyJSONObject, emptyJSONList
	if len(t.Parameters) == 0 {
		return properties, required
	}
	var schema map[string]json.RawMessage
	if err := json.Unmarshal(t.Parameters, &schema); err != nil {
		slog.Error("a tool's parameters are not a JSON object schema", "tool", t.Name, "err", err)
		return properties, required
	}
	if p := bytes.TrimSpace(schema["properties"]); len(p) > 0 && p[0] == '{' {
		properties = p
	}
	if r := bytes.TrimSpace(schema["required"]); len(r) > 0 && r[0] == '[' {
		required = r
	}
	return properties, required
}
