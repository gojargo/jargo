package frames

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
)

// ToolChoice tells the model whether it may or must call a tool, or which tool
// it must call.
//
// It takes the shapes a chat-completions tool_choice takes: a mode
// ([ToolChoiceAuto], [ToolChoiceNone], [ToolChoiceRequired]), or an object
// naming what to call, such as {"type": "function", "function": {"name": ...}}
// built by [ToolChoiceFunction]. Each LLM service converts it to its own wire
// format, and refuses or drops a shape its API has no equivalent for.
//
// The zero value means no choice was given: no tool_choice is sent and the
// provider's default applies. A ToolChoice is immutable and comparable with ==.
type ToolChoice struct {
	mode string
	// object is the object form held as canonical JSON, so the value stays
	// comparable and no caller can change it through a shared map.
	object string
}

const (
	modeAuto     = "auto"
	modeNone     = "none"
	modeRequired = "required"
)

//nolint:gochecknoglobals // the fixed modes, read only; a struct cannot be a constant
var (
	// ToolChoiceAuto lets the model decide whether to call a tool.
	ToolChoiceAuto = ToolChoice{mode: modeAuto}
	// ToolChoiceNone forbids tool calls.
	ToolChoiceNone = ToolChoice{mode: modeNone}
	// ToolChoiceRequired requires the model to call a tool.
	ToolChoiceRequired = ToolChoice{mode: modeRequired}
)

// errToolChoiceShape reports JSON that is neither a mode nor an object.
var errToolChoiceShape = errors.New("frames: a tool choice is a string or an object")

// ToolChoiceFunction requires the model to call the named function:
// {"type": "function", "function": {"name": name}}.
func ToolChoiceFunction(name string) ToolChoice {
	c, err := ToolChoiceObject(map[string]any{
		"type":     "function",
		"function": map[string]any{"name": name},
	})
	if err != nil {
		// Unreachable: a map of strings always encodes.
		return ToolChoice{}
	}
	return c
}

// ToolChoiceObject builds a choice from an object in the chat-completions
// tool_choice shape, for the forms [ToolChoiceFunction] does not cover (an
// allowed_tools or custom tool choice, for instance). It fails when the object
// is nil or does not encode as JSON.
func ToolChoiceObject(object map[string]any) (ToolChoice, error) {
	if object == nil {
		return ToolChoice{}, fmt.Errorf("%w: the object is nil", errToolChoiceShape)
	}
	raw, err := json.Marshal(object)
	if err != nil {
		return ToolChoice{}, fmt.Errorf("frames: tool choice object: %w", err)
	}
	return canonicalObject(raw)
}

// canonicalObject re-encodes a JSON object through a generic map, which sorts
// its keys at every level, so equal objects compare equal however they were
// built.
func canonicalObject(raw []byte) (ToolChoice, error) {
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return ToolChoice{}, fmt.Errorf("frames: tool choice object: %w", err)
	}
	if m == nil {
		return ToolChoice{}, fmt.Errorf("%w: the object is null", errToolChoiceShape)
	}
	out, err := json.Marshal(m)
	if err != nil {
		return ToolChoice{}, fmt.Errorf("frames: tool choice object: %w", err)
	}
	return ToolChoice{object: string(out)}, nil
}

// IsZero reports whether no choice was given.
func (c ToolChoice) IsZero() bool { return c == ToolChoice{} }

// Mode returns the mode ("auto", "none" or "required"), or "" when the choice is
// an object or was not given.
func (c ToolChoice) Mode() string { return c.mode }

// Object returns a fresh copy of the object form, or nil when the choice is a
// mode or was not given.
func (c ToolChoice) Object() map[string]any {
	if c.object == "" {
		return nil
	}
	var m map[string]any
	if err := json.Unmarshal([]byte(c.object), &m); err != nil {
		// Unreachable: the object was canonical JSON when it was stored.
		return nil
	}
	return m
}

// FunctionName returns the function the choice names, from the object form's
// "function" member. ok is false when the choice names no function.
func (c ToolChoice) FunctionName() (name string, ok bool) {
	fn, ok := c.Object()["function"].(map[string]any)
	if !ok {
		return "", false
	}
	name, _ = fn["name"].(string)
	return name, true
}

// String implements fmt.Stringer: the mode, or the object as JSON.
func (c ToolChoice) String() string {
	if c.object != "" {
		return c.object
	}
	return c.mode
}

// MarshalJSON encodes the choice the way a chat-completions request carries it:
// a string for a mode, the object for the object form, and null when no choice
// was given.
func (c ToolChoice) MarshalJSON() ([]byte, error) {
	switch {
	case c.object != "":
		return []byte(c.object), nil
	case c.mode != "":
		return json.Marshal(c.mode)
	default:
		return []byte("null"), nil
	}
}

// UnmarshalJSON decodes what [ToolChoice.MarshalJSON] produces.
func (c *ToolChoice) UnmarshalJSON(data []byte) error {
	data = bytes.TrimSpace(data)
	switch {
	case bytes.Equal(data, []byte("null")):
		*c = ToolChoice{}
	case len(data) > 0 && data[0] == '"':
		var mode string
		if err := json.Unmarshal(data, &mode); err != nil {
			return fmt.Errorf("frames: tool choice: %w", err)
		}
		*c = ToolChoice{mode: mode}
	case len(data) > 0 && data[0] == '{':
		canon, err := canonicalObject(data)
		if err != nil {
			return err
		}
		*c = canon
	default:
		return fmt.Errorf("%w, got %s", errToolChoiceShape, data)
	}
	return nil
}
