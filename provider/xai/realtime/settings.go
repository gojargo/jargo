package realtime

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/service/settings"
)

// Settings is what the service holds of its configuration while the pipeline
// runs: the general model settings and the session's properties. The system
// instruction is kept in step with the properties' instructions: whichever of
// the two an update gives, both end up holding it, the top-level field winning
// when an update gives both. An LLMUpdateSettingsFrame carrying either reaches
// the running session as a session update.
type Settings struct {
	settings.LLM

	// SessionProperties are the session's properties. An update giving them
	// replaces them whole.
	SessionProperties settings.Opt[SessionProperties] `settings:"session_properties"`
}

var (
	_ settings.Updater = (*Settings)(nil)
	_ settings.Mapper  = (*Settings)(nil)
)

// syncTopLevelToProperties copies the system instruction into the session
// properties. A cleared instruction clears the properties' instructions too, so
// a later session update leaves them out rather than sending the old ones.
func (s *Settings) syncTopLevelToProperties() {
	sp, ok := s.SessionProperties.Value()
	if !ok {
		return
	}
	if s.SystemInstruction.IsGiven() {
		sp.Instructions = s.SystemInstruction.Or("")
	}
	s.SessionProperties = settings.Set(sp)
}

// ApplyUpdate merges an update, keeping the system instruction in step with the
// session properties.
//
// Properties an update gives replace the stored ones whole. When they carry
// instructions and the update gives no system instruction, the instructions are
// taken up to the top level; then the top level is copied back into the
// properties, so the top-level value wins whenever the two disagree.
func (s *Settings) ApplyUpdate(delta any) (settings.Changed, error) {
	changed, err := settings.ApplyFields(s, delta)
	if err != nil {
		return nil, err
	}
	if sp, ok := s.SessionProperties.Value(); ok && changed.Has("session_properties") {
		if !changed.Has("system_instruction") && sp.Instructions != "" {
			old := s.SystemInstruction.Or("")
			s.SystemInstruction = settings.Set(sp.Instructions)
			if old != sp.Instructions {
				changed["system_instruction"] = old
			}
		}
	}
	s.syncTopLevelToProperties()
	return changed, nil
}

// FromMap fills a delta from plain names and values, routing the names of
// session properties into the properties. A name the settings declare (the
// model among them) goes to the top level; a name that is neither a setting nor
// a property lands in Extra.
func (s *Settings) FromMap(values map[string]any) error {
	own := map[string]bool{}
	for _, name := range settingNames(s) {
		own[name] = true
	}
	properties := sessionPropertyNames()

	top := map[string]any{}
	sp := map[string]any{}
	for key, value := range values {
		switch {
		case own[key]:
			top[key] = value
		case properties[key]:
			sp[key] = value
		default:
			top[key] = value // FromMapFields puts an unknown name in Extra.
		}
	}
	if len(sp) > 0 {
		raw, err := json.Marshal(sp)
		if err != nil {
			return err
		}
		var props SessionProperties
		if err := json.Unmarshal(raw, &props); err != nil {
			return err
		}
		s.SessionProperties = settings.Set(props)
	}
	return settings.FromMapFields(s, top)
}

// settingNames are the names of the settings a settings value declares.
func settingNames(v any) []string {
	var names []string
	var walk func(t reflect.Type)
	walk = func(t reflect.Type) {
		for f := range t.Fields() {
			if f.Anonymous && f.Type.Kind() == reflect.Struct {
				walk(f.Type)
				continue
			}
			if name := f.Tag.Get("settings"); name != "" && name != "-" {
				names = append(names, name)
			}
		}
	}
	walk(reflect.TypeOf(v).Elem())
	return names
}

// sessionPropertyNames are the wire names of the session properties.
func sessionPropertyNames() map[string]bool {
	names := map[string]bool{}
	t := reflect.TypeFor[SessionProperties]()
	for field := range t.Fields() {
		name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
		if name != "" && name != "-" {
			names[name] = true
		}
	}
	return names
}

// newSettings is the starting state: the defaults (the default model, no system
// instruction, default session properties), with what the service was built
// with applied over them as an update, so properties carrying instructions give
// the system instruction too.
func newSettings(cfg Config) *Settings {
	s := &Settings{}
	s.Model = settings.Set(defaultModel)
	s.SystemInstruction = settings.Cleared[string]()
	s.Temperature = settings.Cleared[float64]()
	s.MaxTokens = settings.Cleared[int]()
	s.TopP = settings.Cleared[float64]()
	s.TopK = settings.Cleared[int]()
	s.FrequencyPenalty = settings.Cleared[float64]()
	s.PresencePenalty = settings.Cleared[float64]()
	s.Seed = settings.Cleared[int]()
	s.SessionProperties = settings.Set(SessionProperties{})
	s.syncTopLevelToProperties()

	delta := &Settings{}
	if cfg.Model != "" {
		delta.Model = settings.Set(cfg.Model)
	}
	if cfg.Instructions != "" {
		delta.SystemInstruction = settings.Set(cfg.Instructions)
	}
	if cfg.SessionProperties != nil {
		delta.SessionProperties = settings.Set(*cfg.SessionProperties)
	}
	_, _ = s.ApplyUpdate(delta)
	return s
}

// Settings returns the store a settings update is merged into.
func (s *LLMService) Settings() any { return s.live }

// UpdateSettings acts on a settings update. Properties replaced whole would lose
// the audio configuration filled in at setup, so it is filled in again at the
// rates the replaced properties had; changed session properties or a changed
// system instruction reach the session as a session update, and anything else
// is reported as not applied to the running session.
func (s *LLMService) UpdateSettings(ctx context.Context, changed settings.Changed) error {
	if old, ok := changed["session_properties"].(SessionProperties); ok {
		in, out := configuredSampleRate(old, true), configuredSampleRate(old, false)
		if in != 0 && out != 0 {
			s.ensureAudioConfig(in, out)
		}
	}
	if changed.Has("session_properties") || changed.Has("system_instruction") {
		s.sendSessionUpdate(ctx)
	}
	s.WarnUnhandledUpdatedSettings(ctx, changed.Except("session_properties", "system_instruction"))
	return nil
}

// sessionProperties are the session properties the service holds.
func (s *LLMService) sessionProperties() SessionProperties {
	sp, _ := s.live.SessionProperties.Value()
	return sp
}

// ServiceTools returns the tools configured in the session properties, which
// the base registers the handlers of while the conversation advertises none.
// Tools configured in the API's own form carry no handlers, so they give an
// empty schema.
func (s *LLMService) ServiceTools() frames.ToolsSchema {
	sp := s.sessionProperties()
	if sp.ProviderTools != nil {
		return frames.ToolsSchema{}
	}
	return sp.Tools
}

// model is the model the session runs.
func (s *LLMService) model() string { return s.live.Model.Or("") }
