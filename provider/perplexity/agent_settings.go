package perplexity

import (
	"github.com/gojargo/jargo/provider/openai/responses"
	"github.com/gojargo/jargo/service/settings"
)

// AgentSettings is the Agent API configuration that can change while the
// pipeline runs, through an LLMUpdateSettingsFrame: the Responses settings,
// plus Perplexity's preset, web search and step limit. Every request is built
// from it.
type AgentSettings struct {
	responses.LLMSettings
	// Preset is a Perplexity preset that sets the model, its instructions, its
	// search budget and how much it reasons. See AgentConfig.Preset. With a
	// model, the model replaces the preset's own; clear the model to use it.
	Preset settings.Opt[string] `settings:"preset"`
	// WebSearch offers the web_search tool on every request, alongside any
	// tools from the context. A preset searches the web whatever this is set
	// to.
	WebSearch settings.Opt[bool] `settings:"web_search"`
	// MaxSteps is the maximum number of search and reasoning steps per
	// response. No value leaves Perplexity's default.
	MaxSteps settings.Opt[int] `settings:"max_steps"`

	// read runs fn with the settings read-locked: the service's ReadSettings,
	// once it is built.
	read func(fn func())
}

// newAgentSettings is the starting state of Perplexity's own settings, taken
// from what the service was built with.
func newAgentSettings(cfg AgentConfig) *AgentSettings {
	s := &AgentSettings{
		Preset:    settings.Cleared[string](),
		WebSearch: settings.Set(!cfg.NoWebSearch),
		MaxSteps:  settings.Cleared[int](),
	}
	if cfg.Preset != "" {
		s.Preset = settings.Set(cfg.Preset)
	}
	if cfg.MaxSteps > 0 {
		s.MaxSteps = settings.Set(cfg.MaxSteps)
	}
	return s
}

// agentRequest is what one request reads of Perplexity's own settings.
type agentRequest struct {
	preset      string
	webSearch   bool
	maxSteps    int
	hasMaxSteps bool
}

// current reads Perplexity's own settings whole, under the service's settings
// lock.
func (s *AgentSettings) current() agentRequest {
	var c agentRequest
	read := func() {
		c.preset = s.Preset.Or("")
		c.webSearch = s.WebSearch.Or(false)
		c.maxSteps, c.hasMaxSteps = s.MaxSteps.Value()
	}
	if s.read == nil {
		read()
	} else {
		s.read(read)
	}
	return c
}

// checkModelOrPreset reports an update that leaves the Agent API neither a
// model nor a preset to choose one. It runs on the settings as they now stand.
func (s *AgentSettings) checkModelOrPreset(settings.Changed) error {
	var model string
	s.read(func() { model = s.Model.Or("") })
	if model == "" && s.current().preset == "" {
		return errModelOrPresetRequired
	}
	return nil
}
