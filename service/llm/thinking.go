package llm

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"

	"github.com/gojargo/jargo/service/settings"
)

// settingUseProviderThinkingDefault is the settings field that has a model with
// no thinking configured run at its provider's default.
const settingUseProviderThinkingDefault = "use_provider_thinking_default"

// UseProviderThinkingDefault reports whether a model with no thinking
// configured runs at its provider's default rather than at the lowest setting
// the service would otherwise send it. It is the settings field of that name,
// false when unset.
func (b *Base) UseProviderThinkingDefault() bool {
	v := b.setting(settingUseProviderThinkingDefault)
	on, _ := v.(bool)
	return on
}

// SetUseProviderThinkingDefault sets whether a model with no thinking configured
// runs at its provider's default. A backend worker sets it on its LLM, which does
// the reasoning its frontend hands off. Set it before the pipeline runs; once it
// does, change it with an LLMUpdateSettingsFrame.
func (b *Base) SetUseProviderThinkingDefault(on bool) {
	b.settingsMu.Lock()
	err := settings.SetNamed(b.settingsStore(), settingUseProviderThinkingDefault, on)
	b.settingsMu.Unlock()
	if err != nil {
		slog.Error("setting use_provider_thinking_default failed", "service", b.Name(), "err", err)
	}
}

// ApplyThinkingDefault sends a model the thinking default its service lists,
// and logs it once per model.
//
// Services that send each model its lowest thinking setting call it when the
// request configures no thinking of its own. With UseProviderThinkingDefault
// set, the service sends no default. The first request for each model logs the
// setting sent, or that the model runs at the provider's default: at DEBUG when
// UseProviderThinkingDefault asked for that, and otherwise, for a model that
// can think but has no default, as a warning, since it can think before
// replying and slow the responses down.
//
// params is the request, as JSON fields, updated in place: each field of def is
// merged into the object already there, if any. A service whose request is not
// a map passes an empty one and copies what it is given into its request. def
// is the request fields to send, or nil when the service lists no default for
// the model. canThink decides whether a model with no default is warned about.
// provider names the provider, and settingsFields the configuration that sets
// thinking, such as "Thinking or Effort in anthropic.Config", for the log
// lines.
func (b *Base) ApplyThinkingDefault(
	params map[string]any, model string, def map[string]map[string]any, canThink bool, provider, settingsFields string,
) {
	providerDefault := b.UseProviderThinkingDefault()
	if def != nil && !providerDefault {
		for field, value := range def {
			merged := map[string]any{}
			if existing, ok := params[field].(map[string]any); ok {
				maps.Copy(merged, existing)
			}
			maps.Copy(merged, value)
			params[field] = merged
		}
	}

	b.thinkingDefaultMu.Lock()
	if model == b.loggedThinkingDefaultModel {
		b.thinkingDefaultMu.Unlock()
		return
	}
	b.loggedThinkingDefaultModel = model
	b.thinkingDefaultMu.Unlock()

	switch {
	case providerDefault:
		if canThink {
			slog.Debug("use_provider_thinking_default is set, so the model runs at the provider's "+
				"default thinking; to change it, configure it",
				"service", b.Name(), "model", model, "provider", provider, "configure", settingsFields)
		}
	case def != nil:
		slog.Info("sending the model jargo's low-latency thinking default for it; "+
			"if the bot needs multistep reasoning, configure it",
			"service", b.Name(), "model", model, "setting", ThinkingDefaultSetting(def),
			"configure", settingsFields)
	case canThink:
		slog.Warn("no thinking default for the model, so it runs at the provider's default, "+
			"which can think before replying and slow responses; for the fastest responses, "+
			"configure the lowest setting the model supports",
			"service", b.Name(), "model", model, "provider", provider, "configure", settingsFields)
	}
}

// ThinkingDefaultSetting renders a thinking default as the log lines show it:
// each field with its value as JSON, such as `thinking={"type":"disabled"}`, in
// the order of the field names.
func ThinkingDefaultSetting(def map[string]map[string]any) string {
	parts := make([]string, 0, len(def))
	for _, field := range slices.Sorted(maps.Keys(def)) {
		value, err := json.Marshal(def[field])
		if err != nil {
			value = []byte(fmt.Sprint(def[field]))
		}
		parts = append(parts, field+"="+string(value))
	}
	return strings.Join(parts, ", ")
}
