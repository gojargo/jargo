package gladia

import (
	"context"
	"log/slog"
	"maps"

	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/stt"
)

// STTSettings is the part of the Gladia configuration that can change while the
// pipeline runs. Gladia takes all of it when a session is initialized, so a
// change is stored without touching the session open now and applies from the
// next one, when the connection is restored say. See Config for what each
// field means.
type STTSettings struct {
	settings.STT

	// LanguageConfig configures language detection.
	LanguageConfig settings.Opt[*LanguageConfig] `settings:"language_config"`
	// CustomMetadata attaches metadata to the session.
	CustomMetadata settings.Opt[map[string]any] `settings:"custom_metadata"`
	// Endpointing is the silence in seconds that marks end of speech.
	Endpointing settings.Opt[float64] `settings:"endpointing"`
	// MaximumDurationWithoutEndpointing caps utterance duration in seconds
	// without silence.
	MaximumDurationWithoutEndpointing settings.Opt[int] `settings:"maximum_duration_without_endpointing"`
	// PreProcessing configures audio pre-processing.
	PreProcessing settings.Opt[*PreProcessingConfig] `settings:"pre_processing"`
	// RealtimeProcessing is Gladia's realtime_processing block, passed through
	// as it is.
	RealtimeProcessing settings.Opt[map[string]any] `settings:"realtime_processing"`
	// MessagesConfig filters the messages Gladia sends.
	MessagesConfig settings.Opt[*MessagesConfig] `settings:"messages_config"`
	// EnableVAD lets Gladia's own voice-activity detection drive the turn.
	EnableVAD settings.Opt[bool] `settings:"enable_vad"`
}

// newSTTSettings is the starting state, taken from what the service was built
// with once its defaults are applied, and the configured settings over it.
func newSTTSettings(cfg Config) *STTSettings {
	s := &STTSettings{}
	s.Model = settings.Set(cfg.Model)
	s.Language = settings.Cleared[string]()
	s.LanguageConfig = optPtr(cfg.LanguageConfig)
	s.CustomMetadata = optMap(cfg.CustomMetadata)
	s.Endpointing = settings.Cleared[float64]()
	if cfg.Endpointing != nil {
		s.Endpointing = settings.Set(*cfg.Endpointing)
	}
	s.MaximumDurationWithoutEndpointing = settings.Cleared[int]()
	if cfg.MaximumDurationWithoutEndpointing != nil {
		s.MaximumDurationWithoutEndpointing = settings.Set(*cfg.MaximumDurationWithoutEndpointing)
	}
	s.PreProcessing = optPtr(cfg.PreProcessing)
	s.RealtimeProcessing = optMap(cfg.RealtimeProcessing)
	s.MessagesConfig = optPtr(cfg.MessagesConfig)
	s.EnableVAD = settings.Set(cfg.EnableVAD)
	if cfg.Settings != nil {
		if _, err := settings.Apply(s, cfg.Settings); err != nil {
			slog.Warn("gladia: the configured settings could not be applied", "err", err)
		}
	}
	return s
}

// optPtr is a pointer as a setting, holding no value when nil.
func optPtr[T any](p *T) settings.Opt[*T] {
	if p == nil {
		return settings.Cleared[*T]()
	}
	return settings.Set(p)
}

// optMap is a map as a setting, holding no value when empty.
func optMap(m map[string]any) settings.Opt[map[string]any] {
	if len(m) == 0 {
		return settings.Cleared[map[string]any]()
	}
	return settings.Set(maps.Clone(m))
}

// Settings is the configuration a caller may change while the pipeline runs,
// implementing stt.SettingsHolder.
func (c *connector) Settings() any { return c.live }

// ServiceLanguage names a language the way Gladia does, its base code,
// implementing stt.LanguageNamer.
func (c *connector) ServiceLanguage(l language.Language) string { return l.BaseCode() }

// UpdateSettings leaves the session open now as it is, implementing
// stt.SettingsUpdater: the change is stored, and the next session is
// initialized with it. A caller is warned that the change has not reached the
// session.
func (c *connector) UpdateSettings(_ context.Context, changed settings.Changed) (bool, error) {
	if len(changed) > 0 {
		slog.Warn("gladia: settings updated, but not applied to the open session",
			"fields", changed.String())
	}
	return false, nil
}

var (
	_ stt.SettingsUpdater = (*connector)(nil)
	_ stt.LanguageNamer   = (*connector)(nil)
)
