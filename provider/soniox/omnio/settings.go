package omnio

import (
	"context"

	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/settings"
)

// Settings are the Omnio service's settings.
//
// Every field is sent once, in create: the interaction cannot change them
// afterwards, so an update is kept and reported as not applied. The model and
// voice have defaults here; other fields left cleared are left to the
// server's.
type Settings struct {
	settings.LLM

	// Voice is the voice Omnio speaks with.
	Voice settings.Opt[string] `settings:"voice"`
	// Speed is the speech rate, 0.7 to 1.3.
	Speed settings.Opt[float64] `settings:"speed"`
	// LanguageHints are the languages the user is expected to speak.
	LanguageHints settings.Opt[[]language.Language] `settings:"language_hints"`
	// InitialLanguage is the language Omnio starts in.
	InitialLanguage settings.Opt[language.Language] `settings:"initial_language"`
	// SingleLanguage keeps the whole interaction in one language.
	SingleLanguage settings.Opt[bool] `settings:"single_language"`
	// Timezone is the IANA time zone of the user.
	Timezone settings.Opt[string] `settings:"timezone"`
	// RecognitionContext is the domain, names and terms the user may say.
	RecognitionContext settings.Opt[map[string]any] `settings:"recognition_context"`
	// VoiceIsolationEnabled has Omnio hear only the user.
	VoiceIsolationEnabled settings.Opt[bool] `settings:"voice_isolation_enabled"`
	// Opening is who speaks first: {"mode": "user" | "agent", "text": ...}.
	// Unset, a trailing developer message in the context makes Omnio speak
	// first, following it.
	Opening settings.Opt[map[string]any] `settings:"opening"`
	// TypingEnabled accepts typed user text.
	TypingEnabled settings.Opt[bool] `settings:"typing_enabled"`
	// UserEventsEnabled accepts user events.
	UserEventsEnabled settings.Opt[bool] `settings:"user_events_enabled"`
	// SystemEventsEnabled accepts system events.
	SystemEventsEnabled settings.Opt[bool] `settings:"system_events_enabled"`
	// MaxDurationMs is the longest time the interaction can stay connected.
	MaxDurationMs settings.Opt[int] `settings:"max_duration_ms"`
	// ClientReferenceID is an identifier the client chooses for the
	// interaction.
	ClientReferenceID settings.Opt[string] `settings:"client_reference_id"`
	// InitialState is the application state as the interaction starts.
	InitialState settings.Opt[map[string]*string] `settings:"initial_state"`
	// ToolTimeoutSecs is how long Omnio waits for each function tool's result.
	ToolTimeoutSecs settings.Opt[int] `settings:"tool_timeout_secs"`
}

// defaultSettings are the settings before the ones the service is built with.
func defaultSettings() *Settings {
	s := &Settings{}
	s.Model = settings.Set(DefaultModel)
	s.SystemInstruction = settings.Cleared[string]()
	s.Temperature = settings.Cleared[float64]()
	s.MaxTokens = settings.Cleared[int]()
	s.TopP = settings.Cleared[float64]()
	s.TopK = settings.Cleared[int]()
	s.FrequencyPenalty = settings.Cleared[float64]()
	s.PresencePenalty = settings.Cleared[float64]()
	s.Seed = settings.Cleared[int]()
	s.FilterIncompleteUserTurns = settings.Set(false)    //nolint:staticcheck // the store holds the deprecated setting
	s.UserTurnCompletionConfig = settings.Cleared[any]() //nolint:staticcheck // the store holds the deprecated setting
	s.Voice = settings.Set(DefaultVoice)
	s.Speed = settings.Cleared[float64]()
	s.LanguageHints = settings.Cleared[[]language.Language]()
	s.InitialLanguage = settings.Cleared[language.Language]()
	s.SingleLanguage = settings.Cleared[bool]()
	s.Timezone = settings.Cleared[string]()
	s.RecognitionContext = settings.Cleared[map[string]any]()
	s.VoiceIsolationEnabled = settings.Cleared[bool]()
	s.Opening = settings.Cleared[map[string]any]()
	s.TypingEnabled = settings.Cleared[bool]()
	s.UserEventsEnabled = settings.Cleared[bool]()
	s.SystemEventsEnabled = settings.Cleared[bool]()
	s.MaxDurationMs = settings.Cleared[int]()
	s.ClientReferenceID = settings.Cleared[string]()
	s.InitialState = settings.Cleared[map[string]*string]()
	s.ToolTimeoutSecs = settings.Cleared[int]()
	return s
}

// newSettings is the starting state, the settings the service is built with
// over the defaults.
func newSettings(cfg Config) (*Settings, error) {
	s := defaultSettings()
	if cfg.Settings != nil {
		if _, err := settings.Apply(s, cfg.Settings); err != nil {
			return nil, err
		}
	}
	return s, nil
}

// Settings returns the store a settings update is merged into. It implements
// llm.SettingsHolder.
func (s *Service) Settings() any { return s.live }

// UpdateSettings keeps the new settings and reports every one changed as not
// applied: the interaction cannot change them. It implements
// llm.SettingsUpdater.
func (s *Service) UpdateSettings(ctx context.Context, changed settings.Changed) error {
	s.WarnUnhandledUpdatedSettings(ctx, changed.Names())
	return nil
}
