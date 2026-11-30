package camb

import (
	"log/slog"
	"slices"

	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/tts"
)

// TTSSettings is the part of the Camb.ai synthesis configuration that can change
// while the pipeline runs. Every request is built from it, so a change applies
// from the next sentence. It declares the voice and the language itself rather
// than embedding settings.TTS, because Camb.ai names its voices by number.
type TTSSettings struct {
	settings.Base

	// Voice is the numeric Camb.ai voice id.
	Voice settings.Opt[int] `settings:"voice"`
	// Language is the language spoken, as Camb.ai names it. A caller may give
	// a neutral tag; the service converts it before it is stored.
	Language settings.Opt[string] `settings:"language"`
	// UserInstructions guide delivery for the mars-instruct model only; other
	// models ignore them. At most 1000 characters.
	UserInstructions settings.Opt[string] `settings:"user_instructions"`
}

// Aliases accepts the spelling Camb.ai's own API uses for the voice.
func (TTSSettings) Aliases() map[string]string { return map[string]string{"voice_id": "voice"} }

// newTTSSettings is the starting state: what the service was built with once
// its defaults are applied, and the configured settings over it.
func newTTSSettings(cfg Config) *TTSSettings {
	s := &TTSSettings{}
	s.Model = settings.Set(cfg.Model)
	s.Voice = settings.Set(cfg.VoiceID)
	// The language is stored as the caller gave it; the service names it the
	// way Camb.ai does.
	s.Language = settings.Set(string(cfg.Language))
	s.UserInstructions = settings.Cleared[string]()
	if cfg.UserInstructions != "" {
		s.UserInstructions = settings.Set(cfg.UserInstructions)
	}
	if cfg.Settings != nil {
		if _, err := settings.Apply(s, cfg.Settings); err != nil {
			slog.Warn("camb: the configured settings could not be applied", "err", err)
		}
	}
	return s
}

// language is the language a request names: the stored code once the service
// has named it, a neutral tag named now, and "en-us" when none is set.
func (s *TTSSettings) language() string {
	code := s.Language.Or("")
	if code == "" || slices.Contains(language.All(), language.Language(code)) {
		return cambLanguage(language.Language(code))
	}
	return code
}

// Settings is the configuration a caller may change while the pipeline runs,
// implementing tts.SettingsHolder.
func (s *synthesizer) Settings() any { return s.live }

// ServiceLanguage names a language the way Camb.ai does, implementing
// tts.LanguageNamer.
func (s *synthesizer) ServiceLanguage(l language.Language) string { return cambLanguage(l) }

var (
	_ tts.SettingsHolder = (*synthesizer)(nil)
	_ tts.LanguageNamer  = (*synthesizer)(nil)
)
