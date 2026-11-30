package chat

import (
	"log/slog"

	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/stt"
)

// STTSettings is the part of the transcription configuration that can change
// while the pipeline runs. Every request is built from it, so a change applies
// from the next segment.
type STTSettings struct {
	settings.STT

	// Prompt steers the model's style or continues a previous segment.
	Prompt settings.Opt[string] `settings:"prompt"`
	// Temperature is the sampling temperature (0.0 to 1.0).
	Temperature settings.Opt[float64] `settings:"temperature"`
	// Keywords are words and phrases the transcription is steered towards,
	// such as product names or acronyms. gpt-transcribe takes them.
	Keywords settings.Opt[[]string] `settings:"keywords"`
	// SpeakerFormat labels each speaker run of a diarization model's
	// transcript: {speaker} for OpenAI's speaker label, {text} for the text,
	// and {speaker_number} for the speaker's order of first appearance in the
	// session, e.g. "{speaker}: {text}". No value leaves the text as it is.
	SpeakerFormat settings.Opt[string] `settings:"speaker_format"`
}

// newSTTSettings is the starting state: what the service was built with, and
// the configured settings over it.
func newSTTSettings(cfg STTConfig) *STTSettings {
	s := &STTSettings{}
	s.Model = settings.Set(cfg.Model)
	// The language is stored as the caller gave it; the service names it the
	// way the API does.
	s.Language = settings.Cleared[string]()
	if cfg.Language != "" {
		s.Language = settings.Set(string(cfg.Language))
	}
	s.Prompt = settings.Cleared[string]()
	if cfg.Prompt != "" {
		s.Prompt = settings.Set(cfg.Prompt)
	}
	s.Temperature = settings.Cleared[float64]()
	if cfg.Temperature != nil {
		s.Temperature = settings.Set(*cfg.Temperature)
	}
	s.Keywords = settings.Cleared[[]string]()
	if len(cfg.Keywords) > 0 {
		s.Keywords = settings.Set(cfg.Keywords)
	}
	s.SpeakerFormat = settings.Cleared[string]()
	if cfg.Settings != nil {
		if _, err := settings.Apply(s, cfg.Settings); err != nil {
			slog.Warn("openai stt: the configured settings could not be applied", "err", err)
		}
	}
	return s
}

// Settings is the configuration a caller may change while the pipeline runs,
// implementing stt.SettingsHolder.
func (t *transcriber) Settings() any { return t.live }

// ServiceLanguage names a language the way the transcription API does, its
// ISO 639-1 base code, implementing stt.LanguageNamer.
func (t *transcriber) ServiceLanguage(l language.Language) string { return l.BaseCode() }

var (
	_ stt.SettingsHolder = (*transcriber)(nil)
	_ stt.LanguageNamer  = (*transcriber)(nil)
	_ stt.SegmentRunner  = (*transcriber)(nil)
)
