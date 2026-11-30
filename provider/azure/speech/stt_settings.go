package speech

import (
	"context"
	"log/slog"

	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/stt"
)

// STTSettings is the part of the Azure recognition configuration that can change
// while the pipeline runs. Azure reads all of it when a session opens, so a
// change reopens the session.
type STTSettings struct {
	settings.STT

	// Profanity is how Azure treats profanities in the transcript: "raw",
	// "masked" or "removed". No value keeps Azure's default of masked.
	Profanity settings.Opt[string] `settings:"profanity"`
	// SegmentationSilenceTimeoutMS is how much silence Azure allows inside a
	// phrase, in milliseconds, before it finalizes the recognition: 100 to
	// 5000. Lower values finalize sooner, at the cost of splitting phrases that
	// contain pauses; higher values keep slow or hesitant speech in one
	// transcript. No value keeps Azure's default of 500.
	SegmentationSilenceTimeoutMS settings.Opt[int] `settings:"segmentation_silence_timeout_ms"`
	// PostProcessingOption is the post-processing Azure applies before
	// returning results: "TrueText" or "PostRefinement", only one at a time.
	// "PostRefinement" replaces each segment's final result with a more
	// accurate one built from broader audio context, leaving interim results
	// untouched. No value keeps Azure's default.
	PostProcessingOption settings.Opt[string] `settings:"post_processing_option"`
}

// newSTTSettings is the starting state: what the service was built with, and
// the configured settings over it.
func newSTTSettings(cfg STTConfig) *STTSettings {
	s := &STTSettings{}
	s.Model = settings.Cleared[string]()
	// The language is stored as the caller gave it; the service names it the
	// way Azure does.
	s.Language = settings.Set(string(cfg.Language))
	if cfg.Language == "" {
		s.Language = settings.Set(defaultSTTLocale)
	}
	s.Profanity = settings.Cleared[string]()
	if cfg.Profanity != "" {
		s.Profanity = settings.Set(cfg.Profanity)
	}
	s.SegmentationSilenceTimeoutMS = settings.Cleared[int]()
	if cfg.SegmentationSilenceTimeoutMS != nil {
		s.SegmentationSilenceTimeoutMS = settings.Set(*cfg.SegmentationSilenceTimeoutMS)
	}
	s.PostProcessingOption = settings.Cleared[string]()
	if cfg.PostProcessingOption != "" {
		s.PostProcessingOption = settings.Set(cfg.PostProcessingOption)
	}
	if cfg.Settings != nil {
		if _, err := settings.Apply(s, cfg.Settings); err != nil {
			slog.Warn("azure stt: the configured settings could not be applied", "err", err)
		}
	}
	return s
}

// locale is the recognition locale: en-US when no language is set.
func (s *STTSettings) locale() string {
	return azureLocale(language.Language(s.Language.Or("")))
}

// Settings is the configuration a caller may change while the pipeline runs,
// implementing stt.SettingsHolder.
func (c *sttConnector) Settings() any { return c.live }

// ServiceLanguage names a language the way Azure does, implementing
// stt.LanguageNamer.
func (c *sttConnector) ServiceLanguage(l language.Language) string { return azureLocale(l) }

// UpdateSettings asks for the session to be reopened on any change, implementing
// stt.SettingsUpdater: Azure reads every setting from the URL a session opens
// on.
func (c *sttConnector) UpdateSettings(_ context.Context, changed settings.Changed) (bool, error) {
	return len(changed) > 0, nil
}

var (
	_ stt.SettingsUpdater = (*sttConnector)(nil)
	_ stt.LanguageNamer   = (*sttConnector)(nil)
)
