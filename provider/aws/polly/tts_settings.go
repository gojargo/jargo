package polly

import (
	"slices"

	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/tts"
)

// TTSSettings is the part of the Polly synthesis configuration that can change
// while the pipeline runs. Every request is built from it, so a change applies
// from the next sentence.
type TTSSettings struct {
	settings.TTS

	// Engine selects the synthesis engine: "standard", "neural", "long-form"
	// or "generative". No value leaves Polly's default in place.
	Engine settings.Opt[string] `settings:"engine"`
	// Pitch adjusts voice pitch, on the standard engine only.
	Pitch settings.Opt[string] `settings:"pitch"`
	// Rate adjusts speech rate.
	Rate settings.Opt[string] `settings:"rate"`
	// Volume adjusts voice volume.
	Volume settings.Opt[string] `settings:"volume"`
	// LexiconNames lists pronunciation lexicons to apply during synthesis.
	// Text transforms on the service (see tts.Base.SetTextTransformers) are
	// another way to guide pronunciation, applied before the text reaches the
	// provider.
	LexiconNames settings.Opt[[]string] `settings:"lexicon_names"`
}

// newTTSSettings is the starting state, taken from what the service was built
// with once its defaults are applied.
func newTTSSettings(cfg Config) *TTSSettings {
	s := &TTSSettings{}
	s.Model = settings.Cleared[string]()
	s.Voice = settings.Set(cfg.Voice)
	// The language is stored as the caller gave it; the service names it the
	// way Polly does.
	s.Language = settings.Set(cfg.Language)
	s.Engine = optString(cfg.Engine)
	s.Pitch = optString(cfg.Pitch)
	s.Rate = optString(cfg.Rate)
	s.Volume = optString(cfg.Volume)
	s.LexiconNames = settings.Cleared[[]string]()
	if len(cfg.LexiconNames) > 0 {
		s.LexiconNames = settings.Set(slices.Clone(cfg.LexiconNames))
	}
	return s
}

// optString is a string as a setting, holding no value when empty.
func optString(v string) settings.Opt[string] {
	if v == "" {
		return settings.Cleared[string]()
	}
	return settings.Set(v)
}

// pollyLanguages are the languages Polly speaks, under the code it takes for
// each.
//
//nolint:gochecknoglobals,goconst // a read-only lookup table, codes repeated for each spelling
var pollyLanguages = map[language.Language]string{
	language.Arabic:                "arb",
	language.ArabicAE:              "ar-AE",
	language.Catalan:               "ca-ES",
	language.Chinese:               "cmn-CN",
	language.YueChineseCantonese:   "yue-CN",
	language.YueChineseCantoneseCN: "yue-CN",
	language.Czech:                 "cs-CZ",
	language.Danish:                "da-DK",
	language.Dutch:                 "nl-NL",
	language.DutchBE:               "nl-BE",
	language.English:               "en-US",
	language.EnglishAU:             "en-AU",
	language.EnglishGB:             "en-GB",
	language.EnglishIE:             "en-IE",
	language.EnglishIN:             "en-IN",
	language.EnglishNZ:             "en-NZ",
	language.EnglishSG:             "en-SG",
	language.EnglishUS:             "en-US",
	language.EnglishZA:             "en-ZA",
	language.Finnish:               "fi-FI",
	language.French:                "fr-FR",
	language.FrenchBE:              "fr-BE",
	language.FrenchCA:              "fr-CA",
	language.German:                "de-DE",
	language.GermanAT:              "de-AT",
	language.GermanCH:              "de-CH",
	language.Hindi:                 "hi-IN",
	language.Icelandic:             "is-IS",
	language.Italian:               "it-IT",
	language.Japanese:              "ja-JP",
	language.Korean:                "ko-KR",
	language.Norwegian:             "nb-NO",
	language.NorwegianBokmal:       "nb-NO",
	language.NorwegianBokmalNO:     "nb-NO",
	language.Polish:                "pl-PL",
	language.Portuguese:            "pt-PT",
	language.PortugueseBR:          "pt-BR",
	language.PortuguesePT:          "pt-PT",
	language.Romanian:              "ro-RO",
	language.Russian:               "ru-RU",
	language.Spanish:               "es-ES",
	language.SpanishMX:             "es-MX",
	language.SpanishUS:             "es-US",
	language.Swedish:               "sv-SE",
	language.Turkish:               "tr-TR",
	language.Welsh:                 "cy-GB",
	language.WelshGB:               "cy-GB",
}

// pollyLanguage names a language the way Polly does. A language Polly does not
// list is sent as its tag, with a warning.
func pollyLanguage(l language.Language) string {
	return language.Resolve(l, pollyLanguages, false)
}

// Settings is the configuration a caller may change while the pipeline runs,
// implementing tts.SettingsHolder.
func (s *synthesizer) Settings() any { return s.live }

// ServiceLanguage names a language the way Polly does, implementing
// tts.LanguageNamer.
func (s *synthesizer) ServiceLanguage(l language.Language) string { return pollyLanguage(l) }

var (
	_ tts.SettingsHolder = (*synthesizer)(nil)
	_ tts.LanguageNamer  = (*synthesizer)(nil)
)
