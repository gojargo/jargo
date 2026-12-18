package gladia

import (
	"context"
	"log/slog"
	"maps"
	"strings"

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
	// Profile is the latency profile.
	Profile settings.Opt[string] `settings:"profile"`
	// Diarization labels speakers.
	Diarization settings.Opt[bool] `settings:"diarization"`
	// DiarizationConfig configures diarization.
	DiarizationConfig settings.Opt[*DiarizationConfig] `settings:"diarization_config"`
	// SpeakerFormat formats each diarized speaker run. It is applied locally,
	// so it takes effect without a new session.
	SpeakerFormat settings.Opt[string] `settings:"speaker_format"`
}

// localSTTFields are the settings applied locally to transcripts. They are
// never sent to Gladia, and a change to one reaches the open session.
//
//nolint:gochecknoglobals // a fixed set
var localSTTFields = []string{"speaker_format"}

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
	s.Profile = optString(cfg.Profile)
	s.Diarization = settings.Cleared[bool]()
	if cfg.Diarization != nil {
		s.Diarization = settings.Set(*cfg.Diarization)
	}
	s.DiarizationConfig = optPtr(cfg.DiarizationConfig)
	s.SpeakerFormat = optString(cfg.SpeakerFormat)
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

// optString is a string as a setting, holding no value when empty.
func optString(v string) settings.Opt[string] {
	if v == "" {
		return settings.Cleared[string]()
	}
	return settings.Set(v)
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

// ServiceLanguage names a language the way Gladia does, implementing
// stt.LanguageNamer.
func (c *connector) ServiceLanguage(l language.Language) string { return gladiaLanguage(l) }

// gladiaLanguages are the languages this provider has been verified against,
// under the code Gladia takes for each.
//
//nolint:gochecknoglobals // read-only lookup table
var gladiaLanguages = map[language.Language]string{
	language.Afrikaans:        "af",
	language.Amharic:          "am",
	language.Arabic:           "ar",
	language.Assamese:         "as",
	language.Azerbaijani:      "az",
	language.Bashkir:          "ba",
	language.Belarusian:       "be",
	language.Bulgarian:        "bg",
	language.Bengali:          "bn",
	language.Tibetan:          "bo",
	language.Breton:           "br",
	language.Bosnian:          "bs",
	language.Catalan:          "ca",
	language.Czech:            "cs",
	language.Welsh:            "cy",
	language.Danish:           "da",
	language.German:           "de",
	language.Greek:            "el",
	language.English:          "en",
	language.Spanish:          "es",
	language.Estonian:         "et",
	language.Basque:           "eu",
	language.Persian:          "fa",
	language.Finnish:          "fi",
	language.Faroese:          "fo",
	language.French:           "fr",
	language.Galician:         "gl",
	language.Gujarati:         "gu",
	language.Hausa:            "ha",
	language.Hawaiian:         "haw",
	language.Hebrew:           "he",
	language.Hindi:            "hi",
	language.Croatian:         "hr",
	language.HaitianCreole:    "ht",
	language.Hungarian:        "hu",
	language.Armenian:         "hy",
	language.Indonesian:       "id",
	language.Icelandic:        "is",
	language.Italian:          "it",
	language.Japanese:         "ja",
	language.Javanese:         "jv",
	language.Georgian:         "ka",
	language.Kazakh:           "kk",
	language.Khmer:            "km",
	language.Kannada:          "kn",
	language.Korean:           "ko",
	language.Latin:            "la",
	language.Luxembourgish:    "lb",
	language.Lingala:          "ln",
	language.Lao:              "lo",
	language.Lithuanian:       "lt",
	language.Latvian:          "lv",
	language.Malagasy:         "mg",
	language.Maori:            "mi",
	language.Macedonian:       "mk",
	language.Malayalam:        "ml",
	language.Mongolian:        "mn",
	language.Marathi:          "mr",
	language.Malay:            "ms",
	language.Maltese:          "mt",
	language.Burmese:          "my",
	language.BurmeseMymr:      "my",
	language.Nepali:           "ne",
	language.Dutch:            "nl",
	language.NorwegianNynorsk: "nn",
	language.Norwegian:        "no",
	language.Occitan:          "oc",
	language.Punjabi:          "pa",
	language.Polish:           "pl",
	language.Pashto:           "ps",
	language.Portuguese:       "pt",
	language.Romanian:         "ro",
	language.Russian:          "ru",
	language.Sanskrit:         "sa",
	language.Sindhi:           "sd",
	language.Sinhala:          "si",
	language.Slovak:           "sk",
	language.Slovenian:        "sl",
	language.Shona:            "sn",
	language.Somali:           "so",
	language.Albanian:         "sq",
	language.Serbian:          "sr",
	language.Sundanese:        "su",
	language.Swedish:          "sv",
	language.Swahili:          "sw",
	language.Tamil:            "ta",
	language.Telugu:           "te",
	language.Tajik:            "tg",
	language.Thai:             "th",
	language.Turkmen:          "tk",
	language.Tagalog:          "tl",
	language.Turkish:          "tr",
	language.Tatar:            "tt",
	language.Ukrainian:        "uk",
	language.Urdu:             "ur",
	language.Uzbek:            "uz",
	language.Vietnamese:       "vi",
	language.Yiddish:          "yi",
	language.Yoruba:           "yo",
	language.Chinese:          "zh",
}

// gladiaLanguage maps a Language to a Gladia language code. A language Gladia
// has not been verified against falls back to its base code ("en" for
// "en-US"), and is reported. The zero value maps to nothing.
func gladiaLanguage(l language.Language) string {
	if l == "" {
		return ""
	}
	return language.Resolve(l, gladiaLanguages, true)
}

// UpdateSettings leaves the session open now as it is, implementing
// stt.SettingsUpdater: the change is stored, and the next session is
// initialized with it. A caller is warned that the change has not reached the
// session, except for the local speaker_format, which has.
func (c *connector) UpdateSettings(_ context.Context, changed settings.Changed) (bool, error) {
	if pending := changed.Except(localSTTFields...); len(pending) > 0 {
		slog.Warn("gladia: settings updated, but not applied to the open session",
			"fields", strings.Join(pending, ", "))
	}
	return false, nil
}

var (
	_ stt.SettingsUpdater = (*connector)(nil)
	_ stt.LanguageNamer   = (*connector)(nil)
)
