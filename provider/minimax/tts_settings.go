package minimax

import (
	"log/slog"

	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/tts"
)

// Defaults MiniMax is asked for when the configuration says nothing.
const (
	defaultSpeed  = 1.0
	defaultVolume = 1.0
	defaultPitch  = 0
)

// textNormalizationBasic is the rule-based normalization mode.
const textNormalizationBasic = "basic"

// TTSSettings is the part of the MiniMax synthesis configuration that can change
// while the pipeline runs. Every request carries all of it, so a change applies
// from the next sentence.
type TTSSettings struct {
	settings.TTS

	// Speed is the speaking rate (0.5 to 2.0).
	Speed settings.Opt[float64] `settings:"speed"`
	// Volume is the loudness (above 0, up to 10).
	Volume settings.Opt[float64] `settings:"volume"`
	// Pitch shifts the pitch (-12 to 12).
	Pitch settings.Opt[int] `settings:"pitch"`
	// Emotion is the emotional tone: "happy", "sad", "angry", "fearful",
	// "disgusted", "surprised", "calm", "fluent" or "whisper". "fluent" and
	// "whisper" need a speech-2.6 model.
	Emotion settings.Opt[string] `settings:"emotion"`
	// TextNormalization turns on rule-based normalization of Chinese and English
	// text.
	//
	// Deprecated: use TextNormalizationMode "basic", which wins when both are
	// given.
	TextNormalization settings.Opt[bool] `settings:"text_normalization"`
	// TextNormalizationMode is the normalization mode: "basic" (rule-based) or
	// "quality". "quality" applies to non-streaming requests on the speech-2.6
	// and speech-2.8 models, and is treated as "basic" elsewhere.
	TextNormalizationMode settings.Opt[string] `settings:"text_normalization_mode"`
	// LatexRead reads LaTeX formulas aloud.
	LatexRead settings.Opt[bool] `settings:"latex_read"`
	// LanguageBoost names the language to favor in multilingual text, such as
	// "English", or "auto".
	LanguageBoost settings.Opt[string] `settings:"language_boost"`
	// PronunciationDict lists pronunciation replacements, each an
	// "original/replacement" string. The replacement is plain text
	// ("omg/oh my god"), IPA in parentheses ("jargo/(ˈdʒɑːɡoʊ)"), pinyin with
	// tone numbers in parentheses ("处理/(chu3)(li3)"), or Japanese kana. Text
	// transforms on the service (see tts.Base.SetTextTransformers) are another
	// way to guide pronunciation, applied before the text reaches the provider.
	PronunciationDict settings.Opt[[]string] `settings:"pronunciation_dict"`
}

// voiceSettingFields maps each key of a nested voice_setting object, the shape
// MiniMax's own requests carry them in, to its setting.
//
//nolint:gochecknoglobals // read-only lookup table
var voiceSettingFields = [][2]string{
	{"speed", "speed"},
	{"vol", "volume"},
	{"pitch", "pitch"},
	{"emotion", "emotion"},
	{"text_normalization", "text_normalization"},
	{"latex_read", "latex_read"},
}

// FromMap fills the settings from plain names and values, implementing
// settings.Mapper. A nested voice_setting object is read into the flat settings,
// its "vol" as the volume; a flat setting given alongside wins.
func (s *TTSSettings) FromMap(values map[string]any) error {
	flat := make(map[string]any, len(values))
	for k, v := range values {
		if k != "voice_setting" {
			flat[k] = v
		}
	}
	if nested, ok := values["voice_setting"].(map[string]any); ok {
		for _, f := range voiceSettingFields {
			if _, flatGiven := flat[f[1]]; !flatGiven {
				flat[f[1]] = nested[f[0]]
			}
		}
	}
	return settings.FromMapFields(s, flat)
}

// ApplyUpdate merges a delta field by field, implementing settings.Updater. It
// is where a delta giving the deprecated TextNormalization is warned about,
// whether it reaches the service when it is built or while it runs.
func (s *TTSSettings) ApplyUpdate(delta any) (settings.Changed, error) {
	if d, ok := delta.(*TTSSettings); ok {
		if _, given := d.TextNormalization.Value(); given {
			slog.Warn(`minimax: the text_normalization setting is deprecated; use text_normalization_mode "basic" instead`)
		}
	}
	return settings.ApplyFields(s, delta)
}

// newTTSSettings is the starting state: the defaults, what the service was built
// with on top, and the configured settings over both.
func newTTSSettings(cfg Config) *TTSSettings {
	s := &TTSSettings{}
	s.Model = settings.Set(cfg.Model)
	s.Voice = settings.Set(cfg.VoiceID)
	s.Language = settings.Cleared[string]()
	s.Speed = settings.Set(defaultSpeed)
	if cfg.Speed != nil {
		s.Speed = settings.Set(*cfg.Speed)
	}
	s.Volume = settings.Set(defaultVolume)
	if cfg.Volume != nil {
		s.Volume = settings.Set(*cfg.Volume)
	}
	s.Pitch = settings.Set(defaultPitch)
	if cfg.Pitch != nil {
		s.Pitch = settings.Set(*cfg.Pitch)
	}
	s.Emotion = settings.Cleared[string]()
	s.TextNormalization = settings.Cleared[bool]()
	s.TextNormalizationMode = settings.Cleared[string]()
	s.LatexRead = settings.Cleared[bool]()
	s.LanguageBoost = settings.Cleared[string]()
	s.PronunciationDict = settings.Cleared[[]string]()
	if cfg.Settings != nil {
		if _, err := settings.Apply(s, cfg.Settings); err != nil {
			slog.Warn("minimax: the configured settings could not be applied", "err", err)
		}
	}
	return s
}

// textNormalizationMode is the mode a request asks for, with the deprecated
// TextNormalization read as "basic".
func (s *TTSSettings) textNormalizationMode() (string, bool) {
	if mode, ok := s.TextNormalizationMode.Value(); ok {
		return mode, true
	}
	if on, _ := s.TextNormalization.Value(); on {
		return textNormalizationBasic, true
	}
	return "", false
}

// minimaxLanguages are the languages MiniMax names, under the name it takes for
// each. Filipino, Tamil and Persian need a speech-2.6 model.
//
//nolint:gochecknoglobals // read-only lookup table
var minimaxLanguages = map[language.Language]string{
	language.Afrikaans:           "Afrikaans",
	language.Arabic:              "Arabic",
	language.Bulgarian:           "Bulgarian",
	language.Catalan:             "Catalan",
	language.Czech:               "Czech",
	language.Danish:              "Danish",
	language.German:              "German",
	language.Greek:               "Greek",
	language.English:             "English",
	language.Spanish:             "Spanish",
	language.Persian:             "Persian",
	language.Finnish:             "Finnish",
	language.Filipino:            "Filipino",
	language.French:              "French",
	language.Hebrew:              "Hebrew",
	language.Hindi:               "Hindi",
	language.Croatian:            "Croatian",
	language.Hungarian:           "Hungarian",
	language.Indonesian:          "Indonesian",
	language.Italian:             "Italian",
	language.Japanese:            "Japanese",
	language.Korean:              "Korean",
	language.Malay:               "Malay",
	language.NorwegianBokmal:     "Norwegian",
	language.NorwegianNynorsk:    "Nynorsk",
	language.Dutch:               "Dutch",
	language.Polish:              "Polish",
	language.Portuguese:          "Portuguese",
	language.Romanian:            "Romanian",
	language.Russian:             "Russian",
	language.Slovak:              "Slovak",
	language.Slovenian:           "Slovenian",
	language.Swedish:             "Swedish",
	language.Tamil:               "Tamil",
	language.Thai:                "Thai",
	language.Turkish:             "Turkish",
	language.Ukrainian:           "Ukrainian",
	language.Vietnamese:          "Vietnamese",
	language.YueChineseCantonese: "Chinese,Yue",
	language.Chinese:             "Chinese",
}

// minimaxLanguage names a language the way MiniMax does, such as "English".
// MiniMax names languages without regions, so a regional variant takes its base
// language's name.
func minimaxLanguage(l language.Language) string {
	return language.Resolve(l, minimaxLanguages, true)
}

// Settings is the configuration a caller may change while the pipeline runs,
// implementing tts.SettingsHolder. Every request is built from it.
func (s *synthesizer) Settings() any { return s.live }

// ServiceLanguage names a language the way MiniMax does, implementing
// tts.LanguageNamer.
func (s *synthesizer) ServiceLanguage(l language.Language) string { return minimaxLanguage(l) }

var (
	_ tts.SettingsHolder = (*synthesizer)(nil)
	_ tts.LanguageNamer  = (*synthesizer)(nil)
	_ settings.Updater   = (*TTSSettings)(nil)
	_ settings.Mapper    = (*TTSSettings)(nil)
)
