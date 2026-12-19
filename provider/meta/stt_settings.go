package meta

import (
	"log/slog"

	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/settings"
)

// Mode is how a Meta transcription session segments the speech.
type Mode string

const (
	// ModeEndpointing has the model mark turn boundaries.
	ModeEndpointing Mode = "ENDPOINTING"
	// ModePushToTalk leaves the boundaries to the client.
	ModePushToTalk Mode = "PUSH_TO_TALK"
	// ModeDiarization attributes turns to speakers: each final transcript
	// carries Meta's label for its turn's speaker ("A", say). Interim
	// transcripts are not labeled.
	ModeDiarization Mode = "DIARIZATION"
)

// localSTTFields are the settings applied locally to transcripts, so changing
// them needs no new session.
//
//nolint:gochecknoglobals // read-only list
var localSTTFields = []string{"speaker_format"}

// STTSettings is the part of the Meta STT configuration that can change while
// the pipeline runs. Meta fixes a session's configuration when it accepts the
// handshake, so a change to anything but SpeakerFormat reopens the session.
//
// The language is the single language recognition is biased toward; no value
// lets the model detect it.
type STTSettings struct {
	settings.STT

	// LanguageBias are the languages to bias recognition toward, for speech
	// that switches between them. When set, it replaces the single language
	// bias. Leave both unset to let the model detect the language.
	LanguageBias settings.Opt[[]language.Language] `settings:"language_bias"`
	// Mode is the segmentation mode.
	Mode settings.Opt[Mode] `settings:"mode"`
	// Keywords are terms to bias recognition toward. Biasing raises the odds a
	// term is recognized but does not guarantee its spelling.
	Keywords settings.Opt[[]string] `settings:"keywords"`
	// EmitAudioProgress has the server report progress for every processed
	// audio chunk.
	EmitAudioProgress settings.Opt[bool] `settings:"emit_audio_progress"`
	// ZDROverride forces metadata-only logging when true, or allows content
	// retention when false. No value uses the account's setting.
	ZDROverride settings.Opt[bool] `settings:"zdr_override"`
	// SpeakerFormat formats diarized transcripts: {speaker} is the speaker
	// label, {text} the transcript text, and {speaker_number} the speaker's
	// order of first appearance in the session (1, 2, ...), as in
	// "{speaker}: {text}". No value leaves the text as it is. Applied locally,
	// so changing it does not reopen the session.
	SpeakerFormat settings.Opt[string] `settings:"speaker_format"`
}

// newSTTSettings is the starting state: the defaults, and the configured
// settings over them.
func newSTTSettings(cfg STTConfig) *STTSettings {
	s := &STTSettings{}
	s.Model = settings.Set(DefaultSTTModel)
	// Named the way Meta names it by the service, as it starts.
	s.Language = settings.Set(string(language.English))
	s.LanguageBias = settings.Cleared[[]language.Language]()
	s.Mode = settings.Set(ModeEndpointing)
	s.Keywords = settings.Cleared[[]string]()
	s.EmitAudioProgress = settings.Set(false)
	s.ZDROverride = settings.Cleared[bool]()
	s.SpeakerFormat = settings.Cleared[string]()
	if cfg.Settings != nil {
		if _, err := settings.Apply(s, cfg.Settings); err != nil {
			slog.Warn("meta stt: the configured settings could not be applied", "err", err)
		}
	}
	return s
}

// metaLanguages are the languages Meta biases recognition toward, under the
// English names it takes for them rather than codes. A regional variant
// resolves through its base language.
//
//nolint:gochecknoglobals // read-only lookup table
var metaLanguages = map[language.Language]string{
	language.Arabic:     "Arabic",
	language.Bengali:    "Bengali",
	language.German:     "German",
	language.English:    "English",
	language.Spanish:    "Spanish",
	language.French:     "French",
	language.Hebrew:     "Hebrew",
	language.Hindi:      "Hindi",
	language.Indonesian: "Indonesian",
	language.Italian:    "Italian",
	language.Japanese:   "Japanese",
	language.Kannada:    "Kannada",
	language.Korean:     "Korean",
	language.Marathi:    "Marathi",
	language.Malay:      "Malay",
	language.Dutch:      "Dutch",
	language.Polish:     "Polish",
	language.Portuguese: "Portuguese",
	language.Tamil:      "Tamil",
	language.Telugu:     "Telugu",
	language.Thai:       "Thai",
	language.Tagalog:    "Tagalog",
	language.Turkish:    "Turkish",
	language.Vietnamese: "Vietnamese",
	language.Chinese:    "Mandarin Chinese",
}

// metaLanguageNames maps a name Meta takes back to the language it names, for
// the transcripts, which carry the language rather than its name.
//
//nolint:gochecknoglobals // read-only lookup table
var metaLanguageNames = func() map[string]language.Language {
	names := make(map[string]language.Language, len(metaLanguages))
	for l, name := range metaLanguages {
		names[name] = l
	}
	return names
}()

// LanguageName is the name Meta biases recognition on for l, "English" or
// "Mandarin Chinese" say. A language Meta has not been verified against falls
// back to its base code, with a warning; Meta ignores a bias it does not
// recognize, so such a language degrades to detection.
func LanguageName(l language.Language) string {
	return language.Resolve(l, metaLanguages, true)
}
