// Package plivo provides text-to-speech with Koyal, Plivo's TTS model: a
// streaming service over the Realtime API (NewTTS), with word timestamps, and a
// service over the Batch API (NewHTTPTTS), one request per sentence.
//
// See https://www.plivo.com/docs/models/text-to-speech/overview.
//
// Plivo's telephony serializer is package transport/wsserver/plivo; a program
// using both imports one of them under another name.
package plivo

import (
	"cmp"
	"encoding/base64"
	"net/http"
	"strings"

	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/text"
)

const (
	// defaultModel is the TTS model used when none is set.
	defaultModel = "koyal-v1"
	// defaultVoice is Hailey, US English.
	defaultVoice = "lC7qzMoRE7SSjaNCVeff"
	// defaultSampleRate is the PCM rate used when none is set.
	defaultSampleRate = 24000
	// headerAPIID is the response header naming a request's API ID.
	headerAPIID = "api-id"
)

// Message keys.
const (
	keyType      = "type"
	keyText      = "text"
	keyContextID = "context_id"
)

// languages maps the languages Plivo names to its codes. The four English
// regions are kept; any other regional code falls back to its base code.
//
//nolint:gochecknoglobals // read-only lookup table
var languages = map[language.Language]string{
	language.Bengali:   "bn",
	language.EnglishAU: "en-AU",
	language.EnglishGB: "en-GB",
	language.EnglishIN: "en-IN",
	language.EnglishUS: "en-US",
	language.Gujarati:  "gu",
	language.Hindi:     "hi",
	language.Kannada:   "kn",
	language.Marathi:   "mr",
	language.Tamil:     "ta",
	language.Telugu:    "te",
}

// LanguageCode names a language the way Plivo does. The four English regions
// (en-IN, en-US, en-GB, en-AU) are kept. Any other regional code falls back to
// its base code ("hi" for hi-IN) and logs a warning.
func LanguageCode(l language.Language) string {
	return language.Resolve(l, languages, true)
}

// FormatPronunciation renders a pronunciation as Plivo phoneme spans: the TTS
// model reads a phoneme span between braces, in IPA or ARPAbet, one span for
// each word of the IPA, e.g. {ˈpliːvoʊ}. The word itself is unused: the spans
// replace it. It reports false for an empty pronunciation.
func FormatPronunciation(_, ipa string) (string, bool) {
	words := strings.Fields(text.NormalizeIPA(ipa))
	if len(words) == 0 {
		return "", false
	}
	spans := make([]string, len(words))
	for i, w := range words {
		spans[i] = "{" + w + "}"
	}
	return strings.Join(spans, " "), true
}

// TTSSettings is the Plivo synthesis configuration that can change while the
// pipeline runs, for both services. What has no value is left to Plivo.
//
// Model defaults to "koyal-v1" and Voice to Hailey (US English). Language is
// the language of the text, such as "hi" or "en-IN". For English, the region
// (en-IN, en-US, en-GB or en-AU) sets how numbers and dates are normalized; the
// voice keeps its accent. Without one, the TTS model finds the language of
// each sentence among the voice's languages.
type TTSSettings struct {
	settings.TTS

	// Speed is the speaking rate, from 0.7 to 1.2. Plivo's default is 1.0.
	Speed settings.Opt[float64] `settings:"speed"`
	// Volume is the volume of the speech, from 0.5 to 2.0. Plivo's default is
	// 1.0.
	Volume settings.Opt[float64] `settings:"volume"`
	// PronunciationDictionaryID is the ID of a pronunciation dictionary. Its
	// rules can set the pronunciation of a word in IPA, in ARPAbet or as a
	// respelling. Find-and-replace text transforms are another way to guide
	// pronunciation, which work across TTS services.
	PronunciationDictionaryID settings.Opt[string] `settings:"pronunciation_dictionary_id"`
	// Seed is the seed of the speech, from 0 to 2^53 - 1. Plivo defaults to the
	// voice's default seed.
	Seed settings.Opt[int] `settings:"seed"`
	// Continuation says whether the speech of a context continues from the
	// previous context's, for continuity between them. Realtime API only.
	// Plivo's default is true.
	Continuation settings.Opt[bool] `settings:"continuation"`
	// TextNormalization says whether the TTS model normalizes the text before
	// speech: it spells out numbers, dates and similar text. Plivo's default is
	// true.
	TextNormalization settings.Opt[bool] `settings:"text_normalization"`
}

// voiceOptions is what both services' configurations say about the voice.
type voiceOptions struct {
	model, voice              string
	language                  language.Language
	speed, volume             *float64
	pronunciationDictionaryID string
	seed                      *int
	continuation              *bool
	textNormalization         *bool
}

// newTTSSettings is the starting state, taken from what the service was built
// with.
func newTTSSettings(o voiceOptions) *TTSSettings {
	s := &TTSSettings{}
	s.Model = settings.Set(cmp.Or(o.model, defaultModel))
	s.Voice = settings.Set(cmp.Or(o.voice, defaultVoice))
	s.Language = settings.Cleared[string]()
	if o.language != "" {
		s.Language = settings.Set(LanguageCode(o.language))
	}
	s.Speed = optional(o.speed)
	s.Volume = optional(o.volume)
	s.PronunciationDictionaryID = settings.Cleared[string]()
	if o.pronunciationDictionaryID != "" {
		s.PronunciationDictionaryID = settings.Set(o.pronunciationDictionaryID)
	}
	s.Seed = optional(o.seed)
	s.Continuation = optional(o.continuation)
	s.TextNormalization = optional(o.textNormalization)
	return s
}

// optional is the setting for a value the configuration may leave unset.
func optional[T any](v *T) settings.Opt[T] {
	if v == nil {
		return settings.Cleared[T]()
	}
	return settings.Set(*v)
}

// requestFields are the settings as the fields of a request, without those
// that have no value. A streaming request also asks for timestamps.
func requestFields(s *TTSSettings, sampleRate int, streaming bool) map[string]any {
	fields := map[string]any{
		"model_id": s.Model.Or(defaultModel),
		"voice_id": s.Voice.Or(defaultVoice),
		"output_format": map[string]any{
			"container": "raw", "encoding": "pcm_s16le", "sample_rate": sampleRate,
		},
	}
	put := func(key string, o interface{ AsAny() any }) {
		if v := o.AsAny(); v != nil {
			fields[key] = v
		}
	}
	put("language", s.Language)
	put("pace", s.Speed)
	put("volume", s.Volume)
	put("pronunciation_dictionary_id", s.PronunciationDictionaryID)
	put("seed", s.Seed)
	put("continuation", s.Continuation)
	put("text_normalization", s.TextNormalization)
	if streaming {
		fields["timestamps"] = true
	}
	return fields
}

// headers are the headers of a request: the account's Basic authorization,
// and the client-ref when there is one.
func headers(authID, authToken, clientRef string) http.Header {
	h := http.Header{}
	h.Set("Authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte(authID+":"+authToken)))
	if clientRef != "" {
		h.Set("client-ref", clientRef)
	}
	return h
}
