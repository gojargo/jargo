package stt

import (
	"slices"

	"github.com/gojargo/jargo/language"
)

// FrameLanguage is the language a transcription frame carries for a language
// code: the code when it names a language jargo knows, and "" for a missing or
// unknown one.
func FrameLanguage(code string) string {
	if code != "" && slices.Contains(language.All(), language.Language(code)) {
		return code
	}
	return ""
}
