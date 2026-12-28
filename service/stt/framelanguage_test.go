package stt_test

import (
	"testing"

	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/stt"
)

func TestFrameLanguage(t *testing.T) {
	t.Parallel()
	for code, want := range map[string]string{
		"en":             string(language.English),
		"es":             string(language.Spanish),
		"":               "",
		"auto":           "",
		"nospeech":       "",
		"not-a-language": "",
	} {
		if got := stt.FrameLanguage(code); got != want {
			t.Errorf("FrameLanguage(%q) = %q, want %q", code, got, want)
		}
	}
}
