package assemblyai

import (
	"regexp"
	"strings"
	"testing"

	"github.com/gojargo/jargo/language"
)

// cjkUnits splits text as the server lists it in Japanese, Chinese and
// Cantonese: each Han or kana character, with the punctuation around it, and
// each run of other letters and numbers.
//
//nolint:gochecknoglobals // test fixture
var cjkUnits = regexp.MustCompile(
	`[「]*[぀-ヿ一-鿿][、。，！？「」]*|[^\s぀-ヿ一-鿿、。，！？「」]+[、。，！？「」]*`)

func splitCJK(text string) []string { return cjkUnits.FindAllString(text, -1) }

// Character units are not words: the transcript keeps the text's own spacing.
func TestTTSJapaneseWordsKeepTheTextSpacing(t *testing.T) {
	t.Parallel()
	text := "私はiPhone 15で写真を撮りました。"
	endpoint, _ := fakeTTSServer(t, ttsServerOptions{splitWords: splitCJK})
	svc, _ := testTTS(endpoint, TTSConfig{Language: language.Japanese})
	down, _ := runTest(t, svc, speakStep(text), waitMs(300), botStopped())

	words := wordFrames(down)
	if len(words) != len(splitCJK(text)) {
		t.Errorf("word frames = %d, want %d", len(words), len(splitCJK(text)))
	}
	var joined strings.Builder
	for _, w := range words {
		if !w.IncludesInterFrameSpaces {
			t.Errorf("word %q does not carry its own spacing", w.Text)
		}
		joined.WriteString(w.Text)
	}
	if joined.String() != text {
		t.Errorf("joined words = %q, want %q", joined.String(), text)
	}
}

// Without a language set, the session speaks the voice's own, as Begin reports
// it.
func TestTTSVoiceLanguageReportedByBeginDecidesWordSpacing(t *testing.T) {
	t.Parallel()
	text := "こんにちは、元気ですか？"
	endpoint, _ := fakeTTSServer(t, ttsServerOptions{
		splitWords:    splitCJK,
		configuration: map[string]any{"language": "japanese"},
	})
	svc, _ := testTTS(endpoint, TTSConfig{VoiceID: "aai-kanon"})
	down, _ := runTest(t, svc, speakStep(text), waitMs(300), botStopped())

	var joined strings.Builder
	for _, w := range wordFrames(down) {
		if !w.IncludesInterFrameSpaces {
			t.Errorf("word %q does not carry its own spacing", w.Text)
		}
		joined.WriteString(w.Text)
	}
	if joined.String() != text {
		t.Errorf("joined words = %q, want %q", joined.String(), text)
	}
}

// A Chinese reply's sentences join as written, without a space added between
// them.
func TestTTSChineseTurnHasNoSpaceBetweenSentences(t *testing.T) {
	t.Parallel()
	sentences := []string{"我用iPhone15拍照。", "「你好」，他说。"}
	text := strings.Join(sentences, "")
	endpoint, got := fakeTTSServer(t, ttsServerOptions{splitWords: splitCJK})
	svc, _ := testTTS(endpoint, TTSConfig{Language: language.Chinese})
	steps := []step{responseStart()}
	for _, ch := range text {
		steps = append(steps, llmText(string(ch)))
	}
	steps = append(steps, responseEnd(), waitMs(300), botStopped())
	down, _ := runTest(t, svc, steps...)

	var generates []string
	got.mu.Lock()
	for _, m := range got.messages {
		if m["type"] == ttsMsgGenerate {
			s, _ := m["text"].(string)
			generates = append(generates, s)
		}
	}
	got.mu.Unlock()
	if strings.Join(generates, "|") != strings.Join(sentences, "|") {
		t.Errorf("Generate texts = %q, want %q", generates, sentences)
	}
	var joined strings.Builder
	for _, w := range wordFrames(down) {
		if !w.IncludesInterFrameSpaces {
			t.Errorf("word %q does not carry its own spacing", w.Text)
		}
		joined.WriteString(w.Text)
	}
	if joined.String() != text {
		t.Errorf("joined words = %q, want %q", joined.String(), text)
	}
}

// A custom voice ready only on an older model is refused by the default model,
// and the refusal names the model to set when none was.
func TestTTSUnpairedVoiceSuggestsNamingTheModelWithoutOne(t *testing.T) {
	t.Parallel()
	for _, model := range []string{"", "assemblyai-tts-1-1"} {
		refusal := ttsError(3014, "voice_not_paired", "Voice is not ready on model assemblyai-tts-1-1.",
			map[string]any{"param": "voice_id"})
		endpoint, _ := fakeTTSServer(t, ttsServerOptions{errorBeforeBegin: refusal})
		svc, _ := testTTS(endpoint, TTSConfig{VoiceID: "my-clone", Model: model})
		_, up := runTest(t, svc, waitMs(300))

		errs := errorTexts(up)
		if !anyContains(errs, "3014 voice_not_paired") {
			t.Errorf("model %q: errors = %q, want the voice_not_paired refusal", model, errs)
		}
		if hinted := anyContains(errs, "Model: \"assemblyai-tts-1\""); hinted != (model == "") {
			t.Errorf("model %q: errors = %q, hinted %v", model, errs, hinted)
		}
	}
}
