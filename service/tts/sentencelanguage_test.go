package tts_test

import (
	"context"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/ttsstream"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/tts"
	ttstext "github.com/gojargo/jargo/text"
	"github.com/gojargo/jargo/workers"
)

// Sentence language selection from the TTS settings, in streaming text.

// languageSynth records each sentence it is given and the language the service
// found its boundaries in.
type languageSynth struct {
	base  *tts.Base
	store settings.TTS

	mu        sync.Mutex
	sentences []string
}

func (s *languageSynth) SampleRate() int { return 24000 }

func (s *languageSynth) Settings() any { return &s.store }

// ServiceLanguage names a language the provider's way: its base code.
func (s *languageSynth) ServiceLanguage(l language.Language) string { return l.BaseCode() }

func (s *languageSynth) RunTTS(_ context.Context, text, _ string, yield func(frames.Frame) error) error {
	s.mu.Lock()
	s.sentences = append(s.sentences, strings.TrimSpace(text)+" | "+s.base.TextAggregationLanguage())
	s.mu.Unlock()
	return ttsstream.PCMYielder(yield, s.SampleRate())([]byte{1, 2, 3, 4})
}

func (s *languageSynth) spoken() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.sentences)
}

func newLanguageTTS(lang string) (*tts.Base, *languageSynth) {
	syn := &languageSynth{}
	if lang != "" {
		syn.store.Language = settings.Set(lang)
	}
	syn.base = newTestTTS("LanguageTTS", syn)
	return syn.base, syn
}

// playLanguage sends each frame in turn and stops the pipeline once they have
// played out.
func playLanguage(t *testing.T, svc *tts.Base, fs ...frames.Frame) {
	t.Helper()
	task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{IdleTimeout: -1})
	done := make(chan error, 1)
	go func() { done <- task.Run(context.Background(), workers.Params{}) }()
	for _, f := range fs {
		task.QueueFrame(f)
		time.Sleep(50 * time.Millisecond)
	}
	task.StopWhenDone()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the pipeline did not end")
	}
}

func languageUpdate(lang string) frames.Frame {
	if lang == "" {
		return frames.NewTTSUpdateSettingsFrame(&settings.TTS{Language: settings.Cleared[string]()})
	}
	return frames.NewTTSUpdateSettingsFrame(&settings.TTS{Language: settings.Set(lang)})
}

func TestTTSFindsSentencesInItsSettingsLanguage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc, _ := newLanguageTTS("de")
		if got := svc.TextAggregationLanguage(); got != "de" {
			t.Fatalf("language = %q, want de", got)
		}
		svc, _ = newLanguageTTS("")
		if got := svc.TextAggregationLanguage(); got != "en" {
			t.Fatalf("language = %q, want English when the settings name none", got)
		}
	})
}

// providerCodeSynth names a language with a code of its own, which is no
// language a sentence could be found in.
type providerCodeSynth struct{ languageSynth }

func (s *providerCodeSynth) ServiceLanguage(l language.Language) string {
	return "provider-" + string(l)
}

// The language the settings start with is named the provider's way in the store,
// while sentences are found in the language as the caller gave it.
// Streaming tokens too: the base builds the aggregator for either mode in the
// settings language, which is what the sequencer regroups tokens with.
func TestTTSPreservesLanguageBeforeProviderConversion(t *testing.T) {
	for _, mode := range []tts.TextAggregationMode{tts.TextAggregationModeSentence, tts.TextAggregationModeToken} {
		t.Run(string(mode), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				syn := &providerCodeSynth{}
				syn.store.Language = settings.Set(string(language.German))
				svc := newTestTTS("LanguageTTS", syn, tts.WithTextAggregationMode(mode))

				if v, _ := syn.store.Language.Value(); v != "provider-de" {
					t.Errorf("stored language = %q, want provider-de", v)
				}
				if got := svc.TextAggregationLanguage(); got != "de" {
					t.Errorf("sentence language = %q, want de", got)
				}
			})
		})
	}
}

// An update applies to the text that follows, and keeps what is buffered.
func TestTTSLanguageUpdateAppliesToFollowingTextAndPreservesBuffer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc, syn := newLanguageTTS("de")
		playLanguage(t, svc,
			frames.NewLLMFullResponseStartFrame(),
			frames.NewLLMTextFrame("Das ist bzw."),
			languageUpdate("en"),
			frames.NewLLMTextFrame(" wichtig."),
			frames.NewLLMFullResponseEndFrame(),
			frames.NewLLMFullResponseStartFrame(),
			frames.NewLLMTextFrame("Das ist bzw. wichtig."),
			frames.NewLLMFullResponseEndFrame(),
		)
		want := []string{"Das ist bzw. | en", "wichtig. | en", "Das ist bzw. | en", "wichtig. | en"}
		if got := syn.spoken(); !slices.Equal(got, want) {
			t.Fatalf("spoken = %q, want %q", got, want)
		}
	})
}

// With no language the service finds English sentences, and an update applies
// to the generation after it; a language given no value goes back to English.
func TestTTSUnspecifiedLanguageDefaultsToEnglishAndUpdates(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc, syn := newLanguageTTS("")
		playLanguage(t, svc,
			frames.NewLLMFullResponseStartFrame(),
			frames.NewLLMTextFrame("Das ist bzw. wichtig."),
			frames.NewLLMFullResponseEndFrame(),
			languageUpdate("de"),
			frames.NewLLMFullResponseStartFrame(),
			frames.NewLLMTextFrame("Das ist bzw. wichtig."),
			frames.NewLLMFullResponseEndFrame(),
			languageUpdate(""),
			frames.NewLLMFullResponseStartFrame(),
			frames.NewLLMTextFrame("Das ist bzw. wichtig."),
			frames.NewLLMFullResponseEndFrame(),
		)
		want := []string{
			"Das ist bzw. | en", "wichtig. | en",
			"Das ist bzw. wichtig. | de",
			"Das ist bzw. | en", "wichtig. | en",
		}
		if got := syn.spoken(); !slices.Equal(got, want) {
			t.Fatalf("spoken = %q, want %q", got, want)
		}
	})
}

// An update addressed to another service leaves this one's language alone.
func TestTTSTargetedLanguageUpdateDoesNotChangeOtherService(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc, syn := newLanguageTTS("de")
		other, _ := newLanguageTTS("en")
		update := frames.NewTTSUpdateSettingsFrame(&settings.TTS{Language: settings.Set("en")})
		update.Service = other
		playLanguage(t, svc,
			update,
			frames.NewLLMFullResponseStartFrame(),
			frames.NewLLMTextFrame("Das ist bzw. wichtig."),
			frames.NewLLMFullResponseEndFrame(),
		)
		if got, want := syn.spoken(), []string{"Das ist bzw. wichtig. | de"}; !slices.Equal(got, want) {
			t.Fatalf("spoken = %q, want %q", got, want)
		}
	})
}

// An interruption discards the buffer, and the next generation uses the new
// language.
func TestTTSInterruptionDiscardsBufferAndAllowsNewLanguage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc, syn := newLanguageTTS("de")
		playLanguage(t, svc,
			frames.NewLLMFullResponseStartFrame(),
			frames.NewLLMTextFrame("Das ist bzw."),
			frames.NewInterruptionFrame(),
			languageUpdate("en"),
			frames.NewLLMFullResponseStartFrame(),
			frames.NewLLMTextFrame("Das ist bzw. wichtig."),
			frames.NewLLMFullResponseEndFrame(),
		)
		if got, want := syn.spoken(), []string{"Das ist bzw. | en", "wichtig. | en"}; !slices.Equal(got, want) {
			t.Fatalf("spoken = %q, want %q", got, want)
		}
	})
}

// seenLanguages registers a transform on svc recording the language it is
// given for each unit of text.
func seenLanguages(svc *tts.Base) func() []language.Language {
	var mu sync.Mutex
	var seen []language.Language
	svc.SetTextTransformers(tts.TextTransformer{
		TextType: frames.AnyTextType,
		Transform: func(ctx context.Context, text string, _ frames.TextType) (string, error) {
			mu.Lock()
			defer mu.Unlock()
			seen = append(seen, ttstext.LanguageFromContext(ctx))
			return text, nil
		},
	})
	return func() []language.Language {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(seen)
	}
}

// A text transform is told the language the settings name, as they were given
// it, and the new one once an update changes it.
func TestTTSTransformsAreGivenTheServiceLanguage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc, _ := newLanguageTTS("es")
		seen := seenLanguages(svc)
		playLanguage(t, svc,
			frames.NewTTSSpeakFrame("Hola."),
			languageUpdate("en"),
			frames.NewTTSSpeakFrame("Hello."),
			languageUpdate(""),
			frames.NewTTSSpeakFrame("Hello."),
		)
		want := []language.Language{language.Spanish, language.English, ""}
		if got := seen(); !slices.Equal(got, want) {
			t.Fatalf("transforms saw %q, want %q", got, want)
		}
	})
}

// The built-in transforms write the language of the settings, and the new one
// once an update changes it.
func TestTTSTransformsWriteTheServiceLanguage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc, syn := newLanguageTTS("es")
		formatter, err := ttstext.NewVoiceFormatter(ttstext.DefaultFormatterOptions())
		if err != nil {
			t.Fatal(err)
		}
		svc.SetTextTransformers(tts.TextTransformer{TextType: frames.AnyTextType, Transform: formatter.Transform})
		playLanguage(t, svc,
			frames.NewTTSSpeakFrame("Cuesta $42.50."),
			languageUpdate("en"),
			frames.NewTTSSpeakFrame("It costs $42.50."),
		)
		want := []string{"Cuesta $42.50. | es", "It costs forty-two dollars and fifty cents. | en"}
		if got := syn.spoken(); !slices.Equal(got, want) {
			t.Fatalf("spoken = %q, want %q", got, want)
		}
	})
}

// A language left to the provider is an unknown one to a transform.
func TestAnAutomaticLanguageIsGivenAsUnknown(t *testing.T) {
	for _, lang := range []string{"auto", "Auto", ""} {
		t.Run(lang, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				svc, _ := newLanguageTTS(lang)
				seen := seenLanguages(svc)
				playLanguage(t, svc, frames.NewTTSSpeakFrame("It costs a lot."))
				if got := seen(); len(got) != 1 || got[0] != "" {
					t.Fatalf("transforms saw %q, want one unknown language", got)
				}
			})
		})
	}
}
