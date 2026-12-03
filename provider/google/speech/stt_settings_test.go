package speech

import (
	"slices"
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/speech/apiv2/speechpb"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/settings"
)

// configAfterUpdate runs the service, sends it delta, and returns the
// recognition config the next call opens with.
func configAfterUpdate(t *testing.T, delta any) *speechpb.RecognitionConfig {
	t.Helper()
	r := runGoogleSTT(t, STTConfig{})
	defer r.stop(t)
	r.task.QueueFrame(frames.NewSTTUpdateSettingsFrame(delta))
	// Input audio is a system frame and overtakes the update: it is sent once
	// the session has been reopened.
	time.Sleep(300 * time.Millisecond)
	r.task.QueueFrame(frames.NewInputAudioRawFrame(make([]byte, 640), 16000, 1))
	return r.fake.nextCall(t).nextRequest(t).GetStreamingConfig().GetConfig()
}

func TestBaseSettingsDeltaChangesTheLanguages(t *testing.T) {
	t.Parallel()
	for _, given := range []language.Language{language.Spanish, language.SpanishES} {
		delta := &settings.STT{Language: settings.Set(string(given))}
		config := configAfterUpdate(t, delta)
		if got := config.GetLanguageCodes(); !slices.Equal(got, []string{"es-ES"}) {
			t.Errorf("%s: language codes = %v, want [es-ES]", given, got)
		}
		// A switcher hands this same delta to its other services.
		if got, _ := delta.Language.Value(); got != string(given) {
			t.Errorf("%s: the caller's delta now holds %q", given, got)
		}
	}
}

func TestBaseSettingsDeltaChangesTheModel(t *testing.T) {
	t.Parallel()
	delta := &settings.STT{}
	delta.Model = settings.Set("telephony")
	if got := configAfterUpdate(t, delta).GetModel(); got != "telephony" {
		t.Errorf("model = %q, want telephony", got)
	}
}

func TestNoLanguageLeavesTheLanguagesUnchanged(t *testing.T) {
	t.Parallel()
	store := newSTTSettings(STTConfig{})
	if _, err := settings.Apply(store, &settings.STT{Language: settings.Cleared[string]()}); err != nil {
		t.Fatal(err)
	}
	if got := (&sttConnector{live: store}).languageCodes(); !slices.Equal(got, []string{"en-US"}) {
		t.Errorf("language codes = %v, want [en-US]", got)
	}
}

func TestLanguageCodesAreReadWithoutLanguages(t *testing.T) {
	t.Parallel()
	logs := captureWarnings(t)
	store := newSTTSettings(STTConfig{})
	c := &sttConnector{live: store}

	delta := &STTSettings{}
	delta.LanguageCodes = settings.Set([]string{"fr-CA"})
	if _, err := settings.Apply(store, delta); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(logs.String(), "deprecated") {
		t.Errorf("warnings = %q, want the deprecation", logs)
	}
	// The languages, US English by default, take precedence.
	if got := c.languageCodes(); !slices.Equal(got, []string{"en-US"}) {
		t.Errorf("language codes = %v, want the languages' [en-US]", got)
	}

	delta = &STTSettings{}
	delta.Languages = settings.Set([]language.Language{})
	if _, err := settings.Apply(store, delta); err != nil {
		t.Fatal(err)
	}
	if got := c.languageCodes(); !slices.Equal(got, []string{"fr-CA"}) {
		t.Errorf("language codes = %v, want [fr-CA]", got)
	}
}
