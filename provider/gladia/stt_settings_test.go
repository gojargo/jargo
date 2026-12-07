package gladia

import (
	"testing"

	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/settings"
)

// TestSettingsOverrideTheConfig covers Config.Settings: a field it gives wins
// over the matching Config field.
func TestSettingsOverrideTheConfig(t *testing.T) {
	overrides := &STTSettings{Endpointing: settings.Set(0.3), EnableVAD: settings.Set(true)}
	overrides.Model = settings.Set("solaria-2")
	got := settingsOf(t, Config{APIKey: "k", Endpointing: new(1.0), Settings: overrides}, 16000)

	if got["endpointing"] != 0.3 || got["model"] != "solaria-2" {
		t.Errorf("endpointing = %v, model = %v, want the overrides", got["endpointing"], got["model"])
	}
	mc, _ := got["messages_config"].(map[string]any)
	if mc["receive_speech_events"] != true {
		t.Errorf("messages_config = %v, want the speech events the VAD setting asks for", mc)
	}
}

// TestUpdateIsStoredForTheNextSession covers a change made while the pipeline
// runs: the open session is left alone, and the next one opens with it.
func TestUpdateIsStoredForTheNextSession(t *testing.T) {
	c := newConnector(withDefaults(Config{APIKey: "k"}), nil)
	delta := &STTSettings{
		MaximumDurationWithoutEndpointing: settings.Set(20),
		CustomMetadata:                    settings.Set(map[string]any{"call": "7"}),
	}
	changed, err := settings.Apply(c.live, delta)
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if reopen, err := c.UpdateSettings(t.Context(), changed); err != nil || reopen {
		t.Errorf("UpdateSettings = %v, %v, want the session left open", reopen, err)
	}
	body := c.sessionBody(16000)
	if body["maximum_duration_without_endpointing"] != 20 {
		t.Errorf("maximum_duration_without_endpointing = %v, want 20", body["maximum_duration_without_endpointing"])
	}
	if meta, _ := body["custom_metadata"].(map[string]any); meta["call"] != "7" {
		t.Errorf("custom_metadata = %v, want the update", body["custom_metadata"])
	}
}

// Burmese is sent as "my", the code Gladia accepts, in both of its forms, and a
// regional variant Gladia was not verified against falls back to its base code.
func TestGladiaLanguage(t *testing.T) {
	for in, want := range map[language.Language]string{
		language.Burmese:     "my",
		language.BurmeseMymr: "my",
		language.French:      "fr",
		language.EnglishUS:   "en",
		"":                   "",
	} {
		if got := gladiaLanguage(in); got != want {
			t.Errorf("gladiaLanguage(%q) = %q, want %q", in, got, want)
		}
	}
}
