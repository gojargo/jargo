package camb

import (
	"net/http"
	"testing"

	"github.com/gojargo/jargo/service/settings"
)

// TestUpdatedSettingsApplyToTheNextRequest checks a change made while the
// pipeline runs, the numeric voice included, reaches the request that follows.
func TestUpdatedSettingsApplyToTheNextRequest(t *testing.T) {
	url, seen := cambServer(t, http.StatusOK, nil)
	s := synth(url)
	delta := &TTSSettings{UserInstructions: settings.Set("speak warmly")}
	values := map[string]any{"voice_id": 42.0, "model": instructModel, "language": "fr-ca"}
	if err := settings.FromMap(delta, values); err != nil {
		t.Fatalf("FromMap: %v", err)
	}
	if _, err := settings.Apply(s.Settings(), delta); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if _, err := run(t, s, "hello"); err != nil {
		t.Fatalf("RunTTS: %v", err)
	}
	body := seen().body
	if body["voice_id"] != 42.0 || body["speech_model"] != instructModel ||
		body["user_instructions"] != "speak warmly" || body["language"] != "fr-ca" {
		t.Errorf("body = %v, want the updated voice, model, instructions and language", body)
	}
}

// TestUnsetLanguageIsEnglish checks a service given no language asks for
// American English.
func TestUnsetLanguageIsEnglish(t *testing.T) {
	url, seen := cambServer(t, http.StatusOK, nil)
	if _, err := run(t, synth(url), "hello"); err != nil {
		t.Fatalf("RunTTS: %v", err)
	}
	if got := seen().body["language"]; got != "en-us" {
		t.Errorf("language = %v, want en-us", got)
	}
}
