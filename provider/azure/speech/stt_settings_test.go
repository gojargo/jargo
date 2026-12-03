package speech

import (
	"context"
	"testing"

	"github.com/gojargo/jargo/service/settings"
)

// TestSTTEndpointCarriesTheRecognitionSettings checks each recognition setting
// reaches the URL a session opens on when set, and is left off otherwise.
func TestSTTEndpointCarriesTheRecognitionSettings(t *testing.T) {
	t.Parallel()
	q := parseQuery(t, newSTTConnector(STTConfig{APIKey: "k", Region: "eastus"}).endpoint())
	for _, name := range []string{"profanity", "segmentationSilenceTimeoutMs", "postprocessing"} {
		if q.Has(name) {
			t.Errorf("%s = %q, want it left off when unset", name, q.Get(name))
		}
	}

	overrides := &STTSettings{
		Profanity:                    settings.Set("raw"),
		SegmentationSilenceTimeoutMS: settings.Set(1200),
		PostProcessingOption:         settings.Set("PostRefinement"),
	}
	q = parseQuery(t, newSTTConnector(STTConfig{APIKey: "k", Region: "eastus", Settings: overrides}).endpoint())
	if q.Get("profanity") != "raw" || q.Get("segmentationSilenceTimeoutMs") != "1200" ||
		q.Get("postprocessing") != "PostRefinement" {
		t.Errorf("query = %v, want the configured settings", q)
	}
}

// TestSTTSettingsUpdateReopensTheSession checks a change reaches the next
// session's URL, which Azure reads it from, so the session is reopened.
func TestSTTSettingsUpdateReopensTheSession(t *testing.T) {
	t.Parallel()
	c := newSTTConnector(STTConfig{APIKey: "k", Region: "eastus", Profanity: "masked"})
	delta := &STTSettings{Profanity: settings.Set("raw"), SegmentationSilenceTimeoutMS: settings.Set(800)}
	delta.Language = settings.Set("fr-FR")
	changed, err := settings.Apply(c.live, delta)
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if reopen, err := c.UpdateSettings(context.Background(), changed); err != nil || !reopen {
		t.Errorf("UpdateSettings = %v, %v, want the session reopened", reopen, err)
	}
	q := parseQuery(t, c.endpoint())
	if q.Get("profanity") != "raw" || q.Get("segmentationSilenceTimeoutMs") != "800" || q.Get("language") != "fr-FR" {
		t.Errorf("query = %v, want the updated settings", q)
	}
}

func TestSTTConfigValidatesTheRecognitionSettings(t *testing.T) {
	t.Parallel()
	bad := []STTConfig{
		{APIKey: "k", Region: "eastus", SegmentationSilenceTimeoutMS: new(50)},
		{APIKey: "k", Region: "eastus", PostProcessingOption: "Other"},
	}
	for _, cfg := range bad {
		if cfg.Validate() == nil {
			t.Errorf("Validate(%+v) = nil, want an error", cfg)
		}
	}
	ok := STTConfig{
		APIKey: "k", Region: "eastus", SegmentationSilenceTimeoutMS: new(1200), PostProcessingOption: "TrueText",
	}
	if err := ok.Validate(); err != nil {
		t.Errorf("Validate() = %v, want nil", err)
	}
}
