package rime_test

import (
	"testing"

	"github.com/gojargo/jargo/internal/providertest"
	"github.com/gojargo/jargo/provider/rime"
)

// TestConfigValidate pins which Config fields the provider requires.
func TestConfigValidate(t *testing.T) {
	t.Parallel()
	providertest.Configs(t, []providertest.ConfigCase{
		{Name: "missing API key", Cfg: rime.Config{}, Valid: false},
		{Name: "API key only", Cfg: rime.Config{APIKey: "k"}, Valid: true},
	})
}

// TestNewServices checks each constructor returns a service under the label
// that identifies it in logs, metrics and traces.
func TestNewServices(t *testing.T) {
	t.Parallel()
	providertest.Service(t, "RimeTTS", rime.NewTTS(rime.Config{APIKey: "k"}))
}
