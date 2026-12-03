package llm_test

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/service/settings"
)

// An update that changes a setting gives an unusable service another chance.
func TestLLMUpdatedSettingsGiveTheServiceAnotherChance(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		svc := llm.New("FakeLLM", &settingsGenerator{})
		svc.SetUsable(ctx, false)

		delta := &settings.LLM{Model: settings.Set("another-model")}
		if _, err := svc.ApplySettingsUpdate(ctx, frames.NewLLMUpdateSettingsFrame(delta)); err != nil {
			t.Fatal(err)
		}

		if !svc.Usable() {
			t.Error("the service is still unusable after its settings changed")
		}
	})
}

// An update that changes nothing leaves an unusable service as it was.
func TestLLMUnchangedSettingsLeaveTheServiceAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		svc := llm.New("FakeLLM", &settingsGenerator{})
		svc.SetUsable(ctx, false)

		if _, err := svc.ApplySettingsUpdate(ctx, frames.NewLLMUpdateSettingsFrame(&settings.LLM{})); err != nil {
			t.Fatal(err)
		}

		if svc.Usable() {
			t.Error("an update that changed nothing made the service usable")
		}
	})
}
