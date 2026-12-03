package stt

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/service/settings"
)

// An update that changes a setting gives an unusable service another chance.
func TestUpdatedSettingsGiveTheServiceAnotherChance(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		s := NewStream("TestSTT", &settingsProvider{}, 0)
		s.SetUsable(ctx, false)

		delta := &STTSettings{}
		if err := settings.SetNamed(delta, "model", "another-model"); err != nil {
			t.Fatal(err)
		}
		if _, err := s.set.apply(ctx, frames.NewSTTUpdateSettingsFrame(delta)); err != nil {
			t.Fatal(err)
		}

		if !s.Usable() {
			t.Error("the service is still unusable after its settings changed")
		}
	})
}

// An update that changes nothing leaves an unusable service as it was.
func TestUnchangedSettingsLeaveTheServiceAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		s := NewStream("TestSTT", &settingsProvider{}, 0)
		s.SetUsable(ctx, false)

		if _, err := s.set.apply(ctx, frames.NewSTTUpdateSettingsFrame(&STTSettings{})); err != nil {
			t.Fatal(err)
		}

		if s.Usable() {
			t.Error("an update that changed nothing made the service usable")
		}
	})
}
