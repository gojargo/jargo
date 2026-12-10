package tts

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/service/settings"
)

// storeSynth holds settings and does nothing else.
type storeSynth struct{ store settings.TTS }

func (s *storeSynth) SampleRate() int { return 24000 }

func (s *storeSynth) RunTTS(context.Context, string, string, func(frames.Frame) error) error {
	return nil
}

func (s *storeSynth) Settings() any { return &s.store }

// An update that changes a setting gives an unusable service another chance.
func TestUpdatedSettingsGiveTheServiceAnotherChance(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		b := newTestBase("FakeTTS", &storeSynth{})
		b.SetUsable(ctx, false)

		delta := &settings.TTS{Model: settings.Set("another-model")}
		b.updateSettings(ctx, frames.NewTTSUpdateSettingsFrame(delta))

		if !b.Usable() {
			t.Error("the service is still unusable after its settings changed")
		}
	})
}

// An update that changes nothing leaves an unusable service as it was.
func TestUnchangedSettingsLeaveTheServiceAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		b := newTestBase("FakeTTS", &storeSynth{})
		b.SetUsable(ctx, false)

		b.updateSettings(ctx, frames.NewTTSUpdateSettingsFrame(&settings.TTS{}))

		if b.Usable() {
			t.Error("an update that changed nothing made the service usable")
		}
	})
}
