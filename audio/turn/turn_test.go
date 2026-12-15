package turn

import (
	"testing"
	"testing/synctest"
)

// An analyzer runs at the rate the pipeline gives it, unless it was fixed to a
// rate of its own, which then wins.
func TestBaseSampleRate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var free Base
		if got := free.SampleRate(); got != 0 {
			t.Errorf("before SetSampleRate the rate is %d, want 0", got)
		}
		free.SetSampleRate(48000)
		if got := free.SampleRate(); got != 48000 {
			t.Errorf("rate = %d, want the pipeline's 48000", got)
		}

		fixed := NewBase(16000)
		if got := fixed.SampleRate(); got != 0 {
			t.Errorf("before SetSampleRate the fixed rate is %d, want 0", got)
		}
		fixed.SetSampleRate(48000)
		if got := fixed.SampleRate(); got != 16000 {
			t.Errorf("rate = %d, want the fixed 16000 over the pipeline's 48000", got)
		}
	})
}

// A smart-turn analyzer fixed to a rate measures silence at that rate.
func TestSmartTurnFixedSampleRate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := NewBaseSmartTurn(&recordingPredictor{}, SmartTurnConfig{SampleRate: 16000})
		b.SetSampleRate(48000)
		if got := b.SampleRate(); got != 16000 {
			t.Errorf("rate = %d, want the fixed 16000", got)
		}
	})
}
