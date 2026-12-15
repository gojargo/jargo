package controller

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/audio/vad"
	"github.com/gojargo/jargo/processor"
)

// rateOnlyAnalyzer takes any rate and is never asked to analyze.
type rateOnlyAnalyzer struct{ vad.Base }

func (*rateOnlyAnalyzer) SetSampleRate(int) error                { return nil }
func (*rateOnlyAnalyzer) AnalyzeAudio([]byte) (vad.State, error) { return vad.StateQuiet, nil }
func (*rateOnlyAnalyzer) Params() vad.Params                     { return vad.DefaultParams() }
func (*rateOnlyAnalyzer) SetParams(vad.Params) error             { return nil }
func (*rateOnlyAnalyzer) Reset()                                 {}
func (*rateOnlyAnalyzer) Close() error                           { return nil }

// TestSetupStartsTheAudioIdleClock checks the idle watch counts from setup,
// and that starting the controller later does not move it.
func TestSetupStartsTheAudioIdleClock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := New(&rateOnlyAnalyzer{}, Handlers{}, Config{})
		if err := c.Setup(processor.Setup{AudioInSampleRate: 16000}); err != nil {
			t.Fatal(err)
		}
		setupAt := time.Now()

		time.Sleep(time.Second)
		c.Start(context.Background())
		defer c.Stop()

		c.mu.Lock()
		last := c.lastAudioAt
		c.mu.Unlock()
		if !last.Equal(setupAt) {
			t.Errorf("last audio at %v, want the setup time %v", last, setupAt)
		}
	})
}
