package frames_test

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/frames"
)

// A VAD frame built without the time the VAD decided is stamped with the time
// it is built, and one built with a time keeps it.
func TestVADFramesAreStampedWhenBuilt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		now := time.Now()
		if got := frames.NewVADUserStartedSpeakingFrame(0.2, time.Time{}).Timestamp; !got.Equal(now) {
			t.Errorf("started timestamp = %v, want %v", got, now)
		}
		if got := frames.NewVADUserStoppedSpeakingFrame(0.2, time.Time{}).Timestamp; !got.Equal(now) {
			t.Errorf("stopped timestamp = %v, want %v", got, now)
		}
		given := now.Add(-time.Second)
		if got := frames.NewVADUserStoppedSpeakingFrame(0.2, given).Timestamp; !got.Equal(given) {
			t.Errorf("stopped timestamp = %v, want the one given, %v", got, given)
		}
	})
}
