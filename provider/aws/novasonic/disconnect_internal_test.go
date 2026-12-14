package novasonic

import (
	"context"
	"testing"
	"testing/synctest"
	"time"
)

// Disconnecting closes the stream, then leaves the receive task a second
// before canceling it: canceling it while the stream is still open ends the
// session on an error from the SDK more often than not.
func TestDisconnectingWaitsASecondBeforeCancelingTheReceiveTask(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, st := liveStream(t)
		start := time.Now()
		h.s.disconnect(context.Background())
		if took := time.Since(start); took < time.Second {
			t.Errorf("the disconnect took %s, want at least a second once the stream is closed", took)
		}
		select {
		case <-st.done:
		default:
			t.Error("the stream was not closed")
		}
	})
}
