package processor

import (
	"testing"
	"testing/synctest"
	"time"
)

// A frame that comes through while the callback runs restarts the clock: the
// signal it leaves is not cleared once the callback returns.
func TestIdleProcessorKeepsASignalLeftDuringTheCallback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		type sentinel struct{}
		var p *IdleFrameProcessor
		p = NewIdleFrameProcessor("idle", 10*time.Millisecond, func(*IdleFrameProcessor) {
			p.idleEvent.Set()
			// Leaves the clock's loop right after the callback, which is where a
			// clear would have to happen to lose the signal.
			panic(sentinel{}) //nolint:forbidigo // nothing else leaves the loop between the callback and the next wait
		})

		func() {
			defer func() {
				if _, ok := recover().(sentinel); !ok {
					t.Fatal("the callback never ran")
				}
			}()
			p.idleTaskHandler(t.Context())
		}()

		if !p.idleEvent.IsSet() {
			t.Error("the signal left during the callback was cleared")
		}
	})
}
