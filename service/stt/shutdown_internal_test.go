package stt

import (
	"testing"
	"testing/synctest"

	"github.com/gojargo/jargo/frames"
)

// A StopFrame ends the run and leaves the pipeline as it is: the service is not
// cleaned up, so its session stays open and its receive task is still reading
// it when the worker shuts its loop down. The loop cancels the tasks left on it
// and waits for them, so the cancel has to end the read.
func TestTheLoopShutdownEndsTheReadOfASessionLeftOpen(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		st := newClosingStream()
		task, done := runClosing(t, st)

		task.QueueFrame(frames.NewStopFrame())
		waitForRun(t, done)

		if steps, _, _ := st.record(); len(steps) != 0 {
			t.Errorf("teardown = %v, want the session left open by a StopFrame", steps)
		}
		if st.isReading() {
			t.Error("the session is still being read after the loop shut down")
		}
	})
}
