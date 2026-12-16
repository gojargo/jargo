package tts

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/frames"
)

// queueBase is a service with one open audio context, "a", whose wait for its
// next item times out after 100 ms.
func queueBase() (*Base, *audioContext) {
	base := newTestBase("QueueTTS", &slowSynth{})
	base.stopFrameTimeout = 100 * time.Millisecond
	base.CreateAudioContext("a")
	return base, base.audioContextFor("a")
}

// A keepalive restarts the wait for the context's next item, and is not
// returned as one.
func TestAKeepaliveRestartsTheWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		base, c := queueBase()
		go func() {
			time.Sleep(60 * time.Millisecond)
			base.refreshAudioContext("a")
			time.Sleep(60 * time.Millisecond)
			c.push(ctxItem{end: true})
		}()

		it, ok, quiet := base.nextContextItem(context.Background(), nil, c, "a")
		if quiet || !ok || !it.end {
			t.Errorf("got %+v, ok %v, quiet %v; want the end, the wait restarted by the keepalive", it, ok, quiet)
		}
	})
}

// A frame without a whole sample is held back, not played.
func TestAFrameWithLessThanASampleIsDropped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		base, c := queueBase()
		f := frames.NewTTSAudioRawFrame([]byte{1}, alignSampleRate, 1)
		f.ContextID = "a"
		base.AppendToAudioContext("a", f)

		if it, _, quiet := base.nextContextItem(context.Background(), nil, c, "a"); !quiet {
			t.Errorf("got %+v, want the wait to time out", it)
		}
	})
}

// A context removed before it plays is skipped in play order.
func TestARemovedContextIsSkipped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		base, _ := queueBase()
		base.RemoveAudioContext("a")

		start := time.Now()
		if ended, err := base.handleAudioContext(context.Background(), nil, "a"); err != nil || !ended {
			t.Error("the removed context was not skipped")
		}
		if waited := time.Since(start); waited != 0 {
			t.Errorf("waited %v on the removed context, want none", waited)
		}
	})
}
