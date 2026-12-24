package tts

import (
	"context"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/service/wsservice"
)

// Text that arrives while the receive loop reopens a dropped connection waits
// for it, and is spoken on the connection the loop opened. Nothing else is
// dialed, however late the loop notices the drop.
func TestTextDuringAReconnectIsSpokenOnTheNewConnection(t *testing.T) {
	t.Parallel()
	for name, delays := range map[string]struct{ dial, notice time.Duration }{
		"while the loop redials":         {dial: 300 * time.Millisecond},
		"before the loop notices a drop": {notice: 100 * time.Millisecond},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				syn := newWSSynth()
				syn.dialDelay, syn.noticeDelay = delays.dial, delays.notice
				r := runWS(t, newWSService(syn, false))
				defer r.cancel()

				syn.drop()
				r.task.QueueFrame(frames.NewTTSSpeakFrame("Two."))
				r.waitFor(func(f frames.Frame) bool { _, ok := f.(*frames.TTSAudioRawFrame); return ok })

				if calls := syn.reconnectsWithDials(); !slices.Equal(calls, []string{"connect", "dial", "dial"}) {
					t.Errorf("calls = %v, want the receive loop's redial alone", calls)
				}
				if syn.sentUnconnected != 0 {
					t.Error("the text was sent with no connection to send it on")
				}
			})
		})
	}
}

// The text of a reply waits as a speak frame does, and a speak frame that waits
// inside a reply leaves the rest of the reply on the context that replaced the
// one the reconnect closed.
func TestAReplyInterleavedWithASpeakFrameSurvivesAReconnect(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		syn := newWSSynth()
		syn.dialDelay = 300 * time.Millisecond
		b := newWSService(syn, false)
		go func() {
			time.Sleep(100 * time.Millisecond)
			syn.drop()
		}()
		down := speakTwoSentences(t, b, frames.NewTTSSpeakFrame("Aside."), sleepFor(500*time.Millisecond))

		audio := audioBySentence(down)
		if len(audio) != 3 || syn.sentUnconnected != 0 {
			t.Fatalf("heard sentences %v, %d sent unconnected; want all 3 on a connection", audio, syn.sentUnconnected)
		}
		first, last := audio[1][0].ContextID, audio[3][0].ContextID
		if first == last || last == audio[2][0].ContextID {
			t.Errorf("contexts = %q, %q, %q, want the reply continued on one of its own",
				first, audio[2][0].ContextID, last)
		}
	})
}

// With the receive loop ended, the text opens the connection itself, and a new
// loop reads it.
func TestTextOpensTheConnectionOnceTheReceiveLoopEnded(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		syn := newWSSynth()
		b := newWSService(syn, false)
		off := false
		syn.ws = NewWebsocket(b, syn, wsservice.Options{ReconnectOnError: &off})
		r := runWS(t, b)
		defer r.cancel()

		syn.drop()
		synctest.Wait()
		if syn.ws.ReceiveTaskRunning() {
			t.Fatal("the receive loop still runs with reconnecting off")
		}
		r.task.QueueFrame(frames.NewTTSSpeakFrame("Two."))
		r.waitFor(func(f frames.Frame) bool { _, ok := f.(*frames.TTSAudioRawFrame); return ok })

		if calls := syn.reconnects(); !slices.Equal(calls, []string{"connect", "connect"}) {
			t.Errorf("calls = %v, want one connect for the text", calls)
		}
		if syn.sentUnconnected != 0 || !syn.ws.ReceiveTaskRunning() {
			t.Error("the text was not sent on a connection a receive loop reads")
		}
	})
}

// A service that cannot work connects for no text.
func TestAnUnusableServiceDoesNotConnectForText(t *testing.T) {
	t.Parallel()
	syn := newWSSynth()
	b := newWSService(syn, false)
	b.SetUsable(t.Context(), false)

	if !b.prepareToSpeak(context.Background()) {
		t.Error("preparing reported the text canceled")
	}
	if calls := syn.reconnects(); len(calls) != 0 {
		t.Errorf("calls = %v, want no connect", calls)
	}
}

// An interruption while the receive loop reopens the connection leaves that to
// the loop: connecting as well would replace the loop's connection.
func TestAnInterruptionDuringAReconnectDoesNotConnect(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		syn := newWSSynth()
		syn.dialDelay = 300 * time.Millisecond
		r := runWS(t, newWSService(syn, true))
		defer r.cancel()

		r.send(frames.NewBotStartedSpeakingFrame())
		wantFlags(t, syn.ws, true, false)
		syn.drop()
		r.send(frames.NewInterruptionFrame())
		time.Sleep(time.Second)

		if calls := syn.reconnectsWithDials(); !slices.Equal(calls, []string{"connect", "dial", "dial"}) {
			t.Errorf("calls = %v, want the receive loop's redial alone", calls)
		}
		if !syn.Connected() {
			t.Error("the receive loop did not restore the connection")
		}
	})
}
