package aggregators

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/text"
)

// A response starting while a turn is open, as after a spoken filler or a
// response whose end was lost, starts the turn anew.
func TestAResponseStartingInAnOpenTurnStartsItAnew(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newDeferredClose(t)
		started := 0
		event.OnSignal(d.a.Events(), EventAssistantTurnStarted, func(context.Context) { started++ })
		speech := frames.NewTTSStartedFrame()

		route := func(f frames.Frame) string {
			t.Helper()
			if err := d.a.route(t.Context(), f, processor.Downstream); err != nil {
				t.Fatal(err)
			}
			d.settle(t)
			time.Sleep(time.Second)
			return d.a.turnStartedAt
		}
		first := route(speech)
		// Speech defers to the turn already open.
		if again := route(speech); again != first || started != 1 {
			t.Errorf("speech in an open turn: started %d times, at %s then %s", started, first, again)
		}
		if anew := route(frames.NewLLMFullResponseStartFrame()); anew == first || started != 2 {
			t.Errorf("response in an open turn: started %d times, at %s then %s", started, first, anew)
		}
	})
}

// Writing what the turn has said drops the thought being collected with it.
func TestWritingTheAggregationDropsTheThought(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newDeferredClose(t)
		thought := frames.NewLLMThoughtTextFrame("hmm")
		start, err := frames.NewLLMThoughtStartFrame(true, "openai")
		if err != nil {
			t.Fatal(err)
		}
		collect := func() {
			d.a.routeThought(t.Context(), start)
			d.a.routeThought(t.Context(), thought)
		}
		collect()
		if _, err := d.a.addAggregationToContext(t.Context()); err != nil {
			t.Fatal(err)
		}
		if len(d.a.thought) == 0 {
			t.Fatal("writing nothing dropped the thought")
		}
		d.say("Hello")
		if _, err := d.a.addAggregationToContext(t.Context()); err != nil {
			t.Fatal(err)
		}
		if len(d.a.thought) != 0 {
			t.Error("the thought outlived the text written")
		}
	})
}

// A user's message waiting for its transcript is not written once the aggregator
// is gone.
func TestCleanupDropsAPendingHandoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("")
		user := New(convo, WithRealtimeServiceMode(true)).User()
		user.aggregation = append(user.aggregation, text.Part{Text: "Hello"})
		user.realtimeHandoff()
		if err := user.Cleanup(t.Context()); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Minute)
		if got := convo.Messages(); len(got) != 0 {
			t.Errorf("conversation = %+v, want nothing written after the cleanup", got)
		}
	})
}
