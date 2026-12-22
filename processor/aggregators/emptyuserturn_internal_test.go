package aggregators

import (
	"testing"
	"testing/synctest"

	"github.com/gojargo/jargo/frames"
)

// Empty user turn recovery is off with a realtime service, which hears the
// user's audio directly.

func TestEmptyTurnRecoveryIsOffInExplicitRealtimeMode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pair := New(frames.NewLLMContext(""), WithRealtimeServiceMode(true))
		if pair.User().emptyUserTurn != nil {
			t.Fatal("empty user turn recovery is on in realtime mode")
		}
	})
}

func TestEmptyTurnRecoveryIsOffWhenARealtimeServiceAnnouncesItself(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pair := New(frames.NewLLMContext(""))
		f := frames.NewLLMServiceMetadataFrame("FakeRealtimeLLM")
		f.Kind = frames.LLMServiceKindRealtime
		if err := pair.User().handleLLMServiceMetadata(t.Context(), f); err != nil {
			t.Fatal(err)
		}
		if pair.User().emptyUserTurn != nil {
			t.Fatal("empty user turn recovery is on after a realtime service announced itself")
		}
	})
}

func TestEmptyTurnRecoveryIsKeptForANonRealtimeService(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pair := New(frames.NewLLMContext(""))
		f := frames.NewLLMServiceMetadataFrame("FakeLLM")
		if err := pair.User().handleLLMServiceMetadata(t.Context(), f); err != nil {
			t.Fatal(err)
		}
		if pair.User().emptyUserTurn == nil {
			t.Fatal("empty user turn recovery is off for a service that is not realtime")
		}
	})
}
