package turns_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor/turns"
)

// idleAfterClientConnected reports whether a controller built from cfg reports
// the user idle after a client connects and nothing else happens.
func idleAfterClientConnected(t *testing.T, cfg turns.IdleConfig, then ...frames.Frame) bool {
	t.Helper()
	fired := make(chan struct{}, 1)
	cfg.Timeout = idleTimeout
	cfg.Callback = func(context.Context, *turns.UserIdleController) error {
		select {
		case fired <- struct{}{}:
		default:
		}
		return nil
	}
	ctrl := turns.NewUserIdleController(cfg)
	ctrl.Setup(t.Context(), nil)
	defer ctrl.Cleanup()

	ctrl.Process(frames.NewClientConnectedFrame())
	for _, f := range then {
		ctrl.Process(f)
	}
	select {
	case <-fired:
		return true
	case <-time.After(idleTimeout + 100*time.Millisecond):
		return false
	}
}

// A conversation that opens on the user's turn starts the wait without a bot
// turn.
func TestClientConnectedStartsTheIdleTimerWhenEnabled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		if !idleAfterClientConnected(t, turns.IdleConfig{OnClientConnected: true}) {
			t.Error("idle did not fire after the client connected")
		}
	})
}

func TestClientConnectedDoesNotStartTheIdleTimerByDefault(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		if idleAfterClientConnected(t, turns.IdleConfig{}) {
			t.Error("idle fired after the client connected, want it off by default")
		}
	})
}

func TestTheBotSpeakingFirstCancelsTheWaitFromClientConnected(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		if idleAfterClientConnected(t, turns.IdleConfig{OnClientConnected: true},
			frames.NewBotStartedSpeakingFrame()) {
			t.Error("idle fired although the bot spoke first")
		}
	})
}
