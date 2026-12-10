package tts_test

import (
	"context"
	"testing"

	"github.com/gojargo/jargo/service"
	"github.com/gojargo/jargo/service/tts"
)

// TestTheServiceRegistersTheConnectionEvents checks a TTS service takes
// handlers for the connection events.
func TestTheServiceRegistersTheConnectionEvents(t *testing.T) {
	t.Parallel()
	svc := tts.New("FakeTTS", &failingHookSynth{})
	for _, name := range []string{service.EventConnected, service.EventDisconnected} {
		if svc.Events().Add(name, func(context.Context, any, ...any) {}) == 0 {
			t.Errorf("%s is not registered", name)
		}
	}
}
