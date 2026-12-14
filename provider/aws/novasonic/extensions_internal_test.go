package novasonic

import (
	"context"
	"slices"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/service/settings"
)

// seenRecorder is an LLM extension recording the frames it is handed.
type seenRecorder struct {
	llm.BaseExtension
	mu   sync.Mutex
	seen []frames.Frame
}

func (r *seenRecorder) ProcessFrame(_ context.Context, f frames.Frame, _ processor.Direction) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.seen = append(r.seen, f)
	return nil
}

func (r *seenRecorder) saw(f frames.Frame) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Contains(r.seen, f)
}

// The extensions are handed every frame the service processes, the user's
// audio included, and the audio still reaches the session and travels on.
func TestExtensionsSeeTheUserAudio(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, st := liveStream(t)
		extension := &seenRecorder{}
		var delta settings.LLM
		delta.Extensions = settings.Set(settings.Extensions{extension})
		if err := h.s.ProcessFrame(context.Background(), frames.NewLLMUpdateSettingsFrame(&delta),
			processor.Downstream); err != nil {
			t.Fatal(err)
		}

		audio := frames.NewInputAudioRawFrame(tone(16000, 1600), 16000, 1)
		if err := h.s.ProcessFrame(context.Background(), audio, processor.Downstream); err != nil {
			t.Fatal(err)
		}

		if !extension.saw(audio) {
			t.Error("the extension was not handed the user's audio")
		}
		if len(lastUserAudio(t, st)) == 0 {
			t.Error("the audio was not sent up")
		}
		if !slices.Contains(h.down.frames(), frames.Frame(audio)) {
			t.Error("the user's audio did not travel on")
		}
	})
}
