package realtime

import (
	"context"
	"slices"
	"sync"
	"testing"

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
	s, sent := offlineService(t, Config{})
	down := newRecorder()
	s.Link(down)
	ctx := context.Background()
	extension := &seenRecorder{}
	var delta settings.LLM
	delta.Extensions = settings.Set(settings.Extensions{extension})
	if err := s.ProcessFrame(ctx, frames.NewLLMUpdateSettingsFrame(&delta), processor.Downstream); err != nil {
		t.Fatal(err)
	}

	audio := frames.NewInputAudioRawFrame(make([]byte, 480), 24000, 1)
	if err := s.ProcessFrame(ctx, audio, processor.Downstream); err != nil {
		t.Fatal(err)
	}

	if !extension.saw(audio) {
		t.Error("the extension was not handed the user's audio")
	}
	if got := sent.appendPayloads(); len(got) != 1 {
		t.Errorf("appends sent = %d, want the audio sent up", len(got))
	}
	down.mu.Lock()
	traveled := slices.Contains(down.got, frames.Frame(audio))
	down.mu.Unlock()
	if !traveled {
		t.Error("the user's audio did not travel on")
	}
}
