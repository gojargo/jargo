package live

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

// The extensions are handed every frame the service processes: the user's
// audio, which still travels on, and a toolset change, which stops here.
func TestExtensionsSeeEveryFrameTheSessionTakes(t *testing.T) {
	t.Parallel()
	s, sink, _ := newTestServiceBothWays(t)
	ctx := context.Background()
	extension := &seenRecorder{}
	var delta settings.LLM
	delta.Extensions = settings.Set(settings.Extensions{extension})
	if err := s.ProcessFrame(ctx, frames.NewLLMUpdateSettingsFrame(&delta), processor.Downstream); err != nil {
		t.Fatal(err)
	}

	audio := frames.NewInputAudioRawFrame([]byte{1, 2}, 16000, 1)
	tools := frames.NewLLMSetToolsFrame(frames.ToolsSchema{})
	for _, f := range []frames.Frame{audio, tools} {
		if err := s.ProcessFrame(ctx, f, processor.Downstream); err != nil {
			t.Fatal(err)
		}
		if !extension.saw(f) {
			t.Errorf("the extension was not handed the %T", f)
		}
	}
	got := sink.frames()
	if !slices.Contains(got, frames.Frame(audio)) {
		t.Error("the user's audio did not travel on")
	}
	if slices.Contains(got, frames.Frame(tools)) {
		t.Error("the toolset change traveled on")
	}
}
