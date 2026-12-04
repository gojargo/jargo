package realtime

import (
	"context"
	"slices"
	"sync"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service/llm"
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

// The extensions are handed every frame the service processes, an image it
// refuses included.
func TestExtensionsSeeAnImageTheServiceRefuses(t *testing.T) {
	t.Parallel()
	extension := &seenRecorder{}
	h := converse(t, harnessOptions{setup: func(s *LLMService) {
		if err := s.AddExtension(extension); err != nil {
			t.Fatal(err)
		}
	}})

	image := frames.NewInputImageRawFrame(make([]byte, 12), 2, 2, "RGB")
	h.queue(image)
	until(t, "the image to be refused", h.failed)
	if !extension.saw(image) {
		t.Error("the extension was not handed the image")
	}
}
