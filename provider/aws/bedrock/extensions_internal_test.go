package bedrock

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

// The extensions are handed every frame the service processes, the frame
// switching prompt caching included, though it travels no further.
func TestExtensionsSeeThePromptCachingFrame(t *testing.T) {
	srv, _ := stub(t, streaming(t, messageStart(), messageStop("end_turn")))
	svc := newStubbed(srv, Config{Model: "us.amazon.nova-lite-v1:0"})
	extension := &seenRecorder{}
	if err := svc.AddExtension(extension); err != nil {
		t.Fatal(err)
	}

	f := frames.NewLLMEnablePromptCachingFrame(true)
	if err := svc.ProcessFrame(context.Background(), f, processor.Downstream); err != nil {
		t.Fatal(err)
	}
	if !extension.saw(f) {
		t.Error("the extension was not handed the prompt caching frame")
	}
}
